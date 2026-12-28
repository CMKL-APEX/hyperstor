//! The verbs transport: a session's frames on an RDMA queue pair
//! (13-protocol.md §13.2, D13, D30).
//!
//! A session that started on TCP (`Hello`, TLS) moves here when both ends
//! say so (`StartRdma`, [`crate::Conn::open_data`],
//! [`crate::answer_start_rdma`]). Each end makes a reliable connected
//! queue pair on the device its end of the connection is on, and they
//! exchange queue pair numbers, addresses and what each will receive.
//! The connection stays open, idle: its end is the session's end.
//!
//! **Two sides.** The end that asked is the session's *caller*, the other
//! its *answerer*. A reactor's use of a device has a side for each: its
//! own protection domain, shared receive queue and registered buffers.
//! What an answerer registers can be reached from this host only. So no
//! key to an answerer's memory exists that a caller could use, were it to
//! guess one (D13), and a queue pair that answers a client is in another
//! protection domain than the buffers this host lends when it calls its
//! peers.
//!
//! **Windows.** A caller's bulk buffers aren't reachable either, as
//! registered: each has a memory window (type 2), bound to one session's
//! queue pair with a key of its own while the buffer is lent to that
//! session's answerer (to read) or named for an answer (to write), and
//! invalidated before the buffer is used again. So an answerer reaches
//! what was lent to it, through its own session, and nothing else: not
//! the buffers lent to other peers (other volumes, other tenants of a
//! client), not a buffer after it was given back. A device without
//! windows lends nothing: large payloads go in chunks.
//!
//! **Chunks.** A frame goes as one or more `SEND`s, its chunks, each at
//! most as large as a receive buffer of the peer. A chunk starts with a
//! prefix of eight bytes ([`Prefix`]); a frame's first chunk goes on with
//! the buffers it names ([`Desc`], below), then the frame's header, which
//! says how long the frame is. A chunk carries bytes of one frame only,
//! and a frame's chunks follow each other.
//!
//! **Large payloads** (between peers of [`BULK_VERSION`]) don't go in
//! chunks. The answerer moves them, and only it starts the operation:
//!
//! - *caller to answerer:* the caller copies the payload into bulk
//!   buffers and names them in the frame's first chunk; the answerer
//!   reads them (RDMA READ) and says when it has;
//! - *answerer to caller:* a request whose answer may carry a payload
//!   ([`Frame`]'s `expect`) names bulk buffers of the caller for it; the
//!   answerer writes the payload there (RDMA WRITE) before the answer's
//!   chunk, which says so.
//!
//! A frame that can't go this way (no buffer free, too many pieces, no
//! buffers named for it) goes in chunks. Frames are handed on in the
//! order their first chunks came, whichever way their payloads travel:
//! one that waits for its reads holds back those behind it.
//!
//! **Credits.** A side posts [`SRQ_RECVS`] receive buffers for all its
//! sessions and promises each [`SESSION_RECVS`] of them: the peer may
//! have [`WINDOW`] chunks outstanding, and a chunk's credit comes back in
//! the receiver's next chunk, or in an empty one once [`GRANT_AT`]
//! gathered. An empty chunk that only grants takes no credit and earns
//! none; at most `WINDOW / GRANT_AT` of them can be on their way, which
//! the buffers past the window are for. So a sender never finds the
//! receiver without a buffer (no receiver-not-ready retries, §13.2), and
//! neither end can stop the other by holding grants back. Memory doesn't
//! grow with the sessions: a side that has promised all its buffers
//! leaves further sessions on TCP.
//!
//! **Completions.** One completion queue for a reactor's sessions on a
//! device, polled by one task: while completions come, and for the
//! reactor's spin window after the last one, it polls and yields; then
//! it asks the device for an event and sleeps on the completion channel,
//! with no timer while a session is up (arming one and cancelling it on
//! every wait costs more than the wait, one request at a time).
//!
//! **Ends.** A queue pair on a shared receive queue may still be taking
//! receives when its session ends. It is moved to the error state and
//! destroyed only after the device said it took its last one and the
//! completion queue was emptied, so every receive buffer it used is
//! posted again. The buffers it held go back then, not before: nothing
//! of the device's can still be reading or writing them, and the windows
//! bound to it are made anew. The old windows go just before it is
//! destroyed, the new are made after: a device may count a bound window
//! as a use of its queue pair, and not let the queue pair go while one
//! is. One that never connected is looked at again by the next
//! [`prepare`] on the device.
//!
//! **Which sessions move** is the map's say (26-networks.md §29.3): those
//! on a network whose transports list `ib` or `roce`, as whoever opens
//! or answers one tells [`prepare`] with the network's [`Class`]. The
//! queue pair then sends in that class (D31): on InfiniBand with its
//! service level; on RoCE with its DSCP value in every packet's IP
//! header, in its priority (the address vector's traffic class and
//! service level, which is where a ConnectX takes both from).
//!
//! **The two fabrics.** A queue pair is the same on both; how it
//! reaches its peer differs. On InfiniBand, by the LID the subnet
//! manager gave the peer's port. On RoCE (v2, which IP routes), by GID:
//! a port has one for each IP address on its interface, and each end
//! tells the other the GID of the address its end of the connection
//! has. The port's GID table in sysfs says which entry that is; an
//! address has an entry for each kind of RoCE, and only v2's is used.
//! The kernel finds the peer's Ethernet address from its GID as it
//! does for the connection, which has just asked for it. A session's
//! class says which fabric its network is on, and a port of the other
//! leaves the session on TCP, so both ends reach each other one way.
//!
//! **The payload region.** A process may have one region of memory
//! that payloads are put in ([`arena`]; off unless asked for). Each side
//! registers it once, when the side is made: the answering side for its
//! own reads and writes, the calling side for its windows, which is all
//! a caller uses it for (one with no windows registers nothing). A piece
//! of a payload that lies in it then needs no bulk buffer and no copy:
//! the answerer reads a request's payload straight into the buffer the
//! frame hands on, and writes an answer's payload from where it is; the
//! caller binds a bulk buffer's window onto the payload it lends, in
//! place of copying it into the buffer. The region is no more reachable
//! than the bulk buffers: registered for local use, and lent only
//! through a window bound for one session, onto one piece, for as long
//! as it is lent. A payload outside the region, or a side that could
//! not register it, goes through the bulk buffers as before. An answer
//! still lands in the caller's bulk buffers and is copied out.
//! [`in_place`] and [`copied`] count the pieces each way.
//!
//! **Not yet:** answers landing where their reader wants them.

pub mod sys;

use crate::stage::{self, Stage};
use crate::{Frame, Got, OWN_READ, RpcError, counter_of, traffic};
use hyperstor_codec::{AlignedBuf, IoBuf, arena};
use hyperstor_proto::{HEADER_LEN, Header, Msg};
use hyperstor_reactor::chan::Receiver;
use hyperstor_reactor::net::TcpStream;
use hyperstor_reactor::{spawn, yield_now};
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::ffi::{CStr, c_int, c_void};
use std::future::poll_fn;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::ptr::null_mut;
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

pub use hyperstor_proto::BULK_VERSION;

/// A receive buffer: what a chunk may be at most. A frame with a payload
/// of 16 KiB (where payloads get a buffer of their own, I343) fits one.
pub const CHUNK: usize = (16 << 10) + 512;
/// A chunk's first bytes ([`Prefix`]).
const PREFIX: usize = 8;
/// A named buffer in a chunk ([`Desc`]).
const DESC: usize = 16;
/// The chunks that take a credit an end lets the other have outstanding.
pub const WINDOW: u32 = 8;
/// Credits owed are granted in an empty chunk once this many gathered.
const GRANT_AT: u32 = 2;
/// Receive buffers a session is promised: its window, the empty chunks
/// that can be on their way, and one to spare.
pub const SESSION_RECVS: usize = (WINDOW + WINDOW / GRANT_AT + 1) as usize;
/// Receive buffers a side posts to its shared receive queue.
pub const SRQ_RECVS: usize = 2048;
/// A session's sends that hold a chunk buffer with no completion asked
/// for, at most: the next asks. One request at a time, a completion for
/// each would wake the reactor once more a request, which costs more
/// than the request (I523).
const TX_UNSIGNALED: usize = 8;
/// Buffers for chunks too long to send inline, shared by a side's
/// sessions: what sessions that went quiet may keep (their sends with no
/// completion asked for hold theirs until a later one completes), and as
/// many again as were shared before.
const TX_SLOTS: usize = 256 + MAX_SESSIONS * (TX_UNSIGNALED - 1);
/// A bulk buffer: the largest piece one RDMA READ or WRITE moves.
pub const BULK: usize = 1 << 20;
/// Bulk buffers a side has.
const BULK_SLOTS: usize = 32;
/// Buffers a frame names at most, of each kind: larger payloads go in
/// chunks.
pub const MAX_DESCS: usize = 8;
/// RDMA READs a queue pair has outstanding at most, and so the bulk
/// buffers a caller has named and not heard read. Both ends set it, so a
/// device that lets a queue pair have fewer keeps its sessions on their
/// connections ([`prepare`]).
const RD_ATOMIC: usize = 16;
/// Requests a queue pair has outstanding at most: sends, reads, writes.
const SQ_DEPTH: u64 = 64;
/// One send in this many asks for a completion, so the queue pair's
/// count of outstanding requests comes down. Reads, writes and chunks in
/// a buffer of the side's always ask.
const SIGNAL_EVERY: u64 = 16;
/// Chunks up to this size are copied into the send request itself (§13.2:
/// inline `SEND`s), if the device lets a queue pair have as much.
const INLINE: usize = 256;
const CQ_ENTRIES: c_int = 16384;
/// Sessions a reactor has on one device at most, both sides together:
/// what their completions can fill of the completion queue beside the
/// receives of both shared queues. Every queue pair counts: a session's,
/// one made and waiting to be connected, and one retired.
pub const MAX_SESSIONS: usize = 180;
/// The mark of a receive in a request's id, above its side (bit 32) and
/// buffer; any other id is a send-queue request's number.
const RECV: u64 = 1 << 63;

// What the scheme rests on (the module's note).
const _: () = {
    // Every chunk that takes a credit, and every empty one that can be on
    // its way, has a buffer.
    assert!(WINDOW as usize + (WINDOW / GRANT_AT) as usize <= SESSION_RECVS);
    // A signaled send is among the outstanding ones once the queue pair's
    // requests are all taken, so they come free.
    assert!(SIGNAL_EVERY <= SQ_DEPTH);
    assert!(TX_UNSIGNALED as u64 <= SIGNAL_EVERY);
    // The completion queue holds both sides' receives and every request
    // its sessions can have outstanding.
    assert!(2 * SRQ_RECVS + MAX_SESSIONS * SQ_DEPTH as usize <= CQ_ENTRIES as usize);
    // A payload that gets a buffer of its own fits a chunk with its
    // header and a body, and a first chunk has room for a header after
    // the buffers it names.
    assert!(PREFIX + HEADER_LEN + OWN_READ < CHUNK);
    assert!(PREFIX + 2 * MAX_DESCS * DESC + HEADER_LEN <= MIN_CHUNK);
    // A frame's reads fit what a queue pair may have outstanding.
    assert!(MAX_DESCS <= RD_ATOMIC && RD_ATOMIC < SQ_DEPTH as usize);
    assert!(MAX_DESCS < 128 && INLINE >= PREFIX);
};

/// The smallest chunk a peer may say it takes.
const MIN_CHUNK: usize = 512;

/// What an end tells the other to set the queue pair up
/// (`StartRdma`, `StartRdmaOk`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Params {
    pub qpn: u32,
    pub psn: u32,
    pub lid: u16,
    pub gid: u128,
    /// Chunks that take a credit the other end may have outstanding.
    pub window: u32,
    /// The largest chunk the other end may send.
    pub chunk: u32,
    /// The port's active path MTU in bytes: both ends use the smaller
    /// (D581). None from a peer before
    /// [`hyperstor_proto::PATH_MTU_VERSION`], and to one.
    pub mtu: Option<u16>,
}

impl Params {
    fn of(m: &Msg) -> Option<Params> {
        match *m {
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
            } => Some(Params {
                qpn,
                psn,
                lid,
                gid,
                window,
                chunk,
                mtu,
            }),
            _ => None,
        }
    }

    /// The caller's `StartRdma`, if `m` is one.
    pub fn asked(m: &Msg) -> Option<Params> {
        matches!(m, Msg::StartRdma { .. })
            .then(|| Params::of(m))
            .flatten()
    }

    /// The answerer's `StartRdmaOk`, if `m` is one.
    pub fn answered(m: &Msg) -> Option<Params> {
        matches!(m, Msg::StartRdmaOk { .. })
            .then(|| Params::of(m))
            .flatten()
    }

    pub fn ask(&self) -> Msg {
        let Params {
            qpn,
            psn,
            lid,
            gid,
            window,
            chunk,
            mtu,
        } = *self;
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

    pub fn ok(&self) -> Msg {
        let Params {
            qpn,
            psn,
            lid,
            gid,
            window,
            chunk,
            mtu,
        } = *self;
        Msg::StartRdmaOk {
            qpn,
            psn,
            lid,
            gid,
            window,
            chunk,
            mtu,
        }
    }
}

/// A buffer an end names for the other to read or write: its address,
/// length and key, 16 bytes little-endian.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Desc {
    pub addr: u64,
    pub len: u32,
    pub rkey: u32,
}

impl Desc {
    fn put(&self, b: &mut [u8]) {
        b[..8].copy_from_slice(&self.addr.to_le_bytes());
        b[8..12].copy_from_slice(&self.len.to_le_bytes());
        b[12..DESC].copy_from_slice(&self.rkey.to_le_bytes());
    }

    fn get(b: &[u8]) -> Desc {
        Desc {
            addr: u64::from_le_bytes(b[..8].try_into().expect("eight bytes")),
            len: u32::from_le_bytes(b[8..12].try_into().expect("four bytes")),
            rkey: u32::from_le_bytes(b[12..DESC].try_into().expect("four bytes")),
        }
    }
}

/// A chunk's first eight bytes, little-endian: the credits it grants
/// (four bytes), how many of the peer's named buffers this end has read
/// since it last said (two), and, in a frame's first chunk, how many
/// buffers it names for its answer (one) and how many hold its payload
/// (seven bits), with the top bit saying its payload was written into
/// the buffers its request named. Peers from before [`BULK_VERSION`]
/// send the last four as zeroes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Prefix {
    pub grant: u32,
    pub read: u16,
    pub landing: u8,
    pub remote: u8,
    pub landed: bool,
}

impl Prefix {
    fn put(&self, b: &mut [u8]) {
        b[..4].copy_from_slice(&self.grant.to_le_bytes());
        b[4..6].copy_from_slice(&self.read.to_le_bytes());
        b[6] = self.landing;
        b[7] = self.remote | (self.landed as u8) << 7;
    }

    fn get(b: &[u8]) -> Prefix {
        Prefix {
            grant: u32::from_le_bytes(b[..4].try_into().expect("four bytes")),
            read: u16::from_le_bytes(b[4..6].try_into().expect("two bytes")),
            landing: b[6],
            remote: b[7] & 0x7f,
            landed: b[7] & 0x80 != 0,
        }
    }

    /// Whether a chunk with this prefix and no bytes took a credit: one
    /// that only grants doesn't.
    fn takes_credit(&self, len: usize) -> bool {
        len > PREFIX || self.read > 0
    }
}

/// What a queue pair's packets travel on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fabric {
    Ib,
    /// RoCE v2, on Ethernet.
    Roce,
}

impl Fabric {
    /// As a network lists it among its transports in the map (§13.2).
    pub fn name(self) -> &'static str {
        match self {
            Fabric::Ib => "ib",
            Fabric::Roce => "roce",
        }
    }
}

/// A session's traffic class on its network (D31; 26-networks.md §29.3),
/// and with it the fabric the network is on: on InfiniBand, the service
/// level its queue pair's packets carry; on RoCE, their DSCP value and
/// the priority they are sent in. The map names it for the networks
/// that list `ib` or `roce`, and whoever opens or answers a session
/// there hands it to [`prepare`]. On RoCE it names the network's
/// subnet too, where a session takes its GID when its connection's own
/// address has none (D577).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    Ib {
        service_level: u8,
    },
    Roce {
        dscp: u8,
        priority: u8,
        /// The network's subnet, address and prefix length. None with
        /// no network (tests).
        subnet: Option<(IpAddr, u8)>,
    },
}

impl Default for Class {
    /// InfiniBand's, with nothing asked.
    fn default() -> Class {
        Class::Ib { service_level: 0 }
    }
}

impl Class {
    /// The class on `fabric` with nothing asked.
    pub fn on(fabric: Fabric) -> Class {
        match fabric {
            Fabric::Ib => Class::default(),
            Fabric::Roce => Class::Roce {
                dscp: 0,
                priority: 0,
                subnet: None,
            },
        }
    }

    pub fn fabric(self) -> Fabric {
        match self {
            Class::Ib { .. } => Fabric::Ib,
            Class::Roce { .. } => Fabric::Roce,
        }
    }

    /// Whether a packet can carry it.
    fn fits(self) -> bool {
        match self {
            Class::Ib { service_level } => service_level <= MAX_SERVICE_LEVEL,
            Class::Roce { dscp, priority, .. } => dscp <= MAX_DSCP && priority <= MAX_PRIORITY,
        }
    }
}

/// The highest service level InfiniBand has.
pub const MAX_SERVICE_LEVEL: u8 = 15;

/// The highest DSCP value an IP packet carries.
pub const MAX_DSCP: u8 = 63;

/// The highest priority Ethernet has.
pub const MAX_PRIORITY: u8 = 7;

/// The routers a RoCE packet may cross: what IP sets out with.
const HOP_LIMIT: u8 = 64;

static DISABLED: AtomicBool = AtomicBool::new(false);

static LIVE: AtomicUsize = AtomicUsize::new(0);

/// How large the process's payload region is ([`arena`]), if it has
/// one: [`in_place`] and [`copied`] are worth reporting then.
pub fn region_bytes() -> Option<usize> {
    arena::region().map(|(_, len)| len)
}

/// The ways a piece of a large payload moves, as [`in_place`] and
/// [`copied`] count them: an answerer reads a request's piece from its
/// caller, an answerer writes an answer's piece to its caller, a caller
/// lends a request's piece, and a caller takes an answer's piece that
/// landed in its bulk buffers.
pub const MOVES: [&str; 4] = ["read", "write", "lend", "land"];
const READ: usize = 0;
const WRITE: usize = 1;
const LEND: usize = 2;
const LAND: usize = 3;

static IN_PLACE: [AtomicU64; 4] = [const { AtomicU64::new(0) }; 4];
static COPIED: [AtomicU64; 4] = [const { AtomicU64::new(0) }; 4];

/// Pieces of large payloads this process moved with no copy of its own,
/// by kind ([`MOVES`]): read into the payload's own buffer, written
/// from it, lent from it. Such a piece is in the payload region
/// ([`arena`]), registered on that side. An answer never lands in
/// place: `land` stays 0.
pub fn in_place() -> [u64; 4] {
    [0, 1, 2, 3].map(|k| IN_PLACE[k].load(Ordering::Relaxed))
}

/// Pieces of large payloads this process moved through a bulk buffer,
/// by kind ([`MOVES`]): read into one and copied to the payload, copied
/// into one and written from it, copied into one and lent, and copied
/// out of the one an answer was written into.
pub fn copied() -> [u64; 4] {
    [0, 1, 2, 3].map(|k| COPIED[k].load(Ordering::Relaxed))
}

fn count(kind: usize, in_place: bool) {
    let counters = if in_place { &IN_PLACE } else { &COPIED };
    counters[kind].fetch_add(1, Ordering::Relaxed);
}

/// Ends of sessions on queue pairs in this process, now.
pub fn sessions() -> usize {
    LIVE.load(Ordering::Relaxed)
}

/// Whether this process moves sessions to RDMA where the map says they
/// may: yes, unless [`set_enabled`] said no.
pub fn enabled() -> bool {
    !DISABLED.load(Ordering::Relaxed)
}

/// Turns [`enabled`] on or off for the process. The map service turns it
/// off: control traffic stays on TCP (D206).
pub fn set_enabled(on: bool) {
    DISABLED.store(!on, Ordering::Relaxed);
}

thread_local! {
    static FORCED: RefCell<Option<(String, u8)>> = const { RefCell::new(None) };
    static DEVICES: RefCell<HashMap<(String, u8), Rc<Device>>> = RefCell::new(HashMap::new());
}

/// Whether this thread's callers go without windows, as on a device
/// that has none: only a test says so.
#[cfg(test)]
fn windowless() -> bool {
    probe::WINDOWLESS.with(Cell::get)
}
#[cfg(not(test))]
fn windowless() -> bool {
    false
}

/// Names the device and port this thread's sessions use, whatever
/// interface their connection is on (None: the connection's own again).
/// For tests over loopback.
pub fn use_device(dev: Option<(&str, u8)>) {
    FORCED.with(|f| *f.borrow_mut() = dev.map(|(n, p)| (n.to_string(), p)));
}

/// With a payload region in the process ([`arena`]): opens this
/// thread's device for the port a session of `class` from `ip` takes
/// (`device_for`) and makes its calling side
/// now, and its answering side too if `answers`, so the region is
/// registered before a session needs it. A registration pins the
/// region's pages, which takes long enough to hold a reactor (24 to
/// 28 ms for 512 MiB where it was timed, I553): a node does it before
/// it serves, a client before it asks. Nothing without a region, where
/// the host has no such port, or where a side is made already. A
/// calling side with no windows is made and registers nothing.
pub fn warm(ip: IpAddr, class: Class, answers: bool) {
    if !enabled() || arena::region().is_none() {
        return;
    }
    let found = match FORCED.with(|f| f.borrow().clone()) {
        Some(d) => Some(d),
        None => device_for(ip, class).map(|(name, port, _)| (name, port)),
    };
    if let Some((name, port)) = found
        && let Some(dev) = Device::get(&name, port)
    {
        let _ = dev.side(false);
        if answers {
            let _ = dev.side(true);
        }
    }
}

/// Where the kernel lists RDMA devices.
const SYSFS: &str = "/sys/class/infiniband";

/// The sysfs directory of device `name`'s port `port` under `root`.
fn port_dir(root: &Path, name: &str, port: u8) -> PathBuf {
    root.join(name).join("ports").join(port.to_string())
}

/// The fabric of the port whose sysfs directory is `port`, if the port
/// is up.
fn fabric_at(port: &Path) -> Option<Fabric> {
    let read = |f: &str| std::fs::read_to_string(port.join(f)).unwrap_or_default();
    if !read("state").starts_with("4:") {
        return None;
    }
    match read("link_layer").trim() {
        "InfiniBand" => Some(Fabric::Ib),
        "Ethernet" => Some(Fabric::Roce),
        _ => None,
    }
}

/// The fabric of device `name`'s port `port`, if the port is up. From
/// sysfs.
pub fn fabric_of(name: &str, port: u8) -> Option<Fabric> {
    fabric_at(&port_dir(Path::new(SYSFS), name, port))
}

/// The ports under `root` that are up, by device name and port number,
/// each with its fabric and its sysfs directory.
fn ports(root: &Path) -> Vec<(String, u8, Fabric, PathBuf)> {
    let mut found = Vec::new();
    for dev in std::fs::read_dir(root).into_iter().flatten().flatten() {
        let Ok(ports) = std::fs::read_dir(dev.path().join("ports")) else {
            continue;
        };
        for port in ports.flatten() {
            if let (Some(name), Some(n), Some(fabric)) = (
                dev.file_name().to_str(),
                port.file_name().to_str().and_then(|p| p.parse().ok()),
                fabric_at(&port.path()),
            ) {
                found.push((name.to_string(), n, fabric, port.path()));
            }
        }
    }
    found.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
    found
}

/// A GID as sysfs writes it: eight groups of four hex digits.
fn gid_text(gid: u128) -> String {
    let b = gid.to_be_bytes();
    let groups: Vec<String> = b
        .chunks(2)
        .map(|g| format!("{:02x}{:02x}", g[0], g[1]))
        .collect();
    groups.join(":")
}

/// The GID a RoCE port has for `ip`: an IPv6 address as it is, an IPv4
/// one as IPv6 writes it (`::ffff:a.b.c.d`).
fn gid_of(ip: IpAddr) -> u128 {
    match ip {
        IpAddr::V4(v4) => u128::from(v4.to_ipv6_mapped()),
        IpAddr::V6(v6) => u128::from(v6),
    }
}

/// How the GID of an IPv4 address starts, as sysfs writes it.
const V4_GID: &str = "0000:0000:0000:0000:0000:ffff:";

/// An entry of a GID table that holds none.
const NO_GID: &str = "0000:0000:0000:0000:0000:0000:0000:0000";

/// The index of a RoCE v2 entry in the GID table of the port whose
/// sysfs directory is `port`: the entry that holds `want` (as
/// [`gid_text`] writes it); or with none named, the first that holds an
/// IPv4 address, else the first of any. An address has an entry for
/// each kind of RoCE the port speaks; v2's is the one used.
fn roce_gid(port: &Path, want: Option<&str>) -> Option<u8> {
    let mut first = None;
    for at in 0..=u8::MAX {
        // Past the table's end there is no entry to read.
        let Ok(gid) = std::fs::read_to_string(port.join(format!("gids/{at}"))) else {
            break;
        };
        let gid = gid.trim();
        if want.map_or(gid == NO_GID, |w| gid != w) {
            continue;
        }
        // An empty entry has no kind, and reading it fails.
        let kind = std::fs::read_to_string(port.join(format!("gid_attrs/types/{at}")));
        if kind.unwrap_or_default().trim() != "RoCE v2" {
            continue;
        }
        if want.is_some() || gid.starts_with(V4_GID) {
            return Some(at);
        }
        first = first.or(Some(at));
    }
    first
}

/// A port that is up on this host for sessions to move on, if it has
/// one: device name and port number, from sysfs. Unasked, an
/// InfiniBand port only. Where `HS_TEST_RDMA_DEVICE` names a device, a
/// port of that one only: a host may have one that tests should leave
/// alone, or one rdma-core has no driver for there. An Ethernet port,
/// which must have a RoCE v2 GID, is taken only so named: a host's
/// network card may list such GIDs where nothing can move a session on
/// it (a guest's card in a cloud), and sysfs doesn't tell that card
/// from one that can. For tests.
pub fn any_device() -> Option<(String, u8)> {
    let only = std::env::var("HS_TEST_RDMA_DEVICE").ok();
    port_among(Path::new(SYSFS), only.as_deref())
}

/// [`any_device`]'s port among those under `root`, with `only` the
/// device named.
fn port_among(root: &Path, only: Option<&str>) -> Option<(String, u8)> {
    let mut ports = ports(root);
    ports.retain(|(name, _, fabric, dir)| match only {
        Some(only) => only == name && (*fabric == Fabric::Ib || roce_gid(dir, None).is_some()),
        None => *fabric == Fabric::Ib,
    });
    // InfiniBand's first, each kind in the order of their names.
    ports.sort_by_key(|(_, _, fabric, _)| *fabric != Fabric::Ib);
    ports
        .into_iter()
        .next()
        .map(|(name, port, ..)| (name, port))
}

/// The class with nothing asked on the fabric of the port
/// [`any_device`] names (InfiniBand's on a host without one): what a
/// session there may be prepared in. For tests.
pub fn any_class() -> Class {
    any_device()
        .and_then(|(name, port)| fabric_of(&name, port))
        .map_or(Class::default(), Class::on)
}

/// An IPv4 address of this host on the port [`any_device`] names, if it
/// has one (IPoIB's, or one the port has a RoCE v2 GID for): sessions
/// to it can move. For tests.
pub fn any_address() -> Option<IpAddr> {
    let port = any_device()?;
    addresses()
        .into_iter()
        .map(|(_, ip)| ip)
        .find(|ip| ip.is_ipv4() && device_of(*ip).is_some_and(|(name, n, _)| (name, n) == port))
}

/// The interface that has address `ip`.
fn interface_of(ip: IpAddr) -> Option<String> {
    addresses()
        .into_iter()
        .find(|(_, a)| *a == ip)
        .map(|(name, _)| name)
}

/// The host's interfaces' addresses, each with its interface's name.
fn addresses() -> Vec<(String, IpAddr)> {
    let mut list = std::mem::MaybeUninit::<*mut libc::ifaddrs>::uninit();
    // SAFETY: `getifaddrs` writes into `list` a list it allocates, freed
    // below.
    if unsafe { libc::getifaddrs(list.as_mut_ptr()) } != 0 {
        return Vec::new();
    }
    // SAFETY: `getifaddrs` succeeded, so it wrote `list`.
    let list = unsafe { list.assume_init() };
    let mut found = Vec::new();
    let mut at = list;
    while !at.is_null() {
        // SAFETY: `at` is an entry of the list, valid until it is freed.
        let e = unsafe { &*at };
        at = e.ifa_next;
        if e.ifa_addr.is_null() {
            continue;
        }
        // SAFETY: a non-null `ifa_addr` points at a socket address, whose
        // family says which kind; each kind is read as its own type.
        let ip = unsafe {
            match i32::from((*e.ifa_addr).sa_family) {
                libc::AF_INET => {
                    let a = &*(e.ifa_addr as *const libc::sockaddr_in);
                    IpAddr::V4(Ipv4Addr::from(u32::from_be(a.sin_addr.s_addr)))
                }
                libc::AF_INET6 => {
                    let a = &*(e.ifa_addr as *const libc::sockaddr_in6);
                    IpAddr::V6(Ipv6Addr::from(a.sin6_addr.s6_addr))
                }
                _ => continue,
            }
        };
        // SAFETY: `ifa_name` is the entry's NUL-terminated name.
        if let Ok(name) = unsafe { CStr::from_ptr(e.ifa_name) }.to_str() {
            found.push((name.to_string(), ip));
        }
    }
    // SAFETY: the list `getifaddrs` gave, not used after this.
    unsafe { libc::freeifaddrs(list) };
    found
}

/// The device and port a session whose end has address `ip` can move
/// on, from sysfs, and on RoCE the index of `ip`'s GID in the port's
/// table. An IPoIB interface names its device and port. An Ethernet
/// one need not (a bond, a VLAN, a device in software), so there it is
/// the port whose GID table holds `ip` ([`roce_of`]).
fn device_of(ip: IpAddr) -> Option<(String, u8, Option<u8>)> {
    let ip = ip.to_canonical();
    if let Some((name, port)) = ipoib_of(ip) {
        return Some((name, port, None));
    }
    roce_of(Path::new(SYSFS), ip).map(|(name, port, at)| (name, port, Some(at)))
}

/// The InfiniBand device and port behind the interface that has `ip`
/// (an IPoIB interface's `device/infiniband` and `dev_port`), if the
/// port is up.
fn ipoib_of(ip: IpAddr) -> Option<(String, u8)> {
    let net = Path::new("/sys/class/net").join(interface_of(ip)?);
    let dev = std::fs::read_dir(net.join("device/infiniband"))
        .ok()?
        .flatten()
        .next()?;
    let port: u8 = std::fs::read_to_string(net.join("dev_port"))
        .ok()?
        .trim()
        .parse()
        .ok()?;
    let (name, port) = (dev.file_name().to_str()?.to_string(), port.checked_add(1)?);
    // An Ethernet interface of such a device has these too.
    (fabric_of(&name, port) == Some(Fabric::Ib)).then_some((name, port))
}

/// The Ethernet port under `root` that is up and has a RoCE v2 GID for
/// `ip`: device, port number and the GID's index.
fn roce_of(root: &Path, ip: IpAddr) -> Option<(String, u8, u8)> {
    let want = gid_text(gid_of(ip));
    ports(root)
        .into_iter()
        .filter(|(_, _, fabric, _)| *fabric == Fabric::Roce)
        .find_map(|(name, port, _, dir)| Some((name, port, roce_gid(&dir, Some(&want))?)))
}

/// The device and port a session of `class` whose end has address `ip`
/// moves on, and on RoCE its GID's index (D577; 26-networks.md §29.16).
/// The port `ip` is on, where it is on one of the class's fabric
/// ([`device_of`]). Else, on RoCE, the first port with a RoCE v2 GID in
/// the network's subnet ([`roce_in`]): under glidex's RoCE uplinks the
/// host address, which TCP uses, is on the OVS bridge's internal
/// interface and has no GID, and the RoCE address beside it takes RDMA
/// only (D578).
fn device_for(ip: IpAddr, class: Class) -> Option<(String, u8, Option<u8>)> {
    let own =
        device_of(ip).filter(|(name, port, _)| fabric_of(name, *port) == Some(class.fabric()));
    if own.is_some() {
        return own;
    }
    match class {
        Class::Roce {
            subnet: Some((net, len)),
            ..
        } => roce_in(Path::new(SYSFS), net, len).map(|(name, port, at)| (name, port, Some(at))),
        _ => None,
    }
}

/// The first Ethernet port under `root`, in the order of their names,
/// that is up and has a RoCE v2 GID for an address in `net`/`len`:
/// device, port number and the GID's index.
fn roce_in(root: &Path, net: IpAddr, len: u8) -> Option<(String, u8, u8)> {
    ports(root)
        .into_iter()
        .filter(|(_, _, fabric, _)| *fabric == Fabric::Roce)
        .find_map(|(name, port, _, dir)| Some((name, port, roce_gid_in(&dir, net, len)?)))
}

/// The index of the first RoCE v2 entry in the GID table of the port
/// whose sysfs directory is `port` that holds an address in
/// `net`/`len`.
fn roce_gid_in(port: &Path, net: IpAddr, len: u8) -> Option<u8> {
    for at in 0..=u8::MAX {
        // Past the table's end there is no entry to read.
        let Ok(gid) = std::fs::read_to_string(port.join(format!("gids/{at}"))) else {
            break;
        };
        let Some(ip) = gid_ip(gid.trim()) else {
            continue;
        };
        if !in_net(ip, net, len) {
            continue;
        }
        let kind = std::fs::read_to_string(port.join(format!("gid_attrs/types/{at}")));
        if kind.unwrap_or_default().trim() == "RoCE v2" {
            return Some(at);
        }
    }
    None
}

/// The address a GID holds, as sysfs writes it ([`gid_text`]): IPv4 for
/// an IPv4-mapped one. None for an empty entry or text that isn't one.
fn gid_ip(text: &str) -> Option<IpAddr> {
    if text == NO_GID {
        return None;
    }
    let groups: Vec<u16> = text
        .split(':')
        .map(|g| u16::from_str_radix(g, 16).ok())
        .collect::<Option<_>>()?;
    let groups: [u16; 8] = groups.try_into().ok()?;
    let v6 = Ipv6Addr::from(groups);
    Some(v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4))
}

/// Whether `ip` is in `net`/`len`, both of one family.
fn in_net(ip: IpAddr, net: IpAddr, len: u8) -> bool {
    match (ip, net) {
        (IpAddr::V4(a), IpAddr::V4(n)) if len <= 32 => {
            len == 0 || (u32::from(a) ^ u32::from(n)) >> (32 - u32::from(len)) == 0
        }
        (IpAddr::V6(a), IpAddr::V6(n)) if len <= 128 => {
            len == 0 || (u128::from(a) ^ u128::from(n)) >> (128 - u32::from(len)) == 0
        }
        _ => false,
    }
}

/// Registered memory cut into buffers of one size, handed out and taken
/// back by number.
struct Slots {
    lib: &'static sys::Lib,
    /// Owns the memory `ptr` points into.
    _mem: AlignedBuf,
    ptr: *mut u8,
    size: usize,
    mr: *mut sys::ibv_mr,
    lkey: u32,
    /// Registered for windows to be bound to it.
    binds: bool,
    free: RefCell<Vec<u32>>,
    /// Tasks waiting for a buffer.
    waiting: RefCell<Vec<Waker>>,
}

impl Slots {
    fn new(
        lib: &'static sys::Lib,
        pd: *mut sys::ibv_pd,
        n: usize,
        size: usize,
        access: c_int,
    ) -> Option<Slots> {
        let mut mem = AlignedBuf::zeroed(n * size);
        let ptr = mem.as_mut_ptr();
        // SAFETY: the memory is `mem`'s allocation, which this structure
        // keeps for as long as it is registered.
        let mr = unsafe { (lib.reg_mr)(pd, ptr as *mut c_void, n * size, access) };
        if mr.is_null() {
            return None;
        }
        // SAFETY: a registration the library just returned.
        let lkey = unsafe { (*mr).lkey };
        Some(Slots {
            lib,
            _mem: mem,
            ptr,
            size,
            mr,
            lkey,
            binds: access & sys::IBV_ACCESS_MW_BIND != 0,
            free: RefCell::new((0..n as u32).rev().collect()),
            waiting: RefCell::new(Vec::new()),
        })
    }

    fn take(&self) -> Option<u32> {
        self.free.borrow_mut().pop()
    }

    fn give(&self, i: u32) {
        self.free.borrow_mut().push(i);
        for w in self.waiting.borrow_mut().drain(..) {
            w.wake();
        }
    }

    /// Buffers not handed out.
    fn spare(&self) -> usize {
        self.free.borrow().len()
    }

    /// Buffer `i`'s first byte.
    fn at(&self, i: u32) -> *mut u8 {
        // SAFETY: `i` is one of the buffers the memory was cut into.
        unsafe { self.ptr.add(i as usize * self.size) }
    }

    /// Buffer `i`'s first `len` bytes, under key `rkey`.
    #[cfg(test)]
    fn desc(&self, i: u32, len: usize, rkey: u32) -> Desc {
        Desc {
            addr: self.at(i) as u64,
            len: len as u32,
            rkey,
        }
    }
}

impl Drop for Slots {
    fn drop(&mut self) {
        // SAFETY: this structure's registration, released once; the
        // queues that used the memory are gone before it (a side's
        // sessions and its shared receive queue).
        unsafe { (self.lib.dereg_mr)(self.mr) };
    }
}

/// The payload region ([`arena`]) as one side registered it: what is
/// sent from it, read into it or lent of it needs no bulk buffer's
/// memory and no copy.
struct Region {
    lib: &'static sys::Lib,
    mr: *mut sys::ibv_mr,
    lkey: u32,
    /// Registered for windows to be bound to it.
    binds: bool,
}

impl Drop for Region {
    fn drop(&mut self) {
        // SAFETY: this structure's registration, released once, after
        // the side's queue pairs and windows.
        unsafe { (self.lib.dereg_mr)(self.mr) };
    }
}

/// A protection domain, deallocated when dropped.
struct Domain(&'static sys::Lib, *mut sys::ibv_pd);

impl Drop for Domain {
    fn drop(&mut self) {
        // SAFETY: the domain is this structure's; what was made in it is
        // gone before it (it is a side's last field).
        unsafe { (self.0.dealloc_pd)(self.1) };
    }
}

/// One of a device's two sides (the module's note): what the sessions
/// this host answers, or those it calls, share.
struct Side {
    lib: &'static sys::Lib,
    /// This is the side of the sessions this host answers.
    answers: bool,
    srq: *mut sys::ibv_srq,
    /// Receive buffers, all posted to `srq` or on their way back to it.
    rx: Slots,
    /// Buffers for chunks.
    tx: Slots,
    /// Bulk buffers: what a caller lends, and where an answerer reads
    /// into and writes from.
    bulk: Slots,
    /// Receive buffers promised to sessions.
    promised: Cell<usize>,
    /// Sessions whose reads wait for a bulk buffer.
    starved: RefCell<Vec<Weak<Inner>>>,
    /// A caller's: each bulk buffer's window (the module's note). Empty
    /// on the answering side, and where the device has none.
    windows: Vec<Window>,
    /// The payload region, if the process has one and it could be
    /// registered here.
    region: Option<Region>,
    ctx: *mut sys::ibv_context,
    /// Last, so it goes after what was made in it.
    pd: Domain,
}

/// A bulk buffer's memory window: bound to one session's queue pair while
/// the buffer is lent or named, under a key of its own.
struct Window {
    mw: Cell<*mut sys::ibv_mw>,
    /// The key it was last bound with.
    rkey: Cell<u32>,
    /// Bound, and not known to be invalidated since.
    bound: Cell<bool>,
}

impl Drop for Side {
    fn drop(&mut self) {
        // SAFETY: the side's own windows and queue, each released once,
        // after its sessions' queue pairs (they hold the side) and before
        // the registration they are bound to.
        unsafe {
            for w in &self.windows {
                if !w.mw.get().is_null() {
                    sys::dealloc_mw(w.mw.get());
                }
            }
            (self.lib.destroy_srq)(self.srq)
        };
    }
}

impl Side {
    fn new(dev: &Device, answers: bool) -> Option<Side> {
        let lib = dev.lib;
        // SAFETY: an open context; the result is checked before use.
        let pd = unsafe { (lib.alloc_pd)(dev.ctx) };
        if pd.is_null() {
            return None;
        }
        let pd = Domain(lib, pd);
        let local = sys::IBV_ACCESS_LOCAL_WRITE;
        let rx = Slots::new(lib, pd.1, SRQ_RECVS, CHUNK, local)?;
        let tx = Slots::new(lib, pd.1, TX_SLOTS, CHUNK, local)?;
        // Nothing is reachable from the other end as registered: what a
        // caller lends is, through a window bound for it.
        let bulk = match answers || windowless() {
            true => None,
            false => Slots::new(lib, pd.1, BULK_SLOTS, BULK, local | sys::IBV_ACCESS_MW_BIND),
        };
        let bulk = match bulk {
            Some(b) => b,
            None => Slots::new(lib, pd.1, BULK_SLOTS, BULK, local)?,
        };
        let mut windows = Vec::new();
        if !answers && bulk.binds {
            for _ in 0..BULK_SLOTS {
                // SAFETY: the open context the domain is of.
                let mw = unsafe { sys::alloc_mw(dev.ctx, pd.1) };
                if mw.is_null() {
                    break;
                }
                windows.push(Window {
                    mw: Cell::new(mw),
                    // SAFETY: a window the library just returned.
                    rkey: Cell::new(unsafe { (*mw).rkey }),
                    bound: Cell::new(false),
                });
            }
            if windows.len() < BULK_SLOTS {
                // A device with too few lends nothing.
                for w in windows.drain(..) {
                    // SAFETY: a window just made, bound to nothing.
                    unsafe { sys::dealloc_mw(w.mw.get()) };
                }
            }
        }
        // An answerer's is registered to read into and write from. A
        // caller's is registered for its windows and used for nothing
        // else: it lends what a window is bound onto. So a caller with
        // no windows registers nothing, and pins nothing.
        let binds = !answers && !windows.is_empty();
        let region = arena::region().filter(|_| answers || binds);
        let region = region.and_then(|(p, len)| {
            let access = match binds {
                true => local | sys::IBV_ACCESS_MW_BIND,
                false => local,
            };
            let began = Instant::now();
            // SAFETY: the region lives as long as the process.
            let mr = unsafe { (lib.reg_mr)(pd.1, p as *mut c_void, len, access) };
            let side = if answers { "answering" } else { "calling" };
            if mr.is_null() {
                // Not silent: the side works, and copies every payload
                // through its bulk buffers. Most often the limit on
                // locked memory.
                eprintln!(
                    "hyperstor-rpc: RDMA: the payload region ({} MiB) could not be registered \
                     for the {side} side: {}; its payloads are copied",
                    len >> 20,
                    std::io::Error::last_os_error()
                );
                return None;
            }
            eprintln!(
                "hyperstor-rpc: RDMA: payload region of {} MiB registered for the {side} side \
                 in {} ms",
                len >> 20,
                began.elapsed().as_millis()
            );
            Some(Region {
                lib,
                mr,
                // SAFETY: a registration the library just returned.
                lkey: unsafe { (*mr).lkey },
                binds,
            })
        });
        let mut init = sys::ibv_srq_init_attr {
            srq_context: null_mut(),
            max_wr: SRQ_RECVS as u32,
            max_sge: 1,
            srq_limit: 0,
        };
        // SAFETY: the side's domain and an attribute structure of the
        // library's layout.
        let srq = unsafe { (lib.create_srq)(pd.1, &mut init) };
        if srq.is_null() {
            return None;
        }
        let side = Side {
            lib,
            answers,
            srq,
            rx,
            tx,
            bulk,
            promised: Cell::new(0),
            starved: RefCell::new(Vec::new()),
            windows,
            region,
            ctx: dev.ctx,
            pd,
        };
        // The buffers stay out of `rx`'s free list: each is posted, or on
        // its way back to being posted.
        side.rx.free.borrow_mut().clear();
        (0..SRQ_RECVS as u32).all(|i| side.post(i)).then_some(side)
    }

    /// Whether this side lends its bulk buffers: a caller's, with a
    /// window for each.
    fn lends(&self) -> bool {
        !self.windows.is_empty()
    }

    /// The key of the `len` bytes at `p`, to send from or receive into
    /// where they are: they are in the payload region, registered here.
    fn region_key(&self, p: *const u8, len: usize) -> Option<u32> {
        let r = self.region.as_ref()?;
        arena::holds(p, len).then_some(r.lkey)
    }

    /// The registration to bind a window onto the `len` bytes at `p`
    /// with: they are in the payload region, registered here for it.
    fn region_binds(&self, p: *const u8, len: usize) -> Option<*mut sys::ibv_mr> {
        let r = self.region.as_ref().filter(|r| r.binds)?;
        arena::holds(p, len).then_some(r.mr)
    }

    /// Takes away the window of bulk buffer `i`, if it may still be
    /// bound to a session's queue pair that is about to be destroyed:
    /// no key handed out for it reaches the buffer from here, and the
    /// queue pair has no window left on it (the module's note).
    /// [`Side::reclaim`] makes the window anew.
    fn unbind(&self, i: u32) {
        if let Some(w) = self.windows.get(i as usize)
            && w.bound.get()
            && !w.mw.get().is_null()
        {
            // SAFETY: the window is this side's, released once here.
            unsafe { sys::dealloc_mw(w.mw.get()) };
            w.mw.set(null_mut());
        }
    }

    /// Gives back bulk buffer `i` of a session whose queue pair is gone:
    /// its window, if it may still have been bound there, is made anew
    /// first, so no key handed out for it reaches the buffer again. One
    /// whose window can't be made again is kept out of use.
    fn reclaim(&self, i: u32) {
        if let Some(w) = self.windows.get(i as usize)
            && w.bound.get()
        {
            self.unbind(i);
            // SAFETY: a new window in the side's domain, in the place of
            // the one taken away.
            let mw = unsafe { sys::alloc_mw(self.ctx, self.pd.1) };
            w.mw.set(mw);
            w.bound.set(false);
            if mw.is_null() {
                return;
            }
            // SAFETY: a window the library just returned.
            w.rkey.set(unsafe { (*mw).rkey });
        }
        self.bulk.give(i);
    }

    /// Posts receive buffer `i`.
    fn post(&self, i: u32) -> bool {
        let mut sge = sys::ibv_sge {
            addr: self.rx.at(i) as u64,
            length: CHUNK as u32,
            lkey: self.rx.lkey,
        };
        let mut wr = sys::ibv_recv_wr {
            wr_id: RECV | (self.answers as u64) << 32 | i as u64,
            next: null_mut(),
            sg_list: &mut sge,
            num_sge: 1,
        };
        let mut bad = null_mut();
        // SAFETY: the side's live queue; the request and its entry are
        // read during the call only, and the buffer stays registered for
        // as long as the queue lives.
        unsafe { sys::post_srq_recv(self.srq, &mut wr, &mut bad) == 0 }
    }
}

/// A queue pair whose session ended, kept until it took its last receive
/// (the module's note).
struct Retired {
    qp: *mut sys::ibv_qp,
    side: Rc<Side>,
    since: Instant,
    /// The device said it took its last receive.
    last: bool,
    /// The chunk buffers and bulk buffers it held, given back once it is
    /// destroyed.
    tx: Vec<u32>,
    bulk: Vec<u32>,
    /// Payloads in the region its requests may still be at, let go once
    /// it is destroyed.
    _keep: Vec<IoBuf>,
}

/// A map by a number this host chose or a peer's request number: looked
/// up on every completion and every frame, so hashed by a multiply, not
/// SipHash. A peer that picks its request numbers to collide slows only
/// its own session's maps.
type Numbers<K, V> = HashMap<K, V, std::hash::BuildHasherDefault<Mix>>;

/// [`Numbers`]' hasher: the number times an odd constant.
#[derive(Default)]
struct Mix(u64);

impl std::hash::Hasher for Mix {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.0 = (self.0.rotate_left(8) ^ u64::from(*b)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        }
    }

    fn write_u32(&mut self, n: u32) {
        self.write_u64(u64::from(n));
    }

    fn write_u64(&mut self, n: u64) {
        self.0 = (self.0 ^ n).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
}

/// How long a retired queue pair is kept when the device says nothing.
const RETIRE_AFTER: Duration = Duration::from_secs(1);

/// One reactor's use of a device's port: its context and completion
/// queue, its two sides, and the sessions whose completions come there.
struct Device {
    lib: &'static sys::Lib,
    ctx: *mut sys::ibv_context,
    chan: *mut sys::ibv_comp_channel,
    cq: *mut sys::ibv_cq,
    port: u8,
    fabric: Fabric,
    /// The port's LID, and the first GID of its table: an InfiniBand
    /// port's own.
    lid: u16,
    gid: u128,
    mtu: u32,
    /// The side of the sessions this host calls, and of those it answers.
    sides: RefCell<[Option<Rc<Side>>; 2]>,
    sessions: RefCell<Numbers<u32, Weak<Inner>>>,
    retired: RefCell<Vec<Retired>>,
    /// Queue pairs made and not yet connected ([`prepare`]).
    pending: Cell<usize>,
    /// RDMA READs the device lets a queue pair have outstanding: the
    /// fewer of those it answers and those it starts.
    reads: Cell<usize>,
    polling: Cell<bool>,
    watching: Cell<bool>,
}

impl Drop for Device {
    fn drop(&mut self) {
        // SAFETY: each object was made by the library for this device and
        // is destroyed once, in the order the library asks: queue pairs,
        // then the sides (their queues, registrations and domains), then
        // the completion queue and its channel, then the context.
        unsafe {
            for r in self.retired.borrow_mut().drain(..) {
                for &i in &r.bulk {
                    r.side.unbind(i);
                }
                (self.lib.destroy_qp)(r.qp);
            }
            *self.sides.borrow_mut() = [None, None];
            if !self.cq.is_null() {
                (self.lib.destroy_cq)(self.cq);
            }
            if !self.chan.is_null() {
                (self.lib.destroy_comp_channel)(self.chan);
            }
            (self.lib.close_device)(self.ctx);
        }
    }
}

impl Device {
    /// This thread's use of `name`'s port `port`, opened at first use.
    /// None without the library or the device, or where the port isn't
    /// an InfiniBand or an Ethernet port that is up.
    fn get(name: &str, port: u8) -> Option<Rc<Device>> {
        let key = (name.to_string(), port);
        if let Some(d) = DEVICES.with(|d| d.borrow().get(&key).cloned()) {
            return Some(d);
        }
        let d = Rc::new(Device::open(name, port)?);
        DEVICES.with(|m| m.borrow_mut().insert(key, d.clone()));
        Some(d)
    }

    /// The GID at `index` of the port's table, as the device has it.
    fn gid_at(&self, index: u8) -> Option<u128> {
        let mut gid = sys::ibv_gid { raw: [0; 16] };
        // SAFETY: the open context, and a GID of the library's layout
        // to fill.
        let r = unsafe { (self.lib.query_gid)(self.ctx, self.port, c_int::from(index), &mut gid) };
        (r == 0).then(|| u128::from_be_bytes(gid.raw))
    }

    fn open(name: &str, port: u8) -> Option<Device> {
        let lib = sys::lib()?;
        let mut n: c_int = 0;
        // SAFETY: the library allocates the list and says how long it is;
        // it is freed below, after the device was opened from it.
        let list = unsafe { (lib.get_device_list)(&mut n) };
        if list.is_null() {
            return None;
        }
        let mut ctx = None;
        for i in 0..n.max(0) as usize {
            // SAFETY: `i` is within the list.
            let dev = unsafe { *list.add(i) };
            // SAFETY: a device's name is a NUL-terminated string the
            // library owns, read before the list is freed.
            let named = unsafe { CStr::from_ptr((lib.get_device_name)(dev)) };
            if named.to_bytes() == name.as_bytes() {
                // SAFETY: `dev` is a device of the list, not yet freed.
                ctx = Some(unsafe { (lib.open_device)(dev) });
                break;
            }
        }
        // SAFETY: the list from above; an opened device stays usable.
        unsafe { (lib.free_device_list)(list) };
        let ctx = ctx.filter(|c| !c.is_null())?;
        // From here `d`'s drop releases what was made.
        let mut d = Device {
            lib,
            ctx,
            chan: null_mut(),
            cq: null_mut(),
            port,
            fabric: Fabric::Ib,
            lid: 0,
            gid: 0,
            mtu: 0,
            sides: RefCell::new([None, None]),
            sessions: RefCell::new(Numbers::default()),
            retired: RefCell::new(Vec::new()),
            pending: Cell::new(0),
            reads: Cell::new(0),
            polling: Cell::new(false),
            watching: Cell::new(false),
        };
        // SAFETY: zeroes are a valid port attribute to fill in.
        let mut attr: sys::ibv_port_attr = unsafe { std::mem::zeroed() };
        let mut gid = sys::ibv_gid { raw: [0; 16] };
        // SAFETY: an open context, and structures of the library's
        // layouts to fill.
        let ok = unsafe {
            (lib.query_port)(ctx, port, &mut attr) == 0
                && (lib.query_gid)(ctx, port, 0, &mut gid) == 0
        };
        if !ok || attr.state != sys::IBV_PORT_ACTIVE {
            return None;
        }
        d.fabric = match attr.link_layer {
            sys::IBV_LINK_LAYER_INFINIBAND => Fabric::Ib,
            sys::IBV_LINK_LAYER_ETHERNET => Fabric::Roce,
            _ => return None,
        };
        d.lid = attr.lid;
        d.gid = u128::from_be_bytes(gid.raw);
        d.mtu = attr.active_mtu;
        // SAFETY: zeroes are a valid device attribute to fill in.
        let mut limits: sys::ibv_device_attr = unsafe { std::mem::zeroed() };
        // SAFETY: an open context, and a structure of the library's
        // layout to fill.
        if unsafe { (lib.query_device)(ctx, &mut limits) } != 0 {
            return None;
        }
        d.reads
            .set(limits.max_qp_rd_atom.min(limits.max_qp_init_rd_atom).max(0) as usize);
        // SAFETY: an open context; each result is checked before use, and
        // the descriptors are the channel's and the context's own. Their
        // readers read only once a descriptor is readable, and must not
        // block the reactor if what was there is gone.
        unsafe {
            d.chan = (lib.create_comp_channel)(ctx);
            if d.chan.is_null() {
                return None;
            }
            for fd in [(*d.chan).fd, (*ctx).async_fd] {
                libc::fcntl(
                    fd,
                    libc::F_SETFL,
                    libc::fcntl(fd, libc::F_GETFL) | libc::O_NONBLOCK,
                );
            }
            d.cq = (lib.create_cq)(ctx, CQ_ENTRIES, null_mut(), d.chan, 0);
        }
        (!d.cq.is_null()).then_some(d)
    }

    /// The side of the sessions this host answers, or of those it calls,
    /// made at first use.
    fn side(&self, answers: bool) -> Option<Rc<Side>> {
        if let Some(s) = &self.sides.borrow()[answers as usize] {
            return Some(s.clone());
        }
        let s = Rc::new(Side::new(self, answers)?);
        self.sides.borrow_mut()[answers as usize] = Some(s.clone());
        Some(s)
    }

    /// Sessions and retired queue pairs: what the device's tasks run for.
    fn busy(&self) -> bool {
        self.sessions
            .borrow_mut()
            .retain(|_, s| s.strong_count() > 0);
        !self.sessions.borrow().is_empty() || !self.retired.borrow().is_empty()
    }

    /// Starts the device's tasks, unless they run: one polls the
    /// completion queue, one watches for the device's events. They end
    /// when the device has no session and no retired queue pair left.
    fn run(self: &Rc<Self>) {
        struct Flag(Rc<Device>, fn(&Device) -> &Cell<bool>);
        impl Drop for Flag {
            fn drop(&mut self) {
                (self.1)(&self.0).set(false);
            }
        }
        if !self.polling.replace(true) {
            let me = Flag(self.clone(), |d| &d.polling);
            spawn(async move {
                let dev = &me.0;
                let mut last = Instant::now();
                loop {
                    let Some(n) = dev.drain() else {
                        return dev.fail_all("polling the completion queue failed");
                    };
                    if n > 0 {
                        last = Instant::now();
                        yield_now().await;
                        continue;
                    }
                    dev.reap();
                    if !dev.busy() {
                        return;
                    }
                    // The reactor's spin window (I38, I457) is this
                    // poller's too: a completion that comes within it is
                    // found here, not after a sleep.
                    let spin = Duration::from_nanos(hyperstor_reactor::stats().window_ns);
                    if last.elapsed() < spin {
                        yield_now().await;
                        continue;
                    }
                    // Ask for an event, then look once more: a completion
                    // may have come in between.
                    // SAFETY: the device's live queue.
                    if unsafe { sys::req_notify_cq(dev.cq, 0) } != 0 {
                        return dev.fail_all("asking for a completion event failed");
                    }
                    match dev.drain() {
                        None => return dev.fail_all("polling the completion queue failed"),
                        Some(0) => {}
                        Some(_) => {
                            last = Instant::now();
                            continue;
                        }
                    }
                    // SAFETY: the channel lives as long as the device.
                    let fd = unsafe { (*dev.chan).fd };
                    // While a session is up, its completions wake this
                    // task, with no timer to arm and cancel on every
                    // wait (the module's note); retired queue pairs are
                    // the watcher's. With none, it looks again in time to
                    // end.
                    let wait = hyperstor_reactor::fd::readable(fd);
                    let woke = if dev.sessions.borrow().is_empty() {
                        hyperstor_reactor::time::timeout(RETIRE_AFTER, wait)
                            .await
                            .ok()
                    } else {
                        Some(wait.await)
                    };
                    if matches!(woke, Some(Err(_))) {
                        return dev.fail_all("waiting on the completion channel failed");
                    }
                    let mut events = 0;
                    let (mut cq, mut cx) = (null_mut(), null_mut());
                    // SAFETY: the device's channel, which doesn't block;
                    // each event read is acknowledged below, as the
                    // library asks before the queue is destroyed.
                    while unsafe { (dev.lib.get_cq_event)(dev.chan, &mut cq, &mut cx) } == 0 {
                        events += 1;
                    }
                    if events > 0 {
                        // SAFETY: the events just read were this queue's.
                        unsafe { (dev.lib.ack_cq_events)(dev.cq, events) };
                    }
                    last = Instant::now();
                }
            });
        }
        if !self.watching.replace(true) {
            let me = Flag(self.clone(), |d| &d.watching);
            spawn(async move {
                let dev = &me.0;
                // SAFETY: the context lives as long as the device.
                let fd = unsafe { (*dev.ctx).async_fd };
                while dev.busy() {
                    let wait = hyperstor_reactor::fd::readable(fd);
                    if matches!(
                        hyperstor_reactor::time::timeout(RETIRE_AFTER, wait).await,
                        Ok(Err(_))
                    ) {
                        return;
                    }
                    let mut e = sys::ibv_async_event {
                        element: null_mut(),
                        event_type: 0,
                    };
                    // SAFETY: the device's context, whose descriptor
                    // doesn't block; each event read is acknowledged, as
                    // the library asks.
                    while unsafe { (dev.lib.get_async_event)(dev.ctx, &mut e) } == 0 {
                        if e.event_type == sys::IBV_EVENT_QP_LAST_WQE_REACHED {
                            for r in dev.retired.borrow_mut().iter_mut() {
                                r.last |= r.qp as *mut c_void == e.element;
                            }
                        }
                        // SAFETY: the event just read.
                        unsafe { (dev.lib.ack_async_event)(&mut e) };
                    }
                    // What a retired queue pair received is in the
                    // completion queue by now: empty it, then let go.
                    while dev.drain().is_some_and(|n| n > 0) {}
                    dev.reap();
                }
            });
        }
    }

    /// Takes what the completion queue has now, at most a batch, and
    /// hands each completion to its session. None if polling failed.
    fn drain(&self) -> Option<usize> {
        // Not zeroed: this runs on every turn of the poller's spin, and
        // the device writes the entries it returns.
        let mut wcs = [const { std::mem::MaybeUninit::<sys::ibv_wc>::uninit() }; 32];
        // SAFETY: the device's live queue, and room for 32.
        let n = unsafe { sys::poll_cq(self.cq, 32, wcs.as_mut_ptr().cast()) };
        if n < 0 {
            return None;
        }
        for wc in &wcs[..n as usize] {
            // SAFETY: the first `n` entries are the completions the
            // device wrote.
            self.completed(unsafe { wc.assume_init_ref() });
        }
        if n > 0 {
            // Bulk buffers may have come free for reads that waited.
            for side in self.sides.borrow().iter().flatten() {
                let waiting = std::mem::take(&mut *side.starved.borrow_mut());
                for s in waiting.iter().filter_map(Weak::upgrade) {
                    s.pump();
                }
            }
        }
        Some(n as usize)
    }

    fn completed(&self, wc: &sys::ibv_wc) {
        // The session is taken out of the borrow before it is told: what
        // it does then may drop another session.
        let s = self
            .sessions
            .borrow()
            .get(&wc.qp_num)
            .and_then(Weak::upgrade);
        if wc.wr_id & RECV == 0 {
            if let Some(s) = s {
                s.sent(wc);
            }
            return;
        }
        let i = wc.wr_id as u32;
        let Some(side) = self.sides.borrow()[(wc.wr_id >> 32 & 1) as usize].clone() else {
            return;
        };
        if let Some(s) = s {
            if wc.status == sys::IBV_WC_SUCCESS {
                s.received(side.rx.at(i), wc.byte_len as usize);
            } else {
                s.fail(RpcError::Io(format!(
                    "RDMA: receive completed with status {}",
                    wc.status
                )));
            }
        }
        // Whoever it was for, the buffer goes back to the queue.
        if !side.post(i) {
            self.fail_all("posting a receive buffer failed");
        }
    }

    /// Destroys the retired queue pairs that took their last receive.
    /// Called when the completion queue was found empty, so what they
    /// received was handled and its buffers posted again.
    fn reap(&self) {
        self.retired.borrow_mut().retain(|r| {
            if !r.last && r.since.elapsed() < RETIRE_AFTER {
                return true;
            }
            // No window stays bound to it (the module's note).
            for &i in &r.bulk {
                r.side.unbind(i);
            }
            // SAFETY: a queue pair of this device, destroyed once.
            unsafe { (self.lib.destroy_qp)(r.qp) };
            r.side.promised.set(r.side.promised.get() - SESSION_RECVS);
            // Nothing of the device's reads or writes them now.
            for &i in &r.tx {
                r.side.tx.give(i);
            }
            for &i in &r.bulk {
                r.side.reclaim(i);
            }
            false
        });
    }

    fn fail_all(&self, why: &str) {
        let all: Vec<_> = self
            .sessions
            .borrow()
            .values()
            .filter_map(Weak::upgrade)
            .collect();
        for s in all {
            s.fail(RpcError::Io(format!("RDMA: {why}")));
        }
    }
}

/// How a frame's payload travels (the module's note).
pub(crate) enum Carried {
    /// In the chunks, put together here.
    Chunks(Got),
    /// In buffers the caller named, for the answerer to read.
    Remote(Vec<Desc>),
    /// In the buffers its request named, already written.
    Landed,
}

/// A frame whose chunks have all come.
pub(crate) struct Whole {
    pub h: Header,
    pub msg: Msg,
    pub payload: Carried,
    /// Buffers it names for its answer.
    pub landing: Vec<Desc>,
}

/// Puts a frame's chunks back together.
pub(crate) struct Assembler {
    /// This end answers: large payloads go into a block-aligned buffer
    /// (a storage node's), and frames may name buffers.
    answers: bool,
    /// The session moves large payloads by RDMA reads and writes.
    bulk: bool,
    part: Option<Part>,
}

struct Part {
    h: Header,
    body: Vec<u8>,
    payload: Dest,
    /// Where the payload is, if not in the chunks.
    elsewhere: Option<Carried>,
    landing: Vec<Desc>,
}

/// Where a payload is put together.
enum Dest {
    Vec(Vec<u8>),
    /// The buffer, and how much of it is written.
    Aligned(AlignedBuf, usize),
}

impl Dest {
    /// A place for `n` bytes: block-aligned if `aligned` and large, and
    /// then a piece of the payload region where there is one
    /// ([`AlignedBuf::payload_for_receive`]).
    fn new(n: usize, aligned: bool) -> Dest {
        if aligned && n >= OWN_READ {
            // SAFETY: whoever fills this hands it on only once all of its
            // `n` bytes were written; one never filled is dropped unread.
            Dest::Aligned(unsafe { AlignedBuf::payload_for_receive(n) }, 0)
        } else {
            Dest::Vec(Vec::with_capacity(n))
        }
    }

    fn len(&self) -> usize {
        match self {
            Dest::Vec(v) => v.len(),
            Dest::Aligned(_, n) => *n,
        }
    }

    /// Appends `b`.
    fn push(&mut self, b: &[u8]) {
        match self {
            Dest::Vec(v) => v.extend_from_slice(b),
            Dest::Aligned(buf, filled) => {
                assert!(*filled + b.len() <= buf.len());
                // SAFETY: `filled + b.len()` is within the buffer
                // (checked), and `b` is other memory.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        b.as_ptr(),
                        buf.as_mut_ptr().add(*filled),
                        b.len(),
                    )
                };
                *filled += b.len();
            }
        }
    }

    /// `n` more bytes were written into it where it is.
    fn wrote(&mut self, n: usize) {
        if let Dest::Aligned(buf, filled) = self {
            assert!(*filled + n <= buf.len());
            *filled += n;
        }
    }

    fn done(self) -> Got {
        match self {
            Dest::Vec(v) => Got::Vec(v),
            Dest::Aligned(buf, n) => Got::Aligned(IoBuf::aligned(buf, n)),
        }
    }
}

fn protocol(what: &str) -> RpcError {
    RpcError::Protocol(format!("RDMA: {what}"))
}

impl Assembler {
    pub(crate) fn new(answers: bool, bulk: bool) -> Assembler {
        Assembler {
            answers,
            bulk,
            part: None,
        }
    }

    /// Takes a chunk's bytes after its prefix `pre`. The frame, once the
    /// chunk completes it.
    pub(crate) fn push(&mut self, pre: &Prefix, mut b: &[u8]) -> Result<Option<Whole>, RpcError> {
        let names = pre.landing > 0 || pre.remote > 0 || pre.landed;
        if self.part.is_none() {
            // Only a caller names buffers, and only an answerer writes
            // into them, between peers that both do.
            let wrong_end = if pre.landed {
                self.answers
            } else {
                !self.answers
            };
            if names && (!self.bulk || wrong_end) {
                return Err(protocol("a chunk names buffers its sender may not"));
            }
            let (nl, nr) = (pre.landing as usize, pre.remote as usize);
            if nl > MAX_DESCS || nr > MAX_DESCS || b.len() < (nl + nr) * DESC {
                return Err(protocol("a chunk names more buffers than it holds"));
            }
            let descs: Vec<Desc> = b[..(nl + nr) * DESC]
                .as_chunks::<DESC>()
                .0
                .iter()
                .map(|d| Desc::get(d))
                .collect();
            b = &b[(nl + nr) * DESC..];
            let Some(head) = b.first_chunk::<HEADER_LEN>() else {
                return Err(protocol("a frame's first chunk is shorter than its header"));
            };
            let h = Header::decode(head)?;
            b = &b[HEADER_LEN..];
            let n = h.payload_len as usize;
            let (landing, remote) = (descs[..nl].to_vec(), descs[nl..].to_vec());
            let elsewhere = if pre.landed {
                Some(Carried::Landed)
            } else if nr > 0 {
                let named: usize = remote.iter().map(|d| d.len as usize).sum();
                if named != n || remote.iter().any(|d| d.len == 0 || d.len as usize > BULK) {
                    return Err(protocol(
                        "the buffers a frame names aren't its payload's length",
                    ));
                }
                Some(Carried::Remote(remote))
            } else {
                None
            };
            let payload = match elsewhere {
                Some(_) => Dest::Vec(Vec::new()),
                None => Dest::new(n, self.answers),
            };
            let body = Vec::with_capacity(h.body_len as usize);
            self.part = Some(Part {
                h,
                body,
                payload,
                elsewhere,
                landing,
            });
        } else if names {
            return Err(protocol("a chunk names buffers in the middle of a frame"));
        }
        let p = self.part.as_mut().expect("set above");
        let body_len = p.h.body_len as usize;
        let n = if p.elsewhere.is_some() {
            0
        } else {
            p.h.payload_len as usize
        };
        let take = (body_len - p.body.len()).min(b.len());
        p.body.extend_from_slice(&b[..take]);
        b = &b[take..];
        let take = (n - p.payload.len()).min(b.len());
        p.payload.push(&b[..take]);
        b = &b[take..];
        if !b.is_empty() {
            return Err(protocol("a chunk goes on past the end of its frame"));
        }
        if p.body.len() < body_len || p.payload.len() < n {
            return Ok(None);
        }
        let p = self.part.take().expect("checked above");
        let msg = Msg::decode(p.h.kind, &p.body)?;
        let payload = p
            .elsewhere
            .unwrap_or_else(|| Carried::Chunks(p.payload.done()));
        Ok(Some(Whole {
            h: p.h,
            msg,
            payload,
            landing: p.landing,
        }))
    }
}

/// What a send-queue request holds until it completed.
enum Held {
    Nothing,
    /// A chunk's buffer.
    Tx(u32),
    /// The bulk buffer an RDMA WRITE reads from.
    Write(u32),
    /// The payload in the region an RDMA WRITE reads from where it is.
    Keep(IoBuf),
    /// The invalidation of a lent or named bulk buffer's window: the
    /// buffer is free once it completed.
    Unbind(u32),
    /// An RDMA READ: the frame it is for (its place in the order of
    /// arrival), where in that frame's payload its bytes go, how many,
    /// and the bulk buffer they are read into: none if they are read
    /// straight into the payload.
    Read {
        frame: u64,
        at: usize,
        len: usize,
        slot: Option<u32>,
    },
}

/// A frame on its way to the reader, in the order of arrival.
enum Arrived {
    Ready(Header, Msg, Got),
    /// Its payload is being read from the caller's buffers.
    Reading {
        h: Header,
        msg: Msg,
        dest: Dest,
        left: usize,
        /// When the frame arrived, if its payload is large and stages
        /// are timed ([`stage`]).
        since: Option<Instant>,
    },
}

/// A read of a named buffer, not yet started.
struct Wanted {
    frame: u64,
    at: usize,
    from: Desc,
    /// Where its bytes go, and that memory's key, when the frame's
    /// payload is in the region: read straight into it. The payload is
    /// its frame's in `inbox` until every read of it completed, and the
    /// queue pair's after that ([`Retired`]).
    into: Option<(*mut u8, u32)>,
}

/// A session's queue pair and what it sends and receives with.
struct Inner {
    dev: Rc<Device>,
    side: Rc<Side>,
    /// This end asked for the session.
    caller: bool,
    /// Large payloads move by RDMA reads and writes.
    bulk: bool,
    /// The session's class on its network.
    class: Class,
    /// On RoCE, the index of the GID this end told its peer.
    sgid: u8,
    qp: *mut sys::ibv_qp,
    qpn: u32,
    psn: u32,
    /// The connection the session started on: its end is the session's.
    tcp: Rc<TcpStream>,
    counter: Option<Arc<traffic::Counter>>,
    max_inline: usize,
    /// The largest chunk the peer takes.
    chunk: Cell<usize>,
    /// Send-queue requests posted, and how many of them are known
    /// complete; `held` has what each outstanding one holds, in order.
    posted: Cell<u64>,
    done: Cell<u64>,
    held: RefCell<VecDeque<(u64, Held)>>,
    /// Chunks that take a credit this end may still send.
    credits: Cell<u32>,
    /// Credits to grant the peer.
    owed: Cell<u32>,
    /// Reads of the peer's buffers finished and not yet told.
    read: Cell<u16>,
    asm: RefCell<Assembler>,
    /// Frames in the order of arrival; `first` is the front one's number.
    inbox: RefCell<VecDeque<Arrived>>,
    first: Cell<u64>,
    /// An answerer's reads: those not yet started, and how many are out.
    wanted: RefCell<VecDeque<Wanted>>,
    reading: Cell<usize>,
    /// RDMA READs and WRITEs this end started.
    moved: Cell<(u64, u64)>,
    /// A caller's bulk buffers named for the answerer to read, in order.
    lent: RefCell<VecDeque<u32>>,
    /// A caller's bulk buffers named for answers, by request.
    landing: RefCell<Numbers<u64, Vec<u32>>>,
    /// An answerer's view of them: where a request's answer may go.
    targets: RefCell<Numbers<u64, Vec<Desc>>>,
    /// A caller's bulk buffers done with whose windows wait to be
    /// invalidated, and how many are on their way to being free (those,
    /// and the invalidations posted).
    unbinding: RefCell<VecDeque<u32>>,
    freeing: Cell<usize>,
    /// A caller's lent bulk buffers whose windows are bound onto a
    /// payload in the region instead, by buffer: the payload, kept until
    /// the window is invalidated.
    onto: RefCell<Numbers<u64, IoBuf>>,
    /// Sends holding a chunk buffer posted since one asked for its
    /// completion.
    tx_quiet: Cell<usize>,
    /// Where stages are timed ([`stage`]): the RDMA WRITEs of large
    /// pieces not yet known complete, each with when it was posted.
    wrote: RefCell<VecDeque<(u64, Instant)>>,
    dead: RefCell<Option<RpcError>>,
    /// The session's frames go by the queue pair ([`connect`]): its end
    /// is then the connection's too.
    live: Cell<bool>,
    /// The queue pair was asked to receive (ready to receive, or past):
    /// one that never was took nothing from the shared queue and posted
    /// nothing.
    armed: Cell<bool>,
    /// Made and not yet connected: counted in the device's `pending`.
    pending: Cell<bool>,
    reader: Cell<Option<Waker>>,
    writer: Cell<Option<Waker>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        // A queue pair that was never connected leaves the session on
        // its connection.
        if self.live.get() {
            let _ = self.tcp.shutdown();
            LIVE.fetch_sub(1, Ordering::Relaxed);
        }
        self.counted_out();
        // The queue pair stops: nothing more of it is sent.
        // SAFETY: zeroes are a valid attribute structure to fill in.
        let mut a: sys::ibv_qp_attr = unsafe { std::mem::zeroed() };
        a.qp_state = sys::IBV_QPS_ERR;
        // SAFETY: the session's live queue pair.
        let stopped = unsafe { (self.dev.lib.modify_qp)(self.qp, &mut a, sys::IBV_QP_STATE) } == 0;
        // What it held goes back once it is destroyed (the module's
        // note): until then its requests may still be at the buffers.
        let (mut tx, mut bulk, mut keep) = (Vec::new(), Vec::new(), Vec::new());
        for (_, h) in self.held.get_mut().drain(..) {
            match h {
                Held::Nothing => {}
                Held::Tx(i) => tx.push(i),
                Held::Write(i) | Held::Unbind(i) => bulk.push(i),
                Held::Read { slot, .. } => bulk.extend(slot),
                Held::Keep(b) => keep.push(b),
            }
        }
        // Payloads lent where they are, and those its reads go straight
        // into.
        keep.extend(self.onto.get_mut().drain().map(|(_, b)| b));
        for a in self.inbox.get_mut().drain(..) {
            if let Arrived::Reading {
                dest: Dest::Aligned(b, _),
                ..
            } = a
            {
                keep.push(b.into());
            }
        }
        bulk.extend(self.lent.get_mut().drain(..));
        bulk.extend(self.unbinding.get_mut().drain(..));
        for (_, slots) in self.landing.get_mut().drain() {
            bulk.extend(slots);
        }
        if let Ok(mut s) = self.dev.sessions.try_borrow_mut() {
            s.remove(&self.qpn);
        }
        // It may still be taking receives from the shared queue: kept
        // until the device says it took its last (the module's note). One
        // that wouldn't stop has no more to give.
        if !self.armed.get() {
            // Never connected: nothing of it can be in flight, and it
            // goes at once, so refused moves don't pile up (I523).
            // SAFETY: the session's queue pair, destroyed once.
            unsafe { (self.dev.lib.destroy_qp)(self.qp) };
            self.side
                .promised
                .set(self.side.promised.get() - SESSION_RECVS);
            for i in tx {
                self.side.tx.give(i);
            }
            for i in bulk {
                self.side.reclaim(i);
            }
            return;
        }
        let retired = Retired {
            qp: self.qp,
            side: self.side.clone(),
            since: Instant::now(),
            last: !stopped,
            tx,
            bulk,
            _keep: keep,
        };
        self.dev.retired.borrow_mut().push(retired);
    }
}

impl Inner {
    /// No longer among the device's queue pairs that wait to be
    /// connected.
    fn counted_out(&self) {
        if self.pending.replace(false) {
            self.dev.pending.set(self.dev.pending.get() - 1);
        }
    }

    fn wake(cell: &Cell<Option<Waker>>) {
        if let Some(w) = cell.take() {
            w.wake();
        }
    }

    /// Breaks the session: its reader and writer find `e`.
    fn fail(&self, e: RpcError) {
        let mut dead = self.dead.borrow_mut();
        if dead.is_none() {
            *dead = Some(e);
        }
        drop(dead);
        Self::wake(&self.reader);
        Self::wake(&self.writer);
    }

    fn broken(&self) -> Option<RpcError> {
        self.dead.borrow().clone()
    }

    /// The queue pair takes another request.
    fn room(&self) -> bool {
        self.posted.get() - self.done.get() < SQ_DEPTH
    }

    fn modify(&self, attr: &mut sys::ibv_qp_attr, mask: c_int, to: &str) -> Result<(), RpcError> {
        // SAFETY: the session's live queue pair and an attribute
        // structure of the library's layout.
        match unsafe { (self.dev.lib.modify_qp)(self.qp, attr, mask) } {
            0 => Ok(()),
            e => Err(RpcError::Io(format!(
                "RDMA: queue pair to {to}: {}",
                io::Error::from_raw_os_error(e)
            ))),
        }
    }

    /// Posts one send-queue request: `opcode` of `len` bytes at `addr`
    /// (registered with `lkey`, or copied into the request if `inline`),
    /// to or from `remote` for a read or a write. `held` goes back when
    /// it completed. The caller checked [`Inner::room`]. False, and the
    /// session broken, if the device refused it.
    fn post(
        &self,
        opcode: u32,
        (addr, len, lkey): (*const u8, usize, u32),
        remote: Option<Desc>,
        inline: bool,
        held: Held,
    ) -> bool {
        let mut sge = sys::ibv_sge {
            addr: addr as u64,
            length: len as u32,
            lkey,
        };
        // SAFETY: zeroes are a valid request to fill in.
        let mut wr: sys::ibv_send_wr = unsafe { std::mem::zeroed() };
        wr.sg_list = &mut sge;
        wr.num_sge = 1;
        wr.opcode = opcode;
        if inline {
            wr.send_flags |= sys::IBV_SEND_INLINE;
        }
        if let Some(d) = remote {
            wr.remote_addr = d.addr;
            wr.rkey = d.rkey;
        }
        // SAFETY: `sge` lives until the call returns; the memory at
        // `addr` is copied by the call (`inline`) or is a registered
        // buffer that `held` keeps until this request completed.
        unsafe { self.post_wr(&mut wr, held) }
    }

    /// Posts `wr` (its `wr_id` and signalling set here), holding `held`
    /// until it completed. False, with the session failed, if the device
    /// refused it.
    ///
    /// # Safety
    /// What `wr` points to stays valid during the call, and the memory it
    /// names is registered and stays so until it completed.
    unsafe fn post_wr(&self, wr: &mut sys::ibv_send_wr, held: Held) -> bool {
        let seq = self.posted.get();
        wr.wr_id = seq;
        // What holds a bulk buffer asks for its completion, so a session
        // that goes quiet keeps none, and one that holds a chunk buffer
        // once [`TX_UNSIGNALED`] of them wait; the others ask now and
        // then.
        let chunk = matches!(held, Held::Tx(_));
        if !matches!(held, Held::Nothing | Held::Tx(_))
            || (seq + 1).is_multiple_of(SIGNAL_EVERY)
            || (chunk && self.tx_quiet.get() + 1 >= TX_UNSIGNALED)
        {
            wr.send_flags |= sys::IBV_SEND_SIGNALED;
            self.tx_quiet.set(0);
        } else if chunk {
            self.tx_quiet.set(self.tx_quiet.get() + 1);
        }
        let mut bad = null_mut();
        // SAFETY: the session's live queue pair; the request is read
        // during the call only; the rest is the caller's contract.
        let r = unsafe { sys::post_send(self.qp, wr, &mut bad) };
        if r != 0 {
            // What it would have held goes back with the session's rest.
            self.held.borrow_mut().push_back((seq, held));
            self.posted.set(seq + 1);
            self.fail(RpcError::Io(format!(
                "RDMA: post: {}",
                io::Error::from_raw_os_error(r)
            )));
            return false;
        }
        self.held.borrow_mut().push_back((seq, held));
        self.posted.set(seq + 1);
        true
    }

    /// Binds bulk buffer `i`'s window to this session's queue pair, for
    /// its first `len` bytes to be read (`write` false) or written by the
    /// peer, under a new key: the buffer's name for the peer. The caller
    /// checked [`Inner::room`] and that the side [`Side::lends`]. The
    /// chunk that names it goes after, on the same queue pair, so the
    /// window is bound before the peer can know its key.
    fn bind(&self, i: u32, len: usize, write: bool) -> Option<Desc> {
        let (mr, addr) = (self.side.bulk.mr, self.side.bulk.at(i) as u64);
        self.bind_onto(i, mr, addr, len, write)
    }

    /// [`Inner::bind`], with the window bound onto the `len` bytes at
    /// `addr` of this side's registration `mr` instead of the buffer's
    /// own.
    fn bind_onto(
        &self,
        i: u32,
        mr: *mut sys::ibv_mr,
        addr: u64,
        len: usize,
        write: bool,
    ) -> Option<Desc> {
        let w = &self.side.windows[i as usize];
        let old = w.rkey.get();
        // The key's low byte is the window's to change (ibv_inc_rkey).
        let rkey = (old & !0xff) | (old.wrapping_add(1) & 0xff);
        // SAFETY: zeroes are a valid request to fill in.
        let mut wr: sys::ibv_send_wr = unsafe { std::mem::zeroed() };
        wr.opcode = sys::IBV_WR_BIND_MW;
        wr.bind_mw = w.mw.get();
        wr.bind_rkey = rkey;
        wr.bind_mr = mr;
        wr.bind_addr = addr;
        wr.bind_length = len as u64;
        wr.bind_access = if write {
            sys::IBV_ACCESS_REMOTE_WRITE
        } else {
            sys::IBV_ACCESS_REMOTE_READ
        } as u32;
        // Taken as bound from here: if the session fails, its windows
        // are made anew when its queue pair is gone.
        w.rkey.set(rkey);
        w.bound.set(true);
        // SAFETY: the request names no memory of its own; the window and
        // registration are the side's, which outlives the queue pair.
        let posted = unsafe { self.post_wr(&mut wr, Held::Nothing) };
        // The library's copy of the key is the caller's to keep for a
        // window bound by a request (ibv_bind_mw(3) keeps it for the
        // other kind). The request just posted named the window by the
        // old key, and the next names it by this one: a device that
        // checks it refuses a stale one, as the kernel's RoCE in
        // software does when a window is bound a second time.
        // SAFETY: the side's live window.
        unsafe { (*w.mw.get()).rkey = rkey };
        posted.then_some(Desc {
            addr,
            len: len as u32,
            rkey,
        })
    }

    /// Bulk buffer `i`, lent or named, is done with: its window is
    /// invalidated, and the buffer free once that completed.
    fn unbind(&self, i: u32) {
        self.freeing.set(self.freeing.get() + 1);
        self.unbinding.borrow_mut().push_back(i);
        self.flush_unbinds();
    }

    /// Posts the invalidations that wait, as far as the queue pair lets
    /// it.
    fn flush_unbinds(&self) {
        while self.room() && self.dead.borrow().is_none() {
            let Some(i) = self.unbinding.borrow_mut().pop_front() else {
                return;
            };
            // SAFETY: zeroes are a valid request to fill in.
            let mut wr: sys::ibv_send_wr = unsafe { std::mem::zeroed() };
            wr.opcode = sys::IBV_WR_LOCAL_INV;
            wr.invalidate_rkey = self.side.windows[i as usize].rkey.get();
            // SAFETY: the request names no memory; the window is the
            // side's.
            if !unsafe { self.post_wr(&mut wr, Held::Unbind(i)) } {
                return;
            }
        }
    }

    /// Sends one chunk: `pre` with the credits owed and the reads done,
    /// the buffers it names, and `bytes` (two pieces, one after the
    /// other). In the request itself if it is short enough, else in the
    /// chunk buffer `slot`. The caller checked [`Inner::room`].
    fn chunk(&self, mut pre: Prefix, descs: &[Desc], bytes: (&[u8], &[u8]), slot: Option<u32>) {
        let len = PREFIX + descs.len() * DESC + bytes.0.len() + bytes.1.len();
        pre.grant = self.owed.replace(0);
        pre.read = self.read.replace(0);
        let mut short = [0u8; INLINE];
        let buf: &mut [u8] = match slot {
            // SAFETY: chunk buffer `slot` is this request's alone until
            // it completed, and `len` is within a chunk (the caller cut
            // the bytes to the peer's, which is at most ours).
            Some(i) => unsafe { std::slice::from_raw_parts_mut(self.side.tx.at(i), len) },
            None => &mut short[..len],
        };
        pre.put(buf);
        let mut at = PREFIX;
        for d in descs {
            d.put(&mut buf[at..at + DESC]);
            at += DESC;
        }
        buf[at..at + bytes.0.len()].copy_from_slice(bytes.0);
        buf[at + bytes.0.len()..].copy_from_slice(bytes.1);
        let held = slot.map_or(Held::Nothing, Held::Tx);
        self.post(
            sys::IBV_WR_SEND,
            (buf.as_ptr(), len, self.side.tx.lkey),
            None,
            slot.is_none(),
            held,
        );
    }

    /// Says what is owed in a chunk of its own, when nothing else carries
    /// it: reads done as soon as there is a credit for it (with the
    /// credits owed), credits alone once enough gathered, which takes no
    /// credit.
    fn tell(&self) {
        if !self.room() || self.dead.borrow().is_some() {
            return;
        }
        if self.read.get() > 0 && self.credits.get() > 0 {
            self.credits.set(self.credits.get() - 1);
            self.chunk(Prefix::default(), &[], (&[], &[]), None);
        } else if self.owed.get() >= GRANT_AT {
            // The reads done wait for a credit of their own.
            let read = self.read.replace(0);
            self.chunk(Prefix::default(), &[], (&[], &[]), None);
            self.read.set(read);
        }
    }

    /// A send-queue request completed.
    fn sent(self: &Rc<Self>, wc: &sys::ibv_wc) {
        if wc.status != sys::IBV_WC_SUCCESS {
            return self.fail(RpcError::Io(format!(
                "RDMA: completion with status {}",
                wc.status
            )));
        }
        // It and those before it are done.
        self.done.set(wc.wr_id + 1);
        loop {
            let front = self.wrote.borrow().front().copied();
            match front {
                Some((seq, at)) if seq <= wc.wr_id => {
                    self.wrote.borrow_mut().pop_front();
                    stage::record(Stage::NodeWire, at.elapsed());
                }
                _ => break,
            }
        }
        while matches!(self.held.borrow().front(), Some((seq, _)) if *seq <= wc.wr_id) {
            let (_, h) = self.held.borrow_mut().pop_front().expect("checked above");
            match h {
                Held::Nothing => {}
                Held::Tx(i) => self.side.tx.give(i),
                Held::Write(i) => self.side.bulk.give(i),
                Held::Keep(_) => {}
                Held::Unbind(i) => {
                    self.side.windows[i as usize].bound.set(false);
                    self.freeing.set(self.freeing.get() - 1);
                    self.onto.borrow_mut().remove(&(i as u64));
                    self.side.bulk.give(i);
                }
                Held::Read {
                    frame,
                    at,
                    len,
                    slot,
                } => self.was_read(frame, at, len, slot),
            }
        }
        Self::wake(&self.writer);
        self.flush_unbinds();
        self.pump();
        self.tell();
    }

    /// An RDMA READ completed: its bytes go into their frame's payload,
    /// and the frame to the reader once it has them all.
    fn was_read(&self, frame: u64, at: usize, len: usize, slot: Option<u32>) {
        self.reading.set(self.reading.get() - 1);
        self.read.set(self.read.get().saturating_add(1));
        let mut inbox = self.inbox.borrow_mut();
        let i = (frame - self.first.get()) as usize;
        if let Some(Arrived::Reading { dest, left, .. }) = inbox.get_mut(i) {
            // Reads complete in the order they were started, which is the
            // order of the payload's pieces.
            assert_eq!(dest.len(), at);
            match slot {
                Some(slot) => {
                    let from = self.side.bulk.at(slot);
                    // SAFETY: bulk buffer `slot` was this read's alone,
                    // and the device wrote its first `len` bytes.
                    dest.push(unsafe { std::slice::from_raw_parts(from, len) })
                }
                // The device wrote them into the payload itself.
                None => dest.wrote(len),
            }
            *left -= 1;
            if *left == 0 {
                let Some(Arrived::Reading {
                    h,
                    msg,
                    dest,
                    since,
                    ..
                }) = inbox.remove(i)
                else {
                    unreachable!("matched above");
                };
                stage::add(Stage::NodePull, since);
                inbox.insert(i, Arrived::Ready(h, msg, dest.done()));
                Self::wake(&self.reader);
            }
        }
        drop(inbox);
        if let Some(slot) = slot {
            self.side.bulk.give(slot);
        }
    }

    /// Starts the reads that wait, as far as the queue pair and the bulk
    /// buffers let it.
    fn pump(self: &Rc<Self>) {
        while self.reading.get() < RD_ATOMIC && self.room() && self.dead.borrow().is_none() {
            let Some(w) = self.wanted.borrow_mut().pop_front() else {
                return;
            };
            let len = w.from.len as usize;
            let (slot, to) = match w.into {
                // Straight into the frame's payload: no bulk buffer.
                Some((p, lkey)) => (None, (p as *const u8, len, lkey)),
                None => {
                    let Some(slot) = self.side.bulk.take() else {
                        // Looked at again when one comes free
                        // ([`Device::drain`]).
                        self.wanted.borrow_mut().push_front(w);
                        self.side.starved.borrow_mut().push(Rc::downgrade(self));
                        return;
                    };
                    let to = self.side.bulk.at(slot) as *const u8;
                    (Some(slot), (to, len, self.side.bulk.lkey))
                }
            };
            let held = Held::Read {
                frame: w.frame,
                at: w.at,
                len,
                slot,
            };
            count(READ, slot.is_none());
            self.reading.set(self.reading.get() + 1);
            self.moved.set((self.moved.get().0 + 1, self.moved.get().1));
            if !self.post(sys::IBV_WR_RDMA_READ, to, Some(w.from), false, held) {
                return;
            }
        }
    }

    /// A chunk came: `len` bytes at `at`, read before the buffer is
    /// posted again.
    fn received(self: &Rc<Self>, at: *const u8, len: usize) {
        if !(PREFIX..=CHUNK).contains(&len) {
            return self.fail(protocol("a chunk of no possible length"));
        }
        // SAFETY: a receive buffer whose first `len` bytes the device
        // wrote; it isn't posted again until this call returns.
        let b = unsafe { std::slice::from_raw_parts(at, len) };
        let pre = Prefix::get(b);
        if pre.grant > 0 {
            self.credits
                .set(self.credits.get().saturating_add(pre.grant));
            Self::wake(&self.writer);
        }
        // The peer read buffers this end named: their windows are
        // closed, and they are free again once that is done.
        for _ in 0..pre.read {
            let Some(i) = self.lent.borrow_mut().pop_front() else {
                return self.fail(protocol("the peer says it read buffers it wasn't lent"));
            };
            self.unbind(i);
        }
        if len > PREFIX {
            let whole = self.asm.borrow_mut().push(&pre, &b[PREFIX..]);
            match whole {
                Ok(Some(w)) => {
                    if let Err(e) = self.arrived(w) {
                        return self.fail(e);
                    }
                }
                Ok(None) => {}
                Err(e) => return self.fail(e),
            }
        }
        if pre.takes_credit(len) {
            self.owed.set(self.owed.get() + 1);
        }
        self.tell();
    }

    /// A frame's chunks have all come: it takes its place in the order
    /// of arrival, and its payload is fetched if it is elsewhere.
    fn arrived(self: &Rc<Self>, w: Whole) -> Result<(), RpcError> {
        let n = w.h.payload_len as usize;
        if let Some(c) = &self.counter {
            c.received(HEADER_LEN + w.h.body_len as usize + n);
        }
        if !w.landing.is_empty() {
            // An answerer notes where this request's answer may go.
            self.targets.borrow_mut().insert(w.h.req, w.landing);
        }
        // A caller's answer is here: what it named for it is free again,
        // after its payload was taken out if it was written there.
        let named = if self.caller {
            self.landing.borrow_mut().remove(&w.h.req)
        } else {
            None
        };
        let entry = match w.payload {
            Carried::Chunks(g) => Ok(Arrived::Ready(w.h, w.msg, g)),
            Carried::Landed => match &named {
                Some(slots) if n <= slots.len() * BULK => {
                    let landing = stage::start(n);
                    let mut v = Vec::with_capacity(n);
                    for (k, i) in slots.iter().enumerate().take(n.div_ceil(BULK)) {
                        let len = (n - k * BULK).min(BULK);
                        // SAFETY: bulk buffer `i` is this session's until
                        // it is given back below, and the answerer wrote
                        // its first `len` bytes before it sent this
                        // frame (one queue pair keeps their order).
                        v.extend_from_slice(unsafe {
                            std::slice::from_raw_parts(self.side.bulk.at(*i), len)
                        });
                        count(LAND, false);
                    }
                    stage::add(Stage::ClientLand, landing);
                    Ok(Arrived::Ready(w.h, w.msg, Got::Vec(v)))
                }
                _ => Err(protocol(
                    "an answer was written where its request named no room",
                )),
            },
            Carried::Remote(descs) => {
                let frame = self.first.get() + self.inbox.borrow().len() as u64;
                let mut at = 0;
                let mut wanted = self.wanted.borrow_mut();
                let mut dest = Dest::new(n, true);
                // A payload in the region is read into where it is, if
                // what was named is exactly its length.
                let named: usize = descs.iter().map(|d| d.len as usize).sum();
                let direct = match &mut dest {
                    Dest::Aligned(buf, _) if named == n => {
                        let p = buf.as_mut_ptr();
                        self.side.region_key(p, n).map(|lkey| (p, lkey))
                    }
                    _ => None,
                };
                for from in &descs {
                    wanted.push_back(Wanted {
                        frame,
                        at,
                        from: *from,
                        into: direct.map(|(p, lkey)| (p.wrapping_add(at), lkey)),
                    });
                    at += from.len as usize;
                }
                Ok(Arrived::Reading {
                    h: w.h,
                    msg: w.msg,
                    dest,
                    left: descs.len(),
                    since: stage::start(n),
                })
            }
        };
        for i in named.into_iter().flatten() {
            self.unbind(i);
        }
        Self::wake(&self.writer);
        self.inbox.borrow_mut().push_back(entry?);
        Self::wake(&self.reader);
        self.pump();
        Ok(())
    }
}

/// A queue pair made and waiting for the peer's [`Params`].
pub struct Pending(Rc<Inner>);

/// The verbs transport of a session. Cheap to clone; all clones are the
/// one session.
#[derive(Clone)]
pub struct Verbs(Rc<Inner>);

/// Makes a queue pair for the session that started on `tcp`, on the
/// device this end of `tcp` is on, and says what to tell the peer.
/// `answers`: this end answers the session (a storage node's, whose large
/// payloads land block-aligned), else it asked for it. `bulk`: both ends
/// are of [`BULK_VERSION`]. `class`: the session's on its network.
///
/// None where the session stays on TCP: RDMA isn't [`enabled`], the
/// class names a service level InfiniBand doesn't have (or a DSCP
/// value or a priority a packet can't carry), the address
/// isn't on a port of the class's fabric that is up (on RoCE, one with
/// a RoCE v2 GID for the address) and, on RoCE, no port that is up has
/// a RoCE v2 GID in the network's subnet (`device_for`), the host has
/// no rdma-core, the
/// device lets a queue pair have fewer reads outstanding than both
/// ends set, or the reactor's side there has promised all its receive
/// buffers or the device has [`MAX_SESSIONS`] queue pairs already.
pub fn prepare(
    tcp: &Rc<TcpStream>,
    answers: bool,
    bulk: bool,
    class: Class,
) -> Option<(Pending, Params)> {
    if !enabled() || !class.fits() {
        return None;
    }
    let (name, port, found) = match FORCED.with(|f| f.borrow().clone()) {
        Some((name, port)) => (name, port, None),
        None => device_for(tcp.local_addr().ok()?.ip(), class)?,
    };
    let dev = Device::get(&name, port)?;
    // The network's fabric is the port's, or the two ends would not
    // reach each other the same way (the module's note).
    if dev.fabric != class.fabric() {
        return None;
    }
    // What this end is reached by. On RoCE the GID of its address; on a
    // device a test named, any RoCE v2 one of the port, which reaches
    // the port itself.
    let (sgid, gid) = match dev.fabric {
        Fabric::Ib => (0, dev.gid),
        Fabric::Roce => {
            let dir = port_dir(Path::new(SYSFS), &name, port);
            let at = found.or_else(|| roce_gid(&dir, None))?;
            (at, dev.gid_at(at).filter(|g| *g != 0)?)
        }
    };
    if dev.reads.get() < RD_ATOMIC {
        return None;
    }
    let side = dev.side(answers)?;
    if !dev.polling.get() {
        // Queue pairs retired with no task of the device's running (they
        // never connected: refused, or timed out): what they took goes
        // back now, as far as the device has let go of them, and the
        // rest goes as the device's tasks see it.
        while dev.drain().is_some_and(|n| n > 0) {}
        dev.reap();
    }
    if !dev.retired.borrow().is_empty() {
        dev.run();
    }
    // Those waiting to be connected count too: all of them may be.
    let taken = dev.sessions.borrow().len() + dev.retired.borrow().len() + dev.pending.get();
    if taken >= MAX_SESSIONS || side.promised.get() + SESSION_RECVS > SRQ_RECVS {
        return None;
    }
    let mut init = sys::ibv_qp_init_attr {
        qp_context: null_mut(),
        send_cq: dev.cq,
        recv_cq: dev.cq,
        srq: side.srq,
        cap: sys::ibv_qp_cap {
            max_send_wr: SQ_DEPTH as u32,
            max_recv_wr: 0,
            max_send_sge: 1,
            max_recv_sge: 1,
            max_inline_data: INLINE as u32,
        },
        qp_type: sys::IBV_QPT_RC,
        sq_sig_all: 0,
    };
    // SAFETY: the side's protection domain, the device's queue, and an
    // attribute structure of the library's layout, which it updates.
    let qp = unsafe { (dev.lib.create_qp)(side.pd.1, &mut init) };
    if qp.is_null() {
        return None;
    }
    side.promised.set(side.promised.get() + SESSION_RECVS);
    dev.pending.set(dev.pending.get() + 1);
    // SAFETY: the queue pair the library just returned.
    let qpn = unsafe { (*qp).qp_num };
    // Any start will do; this one differs between sessions.
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    let psn = (qpn ^ now.map_or(0, |d| d.subsec_nanos()) ^ std::process::id()) & 0xff_ffff;
    // From here the session's drop retires the queue pair.
    let s = Rc::new(Inner {
        dev: dev.clone(),
        side,
        caller: !answers,
        bulk,
        class,
        sgid,
        qp,
        qpn,
        psn,
        tcp: tcp.clone(),
        counter: counter_of(tcp),
        max_inline: (init.cap.max_inline_data as usize).min(INLINE),
        chunk: Cell::new(CHUNK),
        posted: Cell::new(0),
        done: Cell::new(0),
        held: RefCell::new(VecDeque::new()),
        credits: Cell::new(0),
        owed: Cell::new(0),
        read: Cell::new(0),
        asm: RefCell::new(Assembler::new(answers, bulk)),
        inbox: RefCell::new(VecDeque::new()),
        first: Cell::new(0),
        wanted: RefCell::new(VecDeque::new()),
        reading: Cell::new(0),
        moved: Cell::new((0, 0)),
        lent: RefCell::new(VecDeque::new()),
        landing: RefCell::new(Numbers::default()),
        targets: RefCell::new(Numbers::default()),
        unbinding: RefCell::new(VecDeque::new()),
        freeing: Cell::new(0),
        onto: RefCell::new(Numbers::default()),
        tx_quiet: Cell::new(0),
        wrote: RefCell::new(VecDeque::new()),
        dead: RefCell::new(None),
        live: Cell::new(false),
        armed: Cell::new(false),
        pending: Cell::new(true),
        reader: Cell::new(None),
        writer: Cell::new(None),
    });
    if s.max_inline < PREFIX {
        return None;
    }
    // SAFETY: zeroes are a valid attribute structure to fill in.
    let mut a: sys::ibv_qp_attr = unsafe { std::mem::zeroed() };
    a.qp_state = sys::IBV_QPS_INIT;
    a.port_num = dev.port;
    // Only a caller's queue pair lets the other end read and write, and
    // then only what the caller's side lends (the module's note).
    if !answers {
        a.qp_access_flags = (sys::IBV_ACCESS_REMOTE_READ | sys::IBV_ACCESS_REMOTE_WRITE) as u32;
    }
    let mask =
        sys::IBV_QP_STATE | sys::IBV_QP_PKEY_INDEX | sys::IBV_QP_PORT | sys::IBV_QP_ACCESS_FLAGS;
    s.modify(&mut a, mask, "INIT").ok()?;
    let mine = Params {
        qpn,
        psn,
        lid: dev.lid,
        gid,
        window: WINDOW,
        chunk: CHUNK as u32,
        mtu: mtu_bytes(dev.mtu),
    };
    Some((Pending(s), mine))
}

/// An `ibv_mtu` value (1 to 5) in bytes: 256 to 4096.
fn mtu_bytes(mtu: u32) -> Option<u16> {
    (1..=5).contains(&mtu).then(|| 128 << mtu)
}

/// The `ibv_mtu` value a queue pair takes: the smaller of its own port's
/// and the peer's, in bytes (D581). Its own where the peer says none, as
/// before. Queue pairs whose MTUs differ fail at the first large message.
fn path_mtu(own: u32, peer: Option<u16>) -> Result<u32, RpcError> {
    let Some(bytes) = peer else { return Ok(own) };
    (1..=5)
        .find(|m| mtu_bytes(*m) == Some(bytes))
        .map(|m| m.min(own))
        .ok_or_else(|| protocol("the peer's path MTU is none that RDMA has"))
}

/// Connects a prepared queue pair to the peer's and starts the session's
/// tasks. From here the session's frames go by it.
pub fn connect(p: Pending, peer: &Params) -> Result<Verbs, RpcError> {
    let s = p.0;
    if (peer.chunk as usize) < MIN_CHUNK || peer.window == 0 {
        return Err(protocol("the peer takes no chunk a frame could start in"));
    }
    if s.class.fabric() == Fabric::Roce && peer.gid == 0 {
        return Err(protocol("the peer named no GID to reach it by"));
    }
    s.chunk.set((peer.chunk as usize).min(CHUNK));
    // No more than this end could be promised of a queue like its own.
    s.credits.set(peer.window.min(WINDOW));
    let mtu = path_mtu(s.dev.mtu, peer.mtu)?;
    // SAFETY: zeroes are a valid attribute structure to fill in.
    let mut a: sys::ibv_qp_attr = unsafe { std::mem::zeroed() };
    a.qp_state = sys::IBV_QPS_RTR;
    a.path_mtu = mtu;
    a.dest_qp_num = peer.qpn;
    a.rq_psn = peer.psn & 0xff_ffff;
    a.max_dest_rd_atomic = RD_ATOMIC as u8;
    a.min_rnr_timer = 12;
    match s.class {
        Class::Ib { service_level } => {
            a.ah_attr.dlid = peer.lid;
            // The network's traffic class (D31): every packet this end
            // sends on the queue pair carries it, acknowledgements too.
            a.ah_attr.sl = service_level;
        }
        Class::Roce { dscp, priority, .. } => {
            // By the GID the peer told, from the one this end told it
            // (the module's note).
            a.ah_attr.is_global = 1;
            a.ah_attr.grh.dgid = sys::ibv_gid {
                raw: peer.gid.to_be_bytes(),
            };
            a.ah_attr.grh.sgid_index = s.sgid;
            a.ah_attr.grh.hop_limit = HOP_LIMIT;
            // The network's traffic class (D31), on every packet this
            // end sends: the DSCP value is the upper six bits of the IP
            // header's traffic class (the lower two are the fabric's,
            // for congestion), and the priority goes where InfiniBand
            // has its service level.
            a.ah_attr.grh.traffic_class = dscp << 2;
            a.ah_attr.sl = priority;
        }
    }
    a.ah_attr.port_num = s.dev.port;
    let mask = sys::IBV_QP_STATE
        | sys::IBV_QP_AV
        | sys::IBV_QP_PATH_MTU
        | sys::IBV_QP_DEST_QPN
        | sys::IBV_QP_RQ_PSN
        | sys::IBV_QP_MAX_DEST_RD_ATOMIC
        | sys::IBV_QP_MIN_RNR_TIMER;
    // From here it may take receives from the shared queue.
    s.armed.set(true);
    s.modify(&mut a, mask, "RTR")?;
    // SAFETY: as above.
    let mut a: sys::ibv_qp_attr = unsafe { std::mem::zeroed() };
    a.qp_state = sys::IBV_QPS_RTS;
    a.timeout = 14;
    a.retry_cnt = 7;
    a.rnr_retry = 7;
    a.sq_psn = s.psn;
    a.max_rd_atomic = RD_ATOMIC as u8;
    let mask = sys::IBV_QP_STATE
        | sys::IBV_QP_TIMEOUT
        | sys::IBV_QP_RETRY_CNT
        | sys::IBV_QP_RNR_RETRY
        | sys::IBV_QP_SQ_PSN
        | sys::IBV_QP_MAX_QP_RD_ATOMIC;
    s.modify(&mut a, mask, "RTS")?;
    s.live.set(true);
    LIVE.fetch_add(1, Ordering::Relaxed);
    s.counted_out();
    s.dev.sessions.borrow_mut().insert(s.qpn, Rc::downgrade(&s));
    s.dev.run();
    // The connection says when the session ends: it is idle from here,
    // so anything read from it, its end or an error is that.
    let (tcp, watched) = (s.tcp.clone(), Rc::downgrade(&s));
    spawn(async move {
        let _ = tcp.read(vec![0; 1]).await;
        if let Some(s) = watched.upgrade() {
            s.fail(RpcError::Closed);
        }
    });
    Ok(Verbs(s))
}

impl Verbs {
    /// The fabric the session's queue pair is on.
    pub fn fabric(&self) -> Fabric {
        self.0.dev.fabric
    }

    /// The next frame in the order of arrival, or what broke the
    /// session.
    async fn next(&self) -> Result<(Header, Msg, Got), RpcError> {
        let s = &self.0;
        poll_fn(|cx| {
            let mut inbox = s.inbox.borrow_mut();
            if let Some(Arrived::Ready(..)) = inbox.front() {
                let Some(Arrived::Ready(h, msg, g)) = inbox.pop_front() else {
                    unreachable!("matched above");
                };
                s.first.set(s.first.get() + 1);
                return Poll::Ready(Ok((h, msg, g)));
            }
            if let Some(e) = s.broken() {
                return Poll::Ready(Err(e));
            }
            s.reader.set(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await
    }

    /// Waits until `ready`, looked at again whenever the session's writer
    /// is woken; an error if the session broke.
    async fn until(&self, mut ready: impl FnMut(&Inner) -> bool) -> Result<(), RpcError> {
        let s = &self.0;
        poll_fn(|cx| {
            if let Some(e) = s.broken() {
                return Poll::Ready(Err(e));
            }
            if ready(s) {
                return Poll::Ready(Ok(()));
            }
            s.writer.set(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await
    }

    /// A chunk buffer, waited for if the side's are all taken.
    async fn slot(&self) -> Result<u32, RpcError> {
        let s = &self.0;
        poll_fn(|cx| {
            if let Some(e) = s.broken() {
                return Poll::Ready(Err(e));
            }
            if let Some(i) = s.side.tx.take() {
                return Poll::Ready(Ok(i));
            }
            s.side.tx.waiting.borrow_mut().push(cx.waker().clone());
            s.writer.set(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await
    }

    /// A caller's part of a large payload's way: copies `tail` into bulk
    /// buffers for the answerer to read and returns their names. Empty
    /// if it must go in chunks: too many pieces, or no buffer free and
    /// none of this session's about to be.
    ///
    /// `whole` is the payload `tail` is of: a piece in the region is lent
    /// where it is, the buffer's window bound onto it, and the buffer's
    /// own memory not used.
    async fn lend(&self, tail: &[u8], whole: Option<&IoBuf>) -> Result<Vec<Desc>, RpcError> {
        let s = &self.0;
        let pieces = tail.len().div_ceil(BULK);
        if pieces > MAX_DESCS || !s.side.lends() {
            return Ok(Vec::new());
        }
        // This session's buffers lent or on their way back.
        let out = |s: &Inner| s.lent.borrow().len() + s.freeing.get();
        loop {
            if s.lent.borrow().len() + pieces <= RD_ATOMIC && s.side.bulk.spare() >= pieces {
                break;
            }
            let before = out(s);
            if before == 0 {
                return Ok(Vec::new());
            }
            // One coming free (its window closed) wakes the writer.
            self.until(|s| out(s) < before).await?;
        }
        let mut descs = Vec::with_capacity(pieces);
        let slots: Vec<u32> = (0..pieces)
            .map(|_| s.side.bulk.take().expect("counted above"))
            .collect();
        // Lent from here: a session that breaks gives them back with
        // the rest.
        s.lent.borrow_mut().extend(&slots);
        for (piece, i) in tail.chunks(BULK).zip(slots) {
            self.until(|s| s.room()).await?;
            let direct = whole.and_then(|w| {
                let mr = s.side.region_binds(piece.as_ptr(), piece.len())?;
                Some((w, mr))
            });
            count(LEND, direct.is_some());
            let named = match direct {
                Some((w, mr)) => {
                    // Kept until the window is invalidated.
                    s.onto.borrow_mut().insert(i as u64, w.clone());
                    s.bind_onto(i, mr, piece.as_ptr() as u64, piece.len(), false)
                }
                None => {
                    // SAFETY: bulk buffer `i` is this session's alone
                    // until the answerer said it read it; a piece is at
                    // most a buffer.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            piece.as_ptr(),
                            s.side.bulk.at(i),
                            piece.len(),
                        )
                    };
                    s.bind(i, piece.len(), false)
                }
            };
            match named {
                Some(d) => descs.push(d),
                None => return Err(s.broken().unwrap_or(RpcError::Closed)),
            }
        }
        Ok(descs)
    }

    /// An answerer's part: writes `tail` into the buffers `into` that
    /// its request named. False if it must go in chunks: they are too
    /// few, or no bulk buffer is free to write from and none of this
    /// session's is about to be. What was written before that is the
    /// caller's to forget: it frees what it named when the answer comes.
    ///
    /// `whole` is the payload `tail` is of: a piece in the region is
    /// written from where it is, with no bulk buffer.
    async fn write(
        &self,
        tail: &[u8],
        whole: Option<&IoBuf>,
        into: &[Desc],
    ) -> Result<bool, RpcError> {
        let s = &self.0;
        let pieces = tail.len().div_ceil(BULK);
        if into.len() < pieces
            || into
                .iter()
                .take(pieces)
                .any(|d| (d.len as usize) < BULK.min(tail.len()))
        {
            return Ok(false);
        }
        for (piece, to) in tail.chunks(BULK).zip(into) {
            if let Some(w) = whole
                && let Some(lkey) = s.side.region_key(piece.as_ptr(), piece.len())
            {
                self.until(|s| s.room()).await?;
                let from = (piece.as_ptr(), piece.len(), lkey);
                let to = Desc {
                    len: piece.len() as u32,
                    ..*to
                };
                s.moved.set((s.moved.get().0, s.moved.get().1 + 1));
                if let Some(at) = stage::start(piece.len()) {
                    s.wrote.borrow_mut().push_back((s.posted.get(), at));
                }
                // The payload is kept until the write completed.
                let held = Held::Keep(w.clone());
                count(WRITE, true);
                if !s.post(sys::IBV_WR_RDMA_WRITE, from, Some(to), false, held) {
                    return Err(s.broken().unwrap_or(RpcError::Closed));
                }
                continue;
            }
            let i = loop {
                if let Some(i) = s.side.bulk.take() {
                    break i;
                }
                let writing = |s: &Inner| {
                    s.held
                        .borrow()
                        .iter()
                        .filter(|(_, h)| matches!(h, Held::Write(_)))
                        .count()
                };
                let before = writing(s);
                if before == 0 {
                    return Ok(false);
                }
                self.until(|s| writing(s) < before).await?;
            };
            if let Err(e) = self.until(|s| s.room()).await {
                s.side.bulk.give(i);
                return Err(e);
            }
            // SAFETY: bulk buffer `i` is this request's alone until it
            // completed; a piece is at most a buffer.
            unsafe {
                std::ptr::copy_nonoverlapping(piece.as_ptr(), s.side.bulk.at(i), piece.len())
            };
            let from = (
                s.side.bulk.at(i) as *const u8,
                piece.len(),
                s.side.bulk.lkey,
            );
            let to = Desc {
                len: piece.len() as u32,
                ..*to
            };
            if let Some(at) = stage::start(piece.len()) {
                s.wrote.borrow_mut().push_back((s.posted.get(), at));
            }
            s.moved.set((s.moved.get().0, s.moved.get().1 + 1));
            count(WRITE, false);
            if !s.post(
                sys::IBV_WR_RDMA_WRITE,
                from,
                Some(to),
                false,
                Held::Write(i),
            ) {
                return Err(s.broken().unwrap_or(RpcError::Closed));
            }
        }
        Ok(true)
    }

    /// Sends one frame: its payload by the answerer's reads or writes
    /// where it can (the module's note), the rest in chunks.
    async fn send(&self, f: &Frame) -> Result<(), RpcError> {
        let s = &self.0;
        let tail = f.tail.as_ref().map_or(&[][..], |t| &t[..]);
        let room = s.chunk.get() - PREFIX;
        let req = f
            .head
            .first_chunk::<HEADER_LEN>()
            .and_then(|h| Header::decode(h).ok())
            .map(|h| h.req);
        // An answerer's frame uses up what its request named for it.
        let into = match req {
            Some(r) if !s.caller => s.targets.borrow_mut().remove(&r),
            _ => None,
        };
        let large = s.bulk && !tail.is_empty() && f.head.len() + tail.len() > room;
        let (mut remote, mut landed) = (Vec::new(), false);
        if large && s.caller {
            remote = self.lend(tail, f.tail.as_ref()).await?;
        } else if large && let Some(into) = &into {
            landed = self.write(tail, f.tail.as_ref(), into).await?;
        }
        // A caller names room for an answer that may carry a payload.
        let mut landing = Vec::new();
        let pieces = f.expect.div_ceil(BULK);
        if s.bulk
            && s.caller
            && s.side.lends()
            && f.expect + HEADER_LEN + MIN_CHUNK > room
            && pieces <= MAX_DESCS
            && s.side.bulk.spare() >= pieces
            && let Some(r) = req
        {
            let slots: Vec<u32> = (0..pieces)
                .map(|_| s.side.bulk.take().expect("counted above"))
                .collect();
            // Named from here: a session that breaks gives them back.
            let before = s.landing.borrow_mut().insert(r, slots.clone());
            for i in before.into_iter().flatten() {
                s.unbind(i);
            }
            for i in slots {
                self.until(|s| s.room()).await?;
                match s.bind(i, BULK, true) {
                    Some(d) => landing.push(d),
                    None => return Err(s.broken().unwrap_or(RpcError::Closed)),
                }
            }
        }
        let tail = if remote.is_empty() && !landed {
            tail
        } else {
            &[]
        };
        let descs: Vec<Desc> = landing.into_iter().chain(remote.iter().copied()).collect();
        let pre = Prefix {
            landing: (descs.len() - remote.len()) as u8,
            remote: remote.len() as u8,
            landed,
            ..Prefix::default()
        };
        let (len, mut at) = (f.head.len() + tail.len(), 0);
        loop {
            let first = at == 0;
            let named = if first { &descs[..] } else { &[] };
            let n = (room - named.len() * DESC).min(len - at);
            // The frame's bytes from `at` on: the head's, then the
            // payload's.
            let from_head = f.head.len().saturating_sub(at).min(n);
            let head = &f.head[at.min(f.head.len())..][..from_head];
            let t = (at + from_head).saturating_sub(f.head.len());
            let rest = &tail[t.min(tail.len())..][..n - from_head];
            let short = PREFIX + named.len() * DESC + n <= s.max_inline;
            let slot = if short {
                None
            } else {
                Some(self.slot().await?)
            };
            if let Err(e) = self.until(|s| s.credits.get() > 0 && s.room()).await {
                if let Some(i) = slot {
                    s.side.tx.give(i);
                }
                return Err(e);
            }
            s.credits.set(s.credits.get() - 1);
            let pre = if first { pre } else { Prefix::default() };
            s.chunk(pre, named, (head, rest), slot);
            at += n;
            if at >= len {
                return Ok(());
            }
        }
    }
}

impl crate::transport::Transport for Verbs {
    async fn write_from(&self, mut rx: Receiver<Frame>) {
        let s = &self.0;
        loop {
            // The next frame, or the session's end: a writer with nothing
            // to send learns of it too.
            let f = {
                let mut next = std::pin::pin!(rx.recv());
                poll_fn(|cx| {
                    if s.broken().is_some() {
                        return Poll::Ready(None);
                    }
                    s.writer.set(Some(cx.waker().clone()));
                    next.as_mut().poll(cx)
                })
                .await
            };
            let Some(f) = f else {
                return;
            };
            if let Some(flushed) = f.flushed {
                // Everything before it was handed to the device.
                let _ = flushed.send(());
                continue;
            }
            // A frame with a large payload: how long it waited to be
            // sent, and how long sending it takes ([`stage`]). A caller's
            // is a request, an answerer's an answer.
            let (queued, sent) = if s.caller {
                (Stage::LendQueue, Stage::LendSend)
            } else {
                (Stage::NodeQueue, Stage::NodeSend)
            };
            stage::add(queued, f.born);
            let sending = f.born.map(|_| Instant::now());
            if self.send(&f).await.is_err() {
                return self.shutdown();
            }
            stage::add(sent, sending);
            if let Some(c) = &self.0.counter {
                c.sent(f.len());
            }
        }
    }

    async fn read_frame(&self) -> Result<(Header, Msg, Vec<u8>), RpcError> {
        let (h, msg, p) = self.next().await?;
        Ok((
            h,
            msg,
            match p {
                Got::Vec(p) => p,
                Got::Aligned(p) => p.into_vec(),
            },
        ))
    }

    async fn read_request(&self) -> Result<(Header, Msg, IoBuf), RpcError> {
        let (h, msg, p) = self.next().await?;
        Ok((
            h,
            msg,
            match p {
                Got::Vec(p) => p.into(),
                Got::Aligned(p) => p,
            },
        ))
    }

    fn shutdown(&self) {
        self.0.fail(RpcError::Closed);
        let _ = self.0.tcp.shutdown();
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.tcp.local_addr()
    }

    fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.0.tcp.peer_addr()
    }
}

/// What tests look at.
#[cfg(test)]
pub(crate) mod probe {
    use super::*;

    /// Held by a test for as long as it uses the port: the device's
    /// counters are the port's, not a test's.
    pub(crate) static PORT: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// The device's counters of what must not happen on a session:
    /// receiver-not-ready, packets out of sequence or lost, requests
    /// sent again, acknowledgements timed out. By the names mlx5 has,
    /// then those the kernel's RoCE in software has.
    pub(crate) fn faults(dev: &str) -> [u64; 9] {
        [
            "rnr_nak_retry_err",
            "out_of_sequence",
            "packet_seq_err",
            "duplicate_request",
            "local_ack_timeout_err",
            "rcvd_rnr_err",
            "send_rnr_err",
            "out_of_seq_request",
            "rcvd_seq_err",
        ]
        .map(|c| {
            let path = format!("/sys/class/infiniband/{dev}/ports/1/hw_counters/{c}");
            std::fs::read_to_string(path)
                .ok()
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(0)
        })
    }

    /// What a side has when nothing is in use: chunk buffers, bulk
    /// buffers, and no receive buffer promised.
    pub(crate) const IDLE: (usize, usize, usize) = (TX_SLOTS, BULK_SLOTS, 0);

    /// A side's free chunk buffers, free bulk buffers and receive buffers
    /// promised, on this thread's use of `dev`.
    pub(crate) fn side(dev: (&str, u8), answers: bool) -> Option<(usize, usize, usize)> {
        let d = Device::get(dev.0, dev.1)?;
        let s = d.sides.borrow()[answers as usize].clone()?;
        Some((s.tx.spare(), s.bulk.spare(), s.promised.get()))
    }

    /// Queue pairs made and not yet connected on this thread's use of
    /// `dev`.
    pub(crate) fn pending(dev: (&str, u8)) -> usize {
        Device::get(dev.0, dev.1).map_or(0, |d| d.pending.get())
    }

    /// Says the device lets a queue pair have `reads` RDMA READs
    /// outstanding, and returns what it said before.
    pub(crate) fn set_reads(dev: (&str, u8), reads: usize) -> Option<usize> {
        Some(Device::get(dev.0, dev.1)?.reads.replace(reads))
    }

    /// Sessions and retired queue pairs on this thread's use of `dev`.
    pub(crate) fn sessions(dev: (&str, u8)) -> (usize, usize) {
        let Some(d) = Device::get(dev.0, dev.1) else {
            return (0, 0);
        };
        d.busy();
        (d.sessions.borrow().len(), d.retired.borrow().len())
    }

    /// The name of the last buffer of a side's chunk buffers or of its
    /// bulk buffers, under the key of their registration: what a peer
    /// would have to know to reach it as registered. The last, so no
    /// session of a test is using it.
    pub(crate) fn buffer_of(dev: (&str, u8), answers: bool, bulk: bool) -> Option<Desc> {
        let d = Device::get(dev.0, dev.1)?;
        let s = d.side(answers)?;
        let slots = if bulk { &s.bulk } else { &s.tx };
        let last = if bulk { BULK_SLOTS } else { TX_SLOTS } as u32 - 1;
        // SAFETY: the side's live registration.
        let rkey = unsafe { (*slots.mr).rkey };
        Some(slots.desc(last, 4096, rkey))
    }

    /// Whether a caller's side on `dev` lends through windows.
    pub(crate) fn lends(dev: (&str, u8)) -> bool {
        Device::get(dev.0, dev.1)
            .and_then(|d| d.side(false))
            .is_some_and(|s| s.lends())
    }

    thread_local! {
        /// Set by a test before its thread's first session: its callers
        /// get no windows, as on a device that has none.
        pub(crate) static WINDOWLESS: Cell<bool> = const { Cell::new(false) };
    }

    /// Whether a side on this thread's use of `dev` registered the
    /// payload region. None if the side isn't made.
    pub(crate) fn registered(dev: (&str, u8), answers: bool) -> Option<bool> {
        let d = Device::get(dev.0, dev.1)?;
        let s = d.sides.borrow()[answers as usize].clone()?;
        Some(s.region.is_some())
    }

    /// Fills the buffer `at` names, on this host, with `byte`.
    pub(crate) fn fill(at: Desc, byte: u8) {
        // SAFETY: `at` names a buffer of this thread's device
        // ([`buffer_of`]), registered and not in use by a session.
        unsafe { std::ptr::write_bytes(at.addr as *mut u8, byte, at.len as usize) };
    }

    /// Whether the buffer `at` names holds `byte` all through.
    pub(crate) fn holds(at: Desc, byte: u8) -> bool {
        // SAFETY: as in `fill`.
        unsafe { std::slice::from_raw_parts(at.addr as *const u8, at.len as usize) }
            .iter()
            .all(|b| *b == byte)
    }

    /// The GID at `index` of the table of `dev`'s port, as this
    /// thread's use of the device has it.
    pub(crate) fn gid_at(dev: (&str, u8), index: u8) -> Option<u128> {
        Device::get(dev.0, dev.1)?.gid_at(index)
    }

    /// The kind of the entry at `index` of the GID table of `dev`'s
    /// port, as sysfs has it.
    pub(crate) fn gid_kind(dev: (&str, u8), index: u8) -> String {
        let dir = port_dir(Path::new(SYSFS), dev.0, dev.1);
        std::fs::read_to_string(dir.join(format!("gid_attrs/types/{index}")))
            .unwrap_or_default()
            .trim()
            .to_string()
    }

    impl Verbs {
        /// How the device says this end's queue pair reaches its peer:
        /// whether by GID, and then from which entry of its port's
        /// table and to which GID.
        pub(crate) fn route(&self) -> (bool, u8, u128) {
            let s = &self.0;
            // SAFETY: zeroes are valid attribute structures to fill in.
            let (mut a, mut init): (sys::ibv_qp_attr, sys::ibv_qp_init_attr) =
                unsafe { (std::mem::zeroed(), std::mem::zeroed()) };
            // SAFETY: the session's live queue pair and two structures
            // of the library's layout, which it fills.
            let r = unsafe { (s.dev.lib.query_qp)(s.qp, &mut a, sys::IBV_QP_AV, &mut init) };
            assert_eq!(r, 0, "ibv_query_qp");
            let grh = a.ah_attr.grh;
            (
                a.ah_attr.is_global != 0,
                grh.sgid_index,
                u128::from_be_bytes(grh.dgid.raw),
            )
        }

        /// The path MTU the device says this end's queue pair uses, in
        /// bytes.
        pub(crate) fn path_mtu(&self) -> Option<u16> {
            let s = &self.0;
            // SAFETY: zeroes are valid attribute structures to fill in.
            let (mut a, mut init): (sys::ibv_qp_attr, sys::ibv_qp_init_attr) =
                unsafe { (std::mem::zeroed(), std::mem::zeroed()) };
            // SAFETY: the session's live queue pair and two structures
            // of the library's layout, which it fills.
            let r = unsafe { (s.dev.lib.query_qp)(s.qp, &mut a, sys::IBV_QP_PATH_MTU, &mut init) };
            assert_eq!(r, 0, "ibv_query_qp");
            mtu_bytes(a.path_mtu)
        }

        /// The IP traffic class (the DSCP value and two bits below it)
        /// the device says this end's queue pair sends with.
        pub(crate) fn traffic_class(&self) -> u8 {
            let s = &self.0;
            // SAFETY: zeroes are valid attribute structures to fill in.
            let (mut a, mut init): (sys::ibv_qp_attr, sys::ibv_qp_init_attr) =
                unsafe { (std::mem::zeroed(), std::mem::zeroed()) };
            // SAFETY: the session's live queue pair and two structures
            // of the library's layout, which it fills.
            let r = unsafe { (s.dev.lib.query_qp)(s.qp, &mut a, sys::IBV_QP_AV, &mut init) };
            assert_eq!(r, 0, "ibv_query_qp");
            a.ah_attr.grh.traffic_class
        }

        /// The service level the device says this end's queue pair
        /// sends with: on RoCE, its priority.
        pub(crate) fn service_level(&self) -> u8 {
            let s = &self.0;
            // SAFETY: zeroes are valid attribute structures to fill in.
            let (mut a, mut init): (sys::ibv_qp_attr, sys::ibv_qp_init_attr) =
                unsafe { (std::mem::zeroed(), std::mem::zeroed()) };
            // SAFETY: the session's live queue pair and two structures
            // of the library's layout, which it fills.
            let r = unsafe { (s.dev.lib.query_qp)(s.qp, &mut a, sys::IBV_QP_AV, &mut init) };
            assert_eq!(r, 0, "ibv_query_qp");
            a.ah_attr.sl
        }

        /// A caller's end lends one of its bulk buffers to its answerer,
        /// as for a payload of `len` bytes, filled with `byte`: its name
        /// for the answerer. Given back when the session ends.
        pub(crate) fn lend_raw(&self, len: usize, byte: u8) -> Option<Desc> {
            let s = &self.0;
            let slot = s.side.bulk.take()?;
            s.lent.borrow_mut().push_back(slot);
            fill(s.side.bulk.desc(slot, len, 0), byte);
            s.bind(slot, len, false)
        }

        /// The caller's end is done with the buffer it lent first: its
        /// window is closed, as when the answerer says it read it.
        pub(crate) fn unlend_raw(&self) {
            let s = &self.0;
            if let Some(i) = s.lent.borrow_mut().pop_front() {
                s.unbind(i);
            }
        }

        /// Tries what no session does: this end reading `from` itself
        /// (RDMA READ), into a bulk buffer of its side, zeroed first.
        /// The buffer's name, to look at what came. The session breaks
        /// if the other end's device refuses, which is the point.
        pub(crate) fn read_raw(&self, from: Desc) -> Option<Desc> {
            let s = &self.0;
            let slot = s.side.bulk.take()?;
            let into = s.side.bulk.desc(slot, from.len as usize, 0);
            fill(into, 0);
            let to = (into.addr as *const u8, into.len as usize, s.side.bulk.lkey);
            s.post(
                sys::IBV_WR_RDMA_READ,
                to,
                Some(from),
                false,
                Held::Write(slot),
            )
            .then_some(into)
        }

        /// The same with an RDMA WRITE to `to`, of bytes that are all
        /// `byte`.
        pub(crate) fn write_raw(&self, to: Desc, byte: u8) -> bool {
            let s = &self.0;
            let Some(slot) = s.side.bulk.take() else {
                return false;
            };
            let from = s.side.bulk.desc(slot, to.len as usize, 0);
            fill(from, byte);
            let from = (from.addr as *const u8, from.len as usize, s.side.bulk.lkey);
            s.post(
                sys::IBV_WR_RDMA_WRITE,
                from,
                Some(to),
                false,
                Held::Write(slot),
            )
        }

        pub(crate) fn error(&self) -> Option<RpcError> {
            self.0.broken()
        }

        /// RDMA READs and WRITEs this end started.
        pub(crate) fn moved(&self) -> (u64, u64) {
            self.0.moved.get()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperstor_proto::encode_frame;

    fn plain() -> Prefix {
        Prefix::default()
    }

    /// Where a RoCE session's end is reached comes from the kernel's GID
    /// tables (the module's note): the RoCE v2 entry that holds its
    /// address, IPv4 or IPv6, on an Ethernet port that is up. Not the
    /// v1 entry for the same address, an entry of an InfiniBand port or
    /// of a port that is down, and nothing for an address no port has.
    #[test]
    fn a_roce_address_is_found_by_its_v2_gid() {
        let root = std::env::temp_dir().join(format!("hs-gids-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        // A port as sysfs shows it: its state, its link layer, and its
        // GID table, where an empty entry has no kind.
        let port = |dev: &str, n: u8, state: &str, layer: &str, gids: &[(&str, &str)]| {
            let dir = port_dir(&root, dev, n);
            std::fs::create_dir_all(dir.join("gids")).unwrap();
            std::fs::create_dir_all(dir.join("gid_attrs/types")).unwrap();
            std::fs::write(dir.join("state"), format!("{state}\n")).unwrap();
            std::fs::write(dir.join("link_layer"), format!("{layer}\n")).unwrap();
            for (at, (gid, kind)) in gids.iter().enumerate() {
                std::fs::write(dir.join(format!("gids/{at}")), format!("{gid}\n")).unwrap();
                if !kind.is_empty() {
                    let file = dir.join(format!("gid_attrs/types/{at}"));
                    std::fs::write(file, format!("{kind}\n")).unwrap();
                }
            }
            dir
        };
        let ip = |s: &str| s.parse::<IpAddr>().unwrap();
        let local = "fe80:0000:0000:0000:0000:5eff:fe00:5301";
        let v4 = "0000:0000:0000:0000:0000:ffff:c000:020a";
        let v6 = "2001:0db8:0000:0000:0000:0000:0000:0007";
        assert_eq!(gid_text(gid_of(ip("192.0.2.10"))), v4);
        assert_eq!(gid_text(gid_of(ip("2001:db8::7"))), v6);
        assert_eq!(gid_text(0), NO_GID);
        let (v1, v2) = ("IB/RoCE v1", "RoCE v2");
        // Each address twice, v1's entry before v2's, as mlx5 fills a
        // table; an address taken away leaves a hole.
        let table = [
            (local, v1),
            (local, v2),
            (NO_GID, ""),
            (v4, v1),
            (v4, v2),
            (v6, v1),
            (v6, v2),
            (NO_GID, ""),
        ];
        port("mlx5_0", 1, "4: ACTIVE", "InfiniBand", &[(v4, v2)]);
        port("mlx5_1", 1, "1: DOWN", "Ethernet", &[(v4, v2)]);
        let eth = port("mlx5_2", 1, "4: ACTIVE", "Ethernet", &table);
        // In software: one entry an address, all v2.
        let soft = port("rxe0", 1, "4: ACTIVE", "Ethernet", &[(local, v2)]);
        assert_eq!(fabric_at(&port_dir(&root, "mlx5_0", 1)), Some(Fabric::Ib));
        assert_eq!(fabric_at(&port_dir(&root, "mlx5_1", 1)), None);
        assert_eq!(fabric_at(&eth), Some(Fabric::Roce));
        let found = |a: &str| roce_of(&root, ip(a));
        assert_eq!(found("192.0.2.10"), Some(("mlx5_2".to_string(), 1, 4)));
        assert_eq!(found("::ffff:192.0.2.10"), found("192.0.2.10"));
        assert_eq!(found("2001:db8::7"), Some(("mlx5_2".to_string(), 1, 6)));
        assert_eq!(found("192.0.2.11"), None);
        assert_eq!(found("127.0.0.1"), None);
        // With no address named: an IPv4 one's entry first, else any.
        assert_eq!(roce_gid(&eth, None), Some(4));
        assert_eq!(roce_gid(&soft, None), Some(0));
        assert_eq!(roce_gid(&port_dir(&root, "mlx5_0", 1), Some(v6)), None);
        std::fs::remove_dir_all(&root).unwrap();
    }

    /// D577: where a session's own address has no GID (under glidex's
    /// RoCE uplinks the host address is on the OVS bridge's internal
    /// interface), it takes the first RoCE v2 GID in the network's
    /// subnet: not a v1 entry, not one of another subnet or of a port
    /// that is down or InfiniBand's, and IPv6 subnets as well as IPv4.
    /// D581: both ends come to the smaller path MTU, whichever has it;
    /// with a peer that says none, each keeps its own.
    #[test]
    fn both_ends_of_a_session_use_the_smaller_path_mtu() {
        assert_eq!(
            [0, 1, 2, 3, 4, 5, 6].map(mtu_bytes),
            [
                None,
                Some(256),
                Some(512),
                Some(1024),
                Some(2048),
                Some(4096),
                None
            ]
        );
        for a in 1..=5 {
            assert_eq!(path_mtu(a, None).unwrap(), a);
            for b in 1..=5 {
                let (at_a, at_b) = (path_mtu(a, mtu_bytes(b)), path_mtu(b, mtu_bytes(a)));
                assert_eq!(at_a.unwrap(), a.min(b));
                assert_eq!(at_b.unwrap(), a.min(b));
            }
        }
        for bad in [0, 1, 1500, 4095, 8192] {
            assert!(path_mtu(3, Some(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_session_takes_a_roce_v2_gid_in_its_networks_subnet() {
        let root = std::env::temp_dir().join(format!("hs-subnet-gids-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let port = |dev: &str, state: &str, layer: &str, gids: &[(&str, &str)]| {
            let dir = port_dir(&root, dev, 1);
            std::fs::create_dir_all(dir.join("gids")).unwrap();
            std::fs::create_dir_all(dir.join("gid_attrs/types")).unwrap();
            std::fs::write(dir.join("state"), format!("{state}\n")).unwrap();
            std::fs::write(dir.join("link_layer"), format!("{layer}\n")).unwrap();
            for (at, (gid, kind)) in gids.iter().enumerate() {
                std::fs::write(dir.join(format!("gids/{at}")), format!("{gid}\n")).unwrap();
                if !kind.is_empty() {
                    let file = dir.join(format!("gid_attrs/types/{at}"));
                    std::fs::write(file, format!("{kind}\n")).unwrap();
                }
            }
        };
        let ip = |s: &str| s.parse::<IpAddr>().unwrap();
        let text = |a: &str| gid_text(gid_of(ip(a)));
        let (v1, v2) = ("IB/RoCE v1", "RoCE v2");
        let (local, other, roce, six) = (
            text("fe80::5eff:fe00:5301"),
            text("203.0.113.9"),
            text("198.51.100.7"),
            text("2001:db8::7"),
        );
        // A bond's table, as on a host with a RoCE address on the
        // bridge over it: link-local entries, another subnet's, then
        // the RoCE address's, v1 before v2.
        port(
            "mlx5_bond_0",
            "4: ACTIVE",
            "Ethernet",
            &[
                (&local, v1),
                (&local, v2),
                (&other, v2),
                (NO_GID, ""),
                (&roce, v1),
                (&roce, v2),
                (&six, v2),
            ],
        );
        // Ports that never count: one that is down, and InfiniBand's.
        port("mlx5_0", "4: ACTIVE", "InfiniBand", &[(&roce, v2)]);
        port("mlx5_1", "1: DOWN", "Ethernet", &[(&roce, v2)]);
        let bond = Some(("mlx5_bond_0".to_string(), 1, 5));
        assert_eq!(roce_in(&root, ip("198.51.100.0"), 24), bond);
        assert_eq!(roce_in(&root, ip("198.51.100.7"), 32), bond);
        assert_eq!(roce_in(&root, ip("198.51.100.0"), 25), bond);
        assert_eq!(roce_in(&root, ip("198.51.100.128"), 25), None);
        assert_eq!(roce_in(&root, ip("192.0.2.0"), 24), None);
        assert_eq!(
            roce_in(&root, ip("2001:db8::"), 64),
            Some(("mlx5_bond_0".to_string(), 1, 6))
        );
        // IPv4 entries aren't in an IPv6 subnet, nor the other way.
        assert_eq!(
            roce_in(&root, ip("::"), 0),
            Some(("mlx5_bond_0".to_string(), 1, 1))
        );
        assert_eq!(
            roce_in(&root, ip("0.0.0.0"), 0),
            Some(("mlx5_bond_0".to_string(), 1, 2))
        );

        assert_eq!(gid_ip(&roce), Some(ip("198.51.100.7")));
        assert_eq!(gid_ip(&six), Some(ip("2001:db8::7")));
        assert_eq!(gid_ip(NO_GID), None);
        assert_eq!(gid_ip("not a gid"), None);
        assert!(in_net(ip("198.51.100.255"), ip("198.51.100.0"), 24));
        assert!(!in_net(ip("198.51.101.0"), ip("198.51.100.0"), 24));
        assert!(!in_net(ip("198.51.100.7"), ip("198.51.100.0"), 33));
        assert!(!in_net(ip("198.51.100.7"), ip("::"), 0));
        std::fs::remove_dir_all(&root).unwrap();
    }

    /// Tests move sessions on an InfiniBand port that is up, unasked,
    /// and on an Ethernet port only where `HS_TEST_RDMA_DEVICE` names
    /// its device: a network card may list RoCE v2 GIDs on a host where
    /// nothing can move a session on it. A device so named is the only
    /// one taken, and an Ethernet port of it needs a RoCE v2 GID.
    #[test]
    fn tests_take_an_ethernet_port_only_where_its_device_is_named() {
        let root = std::env::temp_dir().join(format!("hs-ports-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        // A port that is up, as sysfs shows it, with one GID.
        let port = |dev: &str, layer: &str, kind: &str| {
            let dir = port_dir(&root, dev, 1);
            std::fs::create_dir_all(dir.join("gids")).unwrap();
            std::fs::create_dir_all(dir.join("gid_attrs/types")).unwrap();
            std::fs::write(dir.join("state"), "4: ACTIVE\n").unwrap();
            std::fs::write(dir.join("link_layer"), format!("{layer}\n")).unwrap();
            let gid = "0000:0000:0000:0000:0000:ffff:c000:020a\n";
            std::fs::write(dir.join("gids/0"), gid).unwrap();
            std::fs::write(dir.join("gid_attrs/types/0"), format!("{kind}\n")).unwrap();
        };
        let at = |dev: &str| Some((dev.to_string(), 1));
        // A host whose only port is its network card's, with a RoCE v2
        // GID for its address.
        port("mlx5_1", "Ethernet", "RoCE v2");
        assert_eq!(port_among(&root, None), None);
        assert_eq!(port_among(&root, Some("mlx5_1")), at("mlx5_1"));
        assert_eq!(port_among(&root, Some("mlx5_0")), None);
        assert_eq!(port_among(&root, Some("")), None);
        // With an InfiniBand port too: that one, unasked.
        port("mlx5_0", "InfiniBand", "IB/RoCE v1");
        assert_eq!(port_among(&root, None), at("mlx5_0"));
        assert_eq!(port_among(&root, Some("mlx5_0")), at("mlx5_0"));
        assert_eq!(port_among(&root, Some("mlx5_1")), at("mlx5_1"));
        // An Ethernet port that speaks RoCE v1 alone moves none.
        port("mlx5_2", "Ethernet", "IB/RoCE v1");
        assert_eq!(port_among(&root, Some("mlx5_2")), None);
        std::fs::remove_dir_all(&root).unwrap();
    }

    /// A frame cut into chunks of any size comes back whole: its body
    /// and its payload, small in a vector and, on a storage node, large
    /// in a block-aligned buffer.
    #[test]
    fn chunks_are_put_back_into_their_frame() {
        let payload: Vec<u8> = (0..40_000u32).map(|i| (i % 251) as u8).collect();
        for (p, room, answers) in [
            (&payload[..], 16_888, true),
            (&payload[..], 1000, true),
            (&payload[..], 33, false),
            (&payload[..100], 16_888, true),
            (&payload[..0], 64, true),
        ] {
            let frame = encode_frame(7, &Msg::Ping, p);
            let mut asm = Assembler::new(answers, false);
            let mut got = None;
            let n = frame.len().div_ceil(room).max(1);
            for (i, c) in frame.chunks(room).enumerate() {
                let r = asm.push(&plain(), c).unwrap();
                assert_eq!(
                    r.is_some(),
                    i + 1 == n,
                    "the frame completes with its last chunk"
                );
                got = r;
            }
            let w = got.unwrap();
            assert_eq!((w.h.req, w.msg), (7, Msg::Ping));
            assert!(w.landing.is_empty());
            match w.payload {
                Carried::Chunks(Got::Vec(v)) => {
                    assert!(!answers || p.len() < OWN_READ);
                    assert_eq!(v, p);
                }
                Carried::Chunks(Got::Aligned(b)) => {
                    assert!(answers && p.len() >= OWN_READ);
                    assert_eq!(&b[..], p);
                    assert_eq!(b.as_ptr() as usize % 4096, 0);
                }
                _ => panic!("the payload was in the chunks"),
            }
            // And the next frame starts afresh.
            assert!(
                asm.push(&plain(), &encode_frame(8, &Msg::Pong, &[]))
                    .unwrap()
                    .is_some()
            );
        }
    }

    /// Chunks that can't be a frame's break the session rather than
    /// being guessed at.
    #[test]
    fn chunks_that_are_no_frame_are_refused() {
        let mut asm = Assembler::new(false, false);
        assert!(
            asm.push(&plain(), &[0; HEADER_LEN - 1]).is_err(),
            "a first chunk without the whole header"
        );
        let frame = encode_frame(1, &Msg::Ping, b"abc");
        let mut asm = Assembler::new(false, false);
        let mut long = frame.clone();
        long.push(0);
        assert!(
            asm.push(&plain(), &long).is_err(),
            "bytes past the frame's end"
        );
        let mut asm = Assembler::new(false, false);
        let mut bad = frame;
        bad[0] ^= 0xff;
        assert!(asm.push(&plain(), &bad).is_err(), "not a header");
    }

    /// A chunk's prefix and the buffers it names read back as written,
    /// and one from before buffers were named reads as naming none.
    #[test]
    fn a_prefix_and_its_named_buffers_read_back() {
        let pre = Prefix {
            grant: 70_000,
            read: 513,
            landing: 3,
            remote: 8,
            landed: false,
        };
        let mut b = [0u8; PREFIX];
        pre.put(&mut b);
        assert_eq!(Prefix::get(&b), pre);
        let landed = Prefix {
            landed: true,
            ..Prefix::default()
        };
        landed.put(&mut b);
        assert_eq!(Prefix::get(&b), landed);
        let mut old = [0u8; PREFIX];
        old[..4].copy_from_slice(&5u32.to_le_bytes());
        assert_eq!(
            Prefix::get(&old),
            Prefix {
                grant: 5,
                ..Prefix::default()
            }
        );
        let d = Desc {
            addr: 0x7f12_3456_789a_b000,
            len: 1 << 20,
            rkey: 0xdead_beef,
        };
        let mut b = [0u8; DESC];
        d.put(&mut b);
        assert_eq!(Desc::get(&b), d);
        // Only a chunk that says nothing but grants is free.
        assert!(
            !Prefix {
                grant: 3,
                ..Prefix::default()
            }
            .takes_credit(PREFIX)
        );
        assert!(
            Prefix {
                read: 1,
                ..Prefix::default()
            }
            .takes_credit(PREFIX)
        );
        assert!(Prefix::default().takes_credit(PREFIX + 1));
    }

    /// A frame's first chunk may name buffers: the answerer learns where
    /// the payload is and where the answer may go, with the payload's
    /// length checked against what was named.
    #[test]
    fn a_first_chunk_names_where_its_payload_is_and_where_the_answer_may_go() {
        let head = hyperstor_proto::encode_head(9, &Msg::Ping, 3 << 19, 0);
        let room = Desc {
            addr: 0x1000,
            len: BULK as u32,
            rkey: 1,
        };
        let pieces = [
            Desc {
                addr: 0x2000,
                len: BULK as u32,
                rkey: 2,
            },
            Desc {
                addr: 0x3000,
                len: 1 << 19,
                rkey: 2,
            },
        ];
        let mut chunk = Vec::new();
        for d in std::iter::once(&room).chain(&pieces) {
            let mut b = [0u8; DESC];
            d.put(&mut b);
            chunk.extend_from_slice(&b);
        }
        chunk.extend_from_slice(&head);
        let pre = Prefix {
            landing: 1,
            remote: 2,
            ..Prefix::default()
        };
        let w = Assembler::new(true, true)
            .push(&pre, &chunk)
            .unwrap()
            .expect("one chunk");
        assert_eq!(w.landing, [room]);
        assert!(matches!(w.payload, Carried::Remote(d) if d == pieces));
        // The wrong end, the wrong version, the wrong length, the wrong
        // place.
        assert!(
            Assembler::new(false, true).push(&pre, &chunk).is_err(),
            "a caller is named no buffers"
        );
        assert!(
            Assembler::new(true, false).push(&pre, &chunk).is_err(),
            "nor is an older peer"
        );
        let short = Prefix { remote: 1, ..pre };
        assert!(
            Assembler::new(true, true)
                .push(&short, &chunk[DESC..])
                .is_err(),
            "less named than the payload"
        );
        let landed = Prefix {
            landed: true,
            ..Prefix::default()
        };
        assert!(
            Assembler::new(true, true).push(&landed, &head).is_err(),
            "an answerer's payload isn't written"
        );
        let w = Assembler::new(false, true)
            .push(&landed, &head)
            .unwrap()
            .expect("one chunk");
        assert!(matches!(w.payload, Carried::Landed));
        let mut asm = Assembler::new(true, true);
        let two = encode_frame(1, &Msg::Ping, &[7; 100]);
        assert!(asm.push(&plain(), &two[..50]).unwrap().is_none());
        assert!(
            asm.push(&pre, &two[50..]).is_err(),
            "buffers named in the middle of a frame"
        );
    }
}
