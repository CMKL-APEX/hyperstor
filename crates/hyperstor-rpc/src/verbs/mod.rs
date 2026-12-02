//! The verbs transport: a session's frames on an RDMA queue pair
//! (13-protocol.md §13.2, D30).
//!
//! A session that started on TCP (`Hello`, TLS) moves here when both ends
//! say so (`StartRdma`, [`crate::Conn::open_data`],
//! [`crate::answer_start_rdma`]). Each end makes a reliable connected
//! queue pair on the device its end of the connection is on, and they
//! exchange queue pair numbers, addresses and what each will receive.
//! The connection stays open, idle: its end is the session's end.
//!
//! **Chunks.** A frame goes as one or more `SEND`s, its chunks, each at
//! most as large as a receive buffer of the peer. A chunk starts with
//! eight bytes: the credits it grants (below), and four reserved. A
//! frame's first chunk goes on with its header, which says how long the
//! frame is; a chunk carries bytes of one frame only, and a frame's
//! chunks follow each other. The receiver copies them together: bodies
//! and small payloads into vectors, a storage node's large payloads into
//! a block-aligned buffer (I343). Data by RDMA reads and writes, which
//! copy nothing, is the next step of HS6.
//!
//! **Credits.** Each end posts [`RECVS`] receive buffers and lets the
//! other have [`WINDOW`] chunks outstanding. Every chunk with bytes
//! takes one credit; the receiver grants it back once the buffer is
//! posted again, in the next chunk it sends, or in an empty one once
//! [`GRANT_AT`] have gathered. An empty chunk takes no credit and earns
//! none: at most `WINDOW / GRANT_AT` of them can be on their way, which
//! the buffers past the window are for. So a sender never finds the
//! receiver without a buffer (no receiver-not-ready retries, §13.2), and
//! neither end can stop the other by holding grants back.
//!
//! **Completions.** One completion queue for a reactor's sessions on a
//! device, polled by one task: while completions come, and for the
//! reactor's spin window after the last one, it polls and yields; then
//! it asks the device for an event and sleeps on the completion channel.
//!
//! **Not yet:** RoCE (addresses by GID), a shared receive queue (each
//! session has its own receive buffers, so a reactor takes at most
//! [`MAX_SESSIONS`] on a device and leaves the rest on TCP), traffic
//! classes, and the map's say in which sessions move (today:
//! `HS_RDMA=1`, for tests and measurements).

pub mod sys;

use crate::{Frame, Got, OWN_READ, RpcError, counter_of, traffic};
use hyperstor_codec::{AlignedBuf, IoBuf};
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
use std::ptr::null_mut;
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

/// A receive buffer: what a chunk may be at most. A frame with a payload
/// of 16 KiB (where payloads get a buffer of their own, I343) fits one.
pub const CHUNK: usize = (16 << 10) + 512;
/// A chunk's first bytes: credits granted (u32, little-endian), reserved.
const PREFIX: usize = 8;
/// The chunks with bytes an end lets the other have outstanding.
pub const WINDOW: u32 = 96;
/// Credits owed are granted in an empty chunk once this many gathered.
const GRANT_AT: u32 = 24;
/// Receive buffers posted: the window, the empty chunks that can be on
/// their way (`WINDOW / GRANT_AT`), and some to spare.
const RECVS: usize = 128;
/// Sends outstanding at most, each with a buffer of its own.
const SENDS: usize = 128;
/// One send in this many asks for a completion, which frees the buffers
/// of those before it.
const SIGNAL_EVERY: u64 = 16;
/// Chunks up to this size are copied into the send request itself (§13.2:
/// inline `SEND`s), if the device lets a queue pair have as much.
const INLINE: u32 = 256;
const CQ_ENTRIES: c_int = 16384;
/// Sessions a reactor has on one device at most: what their completions
/// can fill of the completion queue (`RECVS` and a signaled send in
/// `SIGNAL_EVERY` each), with room to spare.
pub const MAX_SESSIONS: usize = 96;
/// The mark of a receive in a request's id; a send's id is its number.
const RECV: u64 = 1 << 63;

// What the credit scheme rests on (the module's note).
const _: () = {
    // Every chunk with bytes and every empty one that can be on its way
    // has a buffer.
    assert!(WINDOW as usize + (WINDOW / GRANT_AT) as usize <= RECVS);
    // Once the send buffers are all taken, a signaled send is among
    // them, so they come free.
    assert!(SIGNAL_EVERY <= SENDS as u64);
    // The completion queue holds what its sessions can have there.
    assert!(MAX_SESSIONS * (RECVS + SENDS / SIGNAL_EVERY as usize + 1) <= CQ_ENTRIES as usize);
    // A payload that gets a buffer of its own fits a chunk with its
    // header and a body.
    assert!(PREFIX + HEADER_LEN + OWN_READ < CHUNK);
};

/// What an end tells the other to set the queue pair up
/// (`StartRdma`, `StartRdmaOk`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Params {
    pub qpn: u32,
    pub psn: u32,
    pub lid: u16,
    pub gid: u128,
    /// Chunks with bytes the other end may have outstanding.
    pub window: u32,
    /// The largest chunk the other end may send.
    pub chunk: u32,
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
            }
            | Msg::StartRdmaOk {
                qpn,
                psn,
                lid,
                gid,
                window,
                chunk,
            } => Some(Params {
                qpn,
                psn,
                lid,
                gid,
                window,
                chunk,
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
        } = *self;
        Msg::StartRdma {
            qpn,
            psn,
            lid,
            gid,
            window,
            chunk,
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
        } = *self;
        Msg::StartRdmaOk {
            qpn,
            psn,
            lid,
            gid,
            window,
            chunk,
        }
    }
}

static ENABLED: AtomicU8 = AtomicU8::new(0);

/// Whether sessions move to RDMA where they can: `HS_RDMA=1` in the
/// environment, unless [`set_enabled`] said otherwise. Until the map
/// lists each network's transports (§13.2), for tests and measurements.
pub fn enabled() -> bool {
    match ENABLED.load(Ordering::Relaxed) {
        0 => {
            let on = std::env::var_os("HS_RDMA").is_some_and(|v| v == "1");
            ENABLED.store(if on { 2 } else { 1 }, Ordering::Relaxed);
            on
        }
        v => v == 2,
    }
}

/// Turns [`enabled`] on or off for the process.
pub fn set_enabled(on: bool) {
    ENABLED.store(if on { 2 } else { 1 }, Ordering::Relaxed);
}

thread_local! {
    static FORCED: RefCell<Option<(String, u8)>> = const { RefCell::new(None) };
    static DEVICES: RefCell<HashMap<(String, u8), Rc<Device>>> = RefCell::new(HashMap::new());
}

/// Names the device and port this thread's sessions use, whatever
/// interface their connection is on (None: the connection's own again).
/// For tests over loopback.
pub fn use_device(dev: Option<(&str, u8)>) {
    FORCED.with(|f| *f.borrow_mut() = dev.map(|(n, p)| (n.to_string(), p)));
}

/// An InfiniBand port that is up on this host, if it has one: device
/// name and port number, from sysfs.
pub fn any_device() -> Option<(String, u8)> {
    for dev in std::fs::read_dir("/sys/class/infiniband").ok()?.flatten() {
        let Ok(ports) = std::fs::read_dir(dev.path().join("ports")) else {
            continue;
        };
        for port in ports.flatten() {
            let read = |f: &str| std::fs::read_to_string(port.path().join(f)).unwrap_or_default();
            if read("state").starts_with("4:")
                && read("link_layer").trim() == "InfiniBand"
                && let (Some(name), Some(n)) = (
                    dev.file_name().to_str(),
                    port.file_name().to_str().and_then(|p| p.parse().ok()),
                )
            {
                return Some((name.to_string(), n));
            }
        }
    }
    None
}

/// The interface that has address `ip`.
fn interface_of(ip: IpAddr) -> Option<String> {
    let mut list: *mut libc::ifaddrs = null_mut();
    // SAFETY: `getifaddrs` fills `list` with a list it allocates, freed
    // below.
    if unsafe { libc::getifaddrs(&mut list) } != 0 {
        return None;
    }
    let mut found = None;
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
        let has = unsafe {
            match i32::from((*e.ifa_addr).sa_family) {
                libc::AF_INET => {
                    let a = &*(e.ifa_addr as *const libc::sockaddr_in);
                    IpAddr::V4(Ipv4Addr::from(u32::from_be(a.sin_addr.s_addr))) == ip
                }
                libc::AF_INET6 => {
                    let a = &*(e.ifa_addr as *const libc::sockaddr_in6);
                    IpAddr::V6(Ipv6Addr::from(a.sin6_addr.s6_addr)) == ip
                }
                _ => false,
            }
        };
        if has {
            // SAFETY: `ifa_name` is the entry's NUL-terminated name.
            found = unsafe { CStr::from_ptr(e.ifa_name) }
                .to_str()
                .ok()
                .map(str::to_string);
            break;
        }
    }
    // SAFETY: the list `getifaddrs` gave, not used after this.
    unsafe { libc::freeifaddrs(list) };
    found
}

/// The device and port behind the interface that has `ip`, from sysfs
/// (an IPoIB interface's `device/infiniband` and `dev_port`).
fn device_of(ip: IpAddr) -> Option<(String, u8)> {
    let net = std::path::Path::new("/sys/class/net").join(interface_of(ip)?);
    let dev = std::fs::read_dir(net.join("device/infiniband"))
        .ok()?
        .flatten()
        .next()?;
    let port: u8 = std::fs::read_to_string(net.join("dev_port"))
        .ok()?
        .trim()
        .parse()
        .ok()?;
    Some((dev.file_name().to_str()?.to_string(), port.checked_add(1)?))
}

/// One reactor's use of a device's port: its context, protection domain
/// and completion queue, and the sessions whose completions come there.
struct Device {
    lib: &'static sys::Lib,
    ctx: *mut sys::ibv_context,
    pd: *mut sys::ibv_pd,
    chan: *mut sys::ibv_comp_channel,
    cq: *mut sys::ibv_cq,
    port: u8,
    lid: u16,
    gid: u128,
    mtu: u32,
    sessions: RefCell<HashMap<u32, Weak<Inner>>>,
    polling: Cell<bool>,
}

impl Drop for Device {
    fn drop(&mut self) {
        // SAFETY: each object was made by the library for this device and
        // is destroyed once, after the sessions that used it (they hold
        // the device), in the order the library asks: users first.
        unsafe {
            if !self.cq.is_null() {
                (self.lib.destroy_cq)(self.cq);
            }
            if !self.chan.is_null() {
                (self.lib.destroy_comp_channel)(self.chan);
            }
            if !self.pd.is_null() {
                (self.lib.dealloc_pd)(self.pd);
            }
            (self.lib.close_device)(self.ctx);
        }
    }
}

impl Device {
    /// This thread's use of `name`'s port `port`, opened at first use.
    /// None without the library or the device, or where the port isn't
    /// an InfiniBand port that is up.
    fn get(name: &str, port: u8) -> Option<Rc<Device>> {
        let key = (name.to_string(), port);
        if let Some(d) = DEVICES.with(|d| d.borrow().get(&key).cloned()) {
            return Some(d);
        }
        let d = Rc::new(Device::open(name, port)?);
        DEVICES.with(|m| m.borrow_mut().insert(key, d.clone()));
        Some(d)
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
        let mut ctx = null_mut();
        for i in 0..n.max(0) as usize {
            // SAFETY: `i` is within the list.
            let dev = unsafe { *list.add(i) };
            // SAFETY: a device's name is a NUL-terminated string the
            // library owns, read before the list is freed.
            let named = unsafe { CStr::from_ptr((lib.get_device_name)(dev)) };
            if named.to_bytes() == name.as_bytes() {
                // SAFETY: `dev` is a device of the list, not yet freed.
                ctx = unsafe { (lib.open_device)(dev) };
                break;
            }
        }
        // SAFETY: the list from above; an opened device stays usable.
        unsafe { (lib.free_device_list)(list) };
        if ctx.is_null() {
            return None;
        }
        // From here `d`'s drop releases what was made.
        let mut d = Device {
            lib,
            ctx,
            pd: null_mut(),
            chan: null_mut(),
            cq: null_mut(),
            port,
            lid: 0,
            gid: 0,
            mtu: 0,
            sessions: RefCell::new(HashMap::new()),
            polling: Cell::new(false),
        };
        // SAFETY: zeroes are a valid port attribute and GID to fill in.
        let mut attr: sys::ibv_port_attr = unsafe { std::mem::zeroed() };
        let mut gid = sys::ibv_gid { raw: [0; 16] };
        // SAFETY: an open context, and structures of the library's
        // layouts to fill.
        let ok = unsafe {
            (lib.query_port)(ctx, port, &mut attr) == 0
                && (lib.query_gid)(ctx, port, 0, &mut gid) == 0
        };
        if !ok
            || attr.state != sys::IBV_PORT_ACTIVE
            || attr.link_layer != sys::IBV_LINK_LAYER_INFINIBAND
        {
            return None;
        }
        d.lid = attr.lid;
        d.gid = u128::from_be_bytes(gid.raw);
        d.mtu = attr.active_mtu;
        // SAFETY: an open context; each result is checked before use, and
        // the descriptor is the channel's own.
        unsafe {
            d.pd = (lib.alloc_pd)(ctx);
            d.chan = (lib.create_comp_channel)(ctx);
            if d.pd.is_null() || d.chan.is_null() {
                return None;
            }
            // The poller reads events only after the descriptor is
            // readable, and must not block the reactor if one is gone.
            let fd = (*d.chan).fd;
            libc::fcntl(
                fd,
                libc::F_SETFL,
                libc::fcntl(fd, libc::F_GETFL) | libc::O_NONBLOCK,
            );
            d.cq = (lib.create_cq)(ctx, CQ_ENTRIES, null_mut(), d.chan, 0);
        }
        (!d.cq.is_null()).then_some(d)
    }

    /// Starts the task that polls the completion queue, unless it runs.
    /// It ends when the device has no session left.
    fn poll(self: &Rc<Self>) {
        if self.polling.replace(true) {
            return;
        }
        struct Polling(Rc<Device>);
        impl Drop for Polling {
            fn drop(&mut self) {
                self.0.polling.set(false);
            }
        }
        let me = Polling(self.clone());
        spawn(async move {
            let dev = &me.0;
            // SAFETY: zeroes are valid completions to overwrite.
            let mut wcs: [sys::ibv_wc; 32] = unsafe { std::mem::zeroed() };
            let mut last = Instant::now();
            loop {
                // SAFETY: the device's live queue, and room for 32.
                let n = unsafe { sys::poll_cq(dev.cq, 32, wcs.as_mut_ptr()) };
                if n < 0 {
                    return dev.fail_all("polling the completion queue failed");
                }
                if n > 0 {
                    for wc in &wcs[..n as usize] {
                        dev.completed(wc);
                    }
                    last = Instant::now();
                    yield_now().await;
                    continue;
                }
                dev.sessions
                    .borrow_mut()
                    .retain(|_, s| s.strong_count() > 0);
                if dev.sessions.borrow().is_empty() {
                    return;
                }
                // The reactor's spin window (I38, I457) is this poller's
                // too: a completion that comes within it is found here,
                // not after a sleep.
                let spin = Duration::from_nanos(hyperstor_reactor::stats().window_ns);
                if last.elapsed() < spin {
                    yield_now().await;
                    continue;
                }
                // Ask for an event, then look once more: a completion may
                // have come in between.
                // SAFETY: the device's live queue.
                if unsafe { sys::req_notify_cq(dev.cq, 0) } != 0 {
                    return dev.fail_all("asking for a completion event failed");
                }
                // SAFETY: as above.
                let n = unsafe { sys::poll_cq(dev.cq, 32, wcs.as_mut_ptr()) };
                if n > 0 {
                    for wc in &wcs[..n as usize] {
                        dev.completed(wc);
                    }
                    last = Instant::now();
                    continue;
                }
                // SAFETY: the channel lives as long as the device.
                let fd = unsafe { (*dev.chan).fd };
                if hyperstor_reactor::fd::readable(fd).await.is_err() {
                    return dev.fail_all("waiting on the completion channel failed");
                }
                let mut events = 0;
                let (mut cq, mut cx) = (null_mut(), null_mut());
                // SAFETY: the device's channel, which doesn't block; each
                // event read is acknowledged below, as the library asks
                // before the queue is destroyed.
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

    fn completed(&self, wc: &sys::ibv_wc) {
        // The session is taken out of the borrow before it is told: what
        // it does then may drop another session.
        let s = self
            .sessions
            .borrow()
            .get(&wc.qp_num)
            .and_then(Weak::upgrade);
        if let Some(s) = s {
            s.completed(wc);
        }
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

/// Registered memory: `n` buffers of [`CHUNK`] bytes.
struct Buffers {
    /// Owns the memory `ptr` points into.
    _mem: AlignedBuf,
    ptr: *mut u8,
    mr: *mut sys::ibv_mr,
    lkey: u32,
}

impl Buffers {
    fn new(dev: &Device, n: usize) -> Option<Buffers> {
        let mut mem = AlignedBuf::zeroed(n * CHUNK);
        let ptr = mem.as_mut_ptr();
        // SAFETY: the memory is `mem`'s allocation, which this structure
        // keeps for as long as it is registered.
        let mr = unsafe {
            (dev.lib.reg_mr)(
                dev.pd,
                ptr as *mut c_void,
                n * CHUNK,
                sys::IBV_ACCESS_LOCAL_WRITE,
            )
        };
        if mr.is_null() {
            return None;
        }
        // SAFETY: a registration the library just returned.
        let lkey = unsafe { (*mr).lkey };
        Some(Buffers {
            _mem: mem,
            ptr,
            mr,
            lkey,
        })
    }
}

/// Puts a frame's chunks back together.
pub(crate) struct Assembler {
    /// Large payloads go into a block-aligned buffer (a storage node's).
    aligned: bool,
    part: Option<Part>,
}

struct Part {
    h: Header,
    body: Vec<u8>,
    payload: Dest,
}

enum Dest {
    Vec(Vec<u8>),
    /// The buffer, and how much of it is written.
    Aligned(AlignedBuf, usize),
}

impl Assembler {
    pub(crate) fn new(aligned: bool) -> Assembler {
        Assembler {
            aligned,
            part: None,
        }
    }

    /// Takes a chunk's bytes (after its prefix). The frame, once the
    /// chunk completes it.
    pub(crate) fn push(&mut self, mut b: &[u8]) -> Result<Option<(Header, Msg, Got)>, RpcError> {
        if self.part.is_none() {
            let Some(head) = b.first_chunk::<HEADER_LEN>() else {
                return Err(RpcError::Protocol(
                    "a frame's first chunk is shorter than its header".into(),
                ));
            };
            let h = Header::decode(head)?;
            b = &b[HEADER_LEN..];
            let n = h.payload_len as usize;
            let payload = if self.aligned && n >= OWN_READ {
                // SAFETY: the frame is handed on only once all of its
                // payload's `n` bytes were written into the buffer; a
                // frame that never completes is dropped unread.
                Dest::Aligned(unsafe { AlignedBuf::for_receive(n) }, 0)
            } else {
                Dest::Vec(Vec::with_capacity(n))
            };
            let body = Vec::with_capacity(h.body_len as usize);
            self.part = Some(Part { h, body, payload });
        }
        let p = self.part.as_mut().expect("set above");
        let (body_len, n) = (p.h.body_len as usize, p.h.payload_len as usize);
        let take = (body_len - p.body.len()).min(b.len());
        p.body.extend_from_slice(&b[..take]);
        b = &b[take..];
        let filled = match &mut p.payload {
            Dest::Vec(v) => {
                let take = (n - v.len()).min(b.len());
                v.extend_from_slice(&b[..take]);
                b = &b[take..];
                v.len()
            }
            Dest::Aligned(buf, filled) => {
                let take = (n - *filled).min(b.len());
                // SAFETY: `filled + take` is within the buffer's `n`
                // bytes, and the chunk is other memory.
                unsafe {
                    std::ptr::copy_nonoverlapping(b.as_ptr(), buf.as_mut_ptr().add(*filled), take)
                };
                *filled += take;
                b = &b[take..];
                *filled
            }
        };
        if !b.is_empty() {
            return Err(RpcError::Protocol(
                "a chunk goes on past the end of its frame".into(),
            ));
        }
        if p.body.len() < body_len || filled < n {
            return Ok(None);
        }
        let p = self.part.take().expect("checked above");
        let msg = Msg::decode(p.h.kind, &p.body)?;
        let payload = match p.payload {
            Dest::Vec(v) => Got::Vec(v),
            Dest::Aligned(buf, _) => Got::Aligned(IoBuf::aligned(buf, n)),
        };
        Ok(Some((p.h, msg, payload)))
    }
}

/// How many chunks a frame of `len` bytes takes when a chunk carries
/// `room` of them.
pub(crate) fn chunks(len: usize, room: usize) -> usize {
    len.div_ceil(room).max(1)
}

/// A session's queue pair and what it sends and receives with.
struct Inner {
    dev: Rc<Device>,
    qp: *mut sys::ibv_qp,
    qpn: u32,
    psn: u32,
    /// The connection the session started on: its end is the session's.
    tcp: Rc<TcpStream>,
    counter: Option<Arc<traffic::Counter>>,
    tx: Buffers,
    rx: Buffers,
    max_inline: u32,
    /// The largest chunk the peer takes.
    chunk: Cell<usize>,
    /// Sends posted, and how many of them are known complete: a send's
    /// buffer is its number modulo [`SENDS`], free once it completed.
    posted: Cell<u64>,
    done: Cell<u64>,
    /// Chunks with bytes this end may still send.
    credits: Cell<u32>,
    /// Credits to grant the peer: its chunks whose buffers are posted
    /// again.
    owed: Cell<u32>,
    asm: RefCell<Assembler>,
    ready: RefCell<VecDeque<(Header, Msg, Got)>>,
    dead: RefCell<Option<RpcError>>,
    /// The session's frames go by the queue pair ([`connect`]): its end
    /// is then the connection's too.
    live: Cell<bool>,
    reader: Cell<Option<Waker>>,
    writer: Cell<Option<Waker>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        // A queue pair that was never connected leaves the session on
        // its connection.
        if self.live.get() {
            let _ = self.tcp.shutdown();
        }
        // SAFETY: the queue pair and the registrations are this
        // session's, released once; the queue pair first, so the device
        // no longer uses the memory when its registration goes.
        unsafe {
            (self.dev.lib.destroy_qp)(self.qp);
            (self.dev.lib.dereg_mr)(self.tx.mr);
            (self.dev.lib.dereg_mr)(self.rx.mr);
        }
    }
}

impl Inner {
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

    /// A send buffer is free.
    fn room(&self) -> bool {
        self.posted.get() - self.done.get() < SENDS as u64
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

    /// Posts receive buffer `i`.
    fn receive(&self, i: usize) -> bool {
        let mut sge = sys::ibv_sge {
            // SAFETY: buffer `i` of the `RECVS` registered ones.
            addr: unsafe { self.rx.ptr.add(i * CHUNK) } as u64,
            length: CHUNK as u32,
            lkey: self.rx.lkey,
        };
        let mut wr = sys::ibv_recv_wr {
            wr_id: RECV | i as u64,
            next: null_mut(),
            sg_list: &mut sge,
            num_sge: 1,
        };
        let mut bad = null_mut();
        // SAFETY: the session's live queue pair; the request and its
        // entry are read during the call only, and the buffer stays
        // registered for as long as the queue pair lives.
        unsafe { sys::post_recv(self.qp, &mut wr, &mut bad) == 0 }
    }

    /// Sends one chunk: the credits owed, and what `fill` writes of at
    /// most the peer's chunk (it returns how much). The caller checked
    /// [`Inner::room`].
    fn send(&self, fill: impl FnOnce(&mut [u8]) -> usize) {
        let seq = self.posted.get();
        // SAFETY: buffer `seq % SENDS` of the registered ones is free
        // (`room`): no send that uses it is outstanding, and nothing else
        // refers to it.
        let buf = unsafe {
            std::slice::from_raw_parts_mut(
                self.tx.ptr.add((seq % SENDS as u64) as usize * CHUNK),
                self.chunk.get(),
            )
        };
        buf[..4].copy_from_slice(&self.owed.replace(0).to_le_bytes());
        buf[4..PREFIX].fill(0);
        let len = PREFIX + fill(&mut buf[PREFIX..]);
        let mut sge = sys::ibv_sge {
            addr: buf.as_ptr() as u64,
            length: len as u32,
            lkey: self.tx.lkey,
        };
        // SAFETY: zeroes are a valid request to fill in.
        let mut wr: sys::ibv_send_wr = unsafe { std::mem::zeroed() };
        wr.wr_id = seq;
        wr.sg_list = &mut sge;
        wr.num_sge = 1;
        wr.opcode = sys::IBV_WR_SEND;
        if (seq + 1).is_multiple_of(SIGNAL_EVERY) {
            wr.send_flags |= sys::IBV_SEND_SIGNALED;
        }
        if len as u32 <= self.max_inline {
            wr.send_flags |= sys::IBV_SEND_INLINE;
        }
        let mut bad = null_mut();
        // SAFETY: the session's live queue pair; the request and its
        // entry are read during the call only; the buffer stays
        // registered, and unchanged until this send's completion frees
        // it.
        let r = unsafe { sys::post_send(self.qp, &mut wr, &mut bad) };
        if r != 0 {
            return self.fail(RpcError::Io(format!(
                "RDMA: send: {}",
                io::Error::from_raw_os_error(r)
            )));
        }
        self.posted.set(seq + 1);
    }

    /// Grants the credits owed in a chunk of their own, once enough
    /// gathered and nothing else carried them.
    fn grant(&self) {
        if self.owed.get() >= GRANT_AT && self.room() && self.dead.borrow().is_none() {
            self.send(|_| 0);
        }
    }

    fn completed(&self, wc: &sys::ibv_wc) {
        if wc.status != sys::IBV_WC_SUCCESS {
            return self.fail(RpcError::Io(format!(
                "RDMA: completion with status {}",
                wc.status
            )));
        }
        if wc.wr_id & RECV == 0 {
            // A signaled send: it and those before it are done.
            self.done.set(wc.wr_id + 1);
            Self::wake(&self.writer);
            return self.grant();
        }
        let (i, len) = ((wc.wr_id & !RECV) as usize, wc.byte_len as usize);
        if i >= RECVS || !(PREFIX..=CHUNK).contains(&len) {
            return self.fail(RpcError::Protocol("a chunk of no possible length".into()));
        }
        // SAFETY: receive buffer `i`, whose first `len` bytes the device
        // wrote; it isn't posted again until this read is over.
        let b = unsafe { std::slice::from_raw_parts(self.rx.ptr.add(i * CHUNK), len) };
        let granted = u32::from_le_bytes(b[..4].try_into().expect("four bytes"));
        if granted > 0 {
            self.credits.set(self.credits.get().saturating_add(granted));
            Self::wake(&self.writer);
        }
        if len > PREFIX {
            match self.asm.borrow_mut().push(&b[PREFIX..]) {
                Ok(Some(f)) => {
                    if let Some(c) = &self.counter {
                        c.received(HEADER_LEN + f.0.body_len as usize + f.0.payload_len as usize);
                    }
                    self.ready.borrow_mut().push_back(f);
                    Self::wake(&self.reader);
                }
                Ok(None) => {}
                Err(e) => return self.fail(e),
            }
            self.owed.set(self.owed.get() + 1);
        }
        if !self.receive(i) {
            return self.fail(RpcError::Io("RDMA: posting a receive buffer failed".into()));
        }
        self.grant();
    }
}

/// A queue pair made and waiting for the peer's [`Params`].
pub struct Pending(Rc<Inner>);

/// The verbs transport of a session. Cheap to clone; all clones are the
/// one session.
#[derive(Clone)]
pub struct Verbs(Rc<Inner>);

/// Makes a queue pair for the session that started on `tcp`, on the
/// device this end of `tcp` is on, and says what to tell the peer. None
/// where the session stays on TCP: RDMA isn't [`enabled`], the address
/// isn't on an InfiniBand port that is up, the host has no rdma-core, or
/// the reactor has [`MAX_SESSIONS`] there already. `aligned`: this end
/// is a storage node's, whose large payloads land block-aligned.
pub fn prepare(tcp: &Rc<TcpStream>, aligned: bool) -> Option<(Pending, Params)> {
    if !enabled() {
        return None;
    }
    let (name, port) = match FORCED.with(|f| f.borrow().clone()) {
        Some(d) => d,
        None => device_of(tcp.local_addr().ok()?.ip())?,
    };
    let dev = Device::get(&name, port)?;
    if dev.sessions.borrow().len() >= MAX_SESSIONS {
        return None;
    }
    let (tx, rx) = (Buffers::new(&dev, SENDS)?, Buffers::new(&dev, RECVS)?);
    let mut init = sys::ibv_qp_init_attr {
        qp_context: null_mut(),
        send_cq: dev.cq,
        recv_cq: dev.cq,
        srq: null_mut(),
        cap: sys::ibv_qp_cap {
            max_send_wr: SENDS as u32,
            max_recv_wr: RECVS as u32,
            max_send_sge: 1,
            max_recv_sge: 1,
            max_inline_data: INLINE,
        },
        qp_type: sys::IBV_QPT_RC,
        sq_sig_all: 0,
    };
    // SAFETY: the device's protection domain and queue, and an attribute
    // structure of the library's layout, which it updates.
    let qp = unsafe { (dev.lib.create_qp)(dev.pd, &mut init) };
    if qp.is_null() {
        // SAFETY: the registrations just made, used by nothing.
        unsafe {
            (dev.lib.dereg_mr)(tx.mr);
            (dev.lib.dereg_mr)(rx.mr);
        }
        return None;
    }
    // SAFETY: the queue pair the library just returned.
    let qpn = unsafe { (*qp).qp_num };
    // Any start will do; this one differs between sessions.
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    let psn = (qpn ^ now.map_or(0, |d| d.subsec_nanos()) ^ std::process::id()) & 0xff_ffff;
    let s = Rc::new(Inner {
        dev: dev.clone(),
        qp,
        qpn,
        psn,
        tcp: tcp.clone(),
        counter: counter_of(tcp),
        tx,
        rx,
        max_inline: init.cap.max_inline_data.min(INLINE),
        chunk: Cell::new(CHUNK),
        posted: Cell::new(0),
        done: Cell::new(0),
        credits: Cell::new(0),
        owed: Cell::new(0),
        asm: RefCell::new(Assembler::new(aligned)),
        ready: RefCell::new(VecDeque::new()),
        dead: RefCell::new(None),
        live: Cell::new(false),
        reader: Cell::new(None),
        writer: Cell::new(None),
    });
    // SAFETY: zeroes are a valid attribute structure to fill in.
    let mut a: sys::ibv_qp_attr = unsafe { std::mem::zeroed() };
    a.qp_state = sys::IBV_QPS_INIT;
    a.port_num = dev.port;
    let mask =
        sys::IBV_QP_STATE | sys::IBV_QP_PKEY_INDEX | sys::IBV_QP_PORT | sys::IBV_QP_ACCESS_FLAGS;
    s.modify(&mut a, mask, "INIT").ok()?;
    // A queue pair may be given its receives before it is connected, so
    // the peer's first chunk finds one.
    if !(0..RECVS).all(|i| s.receive(i)) {
        return None;
    }
    let mine = Params {
        qpn,
        psn,
        lid: dev.lid,
        gid: dev.gid,
        window: WINDOW,
        chunk: CHUNK as u32,
    };
    Some((Pending(s), mine))
}

/// Connects a prepared queue pair to the peer's and starts the session's
/// tasks. From here the session's frames go by it.
pub fn connect(p: Pending, peer: &Params) -> Result<Verbs, RpcError> {
    let s = p.0;
    if (peer.chunk as usize) < PREFIX + HEADER_LEN + 1 || peer.window == 0 {
        return Err(RpcError::Protocol(
            "RDMA: the peer takes no chunk a frame could start in".into(),
        ));
    }
    s.chunk.set((peer.chunk as usize).min(CHUNK));
    s.credits.set(peer.window);
    // SAFETY: zeroes are a valid attribute structure to fill in.
    let mut a: sys::ibv_qp_attr = unsafe { std::mem::zeroed() };
    a.qp_state = sys::IBV_QPS_RTR;
    a.path_mtu = s.dev.mtu;
    a.dest_qp_num = peer.qpn;
    a.rq_psn = peer.psn & 0xff_ffff;
    a.max_dest_rd_atomic = 1;
    a.min_rnr_timer = 12;
    a.ah_attr.dlid = peer.lid;
    a.ah_attr.port_num = s.dev.port;
    let mask = sys::IBV_QP_STATE
        | sys::IBV_QP_AV
        | sys::IBV_QP_PATH_MTU
        | sys::IBV_QP_DEST_QPN
        | sys::IBV_QP_RQ_PSN
        | sys::IBV_QP_MAX_DEST_RD_ATOMIC
        | sys::IBV_QP_MIN_RNR_TIMER;
    s.modify(&mut a, mask, "RTR")?;
    // SAFETY: as above.
    let mut a: sys::ibv_qp_attr = unsafe { std::mem::zeroed() };
    a.qp_state = sys::IBV_QPS_RTS;
    a.timeout = 14;
    a.retry_cnt = 7;
    a.rnr_retry = 7;
    a.sq_psn = s.psn;
    a.max_rd_atomic = 1;
    let mask = sys::IBV_QP_STATE
        | sys::IBV_QP_TIMEOUT
        | sys::IBV_QP_RETRY_CNT
        | sys::IBV_QP_RNR_RETRY
        | sys::IBV_QP_SQ_PSN
        | sys::IBV_QP_MAX_QP_RD_ATOMIC;
    s.modify(&mut a, mask, "RTS")?;
    s.live.set(true);
    s.dev.sessions.borrow_mut().insert(s.qpn, Rc::downgrade(&s));
    s.dev.poll();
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
    /// The next frame, or what broke the session.
    async fn next(&self) -> Result<(Header, Msg, Got), RpcError> {
        let s = &self.0;
        poll_fn(|cx| {
            if let Some(f) = s.ready.borrow_mut().pop_front() {
                return Poll::Ready(Ok(f));
            }
            if let Some(e) = s.broken() {
                return Poll::Ready(Err(e));
            }
            s.reader.set(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await
    }

    /// Waits for a credit and a free send buffer.
    async fn may_send(&self) -> Result<(), RpcError> {
        let s = &self.0;
        poll_fn(|cx| {
            if let Some(e) = s.broken() {
                return Poll::Ready(Err(e));
            }
            if s.credits.get() > 0 && s.room() {
                return Poll::Ready(Ok(()));
            }
            s.writer.set(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await
    }
}

impl crate::transport::Transport for Verbs {
    async fn write_from(&self, mut rx: Receiver<Frame>) {
        let s = &self.0;
        while let Some(f) = rx.recv().await {
            if let Some(flushed) = f.flushed {
                // Every chunk before it was handed to the device.
                let _ = flushed.send(());
                continue;
            }
            let tail = f.tail.as_ref().map_or(&[][..], |t| &t[..]);
            let (len, mut at) = (f.head.len() + tail.len(), 0);
            for _ in 0..chunks(len, s.chunk.get() - PREFIX) {
                if self.may_send().await.is_err() {
                    return self.shutdown();
                }
                s.credits.set(s.credits.get() - 1);
                s.send(|room| {
                    // The frame's bytes from `at` on: the head's, then
                    // the payload's.
                    let n = room.len().min(len - at);
                    let from_head = f.head.len().saturating_sub(at).min(n);
                    if from_head > 0 {
                        room[..from_head].copy_from_slice(&f.head[at..at + from_head]);
                    }
                    if n > from_head {
                        let t = at + from_head - f.head.len();
                        room[from_head..n].copy_from_slice(&tail[t..t + n - from_head]);
                    }
                    at += n;
                    n
                });
            }
            if let Some(c) = &s.counter {
                c.sent(len);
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

#[cfg(test)]
mod tests {
    use super::*;
    use hyperstor_proto::encode_frame;

    /// A frame cut into chunks of any size comes back whole: its body
    /// and its payload, small in a vector and, on a storage node, large
    /// in a block-aligned buffer.
    #[test]
    fn chunks_are_put_back_into_their_frame() {
        let payload: Vec<u8> = (0..40_000u32).map(|i| (i % 251) as u8).collect();
        for (p, room, aligned) in [
            (&payload[..], 16_888, true),
            (&payload[..], 1000, true),
            (&payload[..], 33, false),
            (&payload[..100], 16_888, true),
            (&payload[..0], 64, true),
        ] {
            let frame = encode_frame(7, &Msg::Ping, p);
            let mut asm = Assembler::new(aligned);
            let mut got = None;
            let n = chunks(frame.len(), room);
            for (i, c) in frame.chunks(room).enumerate() {
                let r = asm.push(c).unwrap();
                assert_eq!(
                    r.is_some(),
                    i + 1 == n,
                    "the frame completes with its last chunk"
                );
                got = r;
            }
            let (h, msg, g) = got.unwrap();
            assert_eq!((h.req, msg), (7, Msg::Ping));
            match g {
                Got::Vec(v) => {
                    assert!(!aligned || p.len() < OWN_READ);
                    assert_eq!(v, p);
                }
                Got::Aligned(b) => {
                    assert!(aligned && p.len() >= OWN_READ);
                    assert_eq!(&b[..], p);
                    assert_eq!(b.as_ptr() as usize % 4096, 0);
                }
            }
            // And the next frame starts afresh.
            assert!(
                asm.push(&encode_frame(8, &Msg::Pong, &[]))
                    .unwrap()
                    .is_some()
            );
        }
    }

    /// Chunks that can't be a frame's break the session rather than
    /// being guessed at.
    #[test]
    fn chunks_that_are_no_frame_are_refused() {
        let mut asm = Assembler::new(false);
        assert!(
            asm.push(&[0; HEADER_LEN - 1]).is_err(),
            "a first chunk without the whole header"
        );
        let frame = encode_frame(1, &Msg::Ping, b"abc");
        let mut asm = Assembler::new(false);
        let mut long = frame.clone();
        long.push(0);
        assert!(asm.push(&long).is_err(), "bytes past the frame's end");
        let mut asm = Assembler::new(false);
        let mut bad = frame;
        bad[0] ^= 0xff;
        assert!(asm.push(&bad).is_err(), "not a header");
    }

    #[test]
    fn a_frame_takes_the_chunks_its_bytes_need() {
        assert_eq!(chunks(0, 100), 1);
        assert_eq!(chunks(100, 100), 1);
        assert_eq!(chunks(101, 100), 2);
    }
}
