//! One vhost-user-blk connection: the frontend (Cloud Hypervisor or QEMU)
//! sets up guest memory and the virtqueues through `vhost`'s request
//! handler, and each enabled queue is served by a task on this reactor
//! (04-decisions.md D116): it waits on the queue's kick eventfd, takes the
//! chains the guest made available, does each request against the
//! attached volume, and signals the call eventfd when the guest wants it
//! (`EVENT_IDX`). Requests are tracked in the frontend's in-flight buffer
//! (D145, [`crate::inflight`]), so a restarted service runs again the
//! ones its last process took and never answered.
//!
//! A connection starts on the service's first reactor and moves, with
//! `vhost`'s handler, to its disk's reactor once the frontend's memory
//! table says where the guest's memory is (D292): [`serve_connection`]
//! answers [`Ended::Place`] and [`resume`] carries on there. Its rings
//! start only there, on the [`Disk`] that reactor holds. A guest whose
//! memory isn't bound to one node is placed again once the pages its
//! requests use show where its memory is ([`Watch`]): its rings stop
//! taking requests, those in flight finish, and it moves.
//!
//! A connection serves a disk or, for virtio-fs (H2e, [`crate::vfs`]), a
//! filesystem's mount ([`Dev`]): the rings, memory, in-flight buffer and
//! placement are the same; what a request does, the features and the
//! configuration are the device's.
//!
//! For a live migration (D349), the frontend gives a dirty-page log
//! ([`dirty`]) and turns `VHOST_F_LOG_ALL` on: every guest page a request
//! writes and the used ring's pages are marked. A ring stopped by
//! `GET_VRING_BASE` first finishes the requests it has in flight, so their
//! completions are on the used ring, and logged, before the frontend has
//! its state.
//!
//! A request still held when its ring stops, or its connection closes, is
//! given up ([`Ring::stopped`]): it is tried no more and leaves the
//! guest's memory alone (#847). What it already sent to the cluster can't
//! be called back, so the disk's next requests wait for it: a ring
//! started again in [`start`], a new connection in [`settled`].

#[path = "dirty.rs"]
pub mod dirty;

use crate::blk::{self, Bad, Request};
use crate::budget::Budget;
use crate::errors::{Errors, Failed};
use crate::inflight::Inflight;
use crate::metrics::Holds;
use dirty::DirtyLog;
use hyperstor_client::ClientError;
use hyperstor_client::volume::Attached;
use hyperstor_reactor::chan::{OneSender, oneshot};
use hyperstor_reactor::fd;
use hyperstor_reactor::time::sleep;
use std::cell::{Cell, RefCell};
use std::fs::File;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::rc::Rc;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use vhost::VhostUserMemoryRegionBase;
use vhost::vhost_user::message::{
    VhostTransferStateDirection, VhostTransferStatePhase, VhostUserConfigFlags, VhostUserInflight,
    VhostUserLog, VhostUserMemoryRegion, VhostUserProtocolFeatures, VhostUserShMemConfig,
    VhostUserSharedMsg, VhostUserSingleMemoryRegion, VhostUserVirtioFeatures,
    VhostUserVringAddrFlags, VhostUserVringState,
};
use vhost::vhost_user::{
    BackendReqHandler, Error as VError, GpuBackend, Result as VResult,
    VhostUserBackendReqHandlerMut,
};
use virtio_queue::{DescriptorChain, Queue, QueueT};
use vm_memory::{
    Address, Bytes, FileOffset, GuestAddress, GuestMemoryBackend, GuestMemoryMmap,
    GuestMemoryRegion, GuestRegionMmap, MmapRegion,
};

const WRITE_ZEROES: u32 = virtio_bindings::virtio_blk::VIRTIO_BLK_T_WRITE_ZEROES;
const DISCARD: u32 = virtio_bindings::virtio_blk::VIRTIO_BLK_T_DISCARD;

/// Descriptors per queue at most (the frontend picks the size, up to this).
pub const QUEUE_MAX: u16 = 1024;

/// A volume as a disk: what every connection to its socket serves.
pub struct Disk {
    pub volume: Rc<Attached>,
    /// What `GET_ID` returns (11-frontends.md §11.1: the glidex disk id).
    pub serial: String,
    /// Queues offered.
    pub queues: u16,
    /// Its rings are polled while busy, not woken by the guest (D293).
    pub poll: bool,
    pub locks: Locks,
    /// How long a write refused for space is held (04-decisions.md D183).
    pub hold: Duration,
    /// How long a request is held while the cluster can't serve it (no
    /// primary, no map service, nodes unreachable; D354).
    pub hold_outage: Duration,
    /// Writes held for space now.
    pub held: Cell<u32>,
    /// Requests held for an outage now.
    pub stalled: Cell<u32>,
    /// What its held requests wait on, while any are held (#419): for
    /// `ctl list`, so a hold is seen without reading the log.
    pub hold_now: RefCell<Option<Hold>>,
    /// The I/O errors its guest was answered (#805).
    pub errors: Arc<Mutex<Errors>>,
    /// Its holds, for the metrics (#809).
    pub holds: Arc<Mutex<Holds>>,
}

impl Disk {
    /// Answers `IOERR` for `op` of `len` bytes at `off`, logged and counted
    /// (#805): the only way a disk's request fails.
    fn failed(&self, op: &'static str, off: u64, len: u64, f: Failed) -> (u8, u32) {
        let id = self.volume.volume().id;
        crate::errors::note(id, &self.errors, op, (off, len), &f);
        (blk::S_IOERR, 1)
    }

    /// The answer to a request that wasn't served: none once its ring has
    /// stopped, which is no failure of the disk's.
    fn unserved(&self, op: &'static str, off: u64, len: u64, u: Unserved) -> Option<(u8, u32)> {
        match u {
            Unserved::Stopped => None,
            Unserved::Failed(f) => Some(self.failed(op, off, len, f)),
        }
    }
}

/// Why a request wasn't served.
enum Unserved {
    /// Its ring has stopped since: nobody waits for an answer.
    Stopped,
    Failed(Failed),
}

/// The ring a request was taken from, in the generation it was taken in.
pub(crate) struct Ring {
    shared: Shared,
    index: usize,
    generation: u64,
}

impl Ring {
    pub(crate) fn shared(&self) -> &Shared {
        &self.shared
    }

    /// Whether the ring has stopped since the request was taken. The
    /// guest's memory may be in other use from then on, and the frontend
    /// may have the request run again: looked at after every wait, before
    /// that memory is used or anything is sent. Rings stop on the reactor
    /// that serves their requests, so the answer holds until the next wait.
    pub(crate) fn stopped(&self) -> bool {
        lock(&self.shared).vrings[self.index].generation != self.generation
    }
}

/// What a connection's rings serve: a disk, or a filesystem's mount
/// (virtio-fs, H2e).
#[derive(Clone)]
pub enum Dev {
    Disk(Rc<Disk>),
    Fs(Rc<crate::vfs::FsDev>),
}

impl Dev {
    /// Its rings are polled while busy (D293); a filesystem's never.
    fn poll(&self) -> bool {
        match self {
            Dev::Disk(d) => d.poll,
            Dev::Fs(_) => false,
        }
    }
}

/// What a disk's held requests wait on (#419).
#[derive(Clone, Debug, PartialEq)]
pub struct Hold {
    /// `space` (a write refused for space, D183) or `outage` (the cluster
    /// can't serve it, D354).
    pub kind: &'static str,
    /// Since the first of them was held.
    pub since: Instant,
    /// The error the latest try met.
    pub cause: String,
}

/// Why a request is held.
#[derive(Clone, Copy, PartialEq)]
enum Why {
    /// A write refused for space (D183).
    Space,
    /// The cluster can't serve it now (D354).
    Outage,
}

impl Why {
    fn name(self) -> &'static str {
        match self {
            Why::Space => "space",
            Why::Outage => "outage",
        }
    }

    /// Its own of a volume's holds.
    fn of(self, h: &mut Holds) -> &mut crate::metrics::Hold {
        match self {
            Why::Space => &mut h.space,
            Why::Outage => &mut h.outage,
        }
    }
}

/// One request held: the first held, and the last let go, of each kind
/// are logged, not each one.
struct Holding<'a>(&'a Disk, Why);

impl<'a> Holding<'a> {
    /// The first request held of its kind logs why: the error it met
    /// (#419), as `cause`.
    fn new(disk: &'a Disk, why: Why, cause: &ClientError) -> Holding<'a> {
        let (count, limit, what) = match why {
            Why::Space => (
                &disk.held,
                disk.hold,
                "a write refused for space; holding writes",
            ),
            Why::Outage => (
                &disk.stalled,
                disk.hold_outage,
                "the cluster can't serve a request now; holding requests",
            ),
        };
        if count.get() == 0 {
            eprintln!(
                "hyperstor-vhost: volume {:032x}: {what} up to {} s ({cause})",
                disk.volume.volume().id,
                limit.as_secs()
            );
        }
        count.set(count.get() + 1);
        why.of(&mut disk.holds.lock().unwrap_or_else(|e| e.into_inner()))
            .begin(Instant::now());
        Holding(disk, why)
    }

    /// Records the error the latest try of a held request met, for
    /// `ctl list`; the hold's start stays the first request's.
    fn met(&self, cause: &ClientError) {
        let mut now = self.0.hold_now.borrow_mut();
        let since = match &*now {
            Some(h) if h.kind == self.1.name() => h.since,
            _ => Instant::now(),
        };
        *now = Some(Hold {
            kind: self.1.name(),
            since,
            cause: cause.to_string(),
        });
    }
}

impl Drop for Holding<'_> {
    fn drop(&mut self) {
        let d = self.0;
        let (count, what) = match self.1 {
            Why::Space => (&d.held, "no write held for space now"),
            Why::Outage => (&d.stalled, "no request held for an outage now"),
        };
        count.set(count.get() - 1);
        self.1
            .of(&mut d.holds.lock().unwrap_or_else(|e| e.into_inner()))
            .end(Instant::now());
        if count.get() == 0 {
            eprintln!(
                "hyperstor-vhost: volume {:032x}: {what}",
                d.volume.volume().id
            );
            if d.held.get() + d.stalled.get() == 0 {
                d.hold_now.replace(None);
            }
        }
    }
}

/// Why a failure is held, if it is: a write refused for space (D27), or a
/// request the cluster can't serve now (D354): no primary for its PG, the
/// client's tries used up, nodes or the map service unreachable, the PG
/// busy past the client's own wait (D296). A lost lease, a fence, a
/// blocklist, a bad checksum or a bad request fail at once.
fn why(e: &ClientError) -> Option<Why> {
    use hyperstor_proto::Code;
    match e {
        ClientError::Server {
            code: Code::NoSpace,
            ..
        } => Some(Why::Space),
        e if e.is_outage() => Some(Why::Outage),
        _ => None,
    }
}

/// Does a request, holding it while it fails for space (D183, writes) or
/// for an outage (D354): `attempt` is tried again every second, for up to
/// the disk's `hold` while refused for space and its `hold_outage` while
/// the cluster can't serve it, each counted from the first such failure.
/// Past either the guest sees `IOERR`: virtio-blk has no status for "no
/// space" or "try later". `attempt` answers `Err(None)` when the guest's
/// buffers can't be read, or when it found the ring stopped; it reads the
/// data from guest memory each time, which stays the guest's until the
/// request completes or its ring stops. Then it is tried no more (#847).
async fn held<T, F, Fut>(ring: &Ring, disk: &Disk, mut attempt: F) -> Result<T, Unserved>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, Option<ClientError>>>,
{
    let mut space: Option<Instant> = None;
    let mut outage: Option<Instant> = None;
    let mut holding: Option<Holding> = None;
    loop {
        if ring.stopped() {
            return Err(Unserved::Stopped);
        }
        let tried = attempt().await;
        if ring.stopped() {
            return Err(Unserved::Stopped);
        }
        let e = match tried {
            Ok(t) => return Ok(t),
            Err(None) => return Err(Unserved::Failed(Failed::guest_memory())),
            Err(Some(e)) => e,
        };
        let Some(w) = why(&e) else {
            let mut f = Failed::from(&e);
            if holding.is_some() {
                f.text = format!("held, then failed otherwise: {e}");
            }
            return Err(Unserved::Failed(f));
        };
        let (since, limit) = match w {
            Why::Space => (*space.get_or_insert_with(Instant::now), disk.hold),
            Why::Outage => (*outage.get_or_insert_with(Instant::now), disk.hold_outage),
        };
        let left = (since + limit).saturating_duration_since(Instant::now());
        if left.is_zero() {
            let mut f = Failed::from(&e);
            f.text = format!("held {} s: {e}", limit.as_secs());
            return Err(Unserved::Failed(f));
        }
        if holding.as_ref().is_none_or(|h| h.1 != w) {
            // The other kind let go first, so the logs pair up.
            drop(holding.take());
            holding = Some(Holding::new(disk, w, &e));
        }
        if let Some(h) = &holding {
            h.met(&e);
        }
        sleep(left.min(Duration::from_secs(1))).await;
    }
}

/// The volume blocks writes in flight cover. A write waits for those
/// overlapping its own, so the read-modify-write of a partial block
/// (512e, 04-decisions.md D126) never puts back data another write replaced
/// in between. Guests may reorder overlapping writes anyway; this only
/// keeps each one whole.
#[derive(Default)]
pub struct Locks {
    held: RefCell<Vec<(u64, u64)>>,
    waiting: RefCell<Vec<OneSender<()>>>,
}

impl Locks {
    async fn lock(&self, start: u64, end: u64) -> Held<'_> {
        loop {
            let busy = self
                .held
                .borrow()
                .iter()
                .any(|&(s, e)| s < end && start < e);
            if !busy {
                self.held.borrow_mut().push((start, end));
                return Held {
                    locks: self,
                    range: (start, end),
                };
            }
            let (tx, rx) = oneshot();
            self.waiting.borrow_mut().push(tx);
            rx.recv().await;
        }
    }
}

struct Held<'a> {
    locks: &'a Locks,
    range: (u64, u64),
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        let mut held = self.locks.held.borrow_mut();
        if let Some(i) = held.iter().position(|r| *r == self.range) {
            held.swap_remove(i);
        }
        drop(held);
        // Every waiter looks again; few writes overlap.
        for w in self.locks.waiting.take() {
            let _ = w.send(());
        }
    }
}

/// Reads bytes `off..off + len` (whole sectors) through the volume blocks
/// they are in.
async fn read_at(v: &Attached, off: u64, len: u64) -> Result<Vec<u8>, ClientError> {
    let (start, end) = blk::blocks(off, len);
    let mut data = v.read(start, end - start).await?;
    if start != off || end != off + len {
        let at = (off - start) as usize;
        data.drain(..at);
        data.truncate(len as usize);
    }
    Ok(data)
}

/// Writes `data` (whole sectors) at `off`: whole volume blocks as they
/// are; a partial block at either end read, merged and written with them.
/// `Err(None)`, with nothing sent, once `ring` has stopped.
async fn write_at(
    ring: &Ring,
    disk: &Disk,
    off: u64,
    data: Vec<u8>,
) -> Result<(), Option<ClientError>> {
    let v = &disk.volume;
    let len = data.len() as u64;
    let (start, end) = blk::blocks(off, len);
    let _held = disk.locks.lock(start, end).await;
    if ring.stopped() {
        return Err(None);
    }
    if start == off && end == off + len {
        return v.write(off, data).await.map_err(Some);
    }
    let block = blk::BLOCK as usize;
    let mut buf = vec![0u8; (end - start) as usize];
    if off != start {
        let b = v.read(start, blk::BLOCK).await.map_err(Some)?;
        buf[..block].copy_from_slice(&b);
    }
    if off + len != end && (off == start || end - start > blk::BLOCK) {
        let b = v.read(end - blk::BLOCK, blk::BLOCK).await.map_err(Some)?;
        let n = buf.len();
        buf[n - block..].copy_from_slice(&b);
    }
    if ring.stopped() {
        return Err(None);
    }
    let at = (off - start) as usize;
    buf[at..at + data.len()].copy_from_slice(&data);
    v.write(start, buf).await.map_err(Some)
}

type Mem = Arc<GuestMemoryMmap>;

struct Vring {
    queue: Queue,
    kick: Option<File>,
    call: Option<File>,
    enabled: bool,
    /// Bumped whenever the ring stops; a task serving an older generation
    /// ends, and its requests' completions are dropped.
    generation: u64,
    running: bool,
    /// Requests taken from this ring so far, for the in-flight buffer's
    /// order.
    counter: u64,
    /// Requests taken from this ring and not yet completed, which a stop
    /// by `GET_VRING_BASE` waits for (D349).
    taken: usize,
    /// Taking no more requests: a `GET_VRING_BASE` waits for those taken.
    stopping: bool,
    /// To start once the requests stopped rings left have ended
    /// ([`State::left`]).
    waiting: bool,
    /// The generation whose start ran the in-flight recovery (D145). A
    /// ring started again in the same generation, after a move's park
    /// (D292), keeps its place and runs nothing again: the requests it
    /// has taken are still running (#531).
    recovered: Option<u64>,
    /// Its available index is out of step with where requests are taken
    /// from ([`out_of_step`]): the ring stays stopped until the front end
    /// sets it up again, rather than spin its reactor.
    broken: bool,
    /// The used ring's guest address, and where its writes are logged
    /// (`VHOST_VRING_F_LOG`'s address; otherwise the ring's own).
    used_gpa: u64,
    log_used: Option<u64>,
}

pub(crate) struct State {
    /// The disk's volume, which each reactor's [`Disk`] for it is found
    /// by ([`local_disk`]); 0 for a filesystem's mount.
    volume: u128,
    /// The filesystem's mount it serves, by its name (virtio-fs, H2e;
    /// [`crate::vfs::local_fs`]); None for a disk.
    fs: Option<String>,
    /// The volume's size as the connection began, for the guest's
    /// configuration.
    size: u64,
    acked: u64,
    protocol: VhostUserProtocolFeatures,
    mem: Option<Mem>,
    regions: Vec<VhostUserMemoryRegion>,
    vrings: Vec<Vring>,
    /// The frontend's in-flight buffer, once it has given one.
    inflight: Option<Arc<Inflight>>,
    /// Whether the connection is on its disk's reactor (D292); until then
    /// no ring starts.
    placed: bool,
    /// The guest memory's policy, once the first memory table came and
    /// the connection is to be placed.
    place: Option<crate::numa::Policy>,
    /// Requests taken and not yet completed, which a move waits for.
    running: usize,
    /// Those of them whose ring has stopped since. One may have a write on
    /// its way to the cluster, so a disk's ring starts after them (#847).
    left: usize,
    /// Rings stopped taking requests for a move: their tasks end, and
    /// [`resume`] starts them again.
    parked: bool,
    /// For a guest whose memory isn't bound: where its pages are, until
    /// it is placed by them.
    watch: Option<Watch>,
    /// Bytes its requests may hold in buffers at once (I375).
    budget: Budget,
    /// The frontend's dirty-page log (`SET_LOG_BASE`, D349).
    log: Option<Arc<DirtyLog>>,
}

/// The guest pages a connection's requests used lately, to find the node
/// an unbound guest's memory is on (D292).
pub struct Watch {
    /// The node of the reactor serving the connection.
    node: Option<u32>,
    /// Host addresses of pages requests used, newest last.
    pages: std::collections::VecDeque<usize>,
    last: Instant,
}

/// Pages remembered for [`Watch`].
const WATCH_PAGES: usize = 256;
/// How often an unbound guest's pages are looked at.
pub const WATCH_EVERY: Duration = Duration::from_secs(1);
/// Pages that must be in memory before a node is chosen, and the share
/// of them it must hold.
const WATCH_MIN: usize = 32;

impl Watch {
    fn note(&mut self, mem: &GuestMemoryMmap, segs: &Segments) {
        for &(addr, len) in segs.readable.iter().chain(&segs.writable) {
            // Each page of the buffer, up to 64 of a large one.
            let Ok(p) = mem.get_slice(addr, len as usize) else {
                continue;
            };
            let start = p.ptr_guard().as_ptr() as usize;
            let end = start + len as usize;
            let mut page = start & !4095;
            for _ in 0..64 {
                if page >= end {
                    break;
                }
                if !self.pages.contains(&page) {
                    if self.pages.len() == WATCH_PAGES {
                        self.pages.pop_front();
                    }
                    self.pages.push_back(page);
                }
                page += 4096;
            }
        }
    }

    /// The node holding two thirds or more of the pages looked at, if it
    /// isn't this reactor's.
    fn elsewhere(&self) -> Option<u32> {
        let mut pages: Vec<usize> = self.pages.iter().copied().collect();
        pages.sort_unstable();
        pages.dedup();
        let (node, n, of) = crate::numa::majority(&crate::numa::nodes_of(&pages))?;
        (of >= WATCH_MIN && 3 * n >= 2 * of && Some(node) != self.node).then_some(node)
    }
}

/// A connection's state, which moves with it to its disk's reactor; only
/// one reactor uses it at a time.
pub(crate) type Shared = Arc<Mutex<State>>;

pub(crate) fn lock(s: &Shared) -> MutexGuard<'_, State> {
    s.lock().unwrap_or_else(|e| e.into_inner())
}

thread_local! {
    /// The disks this reactor serves, by volume: each holds its lease
    /// through this reactor's client (D291).
    static DISKS: RefCell<std::collections::HashMap<u128, Rc<Disk>>> = Default::default();
}

/// This reactor's disk for `volume`, if it holds it.
pub fn local_disk(volume: u128) -> Option<Rc<Disk>> {
    DISKS.with(|d| d.borrow().get(&volume).cloned())
}

/// Makes `disk` this reactor's for its volume.
pub fn hold_disk(disk: Rc<Disk>) {
    let v = disk.volume.volume().id;
    DISKS.with(|d| d.borrow_mut().insert(v, disk));
}

/// Every disk connection, by volume, on any reactor: for
/// [`wake_rings`]. Dropped connections leave dead entries, pruned as
/// connections are added.
static CONNECTIONS: Mutex<Vec<(u128, std::sync::Weak<Mutex<State>>)>> = Mutex::new(Vec::new());

fn note_connection(volume: u128, shared: &Shared) {
    let mut c = CONNECTIONS.lock().unwrap_or_else(|e| e.into_inner());
    c.retain(|(_, w)| w.strong_count() > 0);
    c.push((volume, Arc::downgrade(shared)));
}

/// Wakes every running ring of `volume`'s connections, which then looks
/// at its available ring once (#738). A migration's target sets its
/// rings up while the guest's memory is still being copied, so their
/// first look finds nothing. The requests the guest made available
/// before the switch arrive with its last memory, and their notification
/// went to the source; with `EVENT_IDX` the guest doesn't notify again
/// while it thinks the device has them. Called at the promotion, after
/// the guest resumed on the target (D381). A look that finds nothing
/// costs nothing.
pub fn wake_rings(volume: u128) {
    let conns: Vec<Shared> = CONNECTIONS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .filter(|(v, _)| *v == volume)
        .filter_map(|(_, w)| w.upgrade())
        .collect();
    for shared in conns {
        let s = lock(&shared);
        for v in s.vrings.iter().filter(|v| v.running) {
            if let Some(k) = &v.kick {
                kick(k);
            }
        }
    }
}

/// Waits until the requests `volume`'s closed connections left have ended
/// (#847), or `stopping`. One may have a write on its way to the cluster,
/// on whichever reactor served it, and that write must not land after one
/// the next connection is told is done. They end by themselves: held ones
/// at their next look at their ring, sent ones when the client answers or
/// gives up (30 s, D296).
pub async fn settled(volume: u128, stopping: &Cell<bool>) {
    let mut said = false;
    loop {
        let left: usize = CONNECTIONS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(v, _)| *v == volume)
            .filter_map(|(_, w)| w.upgrade())
            .map(|s| lock(&s).running)
            .sum();
        if left == 0 || stopping.get() {
            return;
        }
        if !said {
            said = true;
            eprintln!(
                "hyperstor-vhost: volume {volume:032x}: a new connection waits for {left} requests the last one left"
            );
        }
        sleep(Duration::from_millis(1)).await;
    }
}

/// Lets go of this reactor's disk for `volume`, returning it.
pub fn drop_disk(volume: u128) -> Option<Rc<Disk>> {
    DISKS.with(|d| d.borrow_mut().remove(&volume))
}

impl State {
    fn new(volume: u128, fs: Option<String>, size: u64, queues: u16) -> Self {
        let vrings = (0..queues)
            .map(|_| Vring {
                queue: Queue::new(QUEUE_MAX).expect("a valid queue size"),
                kick: None,
                call: None,
                enabled: false,
                generation: 0,
                running: false,
                counter: 0,
                taken: 0,
                stopping: false,
                waiting: false,
                recovered: None,
                broken: false,
                used_gpa: 0,
                log_used: None,
            })
            .collect();
        Self {
            volume,
            fs,
            size,
            acked: 0,
            protocol: VhostUserProtocolFeatures::empty(),
            mem: None,
            regions: Vec::new(),
            vrings,
            inflight: None,
            placed: false,
            place: None,
            running: 0,
            left: 0,
            parked: false,
            watch: None,
            budget: Budget::new(crate::budget::CONNECTION_BYTES),
            log: None,
        }
    }

    /// Bytes its requests may hold in buffers at once (I375).
    pub(crate) fn budget(&self) -> &Budget {
        &self.budget
    }

    /// What the connection serves, for the log.
    fn what(&self) -> String {
        match &self.fs {
            Some(name) => format!("filesystem mount {name}"),
            None => format!("volume {:032x}", self.volume),
        }
    }

    /// The device its rings serve on this reactor, if it holds it.
    fn dev(&self) -> Option<Dev> {
        match &self.fs {
            Some(name) => crate::vfs::local_fs(name).map(Dev::Fs),
            None => local_disk(self.volume).map(Dev::Disk),
        }
    }

    fn protocol_acked(&self) -> bool {
        self.acked & VhostUserVirtioFeatures::PROTOCOL_FEATURES.bits() != 0
    }

    /// The dirty-page log, while the frontend has logging on (D349).
    fn dirty(&self) -> Option<Arc<DirtyLog>> {
        (self.acked & VhostUserVirtioFeatures::LOG_ALL.bits() != 0)
            .then(|| self.log.clone())
            .flatten()
    }

    /// Marks ring `index`'s used ring as written, while logging: its
    /// elements, its index and, with `EVENT_IDX`, its `avail_event`.
    fn log_used(&self, index: usize) {
        if let Some(log) = self.dirty() {
            let v = &self.vrings[index];
            let len = 4 + 8 * v.queue.size() as u64 + 2;
            log.mark(v.log_used.unwrap_or(v.used_gpa), len);
        }
    }

    fn event_idx(&self) -> bool {
        self.acked & (1 << virtio_bindings::virtio_ring::VIRTIO_RING_F_EVENT_IDX) != 0
    }

    /// The frontend's addresses (its own virtual addresses) as guest
    /// physical ones.
    fn gpa(&self, va: u64) -> VResult<u64> {
        self.regions
            .iter()
            .find(|r| va >= r.user_addr && va - r.user_addr < r.memory_size)
            .map(|r| r.guest_phys_addr + (va - r.user_addr))
            .ok_or(VError::InvalidParam)
    }

    fn vring(&mut self, index: u32) -> VResult<&mut Vring> {
        self.vrings
            .get_mut(index as usize)
            .ok_or(VError::InvalidParam)
    }

    /// Stops ring `index`: its task ends at its next wake-up, which this
    /// causes by kicking it.
    fn stop(&mut self, index: usize) {
        let v = &mut self.vrings[index];
        v.generation += 1;
        v.stopping = false;
        v.waiting = false;
        v.broken = false;
        // Completions of the old generation are dropped (I161), and its
        // requests counted apart until they end.
        self.left += v.taken;
        v.taken = 0;
        if v.running {
            v.running = false;
            if let Some(k) = &v.kick {
                kick(k);
            }
        }
    }

    fn stop_all(&mut self) {
        for i in 0..self.vrings.len() {
            self.stop(i);
        }
    }
}

/// Writes 1 to an eventfd (a kick to wake our own task, or a call to the
/// guest). An eventfd write doesn't block unless the counter is about to
/// overflow, which a ring's notifications never reach.
fn kick(f: &File) {
    let one = 1u64.to_ne_bytes();
    // SAFETY: writes 8 bytes from a local array to an eventfd we hold open.
    unsafe { libc::write(f.as_raw_fd(), one.as_ptr().cast(), 8) };
}

/// Starts ring `index` if it can run: memory is set, it has a kick, it is
/// enabled (or the protocol features, which start rings disabled, weren't
/// negotiated), and it isn't running already. A disk's ring waits for the
/// requests stopped rings left: [`complete`] starts it after the last.
fn start(shared: &Shared, index: usize) {
    let mut s = lock(shared);
    let can = s.placed
        && !s.parked
        && s.mem.is_some()
        && (s.vrings[index].enabled || !s.protocol_acked());
    let event_idx = s.event_idx();
    let mem = s.mem.clone();
    // A filesystem's request can wait for as long as another holds a lock.
    let wait = s.left > 0 && s.fs.is_none();
    let v = &mut s.vrings[index];
    if !can || v.running || v.kick.is_none() {
        return;
    }
    v.waiting = wait;
    if wait {
        return;
    }
    let Some(mem) = mem else { return };
    v.queue.set_event_idx(event_idx);
    v.queue.set_ready(true);
    if !v.queue.is_valid(&*mem) {
        return;
    }
    // Requests a previous process took and never answered (D145): the
    // ring goes on after them, and they run again first.
    let mut again = Vec::new();
    // Requests the frontend's base passes over, unanswered (#826).
    let mut back = 0;
    if s.vrings[index].recovered != Some(s.vrings[index].generation) {
        let inflight = s.inflight.clone();
        let v = &mut s.vrings[index];
        v.recovered = Some(v.generation);
        let used = v
            .queue
            .used_idx(&*mem, std::sync::atomic::Ordering::Acquire)
            .map(|w| w.0)
            .ok();
        let record = inflight.and_then(|i| i.recover(index as u16, used.unwrap_or(0)));
        if let Some(r) = record {
            v.queue.set_next_avail(r.next_avail);
            v.queue.set_next_used(used.unwrap_or(0));
            v.counter = r.next_counter;
            again = r.heads;
        } else if let Some(used) = used {
            back = passed_over(v.queue.next_avail(), used, v.queue.size());
            if back > 0 {
                v.queue.set_next_avail(used);
                v.queue.set_next_used(used);
            }
        }
    }
    let what = s.what();
    let v = &mut s.vrings[index];
    if v.broken {
        return;
    }
    if let Some((avail, next)) = out_of_step(&v.queue, &mem) {
        // The in-flight record or the front end's base doesn't fit the
        // ring: serving it would find no request where it says there are
        // more, forever (I497).
        v.broken = true;
        drop(s);
        report_out_of_step(&what, index, avail, next);
        return;
    }
    let Some(dev) = s.dev() else {
        return;
    };
    // Each completes, answered or given back empty.
    s.running += again.len();
    let v = &mut s.vrings[index];
    v.taken += again.len();
    v.running = true;
    let generation = v.generation;
    let (table, size) = (GuestAddress(v.queue.desc_table()), v.queue.size());
    drop(s);
    if back > 0 {
        eprintln!(
            "hyperstor-vhost: {what}: ring {index} starts {back} unanswered requests before the frontend's index"
        );
    }
    for head in again {
        let ring = Ring {
            shared: shared.clone(),
            index,
            generation,
        };
        match chain_segments(&mem, table, size, head) {
            Some(segs) => {
                hyperstor_reactor::spawn(serve(ring, dev.clone(), mem.clone(), head, segs));
            }
            // Not a chain we can read: given back empty, as one can't be
            // answered.
            None => complete(&ring, &mem, head, 0),
        }
    }
    hyperstor_reactor::spawn(run(shared.clone(), dev, index, generation));
}

/// How many requests a ring would never answer if it started at `base`
/// with the used ring at `used`: those between the two, if they can be (at
/// most a ring of them).
///
/// A migration's target has no in-flight record of the source's, and
/// Cloud Hypervisor gives it the available index as its base unless the
/// backend offers `DEVICE_STATE`. Requests the source hadn't answered then
/// lie before the base: skipped, they never complete, and the used index
/// jumps over entries the guest reads as completions (#826). A stop
/// finishes the requests it took ([`finish_taken`]), so what follows the
/// used index wasn't taken, in the ring's order.
fn passed_over(base: u16, used: u16, size: u16) -> u16 {
    match base.wrapping_sub(used) {
        n if n <= size => n,
        _ => 0,
    }
}

/// The readable and writable parts of the chain at `head` of the
/// descriptor table at `table` (`size` entries), followed through an
/// indirect table: for requests run again after a restart, which the ring
/// no longer hands out.
fn chain_segments(
    mem: &GuestMemoryMmap,
    table: GuestAddress,
    size: u16,
    head: u16,
) -> Option<Segments> {
    use virtio_bindings::virtio_ring::{
        VRING_DESC_F_INDIRECT, VRING_DESC_F_NEXT, VRING_DESC_F_WRITE,
    };
    let mut segs = Segments {
        readable: Vec::new(),
        writable: Vec::new(),
    };
    let (mut table, mut size, mut i) = (table, size as u32, head as u32);
    let mut indirect = false;
    for _ in 0..1024 {
        if i >= size {
            return None;
        }
        let mut d = [0u8; 16];
        mem.read_slice(&mut d, table.checked_add(16 * i as u64)?)
            .ok()?;
        let addr = u64::from_le_bytes(d[0..8].try_into().ok()?);
        let len = u32::from_le_bytes(d[8..12].try_into().ok()?);
        let flags = u16::from_le_bytes(d[12..14].try_into().ok()?) as u32;
        let next = u16::from_le_bytes(d[14..16].try_into().ok()?) as u32;
        if flags & VRING_DESC_F_INDIRECT != 0 {
            if indirect || len % 16 != 0 || len == 0 {
                return None;
            }
            (table, size, i, indirect) = (GuestAddress(addr), len / 16, 0, true);
            continue;
        }
        if flags & VRING_DESC_F_WRITE != 0 {
            segs.writable.push((GuestAddress(addr), len));
        } else {
            segs.readable.push((GuestAddress(addr), len));
        }
        if flags & VRING_DESC_F_NEXT == 0 {
            return Some(segs);
        }
        i = next;
    }
    None
}

/// Serves ring `index` until it stops.
async fn run(shared: Shared, dev: Dev, index: usize, generation: u64) {
    let poll = dev.poll();
    let _polling = poll.then(Polling::new);
    let window = poll_window();
    let mut last = Instant::now();
    // Chains made available before the first kick are served at once.
    loop {
        let took = match drain(&shared, &dev, index, generation) {
            Drained::Stopped => return,
            Drained::Done(took) => took,
            Drained::More => {
                hyperstor_reactor::yield_now().await;
                continue;
            }
        };
        // D293: a polled ring looks again, its guest not notifying, while
        // requests are running and for a window after the last one.
        if poll {
            if took || lock(&shared).running > 0 {
                last = Instant::now();
            }
            if last.elapsed() < window {
                hyperstor_reactor::yield_now().await;
                continue;
            }
            // Quiet: the guest notifies again, unless one just came.
            if notify_again(&shared, index, generation) {
                continue;
            }
        }
        let fd = {
            let s = lock(&shared);
            let v = &s.vrings[index];
            match &v.kick {
                Some(k) if v.generation == generation => k.as_raw_fd(),
                _ => return,
            }
        };
        let (r, _) = fd::read(fd, vec![0; 8]).await;
        if r.is_err() || lock(&shared).vrings[index].generation != generation {
            return;
        }
    }
}

/// How long a polled ring (D293) keeps looking after it was last busy,
/// and its reactor's completion spin while it has one, in µs
/// (`--poll-us`).
static POLL_WINDOW_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(50);

/// Sets the polled rings' window (D293), for every reactor.
pub fn set_poll_window(d: Duration) {
    POLL_WINDOW_US.store(
        d.as_micros().max(1) as u64,
        std::sync::atomic::Ordering::Relaxed,
    );
}

pub(crate) fn poll_window() -> Duration {
    Duration::from_micros(POLL_WINDOW_US.load(std::sync::atomic::Ordering::Relaxed))
}

thread_local! {
    /// The rings this reactor polls (D293).
    static POLLING: Cell<usize> = const { Cell::new(0) };
}

/// Whether this reactor polls a ring (D293): its completion spin is on.
pub(crate) fn polling() -> bool {
    POLLING.with(|p| p.get() > 0)
}

/// A polled ring's task, counted on its reactor while it runs.
struct Polling;

impl Polling {
    fn new() -> Self {
        POLLING.with(|p| p.set(p.get() + 1));
        crate::reactors::set_spin();
        Polling
    }
}

impl Drop for Polling {
    fn drop(&mut self) {
        POLLING.with(|p| p.set(p.get() - 1));
        crate::reactors::set_spin();
    }
}

/// A polled ring going quiet lets its guest notify again. True if a
/// chain came meanwhile (look again), or the ring has stopped (the next
/// look ends the task).
fn notify_again(shared: &Shared, index: usize, generation: u64) -> bool {
    let mut s = lock(shared);
    let Some(mem) = s.mem.clone() else {
        return true;
    };
    let v = &mut s.vrings[index];
    let again = v.generation != generation || v.queue.enable_notification(&*mem).unwrap_or(true);
    s.log_used(index);
    again
}

/// Rounds [`drain`] takes before it lets its reactor run other tasks:
/// a guest adding requests as fast as they are taken can't hold it.
const DRAIN_ROUNDS: usize = 64;

/// Whether `q`'s available index is more than a ring ahead of where
/// requests are taken from (or behind it): its available ring then
/// can't be read (`virtio-queue` gives no chain), while
/// `enable_notification` keeps saying there are more. The available index
/// and where requests are taken from, if so.
fn out_of_step(q: &Queue, mem: &GuestMemoryMmap) -> Option<(u16, u16)> {
    let avail = q
        .avail_idx(mem, std::sync::atomic::Ordering::Acquire)
        .ok()?
        .0;
    let next = q.next_avail();
    (avail.wrapping_sub(next) > q.size()).then_some((avail, next))
}

fn report_out_of_step(what: &str, index: usize, avail: u16, next: u16) {
    eprintln!(
        "hyperstor-vhost: {what}: ring {index} is out of step (available index \
         {avail}, next to take {next}); it is stopped until the VM's front end sets it up \
         again (restart the VM)"
    );
}

/// What [`drain`] did.
enum Drained {
    /// The ring stopped, or is out of step: its task ends.
    Stopped,
    /// Whether it took any chain; nothing more is available.
    Done(bool),
    /// It took chains for [`DRAIN_ROUNDS`] rounds and more came: the task
    /// yields and drains again.
    More,
}

/// Takes every available chain and starts a task for each (D293: a polled
/// ring's guest is left not notifying). A ring whose available index is
/// out of step is stopped (I497).
fn drain(shared: &Shared, dev: &Dev, index: usize, generation: u64) -> Drained {
    let poll = dev.poll();
    let mut took = false;
    let mut rounds = 0;
    loop {
        rounds += 1;
        let mut s = lock(shared);
        let event_idx = s.event_idx();
        let Some(mem) = s.mem.clone() else {
            return Drained::Stopped;
        };
        let inflight = s.inflight.clone();
        // Parked for a move: [`resume`] starts the ring again there.
        if s.parked {
            return Drained::Stopped;
        }
        let v = &mut s.vrings[index];
        // Stopping (D349): the ring's task ends; those taken finish.
        if v.generation != generation || v.stopping || v.broken {
            return Drained::Stopped;
        }
        if event_idx || poll {
            let _ = v.queue.disable_notification(&*mem);
        }
        let mut chains = Vec::new();
        while let Some(c) = v.queue.pop_descriptor_chain(mem.clone()) {
            if let Some(inf) = &inflight {
                inf.take(index as u16, c.head_index(), v.counter);
            }
            v.counter += 1;
            chains.push(c);
        }
        if chains.is_empty()
            && let Some((avail, next)) = out_of_step(&v.queue, &mem)
        {
            v.broken = true;
            let what = s.what();
            drop(s);
            report_out_of_step(&what, index, avail, next);
            return Drained::Stopped;
        }
        // With EVENT_IDX, chains added while notifications were off are
        // seen here: go round again.
        let more = event_idx && !poll && v.queue.enable_notification(&*mem).unwrap_or(false);
        let taken: Vec<(u16, Segments)> = chains
            .iter()
            .map(|c| (c.head_index(), Segments::of(c)))
            .collect();
        s.running += taken.len();
        s.vrings[index].taken += taken.len();
        // Notifications turned off and on write the used ring's
        // `avail_event`.
        if event_idx || poll {
            s.log_used(index);
        }
        took |= !taken.is_empty();
        if let Some(w) = &mut s.watch {
            for (_, segs) in &taken {
                w.note(&mem, segs);
            }
        }
        drop(s);
        for (head, segs) in taken {
            let ring = Ring {
                shared: shared.clone(),
                index,
                generation,
            };
            hyperstor_reactor::spawn(serve(ring, dev.clone(), mem.clone(), head, segs));
        }
        if !more {
            return Drained::Done(took);
        }
        if rounds >= DRAIN_ROUNDS {
            return Drained::More;
        }
    }
}

/// A chain's readable and writable parts, as (guest address, length).
pub(crate) struct Segments {
    pub(crate) readable: Vec<(GuestAddress, u32)>,
    pub(crate) writable: Vec<(GuestAddress, u32)>,
}

impl Segments {
    fn of(chain: &DescriptorChain<Mem>) -> Self {
        let mut s = Segments {
            readable: Vec::new(),
            writable: Vec::new(),
        };
        for d in chain.clone() {
            if d.is_write_only() {
                s.writable.push((d.addr(), d.len()));
            } else {
                s.readable.push((d.addr(), d.len()));
            }
        }
        s
    }

    pub(crate) fn total(segs: &[(GuestAddress, u32)]) -> u64 {
        segs.iter().map(|s| s.1 as u64).sum()
    }
}

/// Reads `len` bytes from `at` into the stream of `segs`.
pub(crate) fn read_stream(
    mem: &GuestMemoryMmap,
    segs: &[(GuestAddress, u32)],
    mut at: u64,
    len: u64,
) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(len as usize);
    for &(addr, n) in segs {
        let n = n as u64;
        if at >= n {
            at -= n;
            continue;
        }
        let take = (n - at).min(len - out.len() as u64);
        let start = out.len();
        out.resize(start + take as usize, 0);
        mem.read_slice(&mut out[start..], addr.checked_add(at)?)
            .ok()?;
        at = 0;
        if out.len() as u64 == len {
            break;
        }
    }
    (out.len() as u64 == len).then_some(out)
}

/// Writes `data` at `at` of the stream of `segs`, marking the pages
/// written in the connection's dirty-page log while it has one on (D349).
/// Writes nothing, and answers None, once `ring` has stopped (#847).
pub(crate) fn write_stream(
    ring: &Ring,
    mem: &GuestMemoryMmap,
    segs: &[(GuestAddress, u32)],
    mut at: u64,
    data: &[u8],
) -> Option<()> {
    if ring.stopped() {
        return None;
    }
    // Looked at as the guest's memory is written: this reactor serves the
    // connection's requests and its vhost-user messages alike, so logging
    // can't turn on in between.
    let log = lock(&ring.shared).dirty();
    let mut done = 0usize;
    for &(addr, n) in segs {
        let n = n as u64;
        if at >= n {
            at -= n;
            continue;
        }
        let take = ((n - at) as usize).min(data.len() - done);
        let to = addr.checked_add(at)?;
        mem.write_slice(&data[done..done + take], to).ok()?;
        if let Some(log) = &log {
            log.mark(to.0, take as u64);
        }
        done += take;
        at = 0;
        if done == data.len() {
            break;
        }
    }
    (done == data.len()).then_some(())
}

/// Does one request (the chain at `head`) and completes it.
async fn serve(ring: Ring, dev: Dev, mem: Mem, head: u16, segs: Segments) {
    let mem = &*mem;
    let disk = match dev {
        Dev::Disk(d) => d,
        Dev::Fs(fs) => {
            let used = crate::vfs::serve(&ring, &fs, mem, &segs).await;
            return complete(&ring, mem, head, used);
        }
    };
    let readable_len = Segments::total(&segs.readable);
    let writable_len = Segments::total(&segs.writable);
    let size = disk.volume.volume().size;
    let descriptors = segs.readable.len() + segs.writable.len();
    let first = read_stream(mem, &segs.readable, 0, readable_len.min(16));
    let asked = first.as_deref().map(blk::asked);
    let req = match first {
        Some(h)
            if h.len() == 16
                && (h[0..4] == WRITE_ZEROES.to_le_bytes()[..]
                    || h[0..4] == DISCARD.to_le_bytes()[..]) =>
        {
            // The ranges follow the header.
            let all = read_stream(mem, &segs.readable, 0, readable_len.min(16 + 16 * 64));
            all.map(|b| blk::decode(&b, readable_len, writable_len, descriptors, size))
        }
        Some(h) => Some(blk::decode(
            &h,
            readable_len,
            writable_len,
            descriptors,
            size,
        )),
        None => None,
    };
    let (status, used) = match req {
        None | Some(Err(Bad::Malformed)) => {
            // No status byte to answer in: give the chain back, empty.
            return complete(&ring, mem, head, 0);
        }
        // Past the volume or the limits it advertises: refused before a
        // buffer is allocated or guest memory read.
        Some(Err(bad @ (Bad::Range | Bad::TooLarge))) => {
            let (op, off) = asked.unwrap_or(("other", 0));
            let len = readable_len.saturating_sub(16).max(writable_len - 1);
            let f = match bad {
                Bad::Range => Failed::new(
                    "range",
                    format!("past the volume's {size} bytes, or not whole sectors"),
                ),
                _ => Failed::new("too_large", "more than one request may carry"),
            };
            disk.failed(op, off, len, f)
        }
        Some(Ok(r)) => {
            let budget = lock(&ring.shared).budget.clone();
            match run_request(&ring, &disk, &budget, mem, &segs, r, writable_len).await {
                Some(answer) => answer,
                None => return complete(&ring, mem, head, 0),
            }
        }
    };
    if write_stream(&ring, mem, &segs.writable, writable_len - 1, &[status]).is_none() {
        return complete(&ring, mem, head, 0);
    }
    complete(&ring, mem, head, used);
}

/// The most bytes a read or write of `len` at `off` holds in buffers at
/// once: the volume blocks it covers, read or merged whole ([`read_at`],
/// [`write_at`]).
fn buffer_bytes(off: u64, len: u64) -> u64 {
    let (start, end) = blk::blocks(off, len);
    end - start
}

/// Returns the status and how many bytes were written into the chain.
/// Each buffer is taken from the connection's `budget` while it is held,
/// and only then (I375): a write waiting for space between attempts
/// holds none. None once `ring` has stopped: there is nobody to answer.
async fn run_request(
    ring: &Ring,
    disk: &Disk,
    budget: &Budget,
    mem: &GuestMemoryMmap,
    segs: &Segments,
    req: Request,
    writable_len: u64,
) -> Option<(u8, u32)> {
    match req {
        // In pieces of at most `blk::PIECE`, one after another: a request
        // holds one piece's buffer at a time, however long it is, taken
        // from the connection's budget while it is held.
        Request::Read { off, len } => {
            let mut at = off;
            while at < off + len {
                let n = blk::piece(at, off + len);
                let read = || async {
                    let _taken = budget.take(buffer_bytes(at, n)).await;
                    read_at(&disk.volume, at, n).await.map_err(Some)
                };
                let data = match held(ring, disk, read).await {
                    Ok(data) => data,
                    Err(u) => return disk.unserved("read", at, n, u),
                };
                if write_stream(ring, mem, &segs.writable, at - off, &data).is_none() {
                    return Some(disk.failed("read", at, n, Failed::guest_memory()));
                }
                at += n;
            }
            Some((blk::S_OK, writable_len as u32))
        }
        Request::Write { off, len } => {
            let mut at = off;
            while at < off + len {
                let n = blk::piece(at, off + len);
                let write = || async {
                    let _taken = budget.take(buffer_bytes(at, n)).await;
                    if ring.stopped() {
                        return Err(None);
                    }
                    let data = read_stream(mem, &segs.readable, 16 + (at - off), n).ok_or(None)?;
                    write_at(ring, disk, at, data).await
                };
                if let Err(u) = held(ring, disk, write).await {
                    return disk.unserved("write", at, n, u);
                }
                at += n;
            }
            Some((blk::S_OK, 1))
        }
        // Writes are acknowledged once every copy has them (10-volumes.md
        // §10.1): nothing to flush.
        Request::Flush => Some((blk::S_OK, 1)),
        Request::GetId => {
            match write_stream(ring, mem, &segs.writable, 0, &blk::id(&disk.serial)) {
                Some(()) => Some((blk::S_OK, writable_len as u32)),
                None => Some(disk.failed("get_id", 0, 0, Failed::guest_memory())),
            }
        }
        Request::WriteZeroes(ranges) => zero_ranges(ring, disk, budget, ranges, true).await,
        Request::Discard(ranges) => zero_ranges(ring, disk, budget, ranges, false).await,
        Request::Unsupported(_) => Some((blk::S_UNSUPP, 1)),
    }
}

/// Write-zeroes (`fill`) or discard of `ranges` (bytes, whole sectors):
/// whole volume blocks are dropped, not written (04-decisions.md D357,
/// D358); a partial block at either end is written with zeros by a
/// write-zeroes, and left as it is by a discard, which promises no
/// contents. None once `ring` has stopped.
async fn zero_ranges(
    ring: &Ring,
    disk: &Disk,
    budget: &Budget,
    ranges: Vec<(u64, u64)>,
    fill: bool,
) -> Option<(u8, u32)> {
    let op = if fill { "write_zeroes" } else { "discard" };
    for (off, len) in ranges {
        let end = off + len;
        let (a, b) = (
            off.div_ceil(blk::BLOCK) * blk::BLOCK,
            end / blk::BLOCK * blk::BLOCK,
        );
        let parts = if a < b {
            [(off, a), (b, end)]
        } else {
            [(off, end), (end, end)]
        };
        if fill {
            for (from, to) in parts.into_iter().filter(|(f, t)| f < t) {
                let zero = || async {
                    let _taken = budget.take(buffer_bytes(from, to - from)).await;
                    write_at(ring, disk, from, vec![0; (to - from) as usize]).await
                };
                if let Err(u) = held(ring, disk, zero).await {
                    return disk.unserved(op, from, to - from, u);
                }
            }
        }
        if a < b {
            // Ordered with a partial block's read, merge and write.
            let drop = || async {
                let _held = disk.locks.lock(a, b).await;
                if ring.stopped() {
                    return Err(None);
                }
                disk.volume.zero(a, b - a, fill).await.map_err(Some)
            };
            if let Err(u) = held(ring, disk, drop).await {
                return disk.unserved(op, a, b - a, u);
            }
        }
    }
    Some((blk::S_OK, 1))
}

/// Puts the chain on the used ring, and signals the guest if it wants to
/// know. A chain of a ring that has stopped since is dropped: the
/// frontend has taken the ring back. The last of those starts the rings
/// that waited for them.
fn complete(ring: &Ring, mem: &GuestMemoryMmap, head: u16, used: u32) {
    let (shared, index) = (&ring.shared, ring.index);
    let mut s = lock(shared);
    s.running = s.running.saturating_sub(1);
    let inflight = s.inflight.clone();
    let v = &mut s.vrings[index];
    if v.generation != ring.generation {
        s.left = s.left.saturating_sub(1);
        if s.left == 0 {
            let waiting: Vec<usize> = (0..s.vrings.len())
                .filter(|&i| s.vrings[i].waiting)
                .collect();
            drop(s);
            for i in waiting {
                start(shared, i);
            }
        }
        return;
    }
    v.taken = v.taken.saturating_sub(1);
    if let Some(inf) = &inflight {
        inf.pre_put(index as u16, head);
    }
    if v.queue.add_used(mem, head, used).is_err() {
        return;
    }
    if let Some(inf) = &inflight {
        inf.post_put(index as u16, head, v.queue.next_used());
    }
    let call = v.queue.needs_notification(mem).unwrap_or(true);
    s.log_used(index);
    if call && let Some(c) = &s.vrings[index].call {
        kick(c);
    }
}

/// The vhost-user requests (`vhost`'s handler calls these as it reads
/// them).
struct Handler(Shared);

impl Handler {
    fn shared(&self) -> MutexGuard<'_, State> {
        lock(&self.0)
    }
}

fn unsupported<T>() -> VResult<T> {
    Err(VError::InvalidOperation("not supported by hyperstor-vhost"))
}

impl VhostUserBackendReqHandlerMut for Handler {
    fn set_owner(&mut self) -> VResult<()> {
        Ok(())
    }

    fn reset_owner(&mut self) -> VResult<()> {
        self.reset_device()
    }

    fn reset_device(&mut self) -> VResult<()> {
        let mut s = self.shared();
        s.stop_all();
        s.acked = 0;
        for v in &mut s.vrings {
            v.queue.reset();
            v.enabled = false;
        }
        Ok(())
    }

    fn get_features(&mut self) -> VResult<u64> {
        let device = match self.shared().fs {
            Some(_) => crate::vfs::features(),
            None => blk::features(),
        };
        Ok(device
            | VhostUserVirtioFeatures::PROTOCOL_FEATURES.bits()
            | VhostUserVirtioFeatures::LOG_ALL.bits())
    }

    fn set_features(&mut self, features: u64) -> VResult<()> {
        if features & !self.get_features()? != 0 {
            return Err(VError::InvalidParam);
        }
        self.shared().acked = features;
        Ok(())
    }

    fn set_mem_table(
        &mut self,
        ctx: &[VhostUserMemoryRegion],
        files: Vec<File>,
        _postcopy_listening: Option<bool>,
    ) -> VResult<Option<Vec<VhostUserMemoryRegionBase>>> {
        let mut regions = Vec::new();
        for (r, f) in ctx.iter().zip(files) {
            let map =
                MmapRegion::from_file(FileOffset::new(f, r.mmap_offset), r.memory_size as usize)
                    .map_err(|_| VError::InvalidParam)?;
            let region = GuestRegionMmap::new(map, GuestAddress(r.guest_phys_addr))
                .ok_or(VError::InvalidParam)?;
            regions.push(region);
        }
        let mem = GuestMemoryMmap::from_regions(regions).map_err(|_| VError::InvalidParam)?;
        let mut s = self.shared();
        // The first table places the connection (D292): by the policy of
        // the guest's largest region, as this process maps it (G59). A
        // filesystem's mount stays where it was placed: its opens are its
        // reactor's.
        if !s.placed {
            let largest = mem.iter().max_by_key(|r| r.len());
            let policy = largest
                .and_then(|r| crate::numa::policy_at(r.as_ptr() as usize).ok())
                .unwrap_or(crate::numa::Policy::Any);
            // Not bound to one node: placed again by its pages.
            if policy.node().is_none() && s.fs.is_none() {
                s.watch = Some(Watch {
                    node: None,
                    pages: Default::default(),
                    last: Instant::now(),
                });
            }
            s.place = Some(policy);
        }
        s.mem = Some(Arc::new(mem));
        s.regions = ctx.to_vec();
        let n = s.vrings.len();
        drop(s);
        for i in 0..n {
            start(&self.0, i);
        }
        Ok(None)
    }

    fn set_vring_num(&mut self, index: u32, num: u32) -> VResult<()> {
        if num == 0 || num > QUEUE_MAX as u32 || !num.is_power_of_two() {
            return Err(VError::InvalidParam);
        }
        self.shared().vring(index)?.queue.set_size(num as u16);
        Ok(())
    }

    fn set_vring_addr(
        &mut self,
        index: u32,
        flags: VhostUserVringAddrFlags,
        descriptor: u64,
        used: u64,
        available: u64,
        log: u64,
    ) -> VResult<()> {
        let mut s = self.shared();
        let (d, u, a) = (s.gpa(descriptor)?, s.gpa(used)?, s.gpa(available)?);
        let v = s.vring(index)?;
        // The used ring's writes are logged at the frontend's guest
        // address for them, when it gives one (D349).
        v.used_gpa = u;
        v.log_used = flags
            .contains(VhostUserVringAddrFlags::VHOST_VRING_F_LOG)
            .then_some(log);
        let q = &mut v.queue;
        q.set_desc_table_address(Some(d as u32), Some((d >> 32) as u32));
        q.set_used_ring_address(Some(u as u32), Some((u >> 32) as u32));
        q.set_avail_ring_address(Some(a as u32), Some((a >> 32) as u32));
        Ok(())
    }

    fn set_vring_base(&mut self, index: u32, base: u32) -> VResult<()> {
        let mut s = self.shared();
        let v = s.vring(index)?;
        // The frontend places the ring: the in-flight buffer places it
        // again at its next start.
        v.recovered = None;
        let q = &mut v.queue;
        q.set_next_avail(base as u16);
        q.set_next_used(base as u16);
        Ok(())
    }

    fn get_vring_base(&mut self, index: u32) -> VResult<VhostUserVringState> {
        let mut s = self.shared();
        s.vring(index)?;
        s.stop(index as usize);
        let v = &mut s.vrings[index as usize];
        // A ring stopped this way is disabled until enabled again.
        v.enabled = false;
        let next = v.queue.next_avail();
        Ok(VhostUserVringState::new(index, next as u32))
    }

    fn set_vring_kick(&mut self, index: u8, fd: Option<File>) -> VResult<()> {
        let mut s = self.shared();
        let i = index as u32;
        s.vring(i)?;
        // A task waiting on the old kick is woken to end.
        s.stop(index as usize);
        s.vrings[index as usize].kick = fd;
        drop(s);
        start(&self.0, index as usize);
        Ok(())
    }

    fn set_vring_call(&mut self, index: u8, fd: Option<File>) -> VResult<()> {
        self.shared().vring(index as u32)?.call = fd;
        Ok(())
    }

    fn set_vring_err(&mut self, index: u8, _fd: Option<File>) -> VResult<()> {
        self.shared().vring(index as u32)?;
        Ok(())
    }

    fn get_protocol_features(&mut self) -> VResult<VhostUserProtocolFeatures> {
        Ok(VhostUserProtocolFeatures::MQ
            | VhostUserProtocolFeatures::LOG_SHMFD
            | VhostUserProtocolFeatures::INFLIGHT_SHMFD
            | VhostUserProtocolFeatures::REPLY_ACK
            | VhostUserProtocolFeatures::CONFIG
            | VhostUserProtocolFeatures::RESET_DEVICE)
    }

    fn set_protocol_features(&mut self, features: u64) -> VResult<()> {
        let f = VhostUserProtocolFeatures::from_bits(features).ok_or(VError::InvalidParam)?;
        self.shared().protocol = f;
        Ok(())
    }

    fn get_queue_num(&mut self) -> VResult<u64> {
        Ok(self.shared().vrings.len() as u64)
    }

    fn set_vring_enable(&mut self, index: u32, enable: bool) -> VResult<()> {
        let mut s = self.shared();
        s.vring(index)?.enabled = enable;
        if !enable {
            s.stop(index as usize);
        }
        drop(s);
        if enable {
            start(&self.0, index as usize);
        }
        Ok(())
    }

    fn get_config(
        &mut self,
        offset: u32,
        size: u32,
        _flags: VhostUserConfigFlags,
    ) -> VResult<Vec<u8>> {
        let s = self.shared();
        let c = match &s.fs {
            Some(name) => crate::vfs::config(name, s.vrings.len() as u16),
            None => blk::config(s.size, s.vrings.len() as u16),
        };
        let (o, n) = (offset as usize, size as usize);
        if o.checked_add(n).is_none_or(|e| e > c.len()) {
            return Err(VError::InvalidParam);
        }
        Ok(c[o..o + n].to_vec())
    }

    fn set_config(
        &mut self,
        _offset: u32,
        _buf: &[u8],
        _flags: VhostUserConfigFlags,
    ) -> VResult<()> {
        // The guest may not change the configuration (no writeback toggle).
        Ok(())
    }

    fn set_gpu_socket(&mut self, _gpu_backend: GpuBackend) -> VResult<()> {
        unsupported()
    }

    fn get_shared_object(&mut self, _uuid: VhostUserSharedMsg) -> VResult<File> {
        unsupported()
    }

    /// A fresh in-flight buffer for the frontend to keep (D145).
    fn get_inflight_fd(
        &mut self,
        inflight: &VhostUserInflight,
    ) -> VResult<(VhostUserInflight, File)> {
        let mut s = self.shared();
        if inflight.num_queues as usize > s.vrings.len()
            || inflight.queue_size == 0
            || inflight.queue_size > QUEUE_MAX
        {
            return Err(VError::InvalidParam);
        }
        let inf = Inflight::create(inflight.num_queues, inflight.queue_size)
            .map_err(|_| VError::InvalidParam)?;
        let file = inf.file().try_clone().map_err(|_| VError::InvalidParam)?;
        let answer = VhostUserInflight {
            mmap_size: inf.size(),
            mmap_offset: 0,
            num_queues: inflight.num_queues,
            queue_size: inflight.queue_size,
        };
        s.inflight = Some(Arc::new(inf));
        for v in &mut s.vrings {
            v.recovered = None;
        }
        Ok((answer, file))
    }

    /// The frontend's in-flight buffer: the one it got from this process,
    /// or after a restart from the last (D145).
    fn set_inflight_fd(&mut self, inflight: &VhostUserInflight, file: File) -> VResult<()> {
        let mut s = self.shared();
        if inflight.num_queues as usize > s.vrings.len() || inflight.queue_size > QUEUE_MAX {
            return Err(VError::InvalidParam);
        }
        let inf = Inflight::open(
            file,
            inflight.mmap_offset,
            inflight.mmap_size,
            inflight.num_queues,
            inflight.queue_size,
        )
        .map_err(|_| VError::InvalidParam)?;
        s.inflight = Some(Arc::new(inf));
        for v in &mut s.vrings {
            v.recovered = None;
        }
        Ok(())
    }

    fn get_max_mem_slots(&mut self) -> VResult<u64> {
        unsupported()
    }

    fn add_mem_region(
        &mut self,
        _region: &VhostUserSingleMemoryRegion,
        _fd: File,
        _postcopy_listening: Option<bool>,
    ) -> VResult<Option<VhostUserMemoryRegionBase>> {
        unsupported()
    }

    fn remove_mem_region(&mut self, _region: &VhostUserSingleMemoryRegion) -> VResult<()> {
        unsupported()
    }

    fn set_device_state_fd(
        &mut self,
        _direction: VhostTransferStateDirection,
        _phase: VhostTransferStatePhase,
        _fd: File,
    ) -> VResult<Option<File>> {
        unsupported()
    }

    fn check_device_state(&mut self) -> VResult<()> {
        unsupported()
    }

    fn get_shmem_config(&mut self) -> VResult<VhostUserShMemConfig> {
        unsupported()
    }

    /// The frontend's dirty-page log (D349), replacing any before: pages
    /// written are marked in it while `VHOST_F_LOG_ALL` is on.
    fn set_log_base(&mut self, log: &VhostUserLog, file: File) -> VResult<()> {
        let l = DirtyLog::map(file, log.mmap_offset, log.mmap_size).map_err(|e| {
            eprintln!("hyperstor-vhost: {e}");
            VError::InvalidParam
        })?;
        self.shared().log = Some(Arc::new(l));
        Ok(())
    }
}

/// How a connection's part on one reactor ended.
pub enum Ended {
    /// The frontend hung up, or the protocol failed.
    Closed(Result<(), String>),
    /// The first memory table came (D292): the connection is to go on, by
    /// [`resume`], on the reactor its guest's memory says.
    Place(Moving, crate::numa::Policy),
}

/// A connection between reactors: `vhost`'s handler with its state.
pub struct Moving {
    req: BackendReqHandler<Mutex<Handler>>,
    shared: Shared,
}

/// Serves one frontend connected to `volume`'s socket (`size` bytes,
/// `queues` queues) until it disconnects, the protocol fails, or its
/// memory table comes and it is to be placed.
pub async fn serve_connection(volume: u128, size: u64, queues: u16, stream: UnixStream) -> Ended {
    serve_device(volume, None, size, queues, stream).await
}

/// Serves one frontend connected to filesystem mount `name`'s socket
/// (virtio-fs, H2e), with `queues` queues: the high-priority one, then
/// the requests'.
pub async fn serve_fs_connection(name: String, queues: u16, stream: UnixStream) -> Ended {
    serve_device(0, Some(name), 0, queues, stream).await
}

async fn serve_device(
    volume: u128,
    fs: Option<String>,
    size: u64,
    queues: u16,
    stream: UnixStream,
) -> Ended {
    let disk = fs.is_none();
    let shared: Shared = Arc::new(Mutex::new(State::new(volume, fs, size, queues)));
    if disk {
        note_connection(volume, &shared);
    }
    let handler = Arc::new(Mutex::new(Handler(shared.clone())));
    let req = BackendReqHandler::from_stream(stream, handler);
    run_connection(Moving { req, shared }).await
}

/// Carries on with a connection on the reactor it was placed on, which
/// holds its disk and is on NUMA node `node`: starts its rings and serves
/// it until it disconnects, the protocol fails, or (a guest whose memory
/// isn't bound) its pages turn out to be on another node.
pub async fn resume(m: Moving, node: Option<u32>) -> Ended {
    let n = {
        let mut s = lock(&m.shared);
        s.placed = true;
        s.parked = false;
        if let Some(w) = &mut s.watch {
            w.node = node;
            w.last = Instant::now();
        }
        s.vrings.len()
    };
    for i in 0..n {
        start(&m.shared, i);
    }
    run_connection(m).await
}

/// How long a move waits for the requests in flight; past it the
/// connection stays (a write held for space, say).
const PARK_FOR: Duration = Duration::from_secs(5);

async fn run_connection(mut m: Moving) -> Ended {
    let fd = m.req.as_raw_fd();
    let r = loop {
        // Woken each WATCH_EVERY only while watching an unbound guest.
        let watching = {
            let s = lock(&m.shared);
            s.placed && s.watch.is_some()
        };
        let ready = if watching {
            hyperstor_reactor::time::timeout(WATCH_EVERY, fd::readable(fd)).await
        } else {
            Ok(fd::readable(fd).await)
        };
        match ready {
            Ok(Err(e)) => break Err(e.to_string()),
            Ok(Ok(())) => {
                // A ring is stopped once its requests in flight are done
                // (D349): their completions are on the used ring, and
                // logged, before the frontend has the ring's state.
                if let Some(index) = stopping_ring(fd) {
                    finish_taken(&m.shared, index).await;
                }
                match m.req.handle_request() {
                    Ok(()) => {}
                    Err(VError::Disconnected) | Err(VError::PartialMessage) => break Ok(()),
                    // A request we refused was answered (or the frontend
                    // didn't ask for an answer); carry on.
                    Err(VError::InvalidOperation(_)) | Err(VError::InvalidParam) => {}
                    Err(e) => break Err(e.to_string()),
                }
            }
            Err(_) => {}
        }
        let place = {
            let mut s = lock(&m.shared);
            if s.placed { None } else { s.place.take() }
        };
        if let Some(p) = place {
            return Ended::Place(m, p);
        }
        if let Some(node) = due(&m.shared)
            && park(&m.shared).await
        {
            return Ended::Place(m, crate::numa::Policy::Nodes(vec![node]));
        }
    };
    lock(&m.shared).stop_all();
    Ended::Closed(r)
}

/// How long a ring's stop waits for its requests in flight (D349): a
/// client request is tried for up to 30 s (D296). A write held for space
/// (D183) can take longer; past this, its completion is dropped, as
/// before D349 (I161).
const STOP_WAIT: Duration = Duration::from_secs(35);

/// The ring the frontend's next message stops, if it is a
/// `GET_VRING_BASE`, or a `SET_VRING_ENABLE` turning it off: Cloud
/// Hypervisor pauses a disk with that one, and may ask for no base after
/// (#826). Its header and body are looked at without being taken
/// (`MSG_PEEK`), and `vhost` then reads them as usual.
fn stopping_ring(fd: std::os::fd::RawFd) -> Option<usize> {
    let mut b = [0u8; 20];
    // SAFETY: recv into a local buffer of its length from the
    // connection's socket, which the handler owns and keeps open;
    // MSG_PEEK leaves the bytes (and any descriptors) for it.
    let n = unsafe {
        libc::recv(
            fd,
            b.as_mut_ptr().cast(),
            b.len(),
            libc::MSG_PEEK | libc::MSG_DONTWAIT,
        )
    };
    (n == b.len() as isize).then(|| stops(&b)).flatten()
}

/// [`stopping_ring`], of a message's first 20 bytes: its request, flags,
/// size, and a ring's index and value.
fn stops(b: &[u8; 20]) -> Option<usize> {
    const GET_VRING_BASE: u32 = 11;
    const SET_VRING_ENABLE: u32 = 18;
    let word = |at: usize| u32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]]);
    match (word(0), word(16)) {
        (GET_VRING_BASE, _) | (SET_VRING_ENABLE, 0) => Some(word(12) as usize),
        _ => None,
    }
}

/// Ring `index` takes no more requests, and those it has taken complete,
/// for up to [`STOP_WAIT`].
async fn finish_taken(shared: &Shared, index: usize) {
    {
        let mut s = lock(shared);
        let Some(v) = s.vrings.get_mut(index) else {
            return;
        };
        if v.taken == 0 {
            return;
        }
        v.stopping = true;
        // Its task, waiting for a kick, wakes to end.
        if let Some(k) = &v.kick {
            kick(k);
        }
    }
    let t = Instant::now();
    while lock(shared).vrings[index].taken > 0 {
        if t.elapsed() > STOP_WAIT {
            // Locked once: a lock taken among the message's arguments is
            // held to its end, and a second one there never returns.
            let (what, taken) = {
                let s = lock(shared);
                (s.what(), s.vrings[index].taken)
            };
            eprintln!(
                "hyperstor-vhost: {what}: ring {index} stopped with {taken} requests in flight after {} s",
                STOP_WAIT.as_secs()
            );
            return;
        }
        sleep(Duration::from_millis(1)).await;
    }
}

/// For a placed connection whose guest memory isn't bound, once a
/// [`WATCH_EVERY`]: the node its pages are on, if not its reactor's. It
/// is placed by its pages once (D292), so the watch ends either way once
/// a node has the pages.
fn due(shared: &Shared) -> Option<u32> {
    let mut s = lock(shared);
    if !s.placed {
        return None;
    }
    let w = s.watch.as_mut()?;
    if w.last.elapsed() < WATCH_EVERY {
        return None;
    }
    w.last = Instant::now();
    let node = w.elsewhere();
    if node.is_some() {
        s.watch = None;
    }
    node
}

/// Stops the rings taking requests and waits for those in flight, for a
/// move. False, with the rings started again, if they take longer than
/// [`PARK_FOR`].
async fn park(shared: &Shared) -> bool {
    let kicks: Vec<File> = {
        let mut s = lock(shared);
        s.parked = true;
        s.vrings
            .iter_mut()
            .filter(|v| v.running)
            .filter_map(|v| {
                v.running = false;
                v.kick.as_ref().and_then(|k| k.try_clone().ok())
            })
            .collect()
    };
    // Wakes each ring's task, which sees it is parked and ends; the
    // guest's kick it took is made up for by [`resume`]'s first drain.
    for k in &kicks {
        kick(k);
    }
    let t = Instant::now();
    while lock(shared).running > 0 {
        if t.elapsed() > PARK_FOR {
            lock(shared).parked = false;
            let n = lock(shared).vrings.len();
            for i in 0..n {
                start(shared, i);
            }
            return false;
        }
        sleep(Duration::from_millis(1)).await;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::{passed_over, stops};

    #[test]
    fn a_base_past_the_used_index_goes_back_to_it() {
        assert_eq!(passed_over(920, 920, 128), 0);
        assert_eq!(passed_over(920, 906, 128), 14);
        assert_eq!(passed_over(3, 65533, 128), 6, "the indexes wrap");
        assert_eq!(passed_over(128, 0, 128), 128, "a whole ring");
        // Not a distance a ring can have: the frontend's base stands.
        assert_eq!(passed_over(129, 0, 128), 0);
        assert_eq!(passed_over(900, 920, 128), 0);
    }

    #[test]
    fn a_ring_is_stopped_by_its_base_asked_or_by_turning_it_off() {
        let msg = |request: u32, value: u32| {
            let mut b = [0u8; 20];
            for (at, v) in [(0, request), (4, 1), (8, 8), (12, 3), (16, value)] {
                b[at..at + 4].copy_from_slice(&v.to_le_bytes());
            }
            b
        };
        assert_eq!(stops(&msg(11, 0)), Some(3), "GET_VRING_BASE");
        assert_eq!(stops(&msg(18, 0)), Some(3), "SET_VRING_ENABLE off");
        assert_eq!(stops(&msg(18, 1)), None, "SET_VRING_ENABLE on");
        assert_eq!(stops(&msg(10, 0)), None, "SET_VRING_BASE");
    }
}
