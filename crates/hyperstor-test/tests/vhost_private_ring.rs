//! A front end whose rings aren't in guest memory, as Pylon's NVMe
//! controller is to be (step N1 of Pylon's spec 14). The rings, each request's header and status, and the indirect tables are in
//! a region of the front end's own, above any guest address; only data is
//! in the guest's memory. No VM or root needed.

use hyperstor_test::Cluster;
use hyperstor_test::vhost::{S_OK, Service, T_IN, T_OUT, pattern};
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use vhost::vhost_user::message::{VhostUserInflight, VhostUserProtocolFeatures};
use vhost::vhost_user::{Frontend, VhostUserFrontend};
use vhost::{VhostBackend, VhostUserDirtyLogRegion, VhostUserMemoryRegionInfo, VringConfigData};
use vm_memory::{Bytes, FileOffset, GuestAddress, GuestMemoryMmap, GuestRegionMmap, MmapRegion};
use vmm_sys_util::eventfd::EventFd;

const RAM: usize = 16 << 20;
/// Where the private region is for the service: past any guest address.
const PRIVATE: u64 = 1 << 52;
const PRIVATE_LEN: usize = 1 << 20;
const QSIZE: u16 = 64;
// Offsets in the private region.
const DESC: u64 = 0;
const AVAIL: u64 = 0x1000;
const USED: u64 = 0x2000;
const HEADERS: u64 = 0x3000;
const STATUS: u64 = 0x4000;
const TABLES: u64 = 0x10000;
const TABLE: u64 = 0x1000;

const INDIRECT: u64 = 1 << 28;
const EVENT_IDX: u64 = 1 << 29;
const LOG_ALL: u64 = 1 << 26;

/// Memory shared with the service, kept across connections.
struct Memory {
    ram: File,
    private: File,
    ram_host: u64,
    private_host: u64,
    mem: GuestMemoryMmap,
    avail: u16,
    used: u16,
}

fn memfd(name: &std::ffi::CStr, len: usize) -> File {
    // SAFETY: memfd_create with a static name; the descriptor is owned by
    // the File below.
    let fd = unsafe { libc::memfd_create(name.as_ptr(), libc::MFD_CLOEXEC) };
    assert!(fd >= 0);
    // SAFETY: a fresh descriptor nothing else owns.
    let f = unsafe { File::from_raw_fd(fd) };
    f.set_len(len as u64).unwrap();
    f
}

impl Memory {
    fn new() -> Memory {
        let (ram, private) = (memfd(c"guest", RAM), memfd(c"rings", PRIVATE_LEN));
        let map = |f: &File, len| {
            MmapRegion::from_file(FileOffset::new(f.try_clone().unwrap(), 0), len).unwrap()
        };
        let (r, p) = (map(&ram, RAM), map(&private, PRIVATE_LEN));
        let (ram_host, private_host) = (r.as_ptr() as u64, p.as_ptr() as u64);
        let mem = GuestMemoryMmap::from_regions(vec![
            GuestRegionMmap::new(r, GuestAddress(0)).unwrap(),
            GuestRegionMmap::new(p, GuestAddress(PRIVATE)).unwrap(),
        ])
        .unwrap();
        Memory {
            ram,
            private,
            ram_host,
            private_host,
            mem,
            avail: 0,
            used: 0,
        }
    }

    fn put(&self, at: u64, bytes: &[u8]) {
        self.mem.write_slice(bytes, GuestAddress(at)).unwrap();
    }

    fn get(&self, at: u64, len: usize) -> Vec<u8> {
        let mut b = vec![0; len];
        self.mem.read_slice(&mut b, GuestAddress(at)).unwrap();
        b
    }

    fn used_idx(&self) -> u16 {
        u16::from_le_bytes(self.get(PRIVATE + USED + 2, 2).try_into().unwrap())
    }

    /// Puts request `slot` on the ring: `kind` at byte `off` of the
    /// volume, its data in `parts` of guest memory, (address, length).
    fn post(&mut self, slot: u16, kind: u32, off: u64, parts: &[(u64, u32)]) {
        assert!(slot < QSIZE && (parts.len() as u64 + 2) * 16 <= TABLE);
        let k = slot as u64;
        let mut h = kind.to_le_bytes().to_vec();
        h.extend(0u32.to_le_bytes());
        h.extend((off / 512).to_le_bytes());
        self.put(PRIVATE + HEADERS + 16 * k, &h);
        self.put(PRIVATE + STATUS + k, &[0xff]);
        let mut chain = vec![(PRIVATE + HEADERS + 16 * k, 16, false)];
        chain.extend(parts.iter().map(|&(a, n)| (a, n, kind == T_IN)));
        chain.push((PRIVATE + STATUS + k, 1, true));
        let mut table = Vec::new();
        for (i, &(addr, len, write)) in chain.iter().enumerate() {
            let next = i + 1 < chain.len();
            table.extend(addr.to_le_bytes());
            table.extend(len.to_le_bytes());
            table.extend((next as u16 | (write as u16) << 1).to_le_bytes());
            table.extend((if next { i as u16 + 1 } else { 0 }).to_le_bytes());
        }
        let at = PRIVATE + TABLES + TABLE * k;
        self.put(at, &table);
        // One ring descriptor, naming the indirect table.
        let mut d = at.to_le_bytes().to_vec();
        d.extend((table.len() as u32).to_le_bytes());
        d.extend(4u16.to_le_bytes());
        d.extend(0u16.to_le_bytes());
        self.put(PRIVATE + DESC + 16 * k, &d);
        let entry = PRIVATE + AVAIL + 4 + 2 * (self.avail % QSIZE) as u64;
        self.put(entry, &slot.to_le_bytes());
        self.avail = self.avail.wrapping_add(1);
        std::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst);
        self.put(PRIVATE + AVAIL + 2, &self.avail.to_le_bytes());
    }

    /// Waits for `n` completions: (slot, status), in their order.
    fn wait(&mut self, n: u16, limit: Duration) -> Vec<(u16, u8)> {
        let t = Instant::now();
        let want = self.used.wrapping_add(n);
        while self.used_idx() != want {
            let done = self.used_idx().wrapping_sub(self.used);
            assert!(done <= n, "{done} completions for {n} requests");
            assert!(t.elapsed() < limit, "{done} of {n} completed");
            std::thread::sleep(Duration::from_millis(1));
        }
        let mut out = Vec::new();
        while self.used != want {
            let e = self.get(PRIVATE + USED + 4 + 8 * (self.used % QSIZE) as u64, 8);
            let slot = u32::from_le_bytes(e[..4].try_into().unwrap()) as u16;
            out.push((slot, self.get(PRIVATE + STATUS + slot as u64, 1)[0]));
            self.used = self.used.wrapping_add(1);
        }
        out
    }
}

/// One connection to the service. Dropping it hangs up.
struct Conn {
    front: Frontend,
    features: u64,
    rings: VringConfigData,
    kick: EventFd,
    _call: EventFd,
    inflight: (VhostUserInflight, File),
}

impl Conn {
    /// `inflight`: the record of the connection before, after a restart of
    /// the service.
    fn open(socket: &Path, m: &Memory, inflight: Option<(VhostUserInflight, File)>) -> Conn {
        let mut front = Frontend::connect(socket, 1).unwrap();
        front.set_owner().unwrap();
        let features = front.get_features().unwrap() & !EVENT_IDX & !LOG_ALL;
        assert!(features & INDIRECT != 0);
        front.set_features(features).unwrap();
        let pf = front.get_protocol_features().unwrap();
        let want = VhostUserProtocolFeatures::MQ
            | VhostUserProtocolFeatures::CONFIG
            | VhostUserProtocolFeatures::REPLY_ACK
            | VhostUserProtocolFeatures::LOG_SHMFD
            | VhostUserProtocolFeatures::INFLIGHT_SHMFD;
        assert!(pf.contains(want), "{pf:?}");
        front.set_protocol_features(want).unwrap();
        let region = |at, len: usize, host, f: &File| VhostUserMemoryRegionInfo {
            guest_phys_addr: at,
            memory_size: len as u64,
            userspace_addr: host,
            mmap_offset: 0,
            mmap_handle: f.as_raw_fd(),
        };
        front
            .set_mem_table(&[
                region(0, RAM, m.ram_host, &m.ram),
                region(PRIVATE, PRIVATE_LEN, m.private_host, &m.private),
            ])
            .unwrap();
        front.set_vring_num(0, QSIZE).unwrap();
        let (info, file) = inflight.unwrap_or_else(|| {
            front
                .get_inflight_fd(&VhostUserInflight {
                    num_queues: 1,
                    queue_size: QSIZE,
                    ..Default::default()
                })
                .unwrap()
        });
        front.set_inflight_fd(&info, file.as_raw_fd()).unwrap();
        let rings = VringConfigData {
            queue_max_size: QSIZE,
            queue_size: QSIZE,
            flags: 0,
            desc_table_addr: m.private_host + DESC,
            used_ring_addr: m.private_host + USED,
            avail_ring_addr: m.private_host + AVAIL,
            log_addr: None,
        };
        front.set_vring_addr(0, &rings).unwrap();
        front.set_vring_base(0, m.avail).unwrap();
        let (kick, call) = (EventFd::new(0).unwrap(), EventFd::new(0).unwrap());
        front.set_vring_call(0, &call).unwrap();
        front.set_vring_kick(0, &kick).unwrap();
        front.set_vring_enable(0, true).unwrap();
        kick.write(1).unwrap();
        Conn {
            front,
            features,
            rings,
            kick,
            _call: call,
            inflight: (info, file),
        }
    }

    fn kick(&self) {
        self.kick.write(1).unwrap();
    }

    /// Gives the ring a new kick, which the service takes as a stop of the
    /// ring and a start, without waiting for its requests.
    fn new_kick(&mut self) {
        let kick = EventFd::new(0).unwrap();
        self.front.set_vring_kick(0, &kick).unwrap();
        kick.write(1).unwrap();
        self.kick = kick;
    }

    /// Turns dirty logging on as Pylon does: the log covers guest memory
    /// only, and the used ring is logged at its private address. The file
    /// is longer than the log, to show a mark past its end.
    fn start_log(&mut self) -> File {
        let log = memfd(c"dirty-log", 2 * 4096);
        self.front
            .set_log_base(
                0,
                Some(VhostUserDirtyLogRegion {
                    mmap_size: (RAM as u64 / 4096).div_ceil(8),
                    mmap_offset: 0,
                    mmap_handle: log.as_raw_fd(),
                }),
            )
            .unwrap();
        self.front.set_features(self.features | LOG_ALL).unwrap();
        let rings = VringConfigData {
            flags: 1,
            log_addr: Some(PRIVATE + USED),
            ..self.rings
        };
        self.front.set_vring_addr(0, &rings).unwrap();
        log
    }
}

fn marked(log: &File) -> Vec<u64> {
    let mut b = vec![0u8; 2 * 4096];
    log.read_exact_at(&mut b, 0).unwrap();
    (0..b.len() as u64 * 8)
        .filter(|p| b[(*p / 8) as usize] & (1 << (p % 8)) != 0)
        .collect()
}

fn attached(c: &Cluster, svc: &Service, size: &str) -> PathBuf {
    let made = c
        .ctl(&["create-volume", "--size", size, "--name", "ring"])
        .ok();
    let id = made.out.split_whitespace().nth(1).unwrap();
    let r = svc.attach(id, "attach");
    PathBuf::from(r["ok"]["socket"].as_str().unwrap_or_else(|| panic!("{r}")))
}

fn outage(c: &mut Cluster) {
    c.stop_meta();
    for n in 0..3 {
        c.kill_node(n);
    }
}

fn back(c: &mut Cluster) {
    c.start_meta();
    // A node, or the service started next, exits if nothing answers there.
    c.meta_serving();
    for n in 0..3 {
        c.start_node(n);
    }
}

/// `len` bytes from `at` as NVMe's page list gives them: the rest of the
/// first page, then whole pages, then what is left.
fn pages(at: u64, len: u64) -> Vec<(u64, u32)> {
    let (mut at, end) = (at, at + len);
    let mut out = Vec::new();
    while at < end {
        let n = (4096 - at % 4096).min(end - at);
        out.push((at, n as u32));
        at += n;
    }
    out
}

const SHORT: Duration = Duration::from_secs(10);

/// V1, and V3 for the service: requests from a private ring are served,
/// the largest one the controller allows and one whose pieces aren't whole
/// sectors among them, and the dirty log holds the data's pages alone.
#[test]
fn a_ring_outside_guest_memory_is_served_and_logged() {
    let c = Cluster::all_in_one("ring", 3);
    let svc = Service::start(&c, "ring-a", &[]);
    let socket = attached(&c, &svc, "64M");
    let mut m = Memory::new();
    let mut conn = Conn::open(&socket, &m, None);
    const LEN: u64 = 256 << 10;
    let (from, to) = (1 << 20, 4 << 20);
    for (n, skew) in [0u64, 512, 4].into_iter().enumerate() {
        let data = pattern(n as u8 + 1, LEN as usize);
        // Across a chunk boundary of the volume.
        let off = (4 << 20) * (n as u64 + 1) - LEN / 2;
        m.put(from + skew, &data);
        let w = pages(from + skew, LEN);
        assert_eq!(w.len(), if skew == 0 { 64 } else { 65 });
        m.post(0, T_OUT, off, &w);
        conn.kick();
        assert_eq!(m.wait(1, SHORT), [(0, S_OK)], "write at +{skew}");
        m.post(1, T_IN, off, &pages(to + skew, LEN));
        conn.kick();
        assert_eq!(m.wait(1, SHORT), [(1, S_OK)], "read at +{skew}");
        assert!(m.get(to + skew, LEN as usize) == data, "data at +{skew}");
    }
    // A write marks nothing; a read marks its data's pages.
    let log = conn.start_log();
    m.post(2, T_OUT, 0, &pages(from, LEN));
    conn.kick();
    assert_eq!(m.wait(1, SHORT), [(2, S_OK)]);
    assert_eq!(marked(&log), Vec::<u64>::new(), "after a write");
    m.post(3, T_IN, 0, &pages(to + 512, LEN));
    conn.kick();
    assert_eq!(m.wait(1, SHORT), [(3, S_OK)]);
    let first = to / 4096;
    assert_eq!(
        marked(&log),
        (first..=first + LEN / 4096).collect::<Vec<_>>(),
        "after a read"
    );
}

/// The service killed with requests under way: the next one runs them
/// again from the front end's in-flight record and the same private ring,
/// and each completes once.
#[test]
fn a_private_rings_requests_survive_a_killed_service() {
    let mut c = Cluster::all_in_one("ringkill", 3);
    let mut svc = Service::start(&c, "ring-k", &["--hold-outage", "120"]);
    let socket = attached(&c, &svc, "64M");
    let mut m = Memory::new();
    let conn = Conn::open(&socket, &m, None);
    m.put(0x10_0000, &pattern(1, 4096));
    m.post(0, T_OUT, 0, &[(0x10_0000, 4096)]);
    conn.kick();
    assert_eq!(m.wait(1, SHORT), [(0, S_OK)]);
    // Held by the service while the cluster is away.
    outage(&mut c);
    for k in 0..8u16 {
        let at = 0x20_0000 + 4096 * k as u64;
        m.put(at, &pattern(10 + k as u8, 4096));
        m.post(k, T_OUT, 8192 * (k as u64 + 1), &[(at, 4096)]);
    }
    conn.kick();
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(m.used_idx(), m.used, "nothing completes in an outage");
    svc.kill();
    let Conn { inflight, .. } = conn;
    back(&mut c);
    svc.resume();
    let conn = Conn::open(&socket, &m, Some(inflight));
    let mut done = m.wait(8, Duration::from_secs(120));
    done.sort();
    assert_eq!(done, (0..8).map(|k| (k, S_OK)).collect::<Vec<_>>());
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(m.used_idx(), m.used, "nothing completes twice");
    for k in 0..8u16 {
        m.post(k, T_IN, 8192 * (k as u64 + 1), &[(0x30_0000, 4096)]);
        conn.kick();
        assert_eq!(m.wait(1, SHORT), [(k, S_OK)]);
        assert!(m.get(0x30_0000, 4096) == pattern(10 + k as u8, 4096));
    }
}

/// V4: a guest resets its controller while the service holds requests
/// through an outage, and the front end hangs up. Afterwards the service
/// must leave that connection's memory alone, and a write it held must not
/// land after one that a later connection was told is done.
#[test]
fn requests_of_a_closed_connection_touch_nothing_later() {
    const BLOCKS: u16 = 16;
    let (read_to, write_from) = (0x40_0000u64, 0x10_0000u64);
    let mut c = Cluster::all_in_one("ringclose", 3);
    let svc = Service::start(&c, "ring-c", &["--hold-outage", "300"]);
    let socket = attached(&c, &svc, "64M");
    let mut old = Memory::new();
    let conn = Conn::open(&socket, &old, None);
    let block = |k: u16| 4096 * k as u64;
    for k in 0..BLOCKS {
        old.put(write_from + block(k), &pattern(1, 4096));
        old.post(k, T_OUT, block(k), &[(write_from + block(k), 4096)]);
    }
    conn.kick();
    old.wait(BLOCKS, SHORT);

    outage(&mut c);
    for k in 0..BLOCKS {
        old.put(write_from + block(k), &pattern(2, 4096));
        old.post(k, T_OUT, block(k), &[(write_from + block(k), 4096)]);
    }
    old.put(read_to, &[0xee; 4096]);
    old.post(BLOCKS, T_IN, 0, &[(read_to, 4096)]);
    conn.kick();
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(old.used_idx(), old.used, "all held");
    drop(conn);
    std::thread::sleep(Duration::from_secs(1));
    let before = (old.get(0, RAM), old.get(PRIVATE, PRIVATE_LEN));

    // The guest's driver starts afresh and writes the same blocks.
    let mut new = Memory::new();
    let conn = Conn::open(&socket, &new, None);
    for k in 0..BLOCKS {
        new.put(write_from + block(k), &pattern(3, 4096));
        new.post(k, T_OUT, block(k), &[(write_from + block(k), 4096)]);
    }
    conn.kick();
    back(&mut c);
    let done = new.wait(BLOCKS, Duration::from_secs(120));
    assert!(done.iter().all(|d| d.1 == S_OK), "{done:?}");

    // Both looked at for a while, and reported together.
    let mut older = std::collections::BTreeSet::new();
    let t = Instant::now();
    while t.elapsed() < Duration::from_secs(15) {
        for k in 0..BLOCKS {
            new.post(k, T_IN, block(k), &[(read_to, 4096)]);
            conn.kick();
            assert_eq!(new.wait(1, SHORT), [(k, S_OK)]);
            if new.get(read_to, 4096) != pattern(3, 4096) {
                older.insert(k);
            }
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    let ram = old.get(0, RAM) != before.0;
    let private = old.get(PRIVATE, PRIVATE_LEN) != before.1;
    eprintln!(
        "after the connection closed: guest memory written: {ram}; rings or status written: \
         {private}; blocks where an older write replaced a newer one: {older:?}"
    );
    assert!(!ram && !private && older.is_empty());
}

/// A ring stopped while its requests are held for longer than the service
/// waits for them (35 s): from the stop's answer on, they leave guest
/// memory alone. Started again, on the same connection, the ring runs them
/// from the in-flight record, each completing once; so it does when it is
/// stopped and started without a wait, with requests still under way.
#[test]
fn a_ring_stopped_with_requests_held_starts_again() {
    const WRITES: u16 = 8;
    let (read_to, write_from) = (0x40_0000u64, 0x10_0000u64);
    let block = |k: u16| 4096 * (k as u64 + 1);
    let mut c = Cluster::all_in_one("ringstop", 3);
    let svc = Service::start(&c, "ring-s", &["--hold-outage", "300"]);
    let socket = attached(&c, &svc, "64M");
    let mut m = Memory::new();
    let mut conn = Conn::open(&socket, &m, None);
    m.put(write_from, &pattern(1, 4096));
    m.post(0, T_OUT, 0, &[(write_from, 4096)]);
    conn.kick();
    assert_eq!(m.wait(1, SHORT), [(0, S_OK)]);

    for round in 0..2u8 {
        outage(&mut c);
        let data = |k: u16| pattern(10 * (round + 1) + k as u8, 4096);
        for k in 0..WRITES {
            m.put(write_from + block(k), &data(k));
            m.post(k, T_OUT, block(k), &[(write_from + block(k), 4096)]);
        }
        m.put(read_to, &[0xee; 4096]);
        m.post(WRITES, T_IN, 0, &[(read_to, 4096)]);
        conn.kick();
        std::thread::sleep(Duration::from_secs(3));
        assert_eq!(m.used_idx(), m.used, "all held");
        if round == 0 {
            let base = conn.front.get_vring_base(0).unwrap();
            assert_eq!(base as u16, m.avail);
            let before = (m.get(0, RAM), m.get(PRIVATE, PRIVATE_LEN));
            back(&mut c);
            std::thread::sleep(Duration::from_secs(10));
            assert!(m.get(0, RAM) == before.0, "guest memory after the stop");
            assert!(m.get(PRIVATE, PRIVATE_LEN) == before.1, "the rings' region");
            conn.front.set_vring_base(0, base as u16).unwrap();
            conn.new_kick();
            conn.front.set_vring_enable(0, true).unwrap();
        } else {
            conn.new_kick();
            back(&mut c);
        }
        let mut done = m.wait(WRITES + 1, Duration::from_secs(120));
        done.sort();
        assert_eq!(done, (0..=WRITES).map(|k| (k, S_OK)).collect::<Vec<_>>());
        assert!(m.get(read_to, 4096) == pattern(1, 4096), "the read's data");
        std::thread::sleep(Duration::from_secs(2));
        assert_eq!(m.used_idx(), m.used, "nothing completes twice");
        for k in 0..WRITES {
            m.post(k, T_IN, block(k), &[(read_to, 4096)]);
            conn.kick();
            assert_eq!(m.wait(1, SHORT), [(k, S_OK)]);
            assert!(m.get(read_to, 4096) == data(k), "round {round}, block {k}");
        }
    }
}
