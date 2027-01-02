//! Driving `hyperstor-vhost` (11-frontends.md §11.1) as a hypervisor would:
//! the service as a child process, its control socket, and [`Guest`], the
//! hypervisor's side of one disk: guest memory in a memfd, a split
//! virtqueue laid out in it by hand, requests as descriptor chains, kicks
//! and calls through eventfds.

use crate::{Cluster, bin_dir};
use serde_json::Value;
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use vhost::vhost_user::message::{
    VhostUserConfigFlags, VhostUserHeaderFlag, VhostUserInflight, VhostUserProtocolFeatures,
};
use vhost::vhost_user::{Frontend, VhostUserFrontend};
use vhost::{VhostBackend, VhostUserDirtyLogRegion, VhostUserMemoryRegionInfo, VringConfigData};
use vm_memory::{Bytes, FileOffset, GuestAddress, GuestMemoryMmap, GuestRegionMmap, MmapRegion};
use vmm_sys_util::eventfd::EventFd;

pub const T_IN: u32 = 0;
pub const T_OUT: u32 = 1;
pub const T_FLUSH: u32 = 4;
pub const T_GET_ID: u32 = 8;
pub const T_DISCARD: u32 = 11;
pub const T_WRITE_ZEROES: u32 = 13;
pub const S_OK: u8 = 0;
pub const S_IOERR: u8 = 1;
pub const S_UNSUPP: u8 = 2;

/// A running `hyperstor-vhost serve`, stopped with SIGTERM when dropped.
pub struct Service {
    child: Child,
    pub dir: PathBuf,
    args: Vec<String>,
    program: PathBuf,
}

impl Service {
    /// Its sockets go in a short directory of their own under the system's
    /// temporary one (removed with it): a Unix socket's path has at most
    /// 107 bytes, which a scratch root's path can take up on its own (CI).
    pub fn start(c: &Cluster, name: &str, extra: &[&str]) -> Service {
        Self::start_program(c, name, extra, bin_dir().join("hyperstor-vhost"))
    }

    /// [`Service::start`] with another build of `hyperstor-vhost`, as on
    /// a host that isn't upgraded yet.
    pub fn start_program(c: &Cluster, name: &str, extra: &[&str], program: PathBuf) -> Service {
        let dir = std::env::temp_dir().join(format!("hsv-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut args: Vec<String> = ["serve", "--meta", &c.map, "--dir", dir.to_str().unwrap()]
            .iter()
            .map(|a| a.to_string())
            .collect();
        args.extend(extra.iter().map(|a| a.to_string()));
        Service {
            child: Self::spawn(&program, &args),
            dir,
            args,
            program,
        }
    }

    fn spawn(program: &Path, args: &[String]) -> Child {
        let mut child = Command::new(program)
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("hyperstor-vhost");
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        assert!(line.contains("control socket"), "{line:?}");
        child
    }

    /// Stops it with SIGTERM and starts it again on the same directory,
    /// as systemd's restart does; returns once it answers again.
    pub fn restart(&mut self) {
        self.pause();
        self.resume();
    }

    /// Stops it with SIGTERM, keeping its directory (and state file).
    pub fn pause(&mut self) {
        self.terminate();
        self.wait_stopped();
    }

    /// Sends SIGTERM without waiting for it to exit.
    pub fn terminate(&self) {
        // SAFETY: kill on our own child's pid.
        unsafe { libc::kill(self.child.id() as i32, libc::SIGTERM) };
    }

    /// Waits for it to exit after [`Service::terminate`].
    pub fn wait_stopped(&mut self) {
        let st = self.child.wait().unwrap();
        assert!(st.success(), "hyperstor-vhost exited with {st}");
    }

    /// Kills it, as a crash would, keeping its directory.
    pub fn kill(&mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }

    /// Starts it again after [`Service::pause`] or [`Service::kill`].
    pub fn resume(&mut self) {
        self.child = Self::spawn(&self.program, &self.args);
    }

    /// The volumes it serves, as `list` answers.
    pub fn listed(&self) -> Vec<String> {
        let r = self.ctl(serde_json::json!({"id": 1, "op": "list"}));
        r["ok"]["disks"]
            .as_array()
            .unwrap_or_else(|| panic!("{r}"))
            .iter()
            .map(|d| d["volume"].as_str().unwrap().to_string())
            .collect()
    }

    /// One control request; the reply.
    pub fn ctl(&self, req: Value) -> Value {
        let mut s = UnixStream::connect(self.dir.join("control.sock")).unwrap();
        writeln!(s, "{req}").unwrap();
        let mut line = String::new();
        BufReader::new(s).read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    }

    pub fn attach(&self, volume: &str, take: &str) -> Value {
        self.ctl(serde_json::json!({"id": 1, "op": "attach", "args": {
            "volume": volume, "serial": "disk-under-test", "take": take}}))
    }

    /// The service's process id, for reading its CPU time.
    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub fn stop(mut self) {
        // SAFETY: kill on our own child's pid.
        unsafe { libc::kill(self.child.id() as i32, libc::SIGTERM) };
        let st = self.child.wait().unwrap();
        assert!(st.success(), "hyperstor-vhost exited with {st}");
        let _ = std::fs::remove_dir_all(&self.dir);
        self.dir.clear();
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        if self.dir.as_os_str().is_empty() {
            return;
        }
        // SAFETY: kill on our own child's pid.
        unsafe { libc::kill(self.child.id() as i32, libc::SIGTERM) };
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

const QSIZE: u16 = 64;
const DESC: u64 = 0x0;
const AVAIL: u64 = 0x1000;
const USED: u64 = 0x2000;
const BUFS: u64 = 0x10000;
const MEM: usize = 16 << 20;

/// The hypervisor's side of one disk: guest memory, one queue, and the
/// vhost-user connection.
pub struct Guest {
    mem: GuestMemoryMmap,
    /// The connection: dropping it disconnects, as a hypervisor exiting.
    front: Frontend,
    /// The virtio features acked.
    features: u64,
    /// The guest's memory as the frontend maps it.
    host: u64,
    kick: EventFd,
    call: EventFd,
    avail: u16,
    used: u16,
    config: Vec<u8>,
    /// How long a request may take before the test fails (10 s).
    pub wait: Duration,
    /// Make requests available without notifying, as a guest does while
    /// the device polls (D293), and notify only if one isn't taken
    /// within this long; [`Guest::late_kicks`] counts those.
    pub kick_after: Option<Duration>,
    pub late_kicks: u32,
    /// The in-flight buffer the service gave (D145), kept as a hypervisor
    /// keeps it across the service's restarts.
    pub inflight: Option<File>,
    /// The guest's memory, which [`Guest::connect_migrated`] shares.
    memfd: File,
}

impl Guest {
    /// The connection's socket, to watch for the service hanging up.
    pub fn socket_fd(&self) -> i32 {
        self.front.as_raw_fd()
    }

    /// Waits up to `limit` for the service to hang up on socket `fd`
    /// ([`Guest::socket_fd`]); whether it did.
    pub fn hung_up(fd: i32, limit: Duration) -> bool {
        let mut p = libc::pollfd {
            fd,
            events: libc::POLLRDHUP,
            revents: 0,
        };
        // SAFETY: one pollfd on the stack, for a socket the caller holds.
        let n = unsafe { libc::poll(&mut p, 1, limit.as_millis() as i32) };
        n == 1 && p.revents & (libc::POLLRDHUP | libc::POLLHUP) != 0
    }

    /// Connects and sets up queue 0, with or without `EVENT_IDX`.
    pub fn connect(socket: &Path, event_idx: bool) -> Guest {
        Self::connect_bound(socket, event_idx, None)
    }

    /// A migration's target hypervisor connecting while `from`'s memory is
    /// still being copied (#738): the same guest memory (shared here, as
    /// the copy ends up the same), and queue 0 set up at once from
    /// `from`'s ring indexes, as the target sets its rings up before the
    /// switch.
    pub fn connect_migrated(socket: &Path, from: &Guest) -> Guest {
        let mut g = Self::connect_with(
            socket,
            from.features & (1 << 29) != 0,
            None,
            false,
            Some((&from.memfd, from.avail)),
        );
        g.used = from.used;
        g
    }

    /// [`Guest::connect`], with the guest's memory bound to NUMA `node`
    /// first, as a hypervisor binds a guest placed on a node (`mbind` on
    /// its memfd; G59).
    pub fn connect_bound(socket: &Path, event_idx: bool, node: Option<u32>) -> Guest {
        Self::connect_with(socket, event_idx, node, false, None)
    }

    /// [`Guest::connect`], with all the guest's memory written first by
    /// this thread, so its pages are on this thread's node, as an unbound
    /// guest's pages are where its vCPUs first touched them (G59).
    pub fn connect_touched(socket: &Path, event_idx: bool) -> Guest {
        Self::connect_with(socket, event_idx, None, true, None)
    }

    /// `share`: another guest's memory, and the ring index to start from.
    fn connect_with(
        socket: &Path,
        event_idx: bool,
        node: Option<u32>,
        touch: bool,
        share: Option<(&File, u16)>,
    ) -> Guest {
        let memfd = match share {
            Some((f, _)) => f.try_clone().unwrap(),
            None => {
                // SAFETY: memfd_create with a static name; the descriptor
                // is owned by the File below.
                let fd = unsafe { libc::memfd_create(c"guest".as_ptr(), libc::MFD_CLOEXEC) };
                assert!(fd >= 0);
                // SAFETY: a fresh descriptor nothing else owns.
                let memfd = unsafe { File::from_raw_fd(fd) };
                memfd.set_len(MEM as u64).unwrap();
                memfd
            }
        };
        let base = share.map_or(0, |(_, b)| b);
        let region =
            MmapRegion::from_file(FileOffset::new(memfd.try_clone().unwrap(), 0), MEM).unwrap();
        let host = region.as_ptr() as u64;
        if let Some(n) = node {
            let mut mask = [0u64; 16];
            mask[n as usize / 64] |= 1 << (n % 64);
            // SAFETY: mbind (MPOL_BIND) on the mapping just made, of MEM
            // bytes, with a local mask of 1024 bits.
            let r = unsafe {
                libc::syscall(
                    libc::SYS_mbind,
                    host as *mut libc::c_void,
                    MEM,
                    2 as libc::c_int,
                    mask.as_ptr(),
                    1024 as libc::c_ulong,
                    0 as libc::c_uint,
                )
            };
            assert_eq!(r, 0, "mbind: {}", std::io::Error::last_os_error());
        }
        if touch {
            // SAFETY: the MEM bytes just mapped, which nothing else uses yet.
            unsafe { std::ptr::write_bytes(host as *mut u8, 0, MEM) };
        }
        let mem = GuestMemoryMmap::from_regions(vec![
            GuestRegionMmap::new(region, GuestAddress(0)).unwrap(),
        ])
        .unwrap();
        let mut front = Frontend::connect(socket, 1).unwrap();
        front.set_owner().unwrap();
        let offered = front.get_features().unwrap();
        // Without EVENT_IDX every completion calls; with it (as Linux
        // guests negotiate), the used ring's avail_event and the avail
        // ring's used_event, left at 0, still ask for a call per request.
        let want = if event_idx {
            offered
        } else {
            offered & !(1 << 29)
        };
        assert!(!event_idx || offered & (1 << 29) != 0);
        front.set_features(want).unwrap();
        let pf = front.get_protocol_features().unwrap();
        assert!(pf.contains(VhostUserProtocolFeatures::CONFIG));
        // The dirty-page log too, when offered (D349), as a hypervisor
        // that migrates takes it.
        front
            .set_protocol_features(
                VhostUserProtocolFeatures::MQ
                    | VhostUserProtocolFeatures::CONFIG
                    | VhostUserProtocolFeatures::REPLY_ACK
                    | (pf & VhostUserProtocolFeatures::LOG_SHMFD)
                    | (pf & VhostUserProtocolFeatures::INFLIGHT_SHMFD),
            )
            .unwrap();
        assert!(front.get_queue_num().unwrap() >= 1);
        let (_, config) = front
            .get_config(0, 60, VhostUserConfigFlags::WRITABLE, &[0; 60])
            .unwrap();
        front
            .set_mem_table(&[VhostUserMemoryRegionInfo {
                guest_phys_addr: 0,
                memory_size: MEM as u64,
                userspace_addr: host,
                mmap_offset: 0,
                mmap_handle: memfd.as_raw_fd(),
            }])
            .unwrap();
        front.set_vring_num(0, QSIZE).unwrap();
        // In-flight tracking when offered, as Cloud Hypervisor and QEMU
        // take it: asked for, then handed back, before the ring is placed.
        let inflight = pf
            .contains(VhostUserProtocolFeatures::INFLIGHT_SHMFD)
            .then(|| {
                let (info, file) = front
                    .get_inflight_fd(&VhostUserInflight {
                        num_queues: 1,
                        queue_size: QSIZE,
                        ..Default::default()
                    })
                    .unwrap();
                front.set_inflight_fd(&info, file.as_raw_fd()).unwrap();
                file
            });
        front
            .set_vring_addr(
                0,
                &VringConfigData {
                    queue_max_size: QSIZE,
                    queue_size: QSIZE,
                    flags: 0,
                    desc_table_addr: host + DESC,
                    used_ring_addr: host + USED,
                    avail_ring_addr: host + AVAIL,
                    log_addr: None,
                },
            )
            .unwrap();
        front.set_vring_base(0, base).unwrap();
        let kick = EventFd::new(0).unwrap();
        let call = EventFd::new(0).unwrap();
        front.set_vring_call(0, &call).unwrap();
        front.set_vring_kick(0, &kick).unwrap();
        front.set_vring_enable(0, true).unwrap();
        Guest {
            mem,
            front,
            features: want,
            host,
            kick,
            call,
            avail: base,
            used: base,
            wait: Duration::from_secs(10),
            kick_after: None,
            late_kicks: 0,
            config: config.to_vec(),
            inflight,
            memfd,
        }
    }

    /// Turns dirty-page logging on, as a hypervisor starting a live
    /// migration does (D349): a log for the guest's memory
    /// (`SET_LOG_BASE`), `VHOST_F_LOG_ALL`, and the used ring logged at its
    /// own address. Returns the log.
    pub fn start_log(&mut self) -> File {
        // SAFETY: memfd_create with a static name; the descriptor is owned
        // by the File below.
        let fd = unsafe { libc::memfd_create(c"dirty-log".as_ptr(), libc::MFD_CLOEXEC) };
        assert!(fd >= 0);
        // SAFETY: a fresh descriptor nothing else owns.
        let log = unsafe { File::from_raw_fd(fd) };
        let size = (MEM as u64 / 4096).div_ceil(8);
        log.set_len(4096).unwrap();
        self.front
            .set_log_base(
                0,
                Some(VhostUserDirtyLogRegion {
                    mmap_size: size,
                    mmap_offset: 0,
                    mmap_handle: log.as_raw_fd(),
                }),
            )
            .unwrap();
        self.front.set_features(self.features | 1 << 26).unwrap();
        self.front
            .set_vring_addr(
                0,
                &VringConfigData {
                    queue_max_size: QSIZE,
                    queue_size: QSIZE,
                    flags: 1,
                    desc_table_addr: self.host + DESC,
                    used_ring_addr: self.host + USED,
                    avail_ring_addr: self.host + AVAIL,
                    log_addr: Some(USED),
                },
            )
            .unwrap();
        log
    }

    /// The guest pages marked in a dirty-page log, in order.
    pub fn dirty_pages(log: &File) -> Vec<u64> {
        use std::os::unix::fs::FileExt;
        let mut b = vec![0u8; (MEM / 4096).div_ceil(8)];
        log.read_exact_at(&mut b, 0).unwrap();
        (0..b.len() as u64 * 8)
            .filter(|p| b[(*p / 8) as usize] & (1 << (p % 8)) != 0)
            .collect()
    }

    /// Clears a dirty-page log, as a hypervisor does between its copies.
    pub fn clear_log(log: &File) {
        use std::os::unix::fs::FileExt;
        log.write_all_at(&vec![0u8; (MEM / 4096).div_ceil(8)], 0)
            .unwrap();
    }

    /// The pages of `len` bytes from guest address `gpa`.
    pub fn pages(gpa: u64, len: u64) -> std::ops::RangeInclusive<u64> {
        gpa / 4096..=(gpa + len - 1) / 4096
    }

    /// Where requests' buffers, status bytes and the used ring are in the
    /// guest's memory: (headers, data, the status of [`Guest::request`],
    /// the used ring).
    pub fn layout() -> (u64, u64, u64, u64) {
        (BUFS, BUFS + 0x1000, MEM as u64 - 1, USED)
    }

    /// Stops queue 0 (`GET_VRING_BASE`), as a hypervisor pausing the
    /// guest does: the ring's next available index.
    pub fn stop_ring(&mut self) -> u32 {
        self.front.get_vring_base(0).unwrap()
    }

    /// Turns queue 0 off (`SET_VRING_ENABLE`), as Cloud Hypervisor pausing
    /// the guest does; returns once the device has answered.
    pub fn disable_ring(&mut self) {
        self.front.set_hdr_flags(VhostUserHeaderFlag::NEED_REPLY);
        self.front.set_vring_enable(0, false).unwrap();
    }

    /// Waits until the device has taken every request made available
    /// (with `EVENT_IDX` only): its `avail_event`, which it writes as it
    /// turns notifications back on after taking them, reaches the avail
    /// ring's index. A kick only wakes the device's ring later, so a
    /// message sent right after it can be handled first.
    pub fn wait_taken(&self) {
        assert!(self.features & 1 << 29 != 0, "needs EVENT_IDX");
        let t = Instant::now();
        loop {
            let mut ev = [0u8; 2];
            self.mem
                .read_slice(&mut ev, GuestAddress(USED + 4 + 8 * QSIZE as u64))
                .unwrap();
            if u16::from_le_bytes(ev) == self.avail {
                return;
            }
            assert!(t.elapsed() < self.wait, "requests not taken");
            std::thread::sleep(Duration::from_micros(100));
        }
    }

    /// The avail ring's index: requests made available so far.
    pub fn avail_idx(&self) -> u16 {
        self.avail
    }

    /// Sets the avail ring's index `by` past the requests made available
    /// and kicks, as a ring whose index went out of step with the device
    /// (I497): more than a ring ahead, its entries can't be read.
    pub fn jump_avail(&mut self, by: u16) {
        let idx = self.avail.wrapping_add(by);
        self.mem
            .write_slice(&idx.to_le_bytes(), GuestAddress(AVAIL + 2))
            .unwrap();
        self.kick.write(1).unwrap();
    }

    /// The ring's size.
    pub fn queue_size() -> u16 {
        QSIZE
    }

    /// The used ring's index, as the device last wrote it.
    pub fn used_idx(&self) -> u16 {
        let mut idx = [0u8; 2];
        self.mem
            .read_slice(&mut idx, GuestAddress(USED + 2))
            .unwrap();
        u16::from_le_bytes(idx)
    }

    /// A little-endian field of the device's configuration space.
    pub fn config_u32(&self, at: usize) -> u32 {
        u32::from_le_bytes(self.config[at..at + 4].try_into().unwrap())
    }

    pub fn config_u8(&self, at: usize) -> u8 {
        self.config[at]
    }

    pub fn capacity(&self) -> u64 {
        u64::from_le_bytes(self.config[0..8].try_into().unwrap()) * 512
    }

    /// Puts descriptor `i`: (address, length, write-only), chained to i+1.
    fn desc(&self, i: u16, addr: u64, len: u32, write: bool, last: bool) {
        let at = GuestAddress(DESC + 16 * i as u64);
        let mut d = addr.to_le_bytes().to_vec();
        d.extend(len.to_le_bytes());
        let flags: u16 = (!last as u16) | ((write as u16) << 1);
        d.extend(flags.to_le_bytes());
        d.extend((i + 1).to_le_bytes());
        self.mem.write_slice(&d, at).unwrap();
    }

    /// One request: a header, then `out` (data the device reads) or `in_len`
    /// bytes the device writes, then the status. Returns (status, data in,
    /// bytes the device said it wrote).
    pub fn request(
        &mut self,
        kind: u32,
        sector: u64,
        out: &[u8],
        in_len: u32,
    ) -> (u8, Vec<u8>, u32) {
        let hdr = GuestAddress(BUFS);
        let data = BUFS + 0x1000;
        let mut h = kind.to_le_bytes().to_vec();
        h.extend(0u32.to_le_bytes());
        h.extend(sector.to_le_bytes());
        self.mem.write_slice(&h, hdr).unwrap();
        // The last byte of guest memory, past any request's data.
        let status = MEM as u64 - 1;
        assert!(
            data + out.len().max(in_len as usize) as u64 <= status,
            "a request's data fits in the guest's memory"
        );
        self.mem.write_slice(&[0xff], GuestAddress(status)).unwrap();
        // Data in two descriptors, to cross a segment boundary.
        let mut n = 0u16;
        self.desc(n, BUFS, 16, false, false);
        n += 1;
        let (len, write) = if out.is_empty() {
            (in_len, true)
        } else {
            self.mem.write_slice(out, GuestAddress(data)).unwrap();
            (out.len() as u32, false)
        };
        if len > 0 {
            let first = (len / 2).next_multiple_of(512).min(len);
            self.desc(n, data, first, write, false);
            n += 1;
            if len > first {
                self.desc(n, data + first as u64, len - first, write, false);
                n += 1;
            }
        }
        self.desc(n, status, 1, true, true);
        // The avail ring: this chain's head (0), then the index.
        let slot = AVAIL + 4 + 2 * (self.avail % QSIZE) as u64;
        self.mem
            .write_slice(&0u16.to_le_bytes(), GuestAddress(slot))
            .unwrap();
        self.avail = self.avail.wrapping_add(1);
        self.mem
            .write_slice(&self.avail.to_le_bytes(), GuestAddress(AVAIL + 2))
            .unwrap();
        let used_now = |m: &GuestMemoryMmap| {
            let mut idx = [0u8; 2];
            m.read_slice(&mut idx, GuestAddress(USED + 2)).unwrap();
            u16::from_le_bytes(idx)
        };
        match self.kick_after {
            None => self.kick.write(1).unwrap(),
            Some(d) => {
                std::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst);
                let t = Instant::now();
                while used_now(&self.mem) == self.used && t.elapsed() < d {
                    std::hint::spin_loop();
                }
                if used_now(&self.mem) == self.used {
                    self.late_kicks += 1;
                    self.kick.write(1).unwrap();
                }
            }
        }
        let t = Instant::now();
        loop {
            if used_now(&self.mem) != self.used {
                break;
            }
            assert!(t.elapsed() < self.wait, "no completion");
            // Looking as the device polls (D293), so the next request
            // follows at once; otherwise at leisure.
            if self.kick_after.is_some() {
                std::hint::spin_loop();
            } else {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        let elem = USED + 4 + 8 * (self.used % QSIZE) as u64;
        self.used = self.used.wrapping_add(1);
        let mut e = [0u8; 8];
        self.mem.read_slice(&mut e, GuestAddress(elem)).unwrap();
        assert_eq!(u32::from_le_bytes(e[0..4].try_into().unwrap()), 0, "head");
        let written = u32::from_le_bytes(e[4..8].try_into().unwrap());
        let mut st = [0u8];
        self.mem.read_slice(&mut st, GuestAddress(status)).unwrap();
        let mut back = vec![0; if out.is_empty() { in_len as usize } else { 0 }];
        self.mem.read_slice(&mut back, GuestAddress(data)).unwrap();
        (st[0], back, written)
    }

    /// Writes made available all at once, one chain each (up to 16 of
    /// up to 64 KiB), so the device has them in flight together; waits
    /// for every one and returns their statuses, in completion order.
    pub fn write_together(&mut self, writes: &[(u64, &[u8])]) -> Vec<u8> {
        assert!(writes.len() <= 16);
        let data = BUFS + 0x1000;
        let status = data + (8 << 20);
        for (k, (off, bytes)) in writes.iter().enumerate() {
            assert!(bytes.len() <= 64 << 10);
            let k16 = k as u16;
            let (h, d, st) = (
                BUFS + 16 * k as u64,
                data + (k as u64) * 0x10000,
                status + k as u64,
            );
            let mut hdr = T_OUT.to_le_bytes().to_vec();
            hdr.extend(0u32.to_le_bytes());
            hdr.extend((off / 512).to_le_bytes());
            self.mem.write_slice(&hdr, GuestAddress(h)).unwrap();
            self.mem.write_slice(bytes, GuestAddress(d)).unwrap();
            self.mem.write_slice(&[0xff], GuestAddress(st)).unwrap();
            self.desc(3 * k16, h, 16, false, false);
            self.desc(3 * k16 + 1, d, bytes.len() as u32, false, false);
            self.desc(3 * k16 + 2, st, 1, true, true);
            let slot = AVAIL + 4 + 2 * (self.avail % QSIZE) as u64;
            self.mem
                .write_slice(&(3 * k16).to_le_bytes(), GuestAddress(slot))
                .unwrap();
            self.avail = self.avail.wrapping_add(1);
        }
        self.mem
            .write_slice(&self.avail.to_le_bytes(), GuestAddress(AVAIL + 2))
            .unwrap();
        self.kick.write(1).unwrap();
        let want = self.used.wrapping_add(writes.len() as u16);
        let t = Instant::now();
        loop {
            let mut idx = [0u8; 2];
            self.mem
                .read_slice(&mut idx, GuestAddress(USED + 2))
                .unwrap();
            if u16::from_le_bytes(idx) == want {
                break;
            }
            assert!(t.elapsed() < self.wait, "no completion");
            std::thread::sleep(Duration::from_millis(1));
        }
        let mut out = Vec::new();
        while self.used != want {
            let elem = USED + 4 + 8 * (self.used % QSIZE) as u64;
            self.used = self.used.wrapping_add(1);
            let mut e = [0u8; 8];
            self.mem.read_slice(&mut e, GuestAddress(elem)).unwrap();
            let k = u32::from_le_bytes(e[0..4].try_into().unwrap()) as u64 / 3;
            let mut st = [0u8];
            self.mem
                .read_slice(&mut st, GuestAddress(status + k))
                .unwrap();
            out.push(st[0]);
        }
        out
    }

    /// `n` reads of `len` bytes at `off` made available all at once (up
    /// to 32), each a header and one buffer holding the data and the
    /// status, all into the same buffer: so the device has many large
    /// requests in flight in little guest memory. Waits for every one;
    /// returns the bytes the device said each wrote.
    pub fn read_together(&mut self, n: u16, off: u64, len: u32) -> Vec<u32> {
        self.post_reads(n, off, len);
        self.wait_reads(n)
    }

    /// [`Guest::read_together`]'s reads made available and notified,
    /// without waiting for them: [`Guest::wait_reads`] does.
    pub fn post_reads(&mut self, n: u16, off: u64, len: u32) {
        assert!(n <= QSIZE / 2 && (len as u64) < (MEM as u64) - BUFS - 0x1000);
        let data = BUFS + 0x1000;
        for k in 0..n {
            let h = BUFS + 16 * k as u64;
            let mut hdr = T_IN.to_le_bytes().to_vec();
            hdr.extend(0u32.to_le_bytes());
            hdr.extend((off / 512).to_le_bytes());
            self.mem.write_slice(&hdr, GuestAddress(h)).unwrap();
            self.desc(2 * k, h, 16, false, false);
            self.desc(2 * k + 1, data, len + 1, true, true);
            let slot = AVAIL + 4 + 2 * (self.avail % QSIZE) as u64;
            self.mem
                .write_slice(&(2 * k).to_le_bytes(), GuestAddress(slot))
                .unwrap();
            self.avail = self.avail.wrapping_add(1);
        }
        self.mem
            .write_slice(&self.avail.to_le_bytes(), GuestAddress(AVAIL + 2))
            .unwrap();
        self.kick.write(1).unwrap();
    }

    /// Waits for the next `n` completions; the bytes the device said each
    /// wrote.
    pub fn wait_reads(&mut self, n: u16) -> Vec<u32> {
        let want = self.used.wrapping_add(n);
        let t = Instant::now();
        loop {
            let mut idx = [0u8; 2];
            self.mem
                .read_slice(&mut idx, GuestAddress(USED + 2))
                .unwrap();
            if u16::from_le_bytes(idx) == want {
                break;
            }
            assert!(t.elapsed() < self.wait, "no completion");
            std::thread::sleep(Duration::from_millis(1));
        }
        let mut out = Vec::new();
        while self.used != want {
            let elem = USED + 4 + 8 * (self.used % QSIZE) as u64;
            self.used = self.used.wrapping_add(1);
            let mut e = [0u8; 8];
            self.mem.read_slice(&mut e, GuestAddress(elem)).unwrap();
            out.push(u32::from_le_bytes(e[4..8].try_into().unwrap()));
        }
        out
    }

    pub fn read(&mut self, off: u64, len: u32) -> Vec<u8> {
        let (s, d, w) = self.request(T_IN, off / 512, &[], len);
        assert_eq!((s, w), (S_OK, len + 1), "read {len} at {off}");
        d
    }

    pub fn write(&mut self, off: u64, data: &[u8]) {
        let (s, _, _) = self.request(T_OUT, off / 512, data, 0);
        assert_eq!(s, S_OK, "write {} at {off}", data.len());
    }

    /// Whether the device called since last asked.
    pub fn called(&self) -> bool {
        // A non-blocking read of the call eventfd.
        let mut v = 0u64;
        // SAFETY: reads 8 bytes into a local u64 from our eventfd.
        let n = unsafe {
            let fl = libc::fcntl(self.call.as_raw_fd(), libc::F_GETFL);
            libc::fcntl(self.call.as_raw_fd(), libc::F_SETFL, fl | libc::O_NONBLOCK);
            libc::read(self.call.as_raw_fd(), (&mut v as *mut u64).cast(), 8)
        };
        n == 8 && v > 0
    }
}

/// Bytes that differ from block to block and seed to seed.
pub fn pattern(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31) ^ seed)
        .collect()
}
