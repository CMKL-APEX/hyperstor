//! Playing the hypervisor of a VM that mounts a filesystem over virtio-fs
//! from `hyperstor-vhost` (H2e; 29-hsfs.md §32.4): guest memory in a
//! memfd, the high-priority queue and one request queue laid out in it by
//! hand, and each FUSE request as a descriptor chain, its message readable
//! and room for the answer writable, as Linux's virtio-fs driver sends
//! them.

use crate::{Cluster, env_args, free_ports, wait_for};
use hyperstor_fuse::abi::{self, op};
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use vhost::vhost_user::message::{VhostUserInflight, VhostUserProtocolFeatures};
use vhost::vhost_user::{Frontend, VhostUserFrontend};
use vhost::{VhostBackend, VhostUserMemoryRegionInfo, VringConfigData};
use vm_memory::{Bytes, FileOffset, GuestAddress, GuestMemoryMmap, GuestRegionMmap, MmapRegion};
use vmm_sys_util::eventfd::EventFd;

const QSIZE: u16 = 64;
const MEM: usize = 8 << 20;
/// Each queue's descriptor table, avail and used rings, 16 KiB apart.
const RINGS: u64 = 0x4000;
/// Where a request's message goes, and its answer.
const MSG: u64 = 0x10000;
const ANSWER: u64 = 0x10000 + (3 << 20);

struct Ring {
    kick: EventFd,
    _call: EventFd,
    avail: u16,
    used: u16,
}

/// The hypervisor's side of one virtio-fs device.
pub struct FsGuest {
    mem: GuestMemoryMmap,
    _front: Frontend,
    rings: Vec<Ring>,
    unique: u64,
    /// The caller every request names.
    pub who: (u32, u32),
    /// How long a request may take before the test fails.
    pub wait: Duration,
}

/// An answer: its error (0, or an error number) and its body.
pub type Answer = (i32, Vec<u8>);

impl FsGuest {
    /// Connects to `socket` and sets up the high-priority queue and one
    /// request queue, as Cloud Hypervisor does for `--fs`.
    pub fn connect(socket: &Path) -> FsGuest {
        // SAFETY: memfd_create with a static name; the File owns it.
        let fd = unsafe { libc::memfd_create(c"guest".as_ptr(), libc::MFD_CLOEXEC) };
        assert!(fd >= 0);
        // SAFETY: a fresh descriptor nothing else owns.
        let memfd = unsafe { File::from_raw_fd(fd) };
        memfd.set_len(MEM as u64).unwrap();
        let region =
            MmapRegion::from_file(FileOffset::new(memfd.try_clone().unwrap(), 0), MEM).unwrap();
        let host = region.as_ptr() as u64;
        let mem = GuestMemoryMmap::from_regions(vec![
            GuestRegionMmap::new(region, GuestAddress(0)).unwrap(),
        ])
        .unwrap();
        let mut front = Frontend::connect(socket, 2).unwrap();
        front.set_owner().unwrap();
        let offered = front.get_features().unwrap();
        // VERSION_1 and the protocol features, as a hypervisor takes them.
        assert!(offered & (1 << 32) != 0, "virtio 1: {offered:x}");
        front.set_features(offered).unwrap();
        let pf = front.get_protocol_features().unwrap();
        front
            .set_protocol_features(
                VhostUserProtocolFeatures::MQ
                    | VhostUserProtocolFeatures::REPLY_ACK
                    | (pf & VhostUserProtocolFeatures::INFLIGHT_SHMFD),
            )
            .unwrap();
        assert!(front.get_queue_num().unwrap() >= 2);
        front
            .set_mem_table(&[VhostUserMemoryRegionInfo {
                guest_phys_addr: 0,
                memory_size: MEM as u64,
                userspace_addr: host,
                mmap_offset: 0,
                mmap_handle: memfd.as_raw_fd(),
            }])
            .unwrap();
        if pf.contains(VhostUserProtocolFeatures::INFLIGHT_SHMFD) {
            let (info, file) = front
                .get_inflight_fd(&VhostUserInflight {
                    num_queues: 2,
                    queue_size: QSIZE,
                    ..Default::default()
                })
                .unwrap();
            front.set_inflight_fd(&info, file.as_raw_fd()).unwrap();
        }
        let mut rings = Vec::new();
        for q in 0..2usize {
            let base = RINGS * q as u64;
            front.set_vring_num(q, QSIZE).unwrap();
            front
                .set_vring_addr(
                    q,
                    &VringConfigData {
                        queue_max_size: QSIZE,
                        queue_size: QSIZE,
                        flags: 0,
                        desc_table_addr: host + base,
                        used_ring_addr: host + base + 0x2000,
                        avail_ring_addr: host + base + 0x1000,
                        log_addr: None,
                    },
                )
                .unwrap();
            front.set_vring_base(q, 0).unwrap();
            let kick = EventFd::new(0).unwrap();
            let call = EventFd::new(0).unwrap();
            front.set_vring_call(q, &call).unwrap();
            front.set_vring_kick(q, &kick).unwrap();
            front.set_vring_enable(q, true).unwrap();
            rings.push(Ring {
                kick,
                _call: call,
                avail: 0,
                used: 0,
            });
        }
        FsGuest {
            mem,
            _front: front,
            rings,
            unique: 0,
            who: (0, 0),
            wait: Duration::from_secs(20),
        }
    }

    fn desc(&self, q: usize, i: u16, addr: u64, len: u32, write: bool, last: bool) {
        let at = GuestAddress(RINGS * q as u64 + 16 * i as u64);
        let mut d = addr.to_le_bytes().to_vec();
        d.extend(len.to_le_bytes());
        let flags: u16 = (!last as u16) | ((write as u16) << 1);
        d.extend(flags.to_le_bytes());
        d.extend((i + 1).to_le_bytes());
        self.mem.write_slice(&d, at).unwrap();
    }

    /// Puts `msg` on queue `q` with `room` bytes for its answer; waits for
    /// the device to give the chain back, and returns what it wrote.
    fn chain(&mut self, q: usize, msg: &[u8], room: u32) -> Vec<u8> {
        self.mem.write_slice(msg, GuestAddress(MSG)).unwrap();
        // The message in two parts where it is long, as a guest's pages.
        let split = if msg.len() > 4096 { 4096 } else { msg.len() };
        let mut n = 0u16;
        self.desc(
            q,
            n,
            MSG,
            split as u32,
            false,
            room == 0 && split == msg.len(),
        );
        n += 1;
        if split < msg.len() {
            let len = (msg.len() - split) as u32;
            self.desc(q, n, MSG + split as u64, len, false, room == 0);
            n += 1;
        }
        if room > 0 {
            self.desc(q, n, ANSWER, room, true, true);
        }
        let base = RINGS * q as u64;
        let r = &mut self.rings[q];
        let slot = base + 0x1000 + 4 + 2 * (r.avail % QSIZE) as u64;
        self.mem
            .write_slice(&0u16.to_le_bytes(), GuestAddress(slot))
            .unwrap();
        r.avail = r.avail.wrapping_add(1);
        self.mem
            .write_slice(&r.avail.to_le_bytes(), GuestAddress(base + 0x1000 + 2))
            .unwrap();
        r.kick.write(1).unwrap();
        let t = Instant::now();
        let used_now = |m: &GuestMemoryMmap| {
            let mut idx = [0u8; 2];
            m.read_slice(&mut idx, GuestAddress(base + 0x2000 + 2))
                .unwrap();
            u16::from_le_bytes(idx)
        };
        while used_now(&self.mem) == self.rings[q].used {
            assert!(t.elapsed() < self.wait, "no answer on queue {q}");
            std::thread::sleep(Duration::from_millis(1));
        }
        let r = &mut self.rings[q];
        let elem = base + 0x2000 + 4 + 8 * (r.used % QSIZE) as u64;
        r.used = r.used.wrapping_add(1);
        let mut e = [0u8; 8];
        self.mem.read_slice(&mut e, GuestAddress(elem)).unwrap();
        let written = u32::from_le_bytes(e[4..8].try_into().unwrap());
        let mut out = vec![0u8; written as usize];
        self.mem.read_slice(&mut out, GuestAddress(ANSWER)).unwrap();
        out
    }

    fn message(&mut self, opcode: u32, node: u64, arg: &[u8], payload: &[u8]) -> (u64, Vec<u8>) {
        self.unique += 2;
        let mut w = abi::Writer::default();
        abi::InHeader {
            len: (abi::IN_HEADER + arg.len() + payload.len()) as u32,
            opcode,
            unique: self.unique,
            nodeid: node,
            uid: self.who.0,
            gid: self.who.1,
            pid: 1,
            total_extlen: 0,
        }
        .encode(&mut w);
        w.bytes(arg).bytes(payload);
        (self.unique, w.0)
    }

    /// One request on the request queue, with up to `room` bytes of answer
    /// (besides its header).
    pub fn call(
        &mut self,
        opcode: u32,
        node: u64,
        arg: &[u8],
        payload: &[u8],
        room: u32,
    ) -> Answer {
        let (unique, msg) = self.message(opcode, node, arg, payload);
        let out = self.chain(1, &msg, abi::OUT_HEADER as u32 + room);
        let h = abi::OutHeader::decode(&out).unwrap_or_else(|| panic!("an answer: {out:?}"));
        assert_eq!(h.unique, unique);
        assert_eq!(h.len as usize, out.len());
        (-h.error, out[abi::OUT_HEADER..].to_vec())
    }

    /// `forget` on the high-priority queue: no answer.
    pub fn forget(&mut self, node: u64) {
        let (_, msg) = self.message(op::FORGET, node, &1u64.to_ne_bytes(), &[]);
        assert!(self.chain(0, &msg, 0).is_empty());
    }

    /// `INIT`: the flags the device answered.
    pub fn init(&mut self) -> abi::InitOut {
        let mut w = abi::Writer::default();
        abi::InitIn {
            major: 7,
            minor: 41,
            max_readahead: 128 << 10,
            flags: abi::init::ASYNC_READ
                | abi::init::BIG_WRITES
                | abi::init::MAX_PAGES
                | abi::init::POSIX_LOCKS
                | abi::init::FLOCK_LOCKS,
        }
        .encode(&mut w);
        let (e, body) = self.call(op::INIT, 0, &w.0, &[], 64);
        assert_eq!(e, 0);
        abi::InitOut::decode(&body).unwrap()
    }

    /// `name`'s inode under `parent`, or the error.
    pub fn lookup(&mut self, parent: u64, name: &str) -> Result<(u64, abi::FuseAttr), i32> {
        let (e, body) = self.call(
            op::LOOKUP,
            parent,
            &[],
            &z(name),
            abi::EntryOut::SIZE as u32,
        );
        entry(e, &body)
    }

    /// Creates and opens `name` with `flags`: its inode and handle.
    pub fn create(&mut self, parent: u64, name: &str, flags: u32) -> Result<(u64, u64), i32> {
        let mut w = abi::Writer::default();
        abi::MakeIn {
            flags,
            mode: 0o100644,
            ..Default::default()
        }
        .encode(op::CREATE, &mut w);
        let room = (abi::EntryOut::SIZE + abi::OpenOut::SIZE) as u32;
        let (e, body) = self.call(op::CREATE, parent, &w.0, &z(name), room);
        let (ino, _) = entry(e, &body)?;
        let fh = abi::OpenOut::decode(&body[abi::EntryOut::SIZE..])
            .unwrap()
            .fh;
        Ok((ino, fh))
    }

    pub fn mkdir(&mut self, parent: u64, name: &str) -> Result<u64, i32> {
        let mut w = abi::Writer::default();
        abi::MakeIn {
            mode: 0o040755,
            ..Default::default()
        }
        .encode(op::MKDIR, &mut w);
        let (e, body) = self.call(
            op::MKDIR,
            parent,
            &w.0,
            &z(name),
            abi::EntryOut::SIZE as u32,
        );
        entry(e, &body).map(|(i, _)| i)
    }

    /// Opens `ino` (`OPEN`, or `OPENDIR` for a directory): its handle.
    pub fn open(&mut self, ino: u64, flags: u32, dir: bool) -> Result<u64, i32> {
        let mut w = abi::Writer::default();
        abi::OpenIn { flags }.encode(&mut w);
        let opcode = if dir { op::OPENDIR } else { op::OPEN };
        let (e, body) = self.call(opcode, ino, &w.0, &[], abi::OpenOut::SIZE as u32);
        if e != 0 {
            return Err(e);
        }
        Ok(abi::OpenOut::decode(&body).unwrap().fh)
    }

    fn io(fh: u64, offset: u64, size: u32) -> Vec<u8> {
        let mut w = abi::Writer::default();
        abi::IoIn {
            fh,
            offset,
            size,
            ..Default::default()
        }
        .encode(&mut w);
        w.0
    }

    pub fn write(&mut self, ino: u64, fh: u64, offset: u64, data: &[u8]) -> Result<(), i32> {
        let arg = Self::io(fh, offset, data.len() as u32);
        let (e, body) = self.call(op::WRITE, ino, &arg, data, 8);
        if e != 0 {
            return Err(e);
        }
        assert_eq!(abi::first_u32(&body), Some(data.len() as u32));
        Ok(())
    }

    pub fn read(&mut self, ino: u64, fh: u64, offset: u64, size: u32) -> Result<Vec<u8>, i32> {
        let (e, body) = self.call(op::READ, ino, &Self::io(fh, offset, size), &[], size);
        if e != 0 {
            return Err(e);
        }
        Ok(body)
    }

    /// `readdir` of an open directory from `offset`: the names answered.
    pub fn readdir(&mut self, ino: u64, fh: u64, offset: u64) -> Result<Vec<String>, i32> {
        let (e, body) = self.call(op::READDIR, ino, &Self::io(fh, offset, 4096), &[], 4096);
        if e != 0 {
            return Err(e);
        }
        let mut names = Vec::new();
        let mut at = 0;
        while at + 24 <= body.len() {
            let len = u32::from_ne_bytes(body[at + 16..at + 20].try_into().unwrap()) as usize;
            names.push(String::from_utf8_lossy(&body[at + 24..at + 24 + len]).into_owned());
            at += abi::Dirent::size(len);
        }
        Ok(names)
    }

    pub fn getattr(&mut self, ino: u64) -> Result<abi::FuseAttr, i32> {
        let (e, body) = self.call(op::GETATTR, ino, &[0u8; 16], &[], 104);
        if e != 0 {
            return Err(e);
        }
        let mut r = abi::Reader::new(&body);
        r.skip(16);
        Ok(abi::FuseAttr::decode(&mut r))
    }

    /// Sets `ino`'s mode, uid and gid, those given.
    pub fn setattr(
        &mut self,
        ino: u64,
        mode: Option<u32>,
        ids: Option<(u32, u32)>,
    ) -> Result<(), i32> {
        // FATTR_MODE, FATTR_UID and FATTR_GID.
        let valid = u32::from(mode.is_some()) | if ids.is_some() { 6 } else { 0 };
        let (uid, gid) = ids.unwrap_or_default();
        let mut w = abi::Writer::default();
        w.u32(valid)
            .zeros(4 + 6 * 8 + 3 * 4)
            .u32(mode.unwrap_or(0))
            .zeros(4)
            .u32(uid)
            .u32(gid)
            .zeros(4);
        assert_eq!(w.0.len(), 88, "struct fuse_setattr_in");
        match self.call(op::SETATTR, ino, &w.0, &[], 104) {
            (0, _) => Ok(()),
            (e, _) => Err(e),
        }
    }

    /// fallocate(2) of `[offset, offset + length)` through handle `fh`,
    /// with `mode` (`abi::falloc`).
    pub fn fallocate(
        &mut self,
        ino: u64,
        fh: u64,
        offset: u64,
        length: u64,
        mode: u32,
    ) -> Result<(), i32> {
        let mut w = abi::Writer::default();
        abi::FallocateIn {
            fh,
            offset,
            length,
            mode,
        }
        .encode(&mut w);
        match self.call(op::FALLOCATE, ino, &w.0, &[], 0) {
            (0, _) => Ok(()),
            (e, _) => Err(e),
        }
    }

    /// `GETLK`, `SETLK` or `SETLKW` (by `opcode`) of `start..=end` for
    /// `owner` through handle `fh`: `flock`'s if `flock`. `GETLK`'s answer
    /// is the lock found, of type `F_UNLCK` if none.
    #[allow(clippy::too_many_arguments)]
    pub fn lock(
        &mut self,
        opcode: u32,
        ino: u64,
        fh: u64,
        owner: u64,
        typ: u32,
        (start, end): (u64, u64),
        flock: bool,
    ) -> Result<abi::FileLock, i32> {
        let mut w = abi::Writer::default();
        abi::LkIn {
            fh,
            owner,
            lk: abi::FileLock {
                start,
                end,
                typ,
                pid: 4242,
            },
            lk_flags: if flock { abi::LK_FLOCK } else { 0 },
        }
        .encode(&mut w);
        match self.call(opcode, ino, &w.0, &[], abi::FileLock::SIZE as u32) {
            (0, b) if opcode == op::GETLK => Ok(abi::FileLock::decode(&b).unwrap()),
            (0, _) => Ok(abi::FileLock::default()),
            (e, _) => Err(e),
        }
    }

    /// `flush` or `release` of handle `fh` by lock owner `owner`, with
    /// `release_flags`.
    pub fn close_as(
        &mut self,
        opcode: u32,
        ino: u64,
        fh: u64,
        owner: u64,
        release_flags: u32,
    ) -> Result<(), i32> {
        let mut w = abi::Writer::default();
        abi::ReleaseIn {
            fh,
            release_flags,
            lock_owner: owner,
        }
        .encode(&mut w);
        match self.call(opcode, ino, &w.0, &[], 0) {
            (0, _) => Ok(()),
            (e, _) => Err(e),
        }
    }

    /// `flush`, `fsync`, `release` or `releasedir` of handle `fh`.
    pub fn on_handle(&mut self, opcode: u32, ino: u64, fh: u64) -> Result<(), i32> {
        let mut arg = fh.to_ne_bytes().to_vec();
        arg.extend([0u8; 16]);
        match self.call(opcode, ino, &arg, &[], 0) {
            (0, _) => Ok(()),
            (e, _) => Err(e),
        }
    }
}

fn z(name: &str) -> Vec<u8> {
    let mut v = name.as_bytes().to_vec();
    v.push(0);
    v
}

fn entry(e: i32, body: &[u8]) -> Result<(u64, abi::FuseAttr), i32> {
    if e != 0 {
        return Err(e);
    }
    let en = abi::EntryOut::decode(body).expect("an entry");
    Ok((en.nodeid, en.attr))
}

/// The metadata server, started from its installed `fsmeta.env`.
pub struct Fsmeta(Child);

impl Drop for Fsmeta {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A cluster with a metadata server and a filesystem, `acme/ml/home`:
/// the cluster, the server, and the filesystem's id.
pub fn with_filesystem(name: &str) -> (Cluster, Fsmeta, String) {
    let port = free_ports(1);
    let c = Cluster::all_in_one_with(name, 3, &["--fsmeta", "--fsmeta-port", &port.to_string()]);
    let run = c.scratch.path("fsmeta-run");
    std::fs::create_dir_all(&run).unwrap();
    let log = c.scratch.path("fsmeta.log");
    let server = Fsmeta(
        Command::new(c.root.join("usr/local/bin/hyperstor-fsmeta"))
            .args(env_args(&c.root, &run, "fsmeta.env"))
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap(),
    );
    wait_for("the metadata server in the map", 30, || {
        std::fs::read_to_string(&log)
            .unwrap_or_default()
            .contains("listed in the map")
            .then_some(())
    });
    wait_for("every device's kind", 20, || {
        let s = c.ctl(&["status", "--json"]);
        (s.out.matches("\"kind\":\"file\"").count() == 3).then_some(())
    });
    c.ctl(&["pool", "create", "--name", "fast", "--classes", "file"])
        .ok();
    wait_for("pool fast in the map", 10, || {
        c.ctl(&["pools"]).has("fast").then_some(())
    });
    let made = c.ctl(&["tenant", "create", "--name", "acme"]).ok().out;
    let at = made.find("(id ").unwrap_or_else(|| panic!("{made}"));
    let acme = made[at + 4..].split(')').next().unwrap().to_string();
    c.ctl(&["project", "create", "--tenant", &acme, "--name", "ml"])
        .ok();
    c.hsfs(&["set", "pool=fast", "acme/ml"]).ok();
    let made = c.hsfs(&["create", "acme/ml/home"]).ok().out;
    let id = made
        .split(|ch: char| !ch.is_ascii_hexdigit())
        .find(|w| w.len() == 32)
        .unwrap_or_else(|| panic!("{made}"))
        .to_string();
    (c, server, id)
}
