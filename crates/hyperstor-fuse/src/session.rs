//! A FUSE connection served on the reactor (D470): the handshake over
//! `/dev/fuse`, then FUSE over io_uring, one queue per CPU the kernel may
//! run on, each with `depth` entries (00-filesystem.md FG2).
//!
//! The queues' `uring_cmd`s take 128-byte submission entries, which the
//! reactor's ring doesn't have, so they go on a small ring of their own
//! that the reactor waits on (its descriptor reads ready when completions
//! are in) and that is only ever entered from the reactor's thread.
//!
//! `/dev/fuse` is read too, for what the kernel never sends through the
//! queues (`forget`, `interrupt`) and anything sent before every queue
//! registered; the same handler serves both.

use crate::abi::{self, op};
use crate::fs::{FuseFs, Reply};
use crate::sys;
use io_uring::{IoUring, cqueue, squeue};
use std::cell::RefCell;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::rc::Rc;

/// What a connection is served with.
#[derive(Debug, Clone)]
pub struct Config {
    /// Entries per queue: requests one CPU's queue serves at once.
    pub depth: usize,
    /// The most a write carries, and a read answers.
    pub max_write: u32,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            depth: 2,
            max_write: 1 << 20,
        }
    }
}

struct Ring {
    ring: RefCell<IoUring<squeue::Entry128, cqueue::Entry>>,
    bufs: Vec<RefCell<sys::RingBuf>>,
    qids: Vec<u16>,
    dev: RawFd,
}

impl Ring {
    fn push(&self, e: squeue::Entry128) -> Result<(), String> {
        let mut ring = self.ring.borrow_mut();
        // SAFETY: the entry names this connection's descriptor, which
        // outlives the ring, and its buffers stay put until it ends.
        while unsafe { ring.submission().push(&e) }.is_err() {
            ring.submit().map_err(|e| format!("FUSE queues: {e}"))?;
        }
        ring.submit().map_err(|e| format!("FUSE queues: {e}"))?;
        Ok(())
    }
}

fn reply_bytes(unique: u64, r: &Reply) -> Option<(abi::OutHeader, Vec<u8>)> {
    let (error, body) = match r {
        Reply::None => return None,
        Reply::Error(e) => (-e, Vec::new()),
        Reply::Data(d) => (0, d.clone()),
    };
    let out = abi::OutHeader {
        len: (abi::OUT_HEADER + body.len()) as u32,
        error,
        unique,
    };
    Some((out, body))
}

/// The handshake: reads `INIT` and answers it. Refuses a kernel that
/// doesn't offer FUSE over io_uring (D470).
async fn init(dev: RawFd, cfg: &Config) -> Result<(), String> {
    let buf = vec![0u8; cfg.max_write as usize + (64 << 10)];
    let (r, buf) = hyperstor_reactor::fd::read(dev, buf).await;
    let n = r.map_err(|e| format!("/dev/fuse: {e}"))?;
    let h = abi::InHeader::decode(&buf[..n]).ok_or("/dev/fuse: a short request")?;
    if h.opcode != op::INIT {
        return Err(format!("/dev/fuse: opcode {} before INIT", h.opcode));
    }
    let i = abi::InitIn::decode(&buf[abi::IN_HEADER..n]).ok_or("/dev/fuse: a short INIT")?;
    let refuse = async |why: String| {
        let out = abi::OutHeader {
            len: abi::OUT_HEADER as u32,
            error: -libc::EPROTO,
            unique: h.unique,
        };
        let mut w = abi::Writer::default();
        out.encode(&mut w);
        let _ = hyperstor_reactor::fd::write(dev, w.0).await;
        Err(why)
    };
    if i.major != abi::MAJOR {
        return refuse(format!("the kernel speaks FUSE {}.{}", i.major, i.minor)).await;
    }
    if i.flags & abi::init::OVER_IO_URING == 0 {
        return refuse(
            "the kernel doesn't offer FUSE over io_uring: Linux 6.14 or later, with the \
             fuse module's enable_uring on (D470, D484)"
                .into(),
        )
        .await;
    }
    use abi::init as f;
    let want = f::ASYNC_READ
        | f::POSIX_LOCKS
        | f::FLOCK_LOCKS
        | f::BIG_WRITES
        | f::PARALLEL_DIROPS
        | f::MAX_PAGES
        | f::INIT_EXT
        | f::OVER_IO_URING;
    let o = abi::InitOut {
        major: abi::MAJOR,
        minor: abi::MINOR.min(i.minor),
        max_readahead: i.max_readahead.min(cfg.max_write),
        flags: want & i.flags | f::INIT_EXT,
        max_background: 64,
        congestion_threshold: 48,
        max_write: cfg.max_write,
        time_gran: 1,
        max_pages: (cfg.max_write / 4096) as u16,
    };
    let mut body = abi::Writer::default();
    o.encode(&mut body);
    let mut w = abi::Writer::default();
    abi::OutHeader {
        len: (abi::OUT_HEADER + body.0.len()) as u32,
        error: 0,
        unique: h.unique,
    }
    .encode(&mut w);
    w.bytes(&body.0);
    let (r, _) = hyperstor_reactor::fd::write(dev, w.0).await;
    r.map_err(|e| format!("/dev/fuse: answering INIT: {e}"))?;
    Ok(())
}

/// Serves `/dev/fuse`'s requests until the connection ends.
async fn dev_loop(fs: Rc<FuseFs>, dev: RawFd, cfg: Config) {
    loop {
        let buf = vec![0u8; cfg.max_write as usize + (64 << 10)];
        let (r, buf) = hyperstor_reactor::fd::read(dev, buf).await;
        let n = match r {
            Ok(n) => n,
            // A request withdrawn before it was read.
            Err(e) if e.raw_os_error() == Some(libc::ENOENT) => continue,
            Err(e) if e.raw_os_error() == Some(libc::EINTR) => continue,
            // Unmounted (ENODEV) or aborted: the connection is over.
            Err(_) => return,
        };
        let Some(h) = abi::InHeader::decode(&buf[..n]) else {
            continue;
        };
        let fs = fs.clone();
        hyperstor_reactor::spawn(async move {
            let (arg, payload) = abi::split(h.opcode, &buf[abi::IN_HEADER..n]);
            let r = fs.handle(&h, arg, payload).await;
            if let Some((out, body)) = reply_bytes(h.unique, &r) {
                let mut w = abi::Writer::default();
                out.encode(&mut w);
                w.bytes(&body);
                let _ = hyperstor_reactor::fd::write(dev, w.0).await;
            }
        });
    }
}

/// Answers entry `i`'s request and fetches its next one.
async fn serve_entry(fs: Rc<FuseFs>, ring: Rc<Ring>, i: usize) {
    let (head, opin, payload, commit_id) = ring.bufs[i].borrow().request();
    let Some(h) = abi::InHeader::decode(&head) else {
        return;
    };
    let arg = &opin[..abi::header_size(h.opcode).min(opin.len())];
    let r = fs.handle(&h, arg, &payload).await;
    let (out, body) = reply_bytes(h.unique, &r).unwrap_or((
        abi::OutHeader {
            len: abi::OUT_HEADER as u32,
            error: 0,
            unique: h.unique,
        },
        Vec::new(),
    ));
    ring.bufs[i].borrow_mut().answer(&out, &body);
    let qid = ring.qids[i];
    let e = sys::ring_cmd(
        ring.dev,
        sys::CMD_COMMIT_AND_FETCH,
        qid,
        commit_id,
        None,
        i as u64,
    );
    if let Err(e) = ring.push(e) {
        eprintln!("hyperstor-fuse: {e}");
    }
}

/// Serves the connection `dev`, mounted, until it ends: the handshake,
/// then its queues and `/dev/fuse`. Calls `ready` once every queue is
/// registered.
pub async fn serve(
    fs: Rc<FuseFs>,
    dev: &OwnedFd,
    cfg: Config,
    ready: impl FnOnce(),
) -> Result<(), String> {
    let fd = dev.as_raw_fd();
    init(fd, &cfg).await?;
    // Notifications go on /dev/fuse, the queues having none (F10).
    fs.notify_to(fd);
    let queues = sys::possible_cpus().map_err(|e| format!("CPUs: {e}"))?;
    let n = queues * cfg.depth;
    let ring = IoUring::<squeue::Entry128, cqueue::Entry>::builder()
        .build(n.next_power_of_two() as u32)
        .map_err(|e| format!("a ring for the FUSE queues: {e}"))?;
    let mut bufs = Vec::with_capacity(n);
    let mut qids = Vec::with_capacity(n);
    for q in 0..queues {
        for _ in 0..cfg.depth {
            bufs.push(RefCell::new(sys::RingBuf::new(cfg.max_write as usize)));
            qids.push(q as u16);
        }
    }
    let ring = Rc::new(Ring {
        ring: RefCell::new(ring),
        bufs,
        qids,
        dev: fd,
    });
    hyperstor_reactor::spawn(dev_loop(fs.clone(), fd, cfg.clone()));
    for i in 0..n {
        let b = ring.bufs[i].borrow();
        let e = sys::ring_cmd(
            fd,
            sys::CMD_REGISTER,
            ring.qids[i],
            0,
            Some(b.iov()),
            i as u64,
        );
        drop(b);
        ring.push(e)?;
    }
    ready();
    let ring_fd = ring.ring.borrow().as_raw_fd();
    let mut live = n;
    while live > 0 {
        hyperstor_reactor::fd::readable(ring_fd)
            .await
            .map_err(|e| format!("FUSE queues: {e}"))?;
        let done: Vec<(usize, i32)> = ring
            .ring
            .borrow_mut()
            .completion()
            .map(|c| (c.user_data() as usize, c.result()))
            .collect();
        for (i, res) in done {
            if res < 0 {
                // The connection ended (unmounted or aborted), or the
                // kernel refused the entry: it serves no more.
                if res != -libc::ENOTCONN && res != -libc::ECANCELED && res != -libc::ENODEV {
                    eprintln!(
                        "hyperstor-fuse: queue entry {i}: {}",
                        std::io::Error::from_raw_os_error(-res)
                    );
                }
                live -= 1;
                continue;
            }
            hyperstor_reactor::spawn(serve_entry(fs.clone(), ring.clone(), i));
        }
    }
    Ok(())
}
