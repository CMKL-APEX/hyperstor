//! Fault injection for tests (04-decisions.md D92): partitions between nodes
//! and devices that are slow or fail. The cluster tests drive them; nothing
//! here is used unless a test configures it.

use hyperstor_engine::BlockDev;
use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

/// Linux's `EIO`.
const EIO: i32 = 5;

/// Keys a dedup sweep's scan of a PG reads between yields (D576). Tests
/// set it small, so their small PGs are scanned in several slices and a
/// reference moved between slices is seen; process-wide, so other tests
/// running meanwhile scan in small slices too, which is as correct.
pub static SCAN_SLICE: AtomicUsize = AtomicUsize::new(2048);

/// How often, in milliseconds, a node sends its reports for a pool's
/// running dedup sweep again, for a new leader that lost them (#779):
/// a minute; tests set it small. Process-wide.
pub static REPORT_AGAIN_MS: AtomicU64 = AtomicU64::new(60_000);

/// Pairs of nodes that can't reach each other, both ways. A node's reactors
/// consult it before every request to a peer (`NodeConfig::partitions`).
#[derive(Default)]
pub struct Partitions {
    cut: Mutex<HashSet<(u32, u32)>>,
    /// Endpoints nobody reaches, as a failed port (D210).
    addrs: Mutex<HashSet<std::net::SocketAddr>>,
}

impl Partitions {
    fn pair(a: u32, b: u32) -> (u32, u32) {
        (a.min(b), a.max(b))
    }

    pub fn cut(&self, a: u32, b: u32) {
        self.cut.lock().unwrap().insert(Self::pair(a, b));
    }

    pub fn heal(&self, a: u32, b: u32) {
        self.cut.lock().unwrap().remove(&Self::pair(a, b));
    }

    pub fn heal_all(&self) {
        self.cut.lock().unwrap().clear();
        self.addrs.lock().unwrap().clear();
    }

    /// No node reaches `addr` while `cut`, over TCP or UDP.
    pub fn cut_addr(&self, addr: std::net::SocketAddr, cut: bool) {
        let mut s = self.addrs.lock().unwrap();
        if cut {
            s.insert(addr);
        } else {
            s.remove(&addr);
        }
    }

    pub fn addr_blocked(&self, addr: std::net::SocketAddr) -> bool {
        self.addrs.lock().unwrap().contains(&addr)
    }

    pub fn blocked(&self, a: u32, b: u32) -> bool {
        a != b && self.cut.lock().unwrap().contains(&Self::pair(a, b))
    }
}

/// Pings that fail (D185): TCP pings to some nodes lost, as on a connection
/// stalled behind a lost segment, and nodes started without UDP, as an
/// older build or behind a firewall that drops it. A node's reactors
/// consult it when they bind and when they ping (`NodeConfig::pings`).
#[derive(Default)]
pub struct Pings {
    tcp_lost: Mutex<HashSet<u32>>,
    no_udp: Mutex<HashSet<u32>>,
}

impl Pings {
    /// TCP pings to `node` get no answer while `lost`.
    pub fn lose_tcp(&self, node: u32, lost: bool) {
        let mut s = self.tcp_lost.lock().unwrap();
        if lost {
            s.insert(node);
        } else {
            s.remove(&node);
        }
    }

    pub fn tcp_lost(&self, node: u32) -> bool {
        self.tcp_lost.lock().unwrap().contains(&node)
    }

    /// `node`, when it next starts, binds no UDP socket.
    pub fn start_without_udp(&self, node: u32) {
        self.no_udp.lock().unwrap().insert(node);
    }

    pub fn no_udp(&self, node: u32) -> bool {
        self.no_udp.lock().unwrap().contains(&node)
    }
}

/// Message kinds some nodes don't know, as a build from before them: such
/// a node drops the connection a request of that kind comes on, as it
/// does any frame it can't decode. A node's reactors consult it for every
/// request (`NodeConfig::older`).
#[derive(Default)]
pub struct Older {
    unknown: Mutex<HashSet<(u32, u16)>>,
    /// Nodes that answer `HelloOk` with this protocol version and read
    /// operation lists as that version's builds do.
    versions: Mutex<std::collections::HashMap<u32, u16>>,
    /// Replies a node loses: it handles the request, then drops the
    /// connection instead of answering, this many more times.
    lost_replies: Mutex<std::collections::HashMap<(u32, u16), u32>>,
    /// Nodes whose kernel lacks TLS (D414): a session they'd keep
    /// encrypted fails as handing it to the kernel fails there, and the
    /// connection is dropped.
    no_ktls: Mutex<HashSet<u32>>,
}

impl Older {
    /// `node` speaks protocol `version` (`None`: this build's).
    pub fn set_version(&self, node: u32, version: Option<u16>) {
        let mut v = self.versions.lock().unwrap();
        match version {
            Some(x) => v.insert(node, x),
            None => v.remove(&node),
        };
    }

    pub fn version(&self, node: u32) -> Option<u16> {
        self.versions.lock().unwrap().get(&node).copied()
    }

    /// `node` doesn't know message `kind` while `unknown`.
    pub fn set(&self, node: u32, kind: u16, unknown: bool) {
        let mut s = self.unknown.lock().unwrap();
        if unknown {
            s.insert((node, kind));
        } else {
            s.remove(&(node, kind));
        }
    }

    pub fn unknown(&self, node: u32, kind: u16) -> bool {
        self.unknown.lock().unwrap().contains(&(node, kind))
    }

    /// `node`'s kernel lacks TLS while `missing`.
    pub fn set_no_ktls(&self, node: u32, missing: bool) {
        let mut s = self.no_ktls.lock().unwrap();
        if missing {
            s.insert(node);
        } else {
            s.remove(&node);
        }
    }

    pub fn no_ktls(&self, node: u32) -> bool {
        self.no_ktls.lock().unwrap().contains(&node)
    }

    /// `node` handles the next `n` requests of `kind`, and drops the
    /// connection each came on instead of answering: a reply lost.
    pub fn lose_replies(&self, node: u32, kind: u16, n: u32) {
        self.lost_replies.lock().unwrap().insert((node, kind), n);
    }

    /// Whether `node` loses its reply to this request of `kind`; counts
    /// it.
    pub fn take_lost_reply(&self, node: u32, kind: u16) -> bool {
        let mut m = self.lost_replies.lock().unwrap();
        match m.get_mut(&(node, kind)) {
            Some(n) if *n > 0 => {
                *n -= 1;
                true
            }
            _ => false,
        }
    }
}

/// Devices whose commits take longer without holding their reactor
/// (I199): a slow device written through the reactor's ring, as opposed to
/// [`FaultyDev`]'s delay, which holds it as the device's own calls do. A
/// node's reactors consult it before each commit round's writes
/// (`NodeConfig::commit_delays`); the wait counts toward the I/O timeout.
/// Reads can be made slow the same way ([`CommitDelays::set_reads`], D190),
/// and their wait counts toward the read timeout. A primary's peering can
/// be made slow too ([`CommitDelays::set_peering`]), and a member slow to
/// pause the PGs a split marks ([`CommitDelays::set_member_splits`]), as
/// across hosts (#330).
#[derive(Default)]
pub struct CommitDelays {
    by_device: Mutex<std::collections::HashMap<u32, Duration>>,
    reads: Mutex<std::collections::HashMap<u32, Duration>>,
    peering: Mutex<std::collections::HashMap<u32, Duration>>,
    member_splits: Mutex<std::collections::HashMap<u32, Duration>>,
    unordered: std::sync::atomic::AtomicBool,
}

impl CommitDelays {
    /// Makes primaries send a PG's pushes and writes to a device over
    /// whichever connection each picks, as builds from before #845 do.
    pub fn set_unordered(&self, on: bool) {
        self.unordered
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn unordered(&self) -> bool {
        self.unordered.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn set(&self, device: u32, d: Duration) {
        let mut m = self.by_device.lock().unwrap();
        if d.is_zero() {
            m.remove(&device);
        } else {
            m.insert(device, d);
        }
    }

    pub fn get(&self, device: u32) -> Duration {
        self.by_device
            .lock()
            .unwrap()
            .get(&device)
            .copied()
            .unwrap_or_default()
    }

    /// Makes each read on `device` wait `d` more; zero: none.
    pub fn set_reads(&self, device: u32, d: Duration) {
        let mut m = self.reads.lock().unwrap();
        if d.is_zero() {
            m.remove(&device);
        } else {
            m.insert(device, d);
        }
    }

    pub fn reads(&self, device: u32) -> Duration {
        self.reads
            .lock()
            .unwrap()
            .get(&device)
            .copied()
            .unwrap_or_default()
    }

    /// Makes each peering of a PG `device` is primary of end `d` later,
    /// once its members have answered; zero: none.
    pub fn set_peering(&self, device: u32, d: Duration) {
        let mut m = self.peering.lock().unwrap();
        if d.is_zero() {
            m.remove(&device);
        } else {
            m.insert(device, d);
        }
    }

    pub fn peering(&self, device: u32) -> Duration {
        self.peering
            .lock()
            .unwrap()
            .get(&device)
            .copied()
            .unwrap_or_default()
    }

    /// Makes `device` pause each PG a split marks that it is a member of,
    /// not its primary, `d` after it first sees the mark, as a device that
    /// sees the map late; zero: as soon as it does.
    pub fn set_member_splits(&self, device: u32, d: Duration) {
        let mut m = self.member_splits.lock().unwrap();
        if d.is_zero() {
            m.remove(&device);
        } else {
            m.insert(device, d);
        }
    }

    pub fn member_splits(&self, device: u32) -> Duration {
        self.member_splits
            .lock()
            .unwrap()
            .get(&device)
            .copied()
            .unwrap_or_default()
    }
}

/// A device that can be made slow (every read, write and flush takes
/// `delay` more, blocking its reactor as a hung disk does), fail (every
/// call returns an I/O error, as a dead disk does), or have bad blocks
/// (4 KiB blocks that read back with a byte changed, whatever is written
/// to them, as a failing sector that returns wrong data does).
pub struct FaultyDev {
    inner: Arc<dyn BlockDev>,
    delay_ms: AtomicU64,
    fail: AtomicBool,
    bad: std::sync::Mutex<std::collections::BTreeSet<u64>>,
}

/// The byte a bad block's reads change.
const BAD_BYTE: usize = 100;

impl FaultyDev {
    pub fn new(inner: Arc<dyn BlockDev>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            delay_ms: AtomicU64::new(0),
            fail: AtomicBool::new(false),
            bad: Default::default(),
        })
    }

    /// Makes 4 KiB blocks `blocks` (by number) read back damaged from now
    /// on, writes to them taking no effect on what is read; empty heals.
    pub fn set_bad_blocks(&self, blocks: impl IntoIterator<Item = u64>) {
        *self.bad.lock().unwrap() = blocks.into_iter().collect();
    }

    /// Damages, in `buf` read from `off`, the bad blocks it holds.
    fn spoil(&self, off: u64, buf: &mut [u8]) {
        let bad = self.bad.lock().unwrap();
        if bad.is_empty() {
            return;
        }
        let (first, end) = (off / 4096, (off + buf.len() as u64).div_ceil(4096));
        for &b in bad.range(first..end) {
            let at = (b * 4096 + BAD_BYTE as u64).checked_sub(off);
            if let Some(byte) = at.and_then(|a| buf.get_mut(a as usize)) {
                *byte ^= 0xff;
            }
        }
    }

    pub fn set_delay(&self, d: Duration) {
        self.delay_ms.store(d.as_millis() as u64, Relaxed);
    }

    pub fn set_failed(&self, failed: bool) {
        self.fail.store(failed, Relaxed);
    }

    fn fault(&self) -> io::Result<()> {
        if self.fail.load(Relaxed) {
            return Err(io::Error::from_raw_os_error(EIO));
        }
        let ms = self.delay_ms.load(Relaxed);
        if ms > 0 {
            std::thread::sleep(Duration::from_millis(ms));
        }
        Ok(())
    }
}

impl BlockDev for FaultyDev {
    fn len(&self) -> u64 {
        self.inner.len()
    }

    fn read(&self, off: u64, buf: &mut [u8]) -> io::Result<()> {
        self.fault()?;
        self.inner.read(off, buf)?;
        self.spoil(off, buf);
        Ok(())
    }

    fn write(&self, off: u64, buf: &[u8]) -> io::Result<()> {
        self.fault()?;
        self.inner.write(off, buf)
    }

    fn flush(&self) -> io::Result<()> {
        self.fault()?;
        self.inner.flush()
    }

    fn write_batch(&self, writes: &[(u64, &[u8])]) -> io::Result<()> {
        self.fault()?;
        self.inner.write_batch(writes)
    }

    fn read_batch(&self, reads: &mut [(u64, &mut [u8])]) -> io::Result<()> {
        self.fault()?;
        self.inner.read_batch(reads)?;
        for (off, buf) in reads.iter_mut() {
            self.spoil(*off, buf);
        }
        Ok(())
    }

    fn discard(&self, off: u64, len: u64) -> io::Result<()> {
        self.fault()?;
        self.inner.discard(off, len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partitions_are_symmetric_and_heal() {
        let p = Partitions::default();
        p.cut(3, 1);
        assert!(p.blocked(1, 3) && p.blocked(3, 1));
        assert!(!p.blocked(1, 2) && !p.blocked(1, 1));
        p.heal(1, 3);
        assert!(!p.blocked(3, 1));
    }

    #[test]
    fn a_faulty_device_fails_and_recovers() {
        let d = FaultyDev::new(Arc::new(hyperstor_engine::MemDev::new(1 << 20)));
        let mut b = vec![0u8; 4096];
        d.write(0, &[7; 4096]).unwrap();
        d.set_failed(true);
        assert_eq!(d.read(0, &mut b).unwrap_err().raw_os_error(), Some(EIO));
        assert!(d.flush().is_err());
        d.set_failed(false);
        d.read(0, &mut b).unwrap();
        assert_eq!(b, [7; 4096]);
    }

    #[test]
    fn a_bad_block_reads_back_damaged_whatever_is_written() {
        let d = FaultyDev::new(Arc::new(hyperstor_engine::MemDev::new(1 << 20)));
        d.write(0, &[7; 3 * 4096]).unwrap();
        d.set_bad_blocks([1]);
        let mut b = vec![0u8; 3 * 4096];
        d.read(0, &mut b).unwrap();
        assert_eq!(b[4096 + BAD_BYTE], !7);
        assert!(b[..4096].iter().all(|&x| x == 7) && b[8192..].iter().all(|&x| x == 7));
        // Written again: still read back damaged.
        d.write(4096, &[9; 4096]).unwrap();
        let mut one = vec![0u8; 4096];
        d.read(4096, &mut one).unwrap();
        assert_eq!(one[BAD_BYTE], !9);
        d.set_bad_blocks([]);
        d.read(4096, &mut one).unwrap();
        assert!(one.iter().all(|&x| x == 9));
    }
}
