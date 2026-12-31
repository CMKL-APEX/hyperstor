//! What carries a session's frames (13-protocol.md §13.2, D30).
//!
//! Every session starts on a TCP connection: `Hello`, and the TLS
//! handshake where the cluster has one (D25, D373). What carries its
//! frames after that preamble is a [`Transport`]: frames out, in the order
//! they were queued, and frames in. [`Tcp`], the first, goes on with the
//! connection the session started on. The verbs transport
//! ([`crate::verbs`]) moves the frames to an RDMA queue pair and keeps
//! the connection, idle, for a clean close and to notice a dead peer.
//!
//! [`Link`] is a session's transport, whichever it is: an enum rather
//! than a boxed trait object, so that reading or writing a frame
//! allocates no future.
//!
//! The map service's connections don't come here: control traffic stays
//! on TCP (D206), and the map service reads its frames from the socket
//! itself.

use crate::verbs::Verbs;
use crate::{Frame, RpcError, counter_of, read_frame_counted, read_request, traffic, writer};
use hyperstor_codec::IoBuf;
use hyperstor_proto::{Header, Msg};
use hyperstor_reactor::chan::Receiver;
use hyperstor_reactor::net::TcpStream;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;

/// The frames of one session, after its preamble.
///
/// A transport may hold a frame back (a sender out of credits queues,
/// §13.2) but never reorders what one [`Transport::write_from`] sends:
/// replication relies on requests going out in the order they were
/// started (09-replication.md §8.1).
pub trait Transport {
    /// Sends the frames queued on `rx`, in order, until `rx` closes or a
    /// send fails; after a failure the session is shut down, so its
    /// reader fails too. Called once a session, as a task of its own.
    fn write_from(&self, rx: Receiver<Frame>) -> impl Future<Output = ()>;

    /// The next frame: header, body (decoded) and payload.
    fn read_frame(&self) -> impl Future<Output = Result<(Header, Msg, Vec<u8>), RpcError>>;

    /// The next frame as a storage node takes a request: a payload of
    /// 16 KiB or more is in a buffer aligned to a block, which the engine
    /// then writes as it is (I343).
    fn read_request(&self) -> impl Future<Output = Result<(Header, Msg, IoBuf), RpcError>>;

    /// Breaks the session: a read in progress and every later one fail,
    /// and the task in [`Transport::write_from`] ends.
    fn shutdown(&self);

    /// This end's address on the network the session runs on.
    fn local_addr(&self) -> io::Result<SocketAddr>;

    /// The peer's address.
    fn peer_addr(&self) -> io::Result<SocketAddr>;
}

/// The TCP transport: frames on the connection the session started on,
/// counted as its local address's traffic.
#[derive(Clone)]
pub struct Tcp {
    s: Rc<TcpStream>,
    counter: Option<Arc<traffic::Counter>>,
}

impl Tcp {
    pub fn new(s: Rc<TcpStream>) -> Tcp {
        let counter = counter_of(&s);
        Tcp { s, counter }
    }
}

impl Transport for Tcp {
    async fn write_from(&self, rx: Receiver<Frame>) {
        writer(self.s.clone(), rx).await;
    }

    async fn read_frame(&self) -> Result<(Header, Msg, Vec<u8>), RpcError> {
        read_frame_counted(&self.s, self.counter.as_deref()).await
    }

    async fn read_request(&self) -> Result<(Header, Msg, IoBuf), RpcError> {
        read_request(&self.s, self.counter.as_deref()).await
    }

    fn shutdown(&self) {
        let _ = self.s.shutdown();
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.s.local_addr()
    }

    fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.s.peer_addr()
    }
}

/// A session's transport. Cheap to clone; all clones are the one session.
#[derive(Clone)]
pub enum Link {
    Tcp(Tcp),
    Verbs(Verbs),
}

impl Link {
    /// The session goes on, on the connection it started on.
    pub fn tcp(s: Rc<TcpStream>) -> Link {
        Link::Tcp(Tcp::new(s))
    }

    /// The transport's name, as a network lists it in the map (§13.2).
    pub fn name(&self) -> &'static str {
        match self {
            Link::Tcp(_) => "tcp",
            Link::Verbs(v) => v.fabric().name(),
        }
    }
}

impl Transport for Link {
    async fn write_from(&self, rx: Receiver<Frame>) {
        match self {
            Link::Tcp(t) => t.write_from(rx).await,
            Link::Verbs(v) => v.write_from(rx).await,
        }
    }

    async fn read_frame(&self) -> Result<(Header, Msg, Vec<u8>), RpcError> {
        match self {
            Link::Tcp(t) => t.read_frame().await,
            Link::Verbs(v) => v.read_frame().await,
        }
    }

    async fn read_request(&self) -> Result<(Header, Msg, IoBuf), RpcError> {
        match self {
            Link::Tcp(t) => t.read_request().await,
            Link::Verbs(v) => v.read_request().await,
        }
    }

    fn shutdown(&self) {
        match self {
            Link::Tcp(t) => t.shutdown(),
            Link::Verbs(v) => v.shutdown(),
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Link::Tcp(t) => t.local_addr(),
            Link::Verbs(v) => v.local_addr(),
        }
    }

    fn peer_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Link::Tcp(t) => t.peer_addr(),
            Link::Verbs(v) => v.peer_addr(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::BATCH_BYTES;
    use hyperstor_reactor::chan::channel;
    use hyperstor_reactor::net::TcpListener;
    use hyperstor_reactor::{block_on, spawn};

    /// Two ends of a session over loopback, each behind a [`Link`].
    async fn pair() -> (Link, Link) {
        let l = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = l.local_addr().unwrap();
        let far = spawn(async move { l.accept().await.unwrap().0 });
        let near = TcpStream::connect(addr).await.unwrap();
        let far = far.await;
        (Link::tcp(Rc::new(near)), Link::tcp(Rc::new(far)))
    }

    /// What a transport must do, said of any of them: frames arrive whole
    /// and in the order they were queued, small ones that queued up
    /// together and large ones with a payload of their own alike; a
    /// storage node's large payloads land aligned to a block.
    async fn carries_frames_in_order<T: Transport + Clone + 'static>(a: T, b: T) {
        let (tx, rx) = channel::<Frame>();
        let w = a.clone();
        spawn(async move { w.write_from(rx).await });
        let big = IoBuf::from(vec![7u8; BATCH_BYTES + 4096]);
        let n = 200u64;
        for req in 1..=n {
            let f = match req % 50 {
                0 => Frame::shared(req, &Msg::Ping, &big),
                _ => Frame::new(req, &Msg::Ping, &req.to_le_bytes()),
            };
            tx.send(f).unwrap();
        }
        for req in 1..=n {
            let (h, msg, p) = b.read_request().await.unwrap();
            assert_eq!(h.req, req, "frames arrive in the order they were queued");
            assert_eq!(msg, Msg::Ping);
            if req % 50 == 0 {
                assert_eq!(p.len(), big.len());
                assert!(p[..].iter().all(|&x| x == 7));
                assert_eq!(
                    p.as_ptr() as usize % 4096,
                    0,
                    "a large payload is block-aligned"
                );
            } else {
                assert_eq!(&p[..], &req.to_le_bytes());
            }
        }
        // And the other way, as a caller reads replies.
        let (tx2, rx2) = channel::<Frame>();
        let w = b.clone();
        spawn(async move { w.write_from(rx2).await });
        tx2.send(Frame::new(9, &Msg::Pong, b"pong")).unwrap();
        let (h, msg, p) = a.read_frame().await.unwrap();
        assert_eq!((h.req, msg, &p[..]), (9, Msg::Pong, &b"pong"[..]));
    }

    /// Two ends of a session moved to queue pairs on this host's port
    /// (`verbs::any_device`: an Ethernet one only where it is named),
    /// each reaching the other through the port itself. None on a host
    /// without one.
    async fn verbs_pair() -> Option<(Link, Link)> {
        crate::verbs::any_device()?;
        Some(
            verbs_pair_or_none()
                .await
                .expect("a queue pair on the port"),
        )
    }

    /// The same, or None where a side lets no more sessions in.
    async fn verbs_pair_or_none() -> Option<(Link, Link)> {
        verbs_pair_in(crate::verbs::any_class()).await
    }

    /// The same, in the class `class` of a network.
    async fn verbs_pair_in(class: crate::verbs::Class) -> Option<(Link, Link)> {
        let (name, port) = crate::verbs::any_device()?;
        crate::verbs::set_enabled(true);
        crate::verbs::use_device(Some((&name, port)));
        let l = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = l.local_addr().unwrap();
        let far = spawn(async move { l.accept().await.unwrap().0 });
        let near = Rc::new(TcpStream::connect(addr).await.unwrap());
        let far = Rc::new(far.await);
        // The caller's end, then a storage node's.
        let (a, mine) = crate::verbs::prepare(&near, false, true, class)?;
        let (b, theirs) = crate::verbs::prepare(&far, true, true, class)?;
        let a = crate::verbs::connect(a, &theirs).unwrap();
        let b = crate::verbs::connect(b, &mine).unwrap();
        Some((Link::Verbs(a), Link::Verbs(b)))
    }

    const NO_PORT: &str = "skipped: no InfiniBand port that is up on this host, and no Ethernet port with RoCE that HS_TEST_RDMA_DEVICE names";

    use crate::verbs::{self, BULK, MAX_DESCS, probe};
    use std::time::Duration;

    /// `n` bytes that depend on `seed` and on where each is.
    fn bytes(seed: u64, n: usize) -> Vec<u8> {
        let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        (0..n)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect()
    }

    fn verbs_of(l: &Link) -> &verbs::Verbs {
        match l {
            Link::Verbs(v) => v,
            Link::Tcp(_) => panic!("a session on a queue pair"),
        }
    }

    /// Waits until this thread has no session and no retired queue pair
    /// on `dev`: what sessions held is back by then.
    async fn settled(dev: (&str, u8)) {
        for _ in 0..500 {
            if probe::sessions(dev) == (0, 0) {
                return;
            }
            hyperstor_reactor::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("queue pairs still held: {:?}", probe::sessions(dev));
    }

    /// With a payload region (run with `HS_PAYLOAD_ARENA_MB=64`; the
    /// crate's tests go without one otherwise): a payload in it is lent,
    /// read into and written from where it is, and arrives whole; one
    /// too long for it, or not in it, goes as before, and every piece is
    /// counted by its way. Every piece of the region comes back, also
    /// from a session that ended with payloads on their way.
    #[test]
    fn payloads_in_the_arena_move_where_they_are() {
        use hyperstor_codec::{AlignedBuf, arena};
        block_on(async {
            let _port = probe::PORT.lock();
            let Some((name, port)) = verbs::any_device() else {
                return eprintln!("{NO_PORT}");
            };
            if arena::region().is_none() {
                return eprintln!("skipped: no payload region (HS_PAYLOAD_ARENA_MB)");
            }
            let dev = (name.as_str(), port);
            let spare = arena::spare();
            let before = probe::faults(&name);
            let counted = (verbs::in_place(), verbs::copied());
            let (a, b) = verbs_pair().await.expect("a port");
            let (tx, rx) = channel::<Frame>();
            let out = a.clone();
            spawn(async move { out.write_from(rx).await });
            let (answers, rx) = channel::<Frame>();
            let out = b.clone();
            spawn(async move { out.write_from(rx).await });
            // A payload buffer by name, as a node's read is planned in.
            let in_arena = |p: &[u8]| {
                let mut b = AlignedBuf::payload(p.len());
                b[..p.len()].copy_from_slice(p);
                IoBuf::aligned(b, p.len())
            };
            let fits = |n: usize| n <= arena::SIZES[arena::SIZES.len() - 1];
            // Caller to answerer: the bytes, and whether the caller's
            // payload is an aligned buffer.
            let (mut req, mut reads) = (0, 0);
            for (n, aligned) in [
                (64 << 10, true),
                (BULK, true),
                (3 * BULK + 4096, true),
                (BULK, false),
                (70_000, false),
                (MAX_DESCS * BULK, true),
            ] {
                req += 1;
                let p = bytes(req, n);
                let payload = match aligned {
                    true => in_arena(&p),
                    false => IoBuf::from(p.clone()),
                };
                assert_eq!(arena::holds(payload.as_ptr(), n), aligned && fits(n));
                tx.send(Frame::shared(req, &Msg::Ping, &payload)).unwrap();
                // The frame keeps it.
                drop(payload);
                let (h, _, got) = b.read_request().await.unwrap();
                assert_eq!(h.req, req);
                assert!(got[..] == p[..], "request {req}: {n} bytes arrived changed");
                assert_eq!(arena::holds(got.as_ptr(), n), fits(n), "request {req}");
                reads += n.div_ceil(BULK) as u64;
            }
            // Answerer to caller.
            let mut writes = 0;
            for (n, aligned) in [
                (64 << 10, true),
                (BULK, true),
                (2 * BULK + 4096, true),
                (BULK, false),
            ] {
                req += 1;
                tx.send(Frame::new(req, &Msg::Ping, &[]).expecting(n))
                    .unwrap();
                let (h, _, _) = b.read_request().await.unwrap();
                assert_eq!(h.req, req);
                let p = bytes(req, n);
                let payload = match aligned {
                    true => in_arena(&p),
                    false => IoBuf::from(p.clone()),
                };
                answers
                    .send(Frame::shared(req, &Msg::Pong, &payload))
                    .unwrap();
                drop(payload);
                let (h, msg, got) = a.read_frame().await.unwrap();
                assert_eq!((h.req, msg), (req, Msg::Pong));
                assert!(got == p, "answer {req}: {n} bytes arrived changed");
                writes += n.div_ceil(BULK) as u64;
            }
            assert_eq!(verbs_of(&b).moved(), (reads, writes));
            // By kind: read, written, lent, landed. In place: every
            // request's pieces are read into its payload but the
            // longest's eight; the three answers in the region are
            // written from it; the three requests in it are lent from
            // it. Copied: the rest, and every answer's pieces where
            // they landed.
            let now = (verbs::in_place(), verbs::copied());
            assert_eq!([0, 1, 2, 3].map(|k| now.0[k] - counted.0[k]), [8, 5, 6, 0]);
            assert_eq!([0, 1, 2, 3].map(|k| now.1[k] - counted.1[k]), [8, 1, 10, 6]);
            assert_eq!(
                probe::faults(&name),
                before,
                "nothing went wrong on the wire"
            );
            // A session that ends with payloads lent and being read.
            for _ in 0..6 {
                req += 1;
                let p = in_arena(&bytes(req, 3 * BULK));
                tx.send(Frame::shared(req, &Msg::Ping, &p).expecting(BULK))
                    .unwrap();
            }
            assert_eq!(b.read_request().await.unwrap().0.req, req - 5);
            b.shutdown();
            drop((a, b, tx, answers));
            settled(dev).await;
            assert_eq!(probe::side(dev, false), Some(probe::IDLE));
            assert_eq!(probe::side(dev, true), Some(probe::IDLE));
            // Other tests take buffers of the arena too, for a while.
            for _ in 0..500 {
                if arena::spare()
                    .iter()
                    .zip(&spare)
                    .all(|(now, was)| now >= was)
                {
                    return;
                }
                hyperstor_reactor::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("the arena had {spare:?} free, now {:?}", arena::spare());
        });
    }

    /// A caller whose device gives it no windows lends nothing, so it
    /// registers no payload region and pins nothing for one (I565); the
    /// answering side registers it. Payloads still arrive whole, in
    /// chunks. With a region only (run with `HS_PAYLOAD_ARENA_MB=64`),
    /// and on a thread of its own: a thread's sides stay as they were
    /// first made.
    #[test]
    fn a_caller_with_no_windows_registers_no_region() {
        use hyperstor_codec::{AlignedBuf, arena};
        let test = || {
            block_on(async {
                let _port = probe::PORT.lock();
                let Some((name, port)) = verbs::any_device() else {
                    return eprintln!("{NO_PORT}");
                };
                if arena::region().is_none() {
                    return eprintln!("skipped: no payload region (HS_PAYLOAD_ARENA_MB)");
                }
                let dev = (name.as_str(), port);
                probe::WINDOWLESS.with(|w| w.set(true));
                let (a, b) = verbs_pair().await.expect("a port");
                assert!(!probe::lends(dev));
                assert_eq!(probe::registered(dev, false), Some(false));
                assert_eq!(probe::registered(dev, true), Some(true));
                let counted = (verbs::in_place(), verbs::copied());
                let (tx, rx) = channel::<Frame>();
                let out = a.clone();
                spawn(async move { out.write_from(rx).await });
                let (answers, rx) = channel::<Frame>();
                let out = b.clone();
                spawn(async move { out.write_from(rx).await });
                // A payload in the region, to the answerer and back.
                let p = bytes(1, BULK + 4096);
                let mut buf = AlignedBuf::payload(p.len());
                buf[..p.len()].copy_from_slice(&p);
                let payload = IoBuf::aligned(buf, p.len());
                assert!(arena::holds(payload.as_ptr(), p.len()));
                tx.send(Frame::shared(1, &Msg::Ping, &payload)).unwrap();
                let (h, _, got) = b.read_request().await.unwrap();
                assert_eq!(h.req, 1);
                assert!(got[..] == p[..], "the request arrived changed");
                answers
                    .send(Frame::shared(1, &Msg::Pong, &payload))
                    .unwrap();
                drop(payload);
                let (h, msg, got) = a.read_frame().await.unwrap();
                assert_eq!((h.req, msg), (1, Msg::Pong));
                assert!(got == p, "the answer arrived changed");
                // All in chunks: nothing lent, read or written by name.
                assert_eq!(verbs_of(&b).moved(), (0, 0));
                assert_eq!((verbs::in_place(), verbs::copied()), counted);
                drop((a, b, tx, answers));
                settled(dev).await;
            })
        };
        std::thread::spawn(test).join().expect("the test's thread");
    }

    /// Large payloads go by the answerer's reads and writes, every byte
    /// where it belongs and every frame in the order it was queued, small
    /// ones between them too; payloads of too many pieces, or with no
    /// room named for them, go in chunks and arrive as well. Nothing is
    /// sent twice, and no receive finds the queue empty.
    #[test]
    fn large_payloads_go_by_the_answerers_reads_and_writes() {
        block_on(async {
            let _port = probe::PORT.lock();
            let Some((name, port)) = verbs::any_device() else {
                return eprintln!("{NO_PORT}");
            };
            let dev = (name.as_str(), port);
            let before = probe::faults(&name);
            let (a, b) = verbs_pair().await.expect("a port");
            let (tx, rx) = channel::<Frame>();
            let out = a.clone();
            spawn(async move { out.write_from(rx).await });
            // Caller to answerer.
            let sizes = [
                0,
                100,
                16 << 10,
                16_900,
                64 << 10,
                BULK - 1,
                BULK,
                BULK + 1,
                3 * BULK + 7,
                MAX_DESCS * BULK,
                MAX_DESCS * BULK + 1,
            ];
            let (mut req, mut sent, mut reads) = (0, Vec::new(), 0);
            for _ in 0..3 {
                for n in sizes {
                    req += 1;
                    let p = bytes(req, n);
                    tx.send(Frame::shared(req, &Msg::Ping, &IoBuf::from(p.clone())))
                        .unwrap();
                    // Those that fit no chunk and have few enough pieces
                    // are read by the answerer, a read a piece.
                    let fits = 8 + hyperstor_proto::HEADER_LEN + n <= verbs::CHUNK;
                    if !fits && n.div_ceil(BULK) <= MAX_DESCS {
                        reads += n.div_ceil(BULK) as u64;
                    }
                    sent.push((req, p));
                    req += 1;
                    tx.send(Frame::new(req, &Msg::Pong, b"between")).unwrap();
                    sent.push((req, b"between".to_vec()));
                }
            }
            for (req, p) in &sent {
                let (h, _, got) = b.read_request().await.unwrap();
                assert_eq!(h.req, *req, "frames arrive in the order they were queued");
                assert!(
                    got[..] == p[..],
                    "request {req}: {} bytes arrived changed",
                    p.len()
                );
                if p.len() >= 16 << 10 {
                    assert_eq!(
                        got.as_ptr() as usize % 4096,
                        0,
                        "a large payload is block-aligned"
                    );
                }
            }
            assert_eq!(
                verbs_of(&b).moved(),
                (reads, 0),
                "the answerer read the large ones"
            );
            assert_eq!(
                verbs_of(&a).moved(),
                (0, 0),
                "the caller starts no read and no write"
            );
            // Answerer to caller: (what the request expects, what comes).
            let (answers, rx) = channel::<Frame>();
            let out = b.clone();
            spawn(async move { out.write_from(rx).await });
            let mut writes = 0;
            for (expect, n, written) in [
                (2 * BULK + 5, 2 * BULK + 5, true),
                (BULK, 70_000, true),
                (64 << 10, 64 << 10, true),
                (BULK, 0, false),
                (BULK, 100, false),
                // More than the request named room for, and none named.
                (64 << 10, BULK + 10, false),
                (0, 300_000, false),
            ] {
                req += 1;
                tx.send(Frame::new(req, &Msg::Ping, &[]).expecting(expect))
                    .unwrap();
                let (h, _, _) = b.read_request().await.unwrap();
                assert_eq!(h.req, req);
                let p = bytes(req, n);
                answers
                    .send(Frame::shared(req, &Msg::Pong, &IoBuf::from(p.clone())))
                    .unwrap();
                let (h, msg, got) = a.read_frame().await.unwrap();
                assert_eq!((h.req, msg), (req, Msg::Pong));
                assert!(got == p, "answer {req}: {n} bytes arrived changed");
                if written {
                    writes += n.div_ceil(BULK) as u64;
                }
            }
            assert_eq!(
                verbs_of(&b).moved(),
                (reads, writes),
                "the answerer wrote those with room named"
            );
            assert_eq!(verbs_of(&a).moved(), (0, 0));
            assert_eq!(
                probe::faults(&name),
                before,
                "nothing went wrong on the wire"
            );
            drop((a, b, tx, answers));
            settled(dev).await;
            assert_eq!(
                probe::side(dev, false),
                Some(probe::IDLE),
                "the caller's side has all its buffers back"
            );
            assert_eq!(
                probe::side(dev, true),
                Some(probe::IDLE),
                "and the answerer's"
            );
        });
    }

    /// Many sessions share a side's receive buffers: each is promised
    /// its window of them, all exchange frames at once, and past what the
    /// side can promise a session is left on its connection rather than
    /// let in. No receive finds the queue empty.
    #[test]
    fn sessions_share_a_sides_receive_buffers_within_their_windows() {
        block_on(async {
            let _port = probe::PORT.lock();
            let Some((name, port)) = verbs::any_device() else {
                return eprintln!("{NO_PORT}");
            };
            let dev = (name.as_str(), port);
            let before = probe::faults(&name);
            let mut pairs = Vec::new();
            while let Some(pair) = verbs_pair_or_none().await {
                pairs.push(pair);
                assert!(
                    pairs.len() <= verbs::MAX_SESSIONS,
                    "sessions are let in without end"
                );
            }
            // Both ends are on this thread: half the device's sessions.
            assert_eq!(pairs.len(), verbs::MAX_SESSIONS / 2);
            let promised = pairs.len() * verbs::SESSION_RECVS;
            assert!(promised <= verbs::SRQ_RECVS);
            assert_eq!(probe::side(dev, true).unwrap().2, promised);
            assert_eq!(probe::side(dev, false).unwrap().2, promised);
            // Every session sends a burst past its window, both ways.
            let mut done = Vec::new();
            for (k, (a, b)) in pairs.iter().enumerate() {
                let (a, b) = (a.clone(), b.clone());
                done.push(spawn(async move {
                    let (tx, rx) = channel::<Frame>();
                    let out = a.clone();
                    spawn(async move { out.write_from(rx).await });
                    let (back, rx) = channel::<Frame>();
                    let out = b.clone();
                    spawn(async move { out.write_from(rx).await });
                    let n = 40u64;
                    for req in 1..=n {
                        tx.send(Frame::new(
                            req,
                            &Msg::Ping,
                            &bytes(k as u64 * 1000 + req, 3000),
                        ))
                        .unwrap();
                    }
                    for req in 1..=n {
                        let (h, _, p) = b.read_request().await.unwrap();
                        assert_eq!(h.req, req);
                        assert!(p[..] == bytes(k as u64 * 1000 + req, 3000)[..]);
                        back.send(Frame::new(req, &Msg::Pong, &p[..500])).unwrap();
                    }
                    for req in 1..=n {
                        let (h, _, p) = a.read_frame().await.unwrap();
                        assert_eq!(h.req, req);
                        assert!(p == bytes(k as u64 * 1000 + req, 3000)[..500]);
                    }
                }));
            }
            for d in done {
                d.await;
            }
            assert_eq!(
                probe::faults(&name),
                before,
                "no receive found the queue empty"
            );
            drop(pairs);
            settled(dev).await;
            assert_eq!(probe::side(dev, false), Some(probe::IDLE));
            assert_eq!(probe::side(dev, true), Some(probe::IDLE));
        });
    }

    /// A session that ends with chunks on their way to it, or come and
    /// not yet looked at, loses none of the shared queue's buffers: after
    /// many such ends, as many sessions as ever fill their windows at
    /// once and no receive finds the queue empty.
    #[test]
    fn sessions_that_end_with_chunks_unread_lose_no_receive_buffer() {
        block_on(async {
            let _port = probe::PORT.lock();
            let Some((name, port)) = verbs::any_device() else {
                return eprintln!("{NO_PORT}");
            };
            let dev = (name.as_str(), port);
            let before = probe::faults(&name);
            // More ends than the queue has buffers, a window lost at each
            // would empty it.
            for round in 0..(2 * verbs::SRQ_RECVS / verbs::WINDOW as usize) as u64 {
                let (a, b) = verbs_pair().await.expect("a port");
                let (tx, rx) = channel::<Frame>();
                let out = a.clone();
                spawn(async move { out.write_from(rx).await });
                for req in 1..=verbs::WINDOW as u64 {
                    tx.send(Frame::new(req, &Msg::Ping, &bytes(round + req, 2000)))
                        .unwrap();
                }
                // Now and then the chunks are let through first; else the
                // session ends while they are on their way.
                if round % 3 == 0 {
                    b.read_request().await.unwrap();
                } else if round % 3 == 1 {
                    hyperstor_reactor::yield_now().await;
                }
                drop((a, b, tx));
                if round % 64 == 63 {
                    settled(dev).await;
                }
            }
            settled(dev).await;
            assert_eq!(probe::side(dev, true), Some(probe::IDLE));
            let mut pairs = Vec::new();
            while let Some(pair) = verbs_pair_or_none().await {
                pairs.push(pair);
            }
            assert_eq!(pairs.len(), verbs::MAX_SESSIONS / 2);
            let mut writers = Vec::new();
            for (a, _) in &pairs {
                let (tx, rx) = channel::<Frame>();
                let out = a.clone();
                spawn(async move { out.write_from(rx).await });
                for req in 1..=2 * verbs::WINDOW as u64 {
                    tx.send(Frame::new(req, &Msg::Ping, &bytes(req, 2000)))
                        .unwrap();
                }
                writers.push(tx);
            }
            for (_, b) in &pairs {
                for req in 1..=2 * verbs::WINDOW as u64 {
                    let (h, _, p) = b.read_request().await.unwrap();
                    assert_eq!(h.req, req);
                    assert!(p[..] == bytes(req, 2000)[..]);
                }
            }
            assert_eq!(
                probe::faults(&name),
                before,
                "no receive found the queue empty"
            );
        });
    }

    /// What an answerer registers can't be reached from the other end
    /// (D13), whatever the other end knows of it, and of a caller's
    /// memory only what it lends, to the session it lends it to: a read or
    /// a write of anything else is refused by the other end's device and
    /// breaks the session that tried, the buffer aimed at isn't written
    /// and none of its bytes come out. That includes a caller's bulk
    /// buffers under the key of their registration, a lent buffer from
    /// another session's answerer that learnt its name, a write of a
    /// buffer lent to be read, and a lent buffer once the caller is done
    /// with it.
    #[test]
    fn an_answerers_memory_cannot_be_reached_from_the_other_end() {
        block_on(async {
            let _port = probe::PORT.lock();
            let Some((name, port)) = verbs::any_device() else {
                return eprintln!("{NO_PORT}");
            };
            let dev = (name.as_str(), port);
            let refused = |v: &verbs::Verbs| {
                let v = v.clone();
                async move {
                    for _ in 0..500 {
                        if let Some(e) = v.error() {
                            return e.to_string();
                        }
                        hyperstor_reactor::time::sleep(Duration::from_millis(10)).await;
                    }
                    panic!("the device let it through");
                }
            };
            // A refusal: the other end's queue pair takes no such request,
            // its memory isn't registered for it, or it gives no answer.
            let refusal = |why: &str| {
                use verbs::sys::*;
                [
                    IBV_WC_REM_INV_REQ_ERR,
                    IBV_WC_REM_ACCESS_ERR,
                    IBV_WC_RETRY_EXC_ERR,
                ]
                .iter()
                .any(|s| why.ends_with(&format!("status {s}")))
            };
            // Who tries (the caller's end, or the answerer's), whose side
            // the buffer aimed at is on (the answerer's, or the caller's),
            // and which buffer (a bulk buffer, or a chunk buffer).
            for (caller_tries, answerers, bulk) in [
                // An answerer's buffers, from the caller's end.
                (true, true, true),
                (true, true, false),
                // What this host lends when it calls, through a queue
                // pair it answers with.
                (true, false, true),
                // A caller's bulk buffers as registered, from its own
                // answerer's end: reachable only through a window.
                (false, false, true),
                // A caller's buffers it doesn't lend, from the answerer's
                // end, through the queue pair that does take its reads.
                (false, false, false),
            ] {
                for write in [false, true] {
                    let (a, b) = verbs_pair().await.expect("a port");
                    let target = probe::buffer_of(dev, answerers, bulk).expect("the side");
                    probe::fill(target, 0x5a);
                    let end = verbs_of(if caller_tries { &a } else { &b });
                    let into = match write {
                        true => {
                            assert!(end.write_raw(target, 0xee));
                            None
                        }
                        false => Some(end.read_raw(target).expect("posted")),
                    };
                    let why = refused(end).await;
                    let case = format!(
                        "caller tries {caller_tries}, answerer's {answerers}, bulk {bulk}, write {write}"
                    );
                    assert!(refusal(&why), "{case}: {why}");
                    assert!(probe::holds(target, 0x5a), "{case}: the buffer was written");
                    if let Some(into) = into {
                        assert!(probe::holds(into, 0), "{case}: its bytes came out");
                    }
                }
            }
            if !probe::lends(dev) {
                return eprintln!("skipped the windows: the device has none");
            }
            // The one way in: what a caller lends, read by its answerer.
            let (a, b) = verbs_pair().await.expect("a port");
            let lent = verbs_of(&a).lend_raw(4096, 0x5a).expect("a window");
            let into = verbs_of(&b).read_raw(lent).expect("posted");
            hyperstor_reactor::time::sleep(Duration::from_millis(100)).await;
            assert!(
                probe::holds(into, 0x5a),
                "the answerer reads what the caller lends"
            );
            assert_eq!((verbs_of(&a).error(), verbs_of(&b).error()), (None, None));
            // Not from another session's answerer, key and all.
            let (_a2, b2) = verbs_pair().await.expect("a port");
            let into2 = verbs_of(&b2).read_raw(lent).expect("posted");
            let why = refused(verbs_of(&b2)).await;
            assert!(refusal(&why), "another session: {why}");
            assert!(
                probe::holds(into2, 0),
                "another session: its bytes came out"
            );
            // Not once the caller is done with it.
            verbs_of(&a).unlend_raw();
            hyperstor_reactor::time::sleep(Duration::from_millis(100)).await;
            let into3 = verbs_of(&b).read_raw(lent).expect("posted");
            let why = refused(verbs_of(&b)).await;
            assert!(refusal(&why), "given back: {why}");
            assert!(probe::holds(into3, 0), "given back: its bytes came out");
            // And a buffer lent to be read isn't written.
            let (a3, b3) = verbs_pair().await.expect("a port");
            let lent3 = verbs_of(&a3).lend_raw(4096, 0x5a).expect("a window");
            assert!(verbs_of(&b3).write_raw(lent3, 0xee));
            let why = refused(verbs_of(&b3)).await;
            assert!(refusal(&why), "a write of what was lent to be read: {why}");
            assert!(
                probe::holds(lent3, 0x5a),
                "a buffer lent to be read was written"
            );
        });
    }

    /// Queue pairs made for sessions that never moved (the other end
    /// refused, or never answered) don't pile up: more of them than a
    /// device takes sessions, one after another on a reactor with no
    /// session there, and a session still moves, and nothing is held
    /// once it is gone.
    #[test]
    fn queue_pairs_of_refused_moves_are_let_go() {
        block_on(async {
            let _port = probe::PORT.lock();
            let Some((name, port)) = verbs::any_device() else {
                return eprintln!("{NO_PORT}");
            };
            let dev = (name.as_str(), port);
            verbs::set_enabled(true);
            verbs::use_device(Some((&name, port)));
            settled(dev).await;
            let l = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let addr = l.local_addr().unwrap();
            let far = spawn(async move { l.accept().await.unwrap().0 });
            let near = Rc::new(TcpStream::connect(addr).await.unwrap());
            let _far = far.await;
            for n in 0..2 * verbs::MAX_SESSIONS {
                let made = verbs::prepare(&near, false, true, verbs::any_class());
                assert!(made.is_some(), "refused move {n}: no queue pair made");
                drop(made);
            }
            let (a, b) = verbs_pair().await.expect("a session moves after them");
            drop((a, b));
            settled(dev).await;
            assert_eq!(probe::side(dev, false), Some(probe::IDLE));
            assert_eq!(probe::side(dev, true), Some(probe::IDLE));
        });
    }

    /// A connection with nobody reading at its other end: what
    /// [`verbs::prepare`] makes queue pairs for.
    async fn idle_connection() -> (Rc<TcpStream>, TcpStream) {
        let l = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = l.local_addr().unwrap();
        let far = spawn(async move { l.accept().await.unwrap().0 });
        let near = Rc::new(TcpStream::connect(addr).await.unwrap());
        (near, far.await)
    }

    /// Queue pairs waiting to be connected count among a device's
    /// sessions: however many are asked for at once, no more are made
    /// than its completion queue has room for when all are connected.
    #[test]
    fn queue_pairs_waiting_to_be_connected_count_as_sessions() {
        block_on(async {
            let _port = probe::PORT.lock();
            let Some((name, port)) = verbs::any_device() else {
                return eprintln!("{NO_PORT}");
            };
            let dev = (name.as_str(), port);
            verbs::set_enabled(true);
            verbs::use_device(Some((&name, port)));
            settled(dev).await;
            let (near, _far) = idle_connection().await;
            let mut waiting = Vec::new();
            for k in 0..2 * verbs::MAX_SESSIONS {
                waiting.extend(verbs::prepare(&near, k % 2 == 0, true, verbs::any_class()));
            }
            assert_eq!(waiting.len(), verbs::MAX_SESSIONS);
            assert_eq!(probe::pending(dev), verbs::MAX_SESSIONS);
            assert!(
                verbs_pair_or_none().await.is_none(),
                "a session was let in past the waiting ones"
            );
            drop(waiting);
            assert_eq!(probe::pending(dev), 0);
            assert_eq!(probe::sessions(dev), (0, 0));
            assert_eq!(probe::side(dev, false), Some(probe::IDLE));
            assert_eq!(probe::side(dev, true), Some(probe::IDLE));
            let pair = verbs_pair_or_none().await;
            assert!(pair.is_some(), "no session once the waiting ones were gone");
            drop(pair);
            settled(dev).await;
        });
    }

    /// On a device that lets a queue pair have fewer RDMA READs
    /// outstanding than both ends set, a session stays on its connection
    /// and no queue pair is made: neither end finds out after the other
    /// has moved.
    #[test]
    fn a_device_with_fewer_reads_keeps_sessions_on_their_connections() {
        block_on(async {
            let _port = probe::PORT.lock();
            let Some((name, port)) = verbs::any_device() else {
                return eprintln!("{NO_PORT}");
            };
            let dev = (name.as_str(), port);
            verbs::set_enabled(true);
            verbs::use_device(Some((&name, port)));
            settled(dev).await;
            let (near, _far) = idle_connection().await;
            let class = verbs::any_class();
            let has = probe::set_reads(dev, 8).expect("the device");
            assert!(has >= 16, "the port's device lets a queue pair have {has}");
            assert!(verbs::prepare(&near, false, true, class).is_none());
            assert!(verbs::prepare(&near, true, true, class).is_none());
            assert_eq!(probe::pending(dev), 0);
            probe::set_reads(dev, has);
            assert!(verbs::prepare(&near, false, true, class).is_some());
            assert_eq!(probe::pending(dev), 0);
            assert_eq!(probe::side(dev, false), Some(probe::IDLE));
        });
    }

    /// A session broken in the middle of large payloads leaves nothing
    /// held: its reads fail, its writer ends, and both sides have all
    /// their buffers back.
    #[test]
    fn a_session_broken_mid_transfer_gives_everything_back() {
        block_on(async {
            let _port = probe::PORT.lock();
            let Some((name, port)) = verbs::any_device() else {
                return eprintln!("{NO_PORT}");
            };
            let dev = (name.as_str(), port);
            for cut in [1, 3, 9] {
                let (a, b) = verbs_pair().await.expect("a port");
                let (tx, rx) = channel::<Frame>();
                let out = a.clone();
                let writing = spawn(async move { out.write_from(rx).await });
                for req in 1..=12u64 {
                    let p = IoBuf::from(bytes(req, 4 * BULK + 123));
                    tx.send(Frame::shared(req, &Msg::Ping, &p).expecting(2 * BULK))
                        .unwrap();
                }
                for req in 1..=cut {
                    assert_eq!(b.read_request().await.unwrap().0.req, req);
                }
                b.shutdown();
                assert!(b.read_request().await.is_err() || b.read_request().await.is_err());
                writing.await;
                assert!(a.read_frame().await.is_err());
                drop((a, b, tx));
                settled(dev).await;
                assert_eq!(
                    probe::side(dev, false),
                    Some(probe::IDLE),
                    "cut after {cut}"
                );
                assert_eq!(probe::side(dev, true), Some(probe::IDLE), "cut after {cut}");
            }
        });
    }

    /// A session's queue pairs send with its network's service level
    /// (D31): the device says so of both ends, and frames small and of
    /// many chunks, and a payload moved by RDMA reads, get through at it.
    /// One that InfiniBand doesn't have leaves the session on TCP.
    #[test]
    fn a_sessions_queue_pairs_carry_its_networks_service_level() {
        block_on(async {
            let _port = probe::PORT.lock();
            let Some((name, _)) = verbs::any_device() else {
                return eprintln!("{NO_PORT}");
            };
            if verbs::any_class().fabric() != verbs::Fabric::Ib {
                return eprintln!("skipped: the port that is up on this host is not InfiniBand's");
            }
            for level in [0, 3, verbs::MAX_SERVICE_LEVEL] {
                let before = probe::faults(&name);
                let class = verbs::Class::Ib {
                    service_level: level,
                };
                let (a, b) = verbs_pair_in(class).await.expect("a queue pair");
                assert_eq!(verbs_of(&a).service_level(), level);
                assert_eq!(verbs_of(&b).service_level(), level);
                let (tx, rx) = channel::<Frame>();
                let w = a.clone();
                spawn(async move { w.write_from(rx).await });
                let sizes = [0, 100, 40_000, 3 * BULK + 5];
                for (i, n) in sizes.into_iter().enumerate() {
                    let payload = bytes(level as u64 * 16 + i as u64, n);
                    tx.send(Frame::new(i as u64, &Msg::Ping, &payload)).unwrap();
                    let (h, msg, got) = b.read_frame().await.unwrap();
                    assert_eq!((h.req, msg), (i as u64, Msg::Ping));
                    assert!(got == payload, "level {level}, {n} bytes");
                }
                assert_eq!(probe::faults(&name), before, "level {level}");
            }
            let none = verbs::Class::Ib {
                service_level: verbs::MAX_SERVICE_LEVEL + 1,
            };
            assert!(verbs_pair_in(none).await.is_none());
        });
    }

    /// A RoCE session's queue pairs send in its network's traffic class
    /// (D31): the device says so of both ends, where it says it, the
    /// DSCP value in the upper six bits of the traffic class, and
    /// frames small and of
    /// many chunks, and a payload moved by RDMA reads, get through in
    /// it. A DSCP value or a priority a packet can't carry leaves the
    /// session on TCP.
    #[test]
    fn a_roce_sessions_queue_pairs_carry_its_networks_dscp_and_priority() {
        block_on(async {
            let _port = probe::PORT.lock();
            let Some((name, _)) = verbs::any_device() else {
                return eprintln!("{NO_PORT}");
            };
            if verbs::any_class().fabric() != verbs::Fabric::Roce {
                return eprintln!("skipped: the port that is up on this host is not RoCE's");
            }
            // What a device says of a queue pair's class. The kernel's
            // RoCE in software says the DSCP value and keeps no
            // priority: it has no queues by priority to send in. mlx5
            // sends with both and may say 0 of either: its driver sets
            // `dscp` and `eth_prio` in the queue pair's address path, and
            // a query reads `tclass` and `sl` there (MLNX_OFED 26.10).
            let soft = name.starts_with("rxe");
            for (dscp, priority) in [(0, 0), (26, 3), (verbs::MAX_DSCP, verbs::MAX_PRIORITY)] {
                let before = probe::faults(&name);
                let class = verbs::Class::Roce {
                    dscp,
                    priority,
                    subnet: None,
                };
                let (a, b) = verbs_pair_in(class).await.expect("a queue pair");
                for end in [&a, &b] {
                    let (class, level) =
                        (verbs_of(end).traffic_class(), verbs_of(end).service_level());
                    let unsaid = !soft && class == 0;
                    assert!(class == dscp << 2 || unsaid, "DSCP {dscp}: {class}");
                    assert!(level == priority || level == 0, "{priority}: {level}");
                }
                let (tx, rx) = channel::<Frame>();
                let w = a.clone();
                spawn(async move { w.write_from(rx).await });
                let sizes = [0, 100, 40_000, 3 * BULK + 5];
                for (i, n) in sizes.into_iter().enumerate() {
                    let payload = bytes(dscp as u64 * 16 + i as u64, n);
                    tx.send(Frame::new(i as u64, &Msg::Ping, &payload)).unwrap();
                    let (h, msg, got) = b.read_frame().await.unwrap();
                    assert_eq!((h.req, msg), (i as u64, Msg::Ping));
                    assert!(got == payload, "DSCP {dscp}, {n} bytes");
                }
                assert_eq!(probe::faults(&name), before, "DSCP {dscp}");
            }
            for (dscp, priority) in [(verbs::MAX_DSCP + 1, 0), (0, verbs::MAX_PRIORITY + 1)] {
                let none = verbs::Class::Roce {
                    dscp,
                    priority,
                    subnet: None,
                };
                assert!(verbs_pair_in(none).await.is_none());
            }
        });
    }

    /// A queue pair reaches its peer as its fabric has it (the verbs
    /// module's note): on RoCE by the GID the peer told, from the RoCE
    /// v2 entry of its own port's table that it told the peer; on
    /// InfiniBand by LID, with no GID. The transport is named as the
    /// map lists it. A class of the other fabric leaves the session on
    /// TCP and takes nothing.
    #[test]
    fn a_queue_pair_reaches_its_peer_as_its_fabric_has_it() {
        block_on(async {
            let _port = probe::PORT.lock();
            let Some((name, port)) = verbs::any_device() else {
                return eprintln!("{NO_PORT}");
            };
            let dev = (&name[..], port);
            verbs::set_enabled(true);
            verbs::use_device(Some(dev));
            let class = verbs::any_class();
            let roce = class.fabric() == verbs::Fabric::Roce;
            let l = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let addr = l.local_addr().unwrap();
            let far = spawn(async move { l.accept().await.unwrap().0 });
            let near = Rc::new(TcpStream::connect(addr).await.unwrap());
            let far = Rc::new(far.await);
            let other = match roce {
                true => verbs::Class::default(),
                false => verbs::Class::on(verbs::Fabric::Roce),
            };
            let before = probe::pending(dev);
            assert!(verbs::prepare(&near, false, true, other).is_none());
            assert!(verbs::prepare(&far, true, true, other).is_none());
            assert_eq!(probe::pending(dev), before);
            let (a, mine) = verbs::prepare(&near, false, true, class).unwrap();
            let (b, theirs) = verbs::prepare(&far, true, true, class).unwrap();
            // As if each end's peer had a port of a smaller MTU: both
            // queue pairs take it (D581), and frames get through below.
            assert!(mine.mtu.is_some_and(|m| m >= 512) && mine.mtu == theirs.mtu);
            let small = |p| verbs::Params {
                mtu: Some(512),
                ..p
            };
            let a = verbs::connect(a, &small(theirs)).unwrap();
            let b = verbs::connect(b, &small(mine)).unwrap();
            assert_eq!((a.path_mtu(), b.path_mtu()), (Some(512), Some(512)));
            for (end, own, peer) in [(&a, mine, theirs), (&b, theirs, mine)] {
                let (by_gid, from, to) = end.route();
                assert_eq!(by_gid, roce);
                if roce {
                    assert_eq!(to, peer.gid);
                    assert!(own.gid != 0 && own.lid == 0);
                    assert_eq!(probe::gid_at(dev, from), Some(own.gid));
                    assert_eq!(probe::gid_kind(dev, from), "RoCE v2");
                } else {
                    assert!(own.lid != 0);
                }
            }
            let (a, b) = (Link::Verbs(a), Link::Verbs(b));
            assert_eq!(a.name(), if roce { "roce" } else { "ib" });
            // Frames small and of many chunks, and payloads moved by
            // RDMA reads, get through.
            let before = probe::faults(&name);
            let (tx, rx) = channel::<Frame>();
            let w = a.clone();
            spawn(async move { w.write_from(rx).await });
            for (i, n) in [0, 100, 40_000, 3 * BULK + 5].into_iter().enumerate() {
                let payload = bytes(77 + i as u64, n);
                tx.send(Frame::new(i as u64, &Msg::Ping, &payload)).unwrap();
                let (h, msg, got) = b.read_frame().await.unwrap();
                assert_eq!((h.req, msg), (i as u64, Msg::Ping));
                assert!(got == payload, "{n} bytes");
            }
            assert_eq!(probe::faults(&name), before);
        });
    }

    #[test]
    fn verbs_carry_frames_whole_and_in_order() {
        block_on(async {
            let _port = probe::PORT.lock();
            let Some((a, b)) = verbs_pair().await else {
                return eprintln!("{NO_PORT}");
            };
            assert_eq!(a.name(), verbs::any_class().fabric().name());
            // More frames than the window at once, and payloads of many
            // chunks: the sender waits for credits and goes on.
            carries_frames_in_order(a, b).await;
        });
    }

    #[test]
    fn a_shut_down_verbs_session_fails_its_reads_and_ends_its_writer() {
        block_on(async {
            let _port = probe::PORT.lock();
            let Some((a, b)) = verbs_pair().await else {
                return eprintln!("{NO_PORT}");
            };
            shuts_down(a, b).await;
        });
    }

    #[test]
    fn tcp_carries_frames_whole_and_in_order() {
        block_on(async {
            let (a, b) = pair().await;
            assert_eq!(a.name(), "tcp");
            assert_eq!(a.local_addr().unwrap(), b.peer_addr().unwrap());
            carries_frames_in_order(a, b).await;
        });
    }

    /// Shutting a session down fails the read in progress at both ends
    /// and ends its writer, which then lets go of the frames queue.
    #[test]
    fn a_shut_down_session_fails_its_reads_and_ends_its_writer() {
        block_on(async {
            let (a, b) = pair().await;
            shuts_down(a, b).await;
        });
    }

    async fn shuts_down<T: Transport + Clone + 'static>(a: T, b: T) {
        {
            let (tx, rx) = channel::<Frame>();
            let w = a.clone();
            let writing = spawn(async move { w.write_from(rx).await });
            let far = spawn(async move { b.read_frame().await });
            let near = {
                let a = a.clone();
                spawn(async move { a.read_frame().await })
            };
            hyperstor_reactor::time::sleep(std::time::Duration::from_millis(20)).await;
            a.shutdown();
            assert!(near.await.is_err());
            assert!(far.await.is_err());
            // The writer finds out at its next send.
            let _ = tx.send(Frame::new(1, &Msg::Ping, &[]));
            writing.await;
            assert!(a.read_frame().await.is_err(), "and every later read fails");
        }
    }
}
