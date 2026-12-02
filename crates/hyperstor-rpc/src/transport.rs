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
            Link::Verbs(_) => "ib",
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

    /// Two ends of a session moved to queue pairs on this host's
    /// InfiniBand port, each reaching the other through the port itself.
    /// None on a host without one.
    async fn verbs_pair() -> Option<(Link, Link)> {
        let (name, port) = crate::verbs::any_device()?;
        crate::verbs::set_enabled(true);
        crate::verbs::use_device(Some((&name, port)));
        let l = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = l.local_addr().unwrap();
        let far = spawn(async move { l.accept().await.unwrap().0 });
        let near = Rc::new(TcpStream::connect(addr).await.unwrap());
        let far = Rc::new(far.await);
        // The caller's end, then a storage node's.
        let (a, mine) = crate::verbs::prepare(&near, false).expect("a queue pair on the port");
        let (b, theirs) = crate::verbs::prepare(&far, true).expect("a queue pair on the port");
        let a = crate::verbs::connect(a, &theirs).unwrap();
        let b = crate::verbs::connect(b, &mine).unwrap();
        Some((Link::Verbs(a), Link::Verbs(b)))
    }

    const NO_PORT: &str = "skipped: no InfiniBand port that is up on this host";

    #[test]
    fn verbs_carry_frames_whole_and_in_order() {
        block_on(async {
            let Some((a, b)) = verbs_pair().await else {
                return eprintln!("{NO_PORT}");
            };
            assert_eq!(a.name(), "ib");
            // More frames than the window at once, and payloads of many
            // chunks: the sender waits for credits and goes on.
            carries_frames_in_order(a, b).await;
        });
    }

    #[test]
    fn a_shut_down_verbs_session_fails_its_reads_and_ends_its_writer() {
        block_on(async {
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
