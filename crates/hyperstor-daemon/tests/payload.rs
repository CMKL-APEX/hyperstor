//! The payload region (`hyperstor_codec::arena`, 13-protocol.md §13.2) on
//! a cluster in one process: three nodes with in-memory devices and a
//! client, all with the one region this process makes. One test, in a
//! process of its own, as the region is the process's and the crate's
//! other tests go without one. Its second half, on queue pairs, runs on
//! a host with an InfiniBand port that is up and has an IPv4 address.

mod rig;

use hyperstor_client::Client;
use hyperstor_codec::arena;
use hyperstor_daemon::metrics;
use hyperstor_meta::NetworkDef;
use hyperstor_reactor::{block_on, spawn};
use hyperstor_rpc::verbs;
use rig::{CHUNK, POOL, Rig, client, moving, pattern};
use std::net::IpAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Pieces moved in place and copied, by kind: read, written, lent,
/// landed (`verbs::MOVES`).
type Moved = ([u64; 4], [u64; 4]);

fn moved() -> Moved {
    (verbs::in_place(), verbs::copied())
}

/// What moved since `before` is `want`, once every end has counted its
/// own: an end counts a moment after the other has the frame.
async fn moved_since(what: &str, before: &Moved, want: Moved) {
    let since = || {
        let now = moved();
        (
            [0, 1, 2, 3].map(|k| now.0[k] - before.0[k]),
            [0, 1, 2, 3].map(|k| now.1[k] - before.1[k]),
        )
    };
    let t = Instant::now();
    while since() != want && t.elapsed().as_secs() < 5 {
        hyperstor_reactor::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(since(), want, "{what}: in place and copied, by kind");
}

/// Every piece of the region is free again, soon: an answer's buffer
/// goes back when its frame was sent.
async fn all_spare(what: &str, all: &[usize]) {
    let t = Instant::now();
    while arena::spare() != all && t.elapsed().as_secs() < 10 {
        hyperstor_reactor::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(arena::spare(), all, "{what}: pieces free of each size");
}

/// Writes and reads back volumes from `first` on: payloads of every
/// size of piece, of sizes between and outside them, in one chunk and
/// across two, plain and layered, never written and with holes; then
/// more reads at once than the region has pieces for.
async fn io(cl: &Rc<Client>, first: u128) {
    let layers = vec![(0u32, 0u64, u64::MAX)];
    let sizes = [
        4096,
        12 << 10,
        16 << 10,
        64 << 10,
        (64 << 10) + 4096,
        256 << 10,
        CHUNK,
        CHUNK + (64 << 10),
        2 * CHUNK,
    ];
    for (i, n) in sizes.into_iter().enumerate() {
        let v = first + i as u128;
        let data = pattern(v as u8, n);
        cl.write(POOL, v, 0, data.clone()).await.unwrap();
        let back = cl.read(POOL, v, 0, n as u64).await.unwrap();
        assert!(back == data, "{n} bytes");
        let back = cl.read_at(POOL, v, &layers, 0, n as u64).await.unwrap();
        assert!(back == data, "{n} bytes, layered");
        // Past what was written, in the same chunk and the next: holes
        // and a chunk never written read as zeros, whatever the pieces
        // held before.
        let back = cl.read(POOL, v, 0, 3 * CHUNK as u64).await.unwrap();
        assert!(back[..n] == data[..] && back[n..].iter().all(|&x| x == 0));
    }
    // 48 reads of 1 MiB at once.
    let v = first + 6;
    let want = Rc::new(pattern(v as u8, CHUNK));
    let reads: Vec<_> = (0..48)
        .map(|_| {
            let (cl, want) = (cl.clone(), want.clone());
            spawn(async move {
                let back = cl.read(POOL, v, 0, CHUNK as u64).await.unwrap();
                assert!(back == *want);
            })
        })
        .collect();
    for r in reads {
        r.await;
    }
}

/// On TCP: a client's read is planned into a piece of the region and
/// sent from it; nothing is moved by RDMA.
async fn on_tcp(cl: Rc<Client>, shards: Vec<(u32, Arc<metrics::ShardMetrics>)>, all: Vec<usize>) {
    let before = moved();
    io(&cl, 1).await;
    all_spare("after reads and writes on TCP", &all).await;
    assert_eq!(moved(), before, "no piece is moved by RDMA");
    // The metrics say how pieces moved, as the process has a region:
    // each kind, and no answer landed in place.
    let text = metrics::render(0, &shards);
    for line in [
        "# TYPE hyperstor_rdma_in_place_total counter\n".to_string(),
        "# TYPE hyperstor_rdma_copied_total counter\n".to_string(),
        format!(
            "hyperstor_rdma_in_place_total{{node=\"0\",kind=\"read\"}} {}\n",
            before.0[0]
        ),
        format!(
            "hyperstor_rdma_copied_total{{node=\"0\",kind=\"land\"}} {}\n",
            before.1[3]
        ),
    ] {
        assert!(text.contains(&line), "{line} in {text}");
    }
    assert_eq!(text.matches("hyperstor_rdma_in_place_total{").count(), 3);
    assert_eq!(text.matches("hyperstor_rdma_copied_total{").count(), 4);
}

/// On queue pairs: every piece that lies in the region moves where it
/// is, and only the client's own copies are left.
async fn on_queue_pairs(cl: Rc<Client>, nodes: Vec<Arc<metrics::ShardMetrics>>, all: Vec<usize>) {
    rig::sessions_on_queue_pairs(&cl, &nodes).await;
    for (v, n) in [(40u128, CHUNK), (41, 64 << 10)] {
        // A write in one chunk. The client's payload is its caller's
        // vector: copied into a bulk buffer and lent. The primary reads
        // it into a piece of the region, lends that piece to its two
        // replicas where it is, and each reads it into a piece.
        let before = moved();
        let data = pattern(v as u8, n);
        cl.write(POOL, v, 0, data.clone()).await.unwrap();
        moved_since("a write", &before, ([3, 0, 2, 0], [0, 0, 1, 0])).await;
        // Its read: the primary writes the piece it read into from where
        // it is; the client copies the answer out of the bulk buffer it
        // landed in.
        let before = moved();
        let back = cl.read(POOL, v, 0, n as u64).await.unwrap();
        assert!(back == data, "{n} bytes");
        moved_since("a read", &before, ([0, 1, 0, 0], [0, 0, 0, 1])).await;
    }
    // Every size, and more reads at once than there are pieces: all
    // arrive whole, in place or copied, and every piece comes back.
    io(&cl, 50).await;
    all_spare("after reads and writes on queue pairs", &all).await;
}

#[test]
fn payloads_go_through_the_region_and_every_piece_comes_back() {
    // 64 MiB: 256, 64, 16 and 4 pieces of 64 KiB, 256 KiB, 1 MiB and
    // 4 MiB, before anything asks for a buffer.
    assert!(arena::enable(64 << 20));
    let all = arena::spare();
    assert_eq!(all, [256, 64, 16, 4]);

    let local = IpAddr::from([127, 0, 0, 1]);
    let rig = Rig::start(local, None);
    let (meta_addr, nodes, shards) = (rig.meta_addr, rig.metrics(), rig.handles[0].metrics.clone());
    let spare = all.clone();
    std::thread::spawn(move || {
        block_on(async move {
            let cl = client(meta_addr, &nodes, local, None).await;
            on_tcp(cl, shards, spare).await;
        })
    })
    .join()
    .unwrap();
    rig.stop();
    assert_eq!(arena::spare(), all, "the nodes stopped");

    let (Some(ip), Some(_)) = (verbs::any_address(), verbs::any_device()) else {
        return eprintln!(
            "queue pairs skipped: no InfiniBand port that is up, with an address, on this host, and no such Ethernet port with RoCE that HS_TEST_RDMA_DEVICE names"
        );
    };
    let (listed, moves) = moving(ip);
    let network = NetworkDef::parse("data", true, &format!("subnet {ip}/32"))
        .and_then(|d| d.carried_by(listed.names(), 0))
        .unwrap();
    let rig = Rig::start(ip, Some(network));
    let (meta_addr, nodes) = (rig.meta_addr, rig.metrics());
    let spare = all.clone();
    std::thread::spawn(move || {
        block_on(async move {
            let cl = client(meta_addr, &nodes, ip, Some(moves)).await;
            on_queue_pairs(cl, nodes, spare).await;
        })
    })
    .join()
    .unwrap();
    rig.stop();
    assert_eq!(arena::spare(), all, "the nodes stopped");
}
