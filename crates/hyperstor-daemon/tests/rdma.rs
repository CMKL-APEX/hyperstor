//! Sessions follow their network's transports in the map (13-protocol.md
//! §13.2, 26-networks.md §29.3): a cluster whose nodes listen on an
//! RDMA port's address moves its data sessions to queue pairs when the
//! network lists the port's fabric (`ib`, or `roce` on an Ethernet
//! port), makes them again when its traffic class changes (a service
//! level on InfiniBand, a DSCP value and a priority on RoCE), and takes
//! them back to TCP when it lists `tcp` alone. On a
//! host with such a port that is up and has an IPv4 address (an
//! Ethernet one only where `HS_TEST_RDMA_DEVICE` names its device);
//! skipped elsewhere.

use hyperstor_client::Client;
use hyperstor_daemon::*;
use hyperstor_engine::MemDev;
use hyperstor_meta::{ClusterMap, NetworkDef, Rdma, Transports, replicated_pool};
use hyperstor_reactor::{block_on, spawn};
use hyperstor_rpc::verbs;
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

const POOL: u32 = 1;
const CHUNK: u32 = 1 << 20;

/// Network `fast`: the one address the nodes listen on, in traffic
/// class `n` of its fabric: service level `n` on InfiniBand; on RoCE
/// priority `n`, and the DSCP value [`dscp_of`] it.
fn fast(ip: IpAddr, transports: Transports, n: u8) -> NetworkDef {
    let (level, dscp, priority) = match transports.roce() {
        true => (0, dscp_of(n), n),
        false => (n, 0, 0),
    };
    NetworkDef::parse("data", true, &format!("subnet {ip}/32"))
        .and_then(|d| d.carried_by(transports.names(), u32::from(level)))
        .and_then(|d| d.in_class(u32::from(dscp), u32::from(priority)))
        .unwrap()
}

/// A DSCP value that falls in priority `n` as a NIC maps them unless
/// told otherwise (its upper three bits), and is none of the class
/// selectors.
fn dscp_of(n: u8) -> u8 {
    n * 8 + 2
}

/// The port's counters of what must not happen on a session:
/// receiver-not-ready, packets out of sequence or lost.
fn faults(dev: &str, port: u8) -> [u64; 3] {
    ["rnr_nak_retry_err", "out_of_sequence", "packet_seq_err"].map(|c| {
        let path = format!("/sys/class/infiniband/{dev}/ports/{port}/hw_counters/{c}");
        std::fs::read_to_string(path)
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(0)
    })
}

/// Writes and reads back 16 volumes of two chunks (every device leads
/// some of the pool's PGs, and replicates to the two others), then 64
/// small writes at once.
async fn io(cl: &std::rc::Rc<Client>, round: u8) {
    for v in 1..=16u128 {
        let data: Vec<u8> = (0..2 * CHUNK as usize)
            .map(|i| (i as u8).wrapping_mul(31) ^ round ^ v as u8)
            .collect();
        cl.write(POOL, v, 0, data.clone()).await.unwrap();
        let back = cl.read(POOL, v, 0, data.len() as u64).await.unwrap();
        assert!(back == data, "round {round}, volume {v}");
    }
    let small: Vec<_> = (0..64u64)
        .map(|i| {
            let cl = cl.clone();
            spawn(async move {
                cl.write(POOL, 9, i * 4096, vec![round; 4096])
                    .await
                    .unwrap()
            })
        })
        .collect();
    for h in small {
        h.await;
    }
    let back = cl.read(POOL, 9, 0, 64 * 4096).await.unwrap();
    assert!(
        back == vec![round; 64 * 4096],
        "round {round}, small writes"
    );
}

#[test]
fn sessions_follow_their_networks_transports_in_the_map() {
    let (Some(ip), Some((dev, port))) = (verbs::any_address(), verbs::any_device()) else {
        return eprintln!(
            "skipped: no InfiniBand port that is up, with an address, on this host, and no such Ethernet port with RoCE that HS_TEST_RDMA_DEVICE names"
        );
    };
    // What the network lists to move its sessions on that port, and
    // what the map then says of the address in traffic class `n`.
    let ib = verbs::any_class().fabric() == verbs::Fabric::Ib;
    let listed = if ib {
        Transports::TCP_IB
    } else {
        Transports::TCP_ROCE
    };
    let moves = move |n: u8| match ib {
        true => Rdma::Ib { service_level: n },
        false => Rdma::Roce {
            dscp: dscp_of(n),
            priority: n,
            subnet: Some((ip, 32)),
        },
    };
    let before = faults(&dev, port);
    let meta_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let meta_addr = meta_l.local_addr().unwrap();
    let mut map = ClusterMap::new(1);
    map.networks
        .insert("fast".into(), fast(ip, Transports::TCP, 0));
    let listeners: Vec<std::net::TcpListener> = (0..3u32)
        .map(|n| {
            let l = std::net::TcpListener::bind((ip, 0)).unwrap();
            map.add_node(n, &[l.local_addr().unwrap()], 0);
            l
        })
        .collect();
    let node0 = listeners[0].local_addr().unwrap();
    let mut pool = replicated_pool(POOL, "vol", 3, 16);
    pool.min_size = 1;
    pool.chunk_size = CHUNK;
    pool.autoscale = false;
    map.add_pool(pool);
    map.ensure_meta_pool();
    map.recompute();
    let (stop_tx, stop_rx) = std::sync::mpsc::channel::<()>();
    let (set_tx, set_rx) = std::sync::mpsc::channel::<NetworkDef>();
    let meta_thread = std::thread::spawn(move || {
        block_on(async move {
            let meta = hyperstor_meta::Meta::with_lease(map, Duration::from_millis(400));
            spawn(hyperstor_meta::serve(
                hyperstor_reactor::net::TcpListener::from_std(meta_l),
                meta.clone(),
            ));
            spawn(meta.clone().liveness(Duration::from_millis(700)));
            spawn(meta.clone().publisher());
            while stop_rx.try_recv().is_err() {
                while let Ok(def) = set_rx.try_recv() {
                    meta.set_network("fast", Some(def)).unwrap();
                }
                hyperstor_reactor::time::sleep(Duration::from_millis(50)).await;
            }
        })
    });
    let handles: Vec<NodeHandle> = listeners
        .into_iter()
        .enumerate()
        .map(|(n, listener)| {
            let n = n as u32;
            start(NodeConfig {
                no_discard: Vec::new(),
                endpoints: Vec::new(),
                networks: Vec::new(),
                push_part_bytes: 0,
                stray_grace: Duration::ZERO,
                io_timeout: Duration::ZERO,
                read_timeout: Duration::ZERO,
                index_cache: 0,
                perf_every: Duration::ZERO,
                usage_every: Duration::ZERO,
                commit_delays: None,
                pings: None,
                older: None,
                sealing: None,
                tls: None,
                kv: Default::default(),
                partitions: None,
                node_id: n,
                meta: vec![meta_addr],
                shards: vec![ShardSpec {
                    device_id: n * 1000,
                    device: DeviceSpec::Existing(Arc::new(MemDev::new(128 << 20))),
                    listener,
                }],
                cpus: Vec::new(),
                spin: Duration::ZERO,
                peer_timeout: Duration::ZERO,
                meta_blocked: None,
                defer_max: None,
                scrub_interval: Duration::ZERO,
                no_digests: false,
            })
        })
        .collect();
    let metrics: Vec<Arc<metrics::ShardMetrics>> =
        handles.iter().map(|h| h.metrics[0].1.clone()).collect();
    std::thread::spawn(move || {
        block_on(async move {
            // Sessions the nodes served that moved, so far.
            let moved = || -> u64 { metrics.iter().map(|m| m.rdma.load(Ordering::Relaxed)).sum() };
            let cl = Client::connect(meta_addr, 7).await.unwrap();
            // Another client watches the map; `cl` is left to find out
            // by itself, as a client that serves a disk would: its map
            // is only as new as its last retry.
            let watch = Client::connect(meta_addr, 8).await.unwrap();
            // Until every node holds a map with this say for the address.
            let said = async |what: &str, say: Option<Rdma>| {
                let t = Instant::now();
                loop {
                    watch.refresh_map().await.unwrap();
                    let map = watch.map();
                    if map.nodes.values().all(|n| n.up)
                        && map.rdma(ip) == say
                        && metrics
                            .iter()
                            .all(|m| m.map_epoch.load(Ordering::Relaxed) >= map.epoch)
                    {
                        return;
                    }
                    assert!(t.elapsed().as_secs() < 30, "{what}");
                    hyperstor_reactor::time::sleep(Duration::from_millis(50)).await;
                }
            };
            // The network lists `tcp` alone: nothing moves, though every
            // end has the port.
            said("nodes up", None).await;
            io(&cl, 1).await;
            assert_eq!((moved(), verbs::sessions()), (0, 0));
            // It lists the port's fabric: the nodes drop the sessions
            // that began before, their callers call again, and the
            // sessions move, the client's to each node at least, both
            // ends in this process.
            set_tx.send(fast(ip, listed, 2)).unwrap();
            said("the network lists the fabric", Some(moves(2))).await;
            io(&cl, 2).await;
            // Nine sessions: the client's to each node, and each node's
            // to the two others.
            let first = moved();
            assert_eq!((first, verbs::sessions()), (9, 18));
            // Nothing is made again while the map says the same.
            io(&cl, 3).await;
            assert_eq!(moved(), first);
            // A session whose caller never asks to move it, as the map
            // service's and a node's pings are, begun while the network
            // lists the fabric: no change of the network's say drops it.
            let hello = hyperstor_proto::Msg::Hello {
                min_version: hyperstor_proto::OLDEST_VERSION,
                max_version: hyperstor_proto::VERSION,
                id: 9,
                instance: 9,
            };
            let (plain, _) = hyperstor_rpc::Conn::open(node0, Duration::from_secs(5), &hello, None)
                .await
                .unwrap();
            let answers = async |when: &str| {
                let pong = plain.call(&hyperstor_proto::Msg::Ping, &[]).await;
                assert!(pong.is_ok(), "{when}: a session that never asked {pong:?}");
            };
            answers("as it began").await;
            // Its traffic class changes: made again, in the new class.
            set_tx.send(fast(ip, listed, 5)).unwrap();
            said("the traffic class changed", Some(moves(5))).await;
            io(&cl, 4).await;
            let second = moved();
            assert_eq!(second, first + 9);
            answers("the traffic class changed").await;
            let t = Instant::now();
            while verbs::sessions() != 18 {
                assert!(t.elapsed().as_secs() < 10, "{} ends", verbs::sessions());
                hyperstor_reactor::time::sleep(Duration::from_millis(50)).await;
            }
            // It lists `tcp` alone again: every session goes back, and no
            // queue pair is left.
            set_tx.send(fast(ip, Transports::TCP, 0)).unwrap();
            said("the network lists tcp alone", None).await;
            io(&cl, 5).await;
            assert_eq!(moved(), second);
            answers("the network lists tcp alone").await;
            let t = Instant::now();
            while verbs::sessions() != 0 {
                assert!(
                    t.elapsed().as_secs() < 10,
                    "{} ends still on queue pairs",
                    verbs::sessions()
                );
                hyperstor_reactor::time::sleep(Duration::from_millis(50)).await;
            }
        })
    })
    .join()
    .unwrap();
    for h in handles {
        h.stop();
    }
    let _ = stop_tx.send(());
    meta_thread.join().unwrap();
    assert_eq!(faults(&dev, port), before);
}
