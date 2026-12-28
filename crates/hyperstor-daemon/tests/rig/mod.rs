//! A cluster in one process, for the test files that each need a
//! process of their own: a map service and three nodes, each with one
//! in-memory device, and a client. Each file uses only some of it.
#![allow(dead_code)]

use hyperstor_client::Client;
use hyperstor_daemon::*;
use hyperstor_engine::MemDev;
use hyperstor_meta::{ClusterMap, NetworkDef, Rdma, Transports, replicated_pool};
use hyperstor_reactor::{block_on, spawn};
use std::net::{IpAddr, SocketAddr};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

pub const POOL: u32 = 1;
pub const CHUNK: usize = 1 << 20;

pub fn pattern(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31) ^ (i >> 12) as u8 ^ seed)
        .collect()
}

pub struct Rig {
    pub meta_addr: SocketAddr,
    pub handles: Vec<NodeHandle>,
    stop: std::sync::mpsc::Sender<()>,
    meta: std::thread::JoinHandle<()>,
}

impl Rig {
    /// The nodes listen on `ip`, which `network` covers if there is one.
    pub fn start(ip: IpAddr, network: Option<NetworkDef>) -> Rig {
        Self::start_with(ip, network, |_| {}, None, |_| None)
    }

    /// As [`Rig::start`], with `edit` making the map's last changes, and
    /// identities on the data path for the map service and for node `n`
    /// (`node_tls(n)`), where given.
    pub fn start_with(
        ip: IpAddr,
        network: Option<NetworkDef>,
        edit: impl FnOnce(&mut ClusterMap),
        meta_tls: Option<hyperstor_client::rpc::TlsIdentity>,
        node_tls: impl Fn(u32) -> Option<hyperstor_client::rpc::TlsIdentity>,
    ) -> Rig {
        let meta_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let meta_addr = meta_l.local_addr().unwrap();
        let mut map = ClusterMap::new(1);
        if let Some(def) = network {
            map.networks.insert("fast".into(), def);
        }
        let listeners: Vec<std::net::TcpListener> = (0..3u32)
            .map(|n| {
                let l = std::net::TcpListener::bind((ip, 0)).unwrap();
                map.add_node(n, &[l.local_addr().unwrap()], 0);
                l
            })
            .collect();
        let mut pool = replicated_pool(POOL, "vol", 3, 16);
        pool.min_size = 1;
        pool.chunk_size = CHUNK as u32;
        pool.autoscale = false;
        map.add_pool(pool);
        map.ensure_meta_pool();
        edit(&mut map);
        map.recompute();
        let (stop, stop_rx) = std::sync::mpsc::channel::<()>();
        let meta = std::thread::spawn(move || {
            block_on(async move {
                let meta = hyperstor_meta::Meta::with_lease(map, Duration::from_millis(400));
                if let Some(tls) = meta_tls {
                    meta.set_tls(tls);
                }
                spawn(hyperstor_meta::serve(
                    hyperstor_reactor::net::TcpListener::from_std(meta_l),
                    meta.clone(),
                ));
                spawn(meta.clone().liveness(Duration::from_millis(700)));
                spawn(meta.clone().publisher());
                while stop_rx.try_recv().is_err() {
                    hyperstor_reactor::time::sleep(Duration::from_millis(50)).await;
                }
            })
        });
        let handles = listeners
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
                    tls: node_tls(n),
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
        Rig {
            meta_addr,
            handles,
            stop,
            meta,
        }
    }

    /// The metrics of each node's one shard.
    pub fn metrics(&self) -> Vec<Arc<metrics::ShardMetrics>> {
        self.handles
            .iter()
            .map(|h| h.metrics[0].1.clone())
            .collect()
    }

    pub fn stop(self) {
        for h in self.handles {
            h.stop();
        }
        let _ = self.stop.send(());
        self.meta.join().unwrap();
    }
}

/// What a network on the port the tests use (`verbs::any_device`)
/// lists so that its sessions move, and what the map then says of an
/// address there: `ib` on an InfiniBand port, `roce` on an Ethernet one,
/// for a network of `ip` alone.
pub fn moving(ip: IpAddr) -> (Transports, Rdma) {
    match hyperstor_rpc::verbs::any_class() {
        hyperstor_rpc::verbs::Class::Roce { dscp, priority, .. } => (
            Transports::TCP_ROCE,
            Rdma::Roce {
                dscp,
                priority,
                subnet: Some((ip, 32)),
            },
        ),
        _ => (Transports::TCP_IB, Rdma::Ib { service_level: 0 }),
    }
}

/// A client of the cluster, once every node is up and holds a map as
/// new as the client's, in which `ip`'s sessions move to queue pairs or
/// don't, as `rdma` says.
pub async fn client(
    meta_addr: SocketAddr,
    nodes: &[Arc<metrics::ShardMetrics>],
    ip: IpAddr,
    rdma: Option<Rdma>,
) -> Rc<Client> {
    let cl = Client::connect(meta_addr, 7).await.unwrap();
    let t = Instant::now();
    loop {
        cl.refresh_map().await.unwrap();
        let map = cl.map();
        if map.nodes.len() == 3
            && map.nodes.values().all(|n| n.up)
            && map.rdma(ip) == rdma
            && nodes
                .iter()
                .all(|m| m.map_epoch.load(Ordering::Relaxed) >= map.epoch)
        {
            return cl;
        }
        assert!(t.elapsed().as_secs() < 30, "the nodes are up");
        hyperstor_reactor::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Every session there will be, made by writing and reading back 16
/// volumes of two chunks (every device leads some of the pool's PGs):
/// the client's to each node and each node's to the two others, all on
/// queue pairs.
pub async fn sessions_on_queue_pairs(cl: &Rc<Client>, nodes: &[Arc<metrics::ShardMetrics>]) {
    for v in 1..=16u128 {
        let data = pattern(v as u8, 2 * CHUNK);
        cl.write(POOL, v, 0, data.clone()).await.unwrap();
        let back = cl.read(POOL, v, 0, 2 * CHUNK as u64).await.unwrap();
        assert!(back == data, "volume {v}");
    }
    let moved: u64 = nodes.iter().map(|m| m.rdma.load(Ordering::Relaxed)).sum();
    assert_eq!(moved, 9, "every session is on queue pairs");
    // What they sent is counted, before anything is looked at.
    hyperstor_reactor::time::sleep(Duration::from_millis(200)).await;
}
