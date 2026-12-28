//! The stages of large reads and writes (`hyperstor_rpc::stage`,
//! 01-implementation-notes.md I552) on a cluster in one process: three nodes with in-memory
//! devices and a client, so every stage of the client, of the nodes and
//! of the transport is counted here. One test, in a process of its own:
//! stages are on or off for a process, and counted for all of it. Its
//! second half, on queue pairs, runs on a host with an InfiniBand port
//! that is up and has an IPv4 address.

mod rig;

use hyperstor_client::{Client, chunk_name};
use hyperstor_daemon::metrics;
use hyperstor_meta::NetworkDef;
use hyperstor_placement::pg_of;
use hyperstor_proto::{Code, Msg, Target, WireKey};
use hyperstor_reactor::block_on;
use hyperstor_rpc::stage::{self, LARGE, NAMES, STAGES, Snapshot, Stage};
use hyperstor_rpc::verbs;
use rig::{CHUNK, POOL, Rig, client, moving, pattern};
use std::net::IpAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A node's read and its parts.
const READ: [Stage; 4] = [
    Stage::NodeRead,
    Stage::NodePlan,
    Stage::NodeDevice,
    Stage::NodeFinish,
];
/// A primary's write and its parts.
const WRITE: [Stage; 4] = [
    Stage::NodeWrite,
    Stage::NodeWriteVerify,
    Stage::NodeWriteCommit,
    Stage::NodeWriteReplicas,
];
/// A replica's write and its parts.
const REPL: [Stage; 3] = [
    Stage::NodeRepl,
    Stage::NodeReplVerify,
    Stage::NodeReplCommit,
];
/// The client's stages of a read that comes in one piece.
const CLIENT_READ: [Stage; 3] = [Stage::ClientRead, Stage::ClientAnswer, Stage::ClientVerify];
/// The client's stages of a write.
const CLIENT_WRITE: [Stage; 3] = [
    Stage::ClientWrite,
    Stage::ClientCrcs,
    Stage::ClientWriteAnswer,
];

/// Each of `stages`, `times` times.
fn each(stages: &[Stage], times: u64) -> Vec<(Stage, u64)> {
    stages.iter().map(|s| (*s, times)).collect()
}

/// Each stage's times and nanoseconds since `before`.
fn since(before: &Snapshot) -> Snapshot {
    let now = stage::snapshot();
    std::array::from_fn(|k| (now[k].0 - before[k].0, now[k].1 - before[k].1))
}

/// How often each stage is to be counted: those of `want`, no other.
fn times(want: &[&[(Stage, u64)]]) -> [u64; STAGES] {
    let mut times = [0u64; STAGES];
    for (s, n) in want.iter().flat_map(|w| w.iter()) {
        times[*s as usize] = *n;
    }
    times
}

/// What was counted since `before` is `want` and no other stage: each
/// stage's times and nanoseconds since.
#[track_caller]
fn counted(what: &str, before: &Snapshot, want: &[&[(Stage, u64)]]) -> Snapshot {
    let (got, times) = (since(before), times(want));
    for k in 0..STAGES {
        assert_eq!(
            got[k].0, times[k],
            "{what}: {} was counted {} times, not {}",
            NAMES[k], got[k].0, times[k]
        );
    }
    // A whole's parts are in it.
    for group in [&READ[..], &WRITE[..], &REPL[..]] {
        let parts: u64 = group[1..].iter().map(|s| got[*s as usize].1).sum();
        assert!(
            parts <= got[group[0] as usize].1,
            "{what}: the parts of {} take longer than it",
            NAMES[group[0] as usize]
        );
    }
    got
}

/// [`counted`], once the transport's stages are counted too: an end of
/// a session counts its own a moment after the other end has the frame.
async fn settled(what: &str, before: &Snapshot, want: &[&[(Stage, u64)]]) -> Snapshot {
    let (t, times) = (Instant::now(), times(want));
    while since(before).map(|(n, _)| n) != times && t.elapsed().as_secs() < 5 {
        hyperstor_reactor::time::sleep(Duration::from_millis(5)).await;
    }
    counted(what, before, want)
}

fn nanos(got: &Snapshot, s: Stage) -> u64 {
    got[s as usize].1
}

/// On TCP sessions: what the client and the nodes count, for every kind
/// of read and for writes.
async fn client_and_nodes(cl: Rc<Client>, shards: Vec<(u32, Arc<metrics::ShardMetrics>)>) {
    let layers = vec![(0u32, 0u64, u64::MAX)];
    let (chunk, large) = (CHUNK as u64, LARGE as u64);

    // Small payloads count nothing: one block under the least that is
    // timed.
    let before = stage::snapshot();
    let small = pattern(1, LARGE - 4096);
    cl.write(POOL, 1, 0, small.clone()).await.unwrap();
    let back = cl.read(POOL, 1, 0, small.len() as u64).await.unwrap();
    assert!(back == small);
    let back = cl.read_at(POOL, 1, &layers, 0, small.len() as u64).await;
    assert!(back.unwrap() == small);
    counted("small payloads", &before, &[]);

    // A write of the least that is timed, in one chunk: the client's
    // stages once, the primary's once each, and each of the two
    // replicas' once each.
    let before = stage::snapshot();
    let data = pattern(2, LARGE);
    cl.write(POOL, 2, 0, data.clone()).await.unwrap();
    let got = counted(
        "a large write",
        &before,
        &[&each(&CLIENT_WRITE, 1), &each(&WRITE, 1), &each(&REPL, 2)],
    );
    for s in [
        Stage::ClientCrcs,
        Stage::NodeWriteVerify,
        Stage::NodeWriteCommit,
        Stage::NodeReplVerify,
        Stage::NodeReplCommit,
    ] {
        assert!(nanos(&got, s) > 0, "{s:?} took time");
    }
    // The node's write is within the client's wait for its answer, and
    // that within the client's write.
    assert!(nanos(&got, Stage::NodeWrite) <= nanos(&got, Stage::ClientWriteAnswer));
    assert!(nanos(&got, Stage::ClientWriteAnswer) <= nanos(&got, Stage::ClientWrite));

    // Its read: the client's stages once (it came in one piece, so
    // nothing is copied), the primary's once each.
    let before = stage::snapshot();
    let back = cl.read(POOL, 2, 0, large).await.unwrap();
    assert!(back == data);
    let read = [&each(&CLIENT_READ, 1)[..], &each(&READ, 1)[..]];
    let got = counted("a large read", &before, &read);
    assert!(nanos(&got, Stage::NodeRead) <= nanos(&got, Stage::ClientAnswer));
    assert!(nanos(&got, Stage::ClientAnswer) <= nanos(&got, Stage::ClientRead));
    assert!(nanos(&got, Stage::NodeFinish) > 0);

    // A chunk never written reads as zeros: the device's part is counted
    // with the others, with no time; making the zeros' CRCs is the
    // read's finish.
    let before = stage::snapshot();
    let back = cl.read(POOL, 3, 0, chunk).await.unwrap();
    assert!(back == vec![0u8; CHUNK]);
    let got = counted("a read of what was never written", &before, &read);
    assert_eq!(nanos(&got, Stage::NodeDevice), 0);
    assert!(nanos(&got, Stage::NodeFinish) > 0);

    // A chunk that is holes but for one block, then that block
    // overwritten (a node may hold it in memory still): the small writes
    // count nothing, each read all its stages.
    for round in 0..2u8 {
        let before = stage::snapshot();
        let block = pattern(4 + round, 4096);
        cl.write(POOL, 4, 4096, block.clone()).await.unwrap();
        counted("a small write", &before, &[]);
        let back = cl.read(POOL, 4, 0, chunk).await.unwrap();
        let mut want = vec![0u8; CHUNK];
        want[4096..2 * 4096].copy_from_slice(&block);
        assert!(back == want, "round {round}");
        counted("a read of holes and a block", &before, &read);
    }

    // Two chunks: the client's whole stages once and its pieces' twice,
    // each chunk's primary and replicas as before.
    let before = stage::snapshot();
    let data = pattern(6, 2 * CHUNK);
    cl.write(POOL, 5, 0, data.clone()).await.unwrap();
    counted(
        "a write of two chunks",
        &before,
        &[
            &[(Stage::ClientWrite, 1)],
            &each(&[Stage::ClientCrcs, Stage::ClientWriteAnswer], 2),
            &each(&WRITE, 2),
            &each(&REPL, 4),
        ],
    );
    let before = stage::snapshot();
    let back = cl.read(POOL, 5, 0, 2 * chunk).await.unwrap();
    assert!(back == data);
    let got = counted(
        "a read of two chunks",
        &before,
        &[
            &each(&[Stage::ClientRead, Stage::ClientCopy], 1),
            &each(&[Stage::ClientAnswer, Stage::ClientVerify], 2),
            &each(&READ, 2),
        ],
    );
    assert!(nanos(&got, Stage::NodeDevice) > 0, "the device read");
    // A large read whose two pieces are small: the whole read's stages
    // alone, as each piece goes by its own size.
    let before = stage::snapshot();
    let at = CHUNK - LARGE / 2;
    let back = cl.read(POOL, 5, at as u64, large).await.unwrap();
    assert!(back == data[at..at + LARGE]);
    counted(
        "a large read in small pieces",
        &before,
        &[&each(&[Stage::ClientRead, Stage::ClientCopy], 1)],
    );

    // A layered read, of a chunk that is there and of one never written:
    // as a plain read. Asking where its blocks come from reads no data
    // and counts nothing.
    let before = stage::snapshot();
    let back = cl.read_at(POOL, 5, &layers, 0, chunk).await.unwrap();
    assert!(back == data[..CHUNK]);
    counted("a layered read", &before, &read);
    let before = stage::snapshot();
    let back = cl.read_at(POOL, 6, &layers, 0, chunk).await.unwrap();
    assert!(back == vec![0u8; CHUNK]);
    let got = counted("a layered read of what was never written", &before, &read);
    assert_eq!(nanos(&got, Stage::NodeDevice), 0);
    let before = stage::snapshot();
    cl.sources(POOL, 5, &layers, 0, chunk).await.unwrap();
    counted("where blocks come from", &before, &[]);

    // Asked of the node itself: a member's reads for the primary count
    // as a client's read does; a read and a write that fail count
    // nothing.
    let map = cl.map();
    let pg = pg_of(5, 0, map.pools[&POOL].pg_count);
    let info = map.pg(POOL, pg).unwrap();
    let conn = hyperstor_rpc::Conn::connect(map.device_addr(info.primary().unwrap()).unwrap())
        .await
        .unwrap();
    let to = Target {
        pool: POOL,
        pg,
        map_epoch: map.epoch,
        pg_epoch: info.epoch,
        lease: 0,
    };
    let key = WireKey {
        ns: hyperstor_client::NS_VOL,
        name: chunk_name(5, 0),
        version: 0,
    };
    for layers in [None, Some(layers.clone())] {
        let before = stage::snapshot();
        let ask = Msg::ReadCopy {
            to,
            key: key.clone(),
            layers,
            off: 0,
            len: chunk,
        };
        let (reply, payload) = conn.call(&ask, &[]).await.unwrap();
        assert!(
            matches!(reply, Msg::ReadOk { .. } | Msg::ReadAtOk { .. }),
            "{reply:?}"
        );
        assert!(payload[..] == data[..CHUNK]);
        counted("a member's read", &before, &[&each(&READ, 1)]);
    }
    let before = stage::snapshot();
    let ask = Msg::Read {
        to,
        key: key.clone(),
        off: 0,
        len: hyperstor_proto::MAX_PAYLOAD as u64 + 4096,
    };
    let (reply, payload) = conn.call(&ask, &[]).await.unwrap();
    assert!(matches!(reply, Msg::Error { .. }), "{reply:?}");
    assert!(payload.is_empty());
    let ask = Msg::Write {
        to,
        key: key.clone(),
        off: 0,
        crcs: vec![0; CHUNK / 4096],
    };
    let (reply, _) = conn.call(&ask, &data[..CHUNK]).await.unwrap();
    let refused = matches!(
        reply,
        Msg::Error {
            code: Code::Checksum,
            ..
        }
    );
    assert!(refused, "{reply:?}");
    counted("a read and a write that fail", &before, &[]);

    // A node's metrics have the process's stages while they are timed,
    // and not otherwise.
    let text = metrics::render(0, &shards);
    let reads = stage::snapshot()[Stage::NodeRead as usize].0;
    for line in [
        "# TYPE hyperstor_stage_microseconds_total counter\n".to_string(),
        "# TYPE hyperstor_stage_events_total counter\n".to_string(),
        format!("hyperstor_stage_events_total{{node=\"0\",stage=\"node_read\"}} {reads}\n"),
        "hyperstor_stage_microseconds_total{node=\"0\",stage=\"node_pull\"} 0\n".to_string(),
    ] {
        assert!(text.contains(&line), "{line} in {text}");
    }
    assert_eq!(
        text.matches("hyperstor_stage_events_total{").count(),
        STAGES
    );
    stage::set(false);
    let before = stage::snapshot();
    let back = cl.read(POOL, 5, 0, 2 * chunk).await.unwrap();
    assert!(back == data);
    cl.write(POOL, 5, 0, data.clone()).await.unwrap();
    counted("stages that aren't timed", &before, &[]);
    assert!(!metrics::render(0, &shards).contains("hyperstor_stage_"));
    stage::set(true);
}

/// On queue pairs: the transport's stages beside the others. A write
/// lends its payload three times (the client to the primary, the primary
/// to each of two replicas), and each is read from its caller's memory;
/// a read's answer is written into the client's bulk buffers and copied
/// out of them.
async fn on_queue_pairs(cl: Rc<Client>, nodes: Vec<Arc<metrics::ShardMetrics>>) {
    let chunk = CHUNK as u64;
    rig::sessions_on_queue_pairs(&cl, &nodes).await;

    let before = stage::snapshot();
    let data = pattern(40, CHUNK);
    cl.write(POOL, 40, 0, data.clone()).await.unwrap();
    settled(
        "a write on queue pairs",
        &before,
        &[
            &each(&CLIENT_WRITE, 1),
            &each(&WRITE, 1),
            &each(&REPL, 2),
            &each(&[Stage::LendQueue, Stage::LendSend, Stage::NodePull], 3),
        ],
    )
    .await;
    let before = stage::snapshot();
    let back = cl.read(POOL, 40, 0, chunk).await.unwrap();
    assert!(back == data);
    let got = settled(
        "a read on queue pairs",
        &before,
        &[
            &each(&CLIENT_READ, 1),
            &each(&READ, 1),
            &each(
                &[
                    Stage::NodeQueue,
                    Stage::NodeSend,
                    Stage::NodeWire,
                    Stage::ClientLand,
                ],
                1,
            ),
        ],
    )
    .await;
    // The answer's way is within the client's wait for it.
    assert!(nanos(&got, Stage::NodeSend) <= nanos(&got, Stage::ClientAnswer));
    assert!(nanos(&got, Stage::ClientLand) <= nanos(&got, Stage::ClientAnswer));

    // Small payloads count nothing here either.
    let before = stage::snapshot();
    let small = pattern(41, LARGE - 4096);
    cl.write(POOL, 41, 0, small.clone()).await.unwrap();
    let back = cl.read(POOL, 41, 0, small.len() as u64).await.unwrap();
    assert!(back == small);
    hyperstor_reactor::time::sleep(Duration::from_millis(200)).await;
    counted("small payloads on queue pairs", &before, &[]);
}

#[test]
fn large_reads_and_writes_count_their_stages_together() {
    // Before anything asks: this process times stages.
    stage::set(true);
    let local = IpAddr::from([127, 0, 0, 1]);
    let rig = Rig::start(local, None);
    let (meta_addr, nodes, shards) = (rig.meta_addr, rig.metrics(), rig.handles[0].metrics.clone());
    std::thread::spawn(move || {
        block_on(async move {
            let cl = client(meta_addr, &nodes, local, None).await;
            client_and_nodes(cl, shards).await;
        })
    })
    .join()
    .unwrap();
    rig.stop();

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
    std::thread::spawn(move || {
        block_on(async move {
            let cl = client(meta_addr, &nodes, ip, Some(moves)).await;
            on_queue_pairs(cl, nodes).await;
        })
    })
    .join()
    .unwrap();
    rig.stop();
}
