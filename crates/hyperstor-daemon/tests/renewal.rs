//! Renewed certificates taken in without a restart (D56, D373): the
//! installer writes a storage node's or VM host's renewed certificate and
//! restarts nothing, so a process that loaded its identity from files
//! reads them again and uses the new one for each connection it makes or
//! answers from then on. A file of its own: the process's identity is
//! one for the whole test process.

mod rig;

use hyperstor_pki::{Identity, Pem, Role};
use hyperstor_proto::Msg;
use hyperstor_reactor::block_on;
use rig::{CHUNK, POOL, Rig, pattern};
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::time::{Duration, Instant};

const CLUSTER: &str = "renewal";

fn who(role: Role, id: &str) -> Identity {
    Identity {
        cluster: CLUSTER.into(),
        role,
        id: id.into(),
    }
}

/// Writes a new certificate for node 0 as `node.crt` and `node.key`, as
/// a renewal does; its serial.
fn write_node_cert(dir: &Path, ca: &Pem) -> String {
    let leaf = hyperstor_pki::issue(ca, &who(Role::Node, "0"), &[], &[], 30).unwrap();
    std::fs::write(dir.join("node.key"), &leaf.key).unwrap();
    std::fs::write(dir.join("node.crt"), &leaf.cert).unwrap();
    hyperstor_pki::serial_in(&leaf.cert).unwrap()
}

/// The serial of the certificate the node at `addr` answers a new
/// connection with.
async fn answered_with(addr: SocketAddr, caller: &hyperstor_client::rpc::TlsIdentity) -> String {
    let hello = Msg::Hello {
        min_version: hyperstor_proto::OLDEST_VERSION,
        max_version: hyperstor_proto::VERSION,
        id: 7,
        instance: 8,
    };
    let (conn, _) = hyperstor_rpc::Conn::open(
        addr,
        Duration::from_secs(5),
        &hello,
        Some(&caller.calling(false)),
    )
    .await
    .unwrap();
    let mut serial = String::new();
    conn.peer_revoked(|s, _, _| {
        serial = s.to_string();
        false
    });
    conn.kill();
    serial
}

#[test]
fn nodes_and_clients_take_a_renewed_certificate_without_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let root = hyperstor_pki::new_root(CLUSTER).unwrap();
    let ca = hyperstor_pki::new_intermediate(&root, CLUSTER).unwrap();
    std::fs::write(dir.path().join("root.crt"), &root.cert).unwrap();
    let first = write_node_cert(dir.path(), &ca);
    hyperstor_client::load_process_identity(dir.path(), &["node"]).unwrap();
    assert_eq!(hyperstor_client::process_identity_generation(), 1);
    assert!(
        !hyperstor_client::reload_process_identity().unwrap(),
        "the same files"
    );

    // Every node follows the process's identity, as hyperstord's does.
    let ip: IpAddr = "127.0.0.1".parse().unwrap();
    let identity = |role, id: &str| {
        let leaf = hyperstor_pki::issue(&ca, &who(role, id), &[], &[], 30).unwrap();
        hyperstor_client::rpc::TlsIdentity::from_pem(&leaf.cert, &leaf.key, &root.cert).unwrap()
    };
    let rig = Rig::start_with(
        ip,
        None,
        |m| m.data_tls = hyperstor_meta::DataTls::Allow,
        Some(identity(Role::Meta, "1")),
        // Node 0 starts with the process's identity, as hyperstord does,
        // and follows it; the others have their own and keep them.
        |n| match n {
            0 => hyperstor_client::process_identity(),
            n => Some(identity(Role::Node, &n.to_string())),
        },
    );
    let nodes = rig.metrics();
    let host = identity(Role::Host, "hv-1");
    let (meta, path) = (rig.meta_addr, dir.path().to_path_buf());
    let renewed = block_on(async move {
        let cl = rig::client(meta, &nodes, ip, None).await;
        let map = cl.map();
        let node0 = map.device_addr(0).unwrap();
        let others = [
            map.device_addr(1000).unwrap(),
            map.device_addr(2000).unwrap(),
        ];
        assert_eq!(answered_with(node0, &host).await, first);
        let mut kept = Vec::new();
        for a in others {
            kept.push(answered_with(a, &host).await);
        }
        assert!(!kept.contains(&first));
        for i in 0..8u64 {
            let data = pattern(i as u8, 4096);
            cl.write(POOL, 1, i * CHUNK as u64, data.clone())
                .await
                .unwrap();
            assert!(cl.read(POOL, 1, i * CHUNK as u64, 4096).await.unwrap() == data);
        }

        // Renewed on disk, then read again (the thread hyperstord starts
        // does this every IDENTITY_EVERY).
        let renewed = write_node_cert(&path, &ca);
        assert_ne!(renewed, first);
        assert!(hyperstor_client::reload_process_identity().unwrap());
        assert_eq!(hyperstor_client::process_identity_generation(), 2);
        assert!(!hyperstor_client::reload_process_identity().unwrap());
        // Node 0 answers new connections with it from its next tick.
        let t = Instant::now();
        while answered_with(node0, &host).await != renewed {
            assert!(t.elapsed() < Duration::from_secs(10), "node 0 took it in");
            hyperstor_reactor::time::sleep(Duration::from_millis(100)).await;
        }
        // A client made with the process's identity follows it too.
        let now = hyperstor_client::process_identity().unwrap();
        assert!(std::sync::Arc::ptr_eq(
            &cl.identity().unwrap().caller,
            &now.caller
        ));
        // Nodes with identities of their own keep them.
        for (a, k) in others.iter().zip(&kept) {
            assert_eq!(&answered_with(*a, &host).await, k);
        }
        // A new client, and the one from before, go on.
        let fresh = rig::client(meta, &nodes, ip, None).await;
        for i in 0..8u64 {
            let data = pattern(i as u8 + 100, 4096);
            cl.write(POOL, 2, i * CHUNK as u64, data.clone())
                .await
                .unwrap();
            assert!(fresh.read(POOL, 2, i * CHUNK as u64, 4096).await.unwrap() == data);
        }
        renewed
    });
    // Files that can't be used keep the identity taken in.
    std::fs::write(dir.path().join("node.crt"), "not a certificate").unwrap();
    assert!(hyperstor_client::reload_process_identity().is_err());
    assert_eq!(hyperstor_client::process_identity_generation(), 2);
    let kept = hyperstor_client::process_identity().unwrap();
    assert_eq!(kept.who, who(Role::Node, "0"));
    let _ = renewed;
    rig.stop();
}
