//! A storage node's identity for fetching the sealing keys
//! ([`hyperstor_api::sealing`]; 04-decisions.md D370, D378).

pub use hyperstor_api::sealing::{EVERY, RETRY, Sealing, Source, start};
use std::sync::Arc;

/// Node `node`'s identity for the cluster API, from `dir`: its own
/// `node-N.crt` on a map service member's host (D378); `node.crt` on a
/// host that joined as a storage host; else the member's `api.crt`, on a
/// member host installed before nodes had their own (D370).
pub fn identity(
    dir: &std::path::Path,
    node: u32,
) -> Result<Arc<hyperstor_pki::ClientConfig>, String> {
    let (chain, key, root) = hyperstor_pki::identity_files(dir, &identity_names(node))?;
    hyperstor_pki::client_config(&chain, &key, &root).map(Arc::new)
}

/// The certificates node `node` may hold, its own first (D378).
pub fn identity_names(node: u32) -> Vec<String> {
    vec![
        format!("node-{node}"),
        "node".to_string(),
        "api".to_string(),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_identity_is_the_nodes_or_the_members() {
        let dir = tempfile::tempdir().unwrap();
        let e = identity(dir.path(), 3).err().unwrap();
        assert!(e.contains("no node-3.key, node.key, api.key"), "{e}");
        // A key without its certificate says which file is missing.
        std::fs::write(dir.path().join("api.key"), "x").unwrap();
        let e = identity(dir.path(), 3).err().unwrap();
        assert!(e.contains("api.crt"), "{e}");
        std::fs::write(dir.path().join("node.key"), "x").unwrap();
        let e = identity(dir.path(), 3).err().unwrap();
        assert!(e.contains("node.crt"), "{e}");
        // The node's own before the host's, and not another node's.
        std::fs::write(dir.path().join("node-4.key"), "x").unwrap();
        let e = identity(dir.path(), 3).err().unwrap();
        assert!(e.contains("node.crt"), "{e}");
        std::fs::write(dir.path().join("node-3.key"), "x").unwrap();
        let e = identity(dir.path(), 3).err().unwrap();
        assert!(e.contains("node-3.crt"), "{e}");
    }

    /// A renewed certificate is presented from the next fetch on, with no
    /// restart (I564), and files that can't be used keep the last one: a
    /// server that records the certificate each fetch presents, and
    /// answers nothing, so the thread keeps retrying.
    #[test]
    fn fetches_present_a_renewed_certificate_without_a_restart() {
        use hyperstor_pki::{Identity, Role};
        use std::time::{Duration, Instant};
        let who = |role, id: &str| Identity {
            cluster: "sealing".into(),
            role,
            id: id.into(),
        };
        let root = hyperstor_pki::new_root("sealing").unwrap();
        let ca = hyperstor_pki::new_intermediate(&root, "sealing").unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("root.crt"), &root.cert).unwrap();
        let renew = |dir: &std::path::Path| {
            let leaf = hyperstor_pki::issue(&ca, &who(Role::Node, "3"), &[], &[], 30).unwrap();
            std::fs::write(dir.join("node-3.key"), &leaf.key).unwrap();
            std::fs::write(dir.join("node-3.crt"), &leaf.cert).unwrap();
            hyperstor_pki::serial_in(&leaf.cert).unwrap()
        };
        let first = renew(dir.path());

        let ip: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        let server = hyperstor_pki::issue(&ca, &who(Role::Meta, "1"), &[ip], &[], 30).unwrap();
        let config =
            Arc::new(hyperstor_pki::server_config(&server.cert, &server.key, &root.cert).unwrap());
        let listener = std::net::TcpListener::bind((ip, 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for sock in listener.incoming() {
                let Ok(mut sock) = sock else { continue };
                let mut conn = rustls::ServerConnection::new(config.clone()).unwrap();
                while conn.is_handshaking() {
                    if conn.complete_io(&mut sock).is_err() {
                        break;
                    }
                }
                let serial = conn
                    .peer_certificates()
                    .and_then(|c| c.first())
                    .and_then(|c| hyperstor_pki::serial_of(c));
                if let Some(s) = serial
                    && tx.send(s).is_err()
                {
                    return;
                }
            }
        });

        let path = dir.path().to_path_buf();
        start(
            "test: node 3".into(),
            Sealing::new(),
            Source {
                addrs: vec![addr.to_string()],
                tls: identity(dir.path(), 3).unwrap(),
                reload: Some(Box::new(move || identity(&path, 3))),
                every: Duration::from_millis(20),
                retry: Duration::from_millis(20),
            },
        );
        let next = || rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(next(), first);

        let renewed = renew(dir.path());
        let t = Instant::now();
        while next() != renewed {
            assert!(t.elapsed() < Duration::from_secs(10), "never presented");
        }
        for _ in 0..3 {
            assert_eq!(next(), renewed);
        }
        // Files that can't be used keep what was taken in.
        std::fs::write(dir.path().join("node-3.crt"), "not a certificate").unwrap();
        while rx.try_recv().is_ok() {}
        for _ in 0..3 {
            assert_eq!(next(), renewed);
        }
    }
}
