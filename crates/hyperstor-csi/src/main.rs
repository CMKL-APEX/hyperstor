//! `hyperstor-csi controller --endpoint unix:///PATH --api ADDR[,ADDR...] --identity DIR [--identity-secret [NS/]NAME] --cluster-id ID [--node-identities] [--namespace NS] [--driver-name NAME]`
//! `hyperstor-csi node --endpoint unix:///PATH --node-id NAME --meta ADDR[,ADDR...] [--identity DIR [--api ADDR[,ADDR...]] [--namespace NS]] [--hold-outage SECS] [--driver-name NAME]`
//!
//! The Kubernetes CSI driver (31-csi.md §34). `controller` serves CSI's
//! Identity and Controller services on `--endpoint` for Kubernetes'
//! sidecars, and calls the cluster API at `--api` (each map service member's) with the management
//! client's certificate in `--identity` (`admin.crt`, `admin.key`,
//! `root.crt`, D393), taken in again when the files change. With
//! `--identity-secret` it renews the certificate and writes it back to that
//! Secret (of the pod's namespace by default; D599). `--cluster-id` names the Kubernetes cluster: volume
//! ids are derived from it and the volume's CSI name (D397). With
//! `--node-identities` it also gives each Kubernetes Node a `host` token
//! in Secret `hyperstor-csi-host-<node>` of `--namespace` (the pod's by
//! default), deletes the Secret once the node joined, and revokes the
//! host when its Node is gone (D402, D597, D598).
//!
//! `node` serves CSI's Identity and Node services: it attaches the volumes
//! staged on Kubernetes node `--node-id` (leases labelled `csi:<node>`)
//! and serves them as ublk devices, reaching the map service at `--meta`
//! and the storage nodes directly, with the host certificate in
//! `--identity` (`host.crt`, `host.key`, `root.crt`; D402) if given. With
//! `--api`, a node with no identity there waits for its Secret, joins the
//! cluster through those addresses with the token in it, and renews its
//! certificate through them after. A
//! request the cluster can't serve is held for up to `--hold-outage`
//! seconds (300 by default), as `hyperstor-ublk` does. Needs root and the
//! `ublk_drv` module.

use hyperstor_csi::{api, client, controller, node, pb};
use std::sync::Arc;

const USAGE: &str = "usage: hyperstor-csi controller --endpoint unix:///PATH --api ADDR[,ADDR...] --identity DIR [--identity-secret [NS/]NAME] --cluster-id ID [--node-identities] [--namespace NS] [--driver-name NAME] | node --endpoint unix:///PATH --node-id NAME --meta ADDR[,ADDR...] [--identity DIR [--api ADDR[,ADDR...]] [--namespace NS]] [--hold-outage SECS] [--driver-name NAME]";

fn fail(msg: &str) -> ! {
    eprintln!("hyperstor-csi: {msg}");
    std::process::exit(2)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(mode) = args.first() else {
        eprintln!("{USAGE}");
        std::process::exit(2)
    };
    let mut flags = std::collections::HashMap::new();
    let mut it = args[1..].iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--endpoint" | "--api" | "--identity" | "--cluster-id" | "--driver-name"
            | "--node-id" | "--meta" | "--hold-outage" | "--namespace" | "--identity-secret" => {
                let Some(v) = it.next() else {
                    fail(&format!("{a}: needs a value\n{USAGE}"))
                };
                flags.insert(a.clone(), v.clone());
            }
            "--node-identities" => {
                flags.insert(a.clone(), String::new());
            }
            "-h" | "--help" => {
                println!("{USAGE}");
                return;
            }
            _ => fail(&format!("{a}: unknown\n{USAGE}")),
        }
    }
    let get = |k: &str| {
        flags
            .get(k)
            .cloned()
            .unwrap_or_else(|| fail(&format!("{k} is needed\n{USAGE}")))
    };
    let namespace = || {
        flags
            .get("--namespace")
            .cloned()
            .or_else(hyperstor_csi::kube::pod_namespace)
            .unwrap_or_else(|| fail("--namespace is needed outside a pod"))
    };
    match mode.as_str() {
        "controller" => {
            let path = hyperstor_csi::socket_path(&get("--endpoint")).unwrap_or_else(|e| fail(&e));
            let dir = std::path::PathBuf::from(get("--identity"));
            let files = client::Files::read(&dir).unwrap_or_else(|e| fail(&e));
            let api = api::ClusterApi::new(&get("--api"), &files)
                .unwrap_or_else(|e| fail(&format!("{}: {e}", dir.display())));
            let secret = flags
                .get("--identity-secret")
                .map(|s| match s.split_once('/') {
                    Some((ns, n)) => (ns.to_string(), n.to_string()),
                    None => (
                        hyperstor_csi::kube::pod_namespace().unwrap_or_else(|| {
                            fail("--identity-secret: NS/NAME is needed outside a pod")
                        }),
                        s.clone(),
                    ),
                });
            let mut plugin = controller::Plugin::default();
            if let Some(n) = flags.get("--driver-name") {
                plugin.name = n.clone();
            }
            let cluster = get("--cluster-id");
            if cluster.is_empty() {
                fail("--cluster-id: empty");
            }
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap_or_else(|e| fail(&e.to_string()));
            let api = Arc::new(api);
            let store = secret.map(|(ns, name)| {
                let cluster = rt
                    .block_on(hyperstor_csi::kube::Cluster::new(&ns))
                    .unwrap_or_else(|e| fail(&e));
                hyperstor_csi::kube::SecretStore { cluster, name }
            });
            rt.spawn(client::Keeper::new(&dir, files, store).run(api.clone()));
            if flags.contains_key("--node-identities") {
                let ns = namespace();
                let hosts = api.clone();
                rt.spawn(async move {
                    let k = match hyperstor_csi::kube::Cluster::new(&ns).await {
                        Ok(k) => k,
                        Err(e) => fail(&e),
                    };
                    identities(k, hosts).await
                });
            }
            let controller = Arc::new(controller::Controller::new(api, cluster));
            rt.spawn(sweep(controller.clone()));
            let router = tonic::transport::Server::builder()
                .add_service(pb::identity_server::IdentityServer::new(
                    controller::Identity { plugin },
                ))
                .add_service(pb::controller_server::ControllerServer::from_arc(
                    controller,
                ));
            if let Err(e) = rt.block_on(hyperstor_csi::serve(router, &path)) {
                fail(&e);
            }
        }
        "node" => {
            let path = hyperstor_csi::socket_path(&get("--endpoint")).unwrap_or_else(|e| fail(&e));
            let node = get("--node-id");
            if node.is_empty() || node.len() > 200 {
                fail("--node-id: 1 to 200 bytes");
            }
            let meta: Vec<std::net::SocketAddr> = get("--meta")
                .split(',')
                .map(|a| {
                    a.parse()
                        .unwrap_or_else(|_| fail(&format!("--meta: {a}: not HOST:PORT")))
                })
                .collect();
            use hyperstor_ublk::hold::{DEFAULT_HOLD_OUTAGE, MAX_HOLD_OUTAGE};
            let hold = match flags.get("--hold-outage") {
                None => DEFAULT_HOLD_OUTAGE,
                Some(s) => s
                    .parse()
                    .ok()
                    .filter(|s| *s <= MAX_HOLD_OUTAGE)
                    .unwrap_or_else(|| fail(&format!("--hold-outage: 0 to {MAX_HOLD_OUTAGE}"))),
            };
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap_or_else(|e| fail(&e.to_string()));
            // Joined with the controller's token (D402) and renewed here.
            if let Some(api) = flags.get("--api") {
                let api: Vec<String> = api.split(',').map(str::to_string).collect();
                let dir = std::path::PathBuf::from(get("--identity"));
                let ns = namespace();
                rt.block_on(async {
                    let k = hyperstor_csi::kube::Cluster::new(&ns)
                        .await
                        .unwrap_or_else(|e| fail(&e));
                    hyperstor_csi::join::ensure(&dir, &node, &api, &k).await
                })
                .unwrap_or_else(|e| fail(&e));
                rt.spawn(hyperstor_csi::join::keep_renewed(dir, api));
            } else if flags.contains_key("--namespace") {
                fail(&format!("--namespace is for --api\n{USAGE}"));
            }
            // The node's identity on the data path (D373, D402), taken in
            // again as it is renewed (D56).
            if let Some(dir) = flags.get("--identity") {
                if let Err(e) =
                    hyperstor_client::load_process_identity(std::path::Path::new(dir), &["host"])
                {
                    fail(&format!("--identity: {e}"));
                }
                hyperstor_client::follow_process_identity(
                    "hyperstor-csi",
                    hyperstor_client::IDENTITY_EVERY,
                );
            }
            let mut plugin = controller::Plugin::default();
            if let Some(n) = flags.get("--driver-name") {
                plugin.name = n.clone();
            }
            let host = hyperstor_csi::host::Ublk {
                meta,
                node: node.clone(),
                hold_outage: std::time::Duration::from_secs(hold),
                depth: 64,
            };
            let node = node::Node::new(plugin.clone(), node, host);
            let stop = node.stopper();
            let router = tonic::transport::Server::builder()
                .add_service(pb::identity_server::IdentityServer::new(
                    controller::Identity {
                        plugin: plugin.clone(),
                    },
                ))
                .add_service(pb::node_server::NodeServer::new(node));
            let r = rt.block_on(hyperstor_csi::serve(router, &path));
            stop();
            if let Err(e) = r {
                fail(&e);
            }
        }
        "-h" | "--help" => println!("{USAGE}"),
        m => fail(&format!("{m}: unknown mode\n{USAGE}")),
    }
}

/// How often the snapshots left by deleted clones are looked for.
const SWEEP_EVERY: std::time::Duration = std::time::Duration::from_secs(600);

/// Deletes the snapshots volumes were cloned through once the clones are
/// gone (31-csi.md §34.5), saying each error once until it changes.
async fn sweep(c: Arc<controller::Controller<api::ClusterApi>>) {
    let mut failing = String::new();
    loop {
        match c.sweep().await {
            Ok(n) => {
                if n > 0 {
                    eprintln!("hyperstor-csi: {n} snapshots of deleted clones to the trash");
                }
                failing.clear();
            }
            Err(e) => {
                let e = e.message().to_string();
                if e != failing {
                    eprintln!("hyperstor-csi: snapshots of deleted clones: {e}");
                    failing = e;
                }
            }
        }
        tokio::time::sleep(SWEEP_EVERY).await;
    }
}

/// The controller's node identities (D402): a pass every 10 s, saying
/// what each did and each error once until it changes.
async fn identities(k: hyperstor_csi::kube::Cluster, h: Arc<api::ClusterApi>) {
    let mut failing = String::new();
    loop {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        match hyperstor_csi::identities::reconcile(&k, &*h, now).await {
            Ok(p) => {
                for n in &p.tokens {
                    eprintln!("hyperstor-csi: node {n}: a host token in its Secret");
                }
                for n in &p.deleted {
                    eprintln!("hyperstor-csi: node {n}: its Secret deleted");
                }
                for n in &p.revoked {
                    eprintln!("hyperstor-csi: node {n} is gone: its host revoked");
                }
                if !failing.is_empty() {
                    eprintln!("hyperstor-csi: node identities: passes again");
                    failing.clear();
                }
            }
            Err(e) => {
                if e != failing {
                    eprintln!("hyperstor-csi: node identities: {e}");
                    failing = e;
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    }
}
