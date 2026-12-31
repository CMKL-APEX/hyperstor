//! `hyperstor-csi controller --endpoint unix:///PATH --api HOST:PORT --identity DIR --cluster-id ID [--driver-name NAME]`
//! `hyperstor-csi node --endpoint unix:///PATH --node-id NAME --meta ADDR[,ADDR...] [--identity DIR] [--hold-outage SECS] [--driver-name NAME]`
//!
//! The Kubernetes CSI driver (31-csi.md §34). `controller` serves CSI's
//! Identity and Controller services on `--endpoint` for Kubernetes'
//! sidecars, and calls the cluster API at `--api` with the management
//! client's certificate in `--identity` (`admin.crt`, `admin.key`,
//! `root.crt`, D393). `--cluster-id` names the Kubernetes cluster: volume
//! ids are derived from it and the volume's CSI name (D397).
//!
//! `node` serves CSI's Identity and Node services: it attaches the volumes
//! staged on Kubernetes node `--node-id` (leases labelled `csi:<node>`)
//! and serves them as ublk devices, reaching the map service at `--meta`
//! and the storage nodes directly, with the host certificate in
//! `--identity` (`host.crt`, `host.key`, `root.crt`; D402) if given. A
//! request the cluster can't serve is held for up to `--hold-outage`
//! seconds (300 by default), as `hyperstor-ublk` does. Needs root and the
//! `ublk_drv` module.

use hyperstor_csi::{api, controller, node, pb};
use std::sync::Arc;

const USAGE: &str = "usage: hyperstor-csi controller --endpoint unix:///PATH --api HOST:PORT --identity DIR --cluster-id ID [--driver-name NAME] | node --endpoint unix:///PATH --node-id NAME --meta ADDR[,ADDR...] [--identity DIR] [--hold-outage SECS] [--driver-name NAME]";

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
            | "--node-id" | "--meta" | "--hold-outage" => {
                let Some(v) = it.next() else {
                    fail(&format!("{a}: needs a value\n{USAGE}"))
                };
                flags.insert(a.clone(), v.clone());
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
    match mode.as_str() {
        "controller" => {
            let path = hyperstor_csi::socket_path(&get("--endpoint")).unwrap_or_else(|e| fail(&e));
            let api = api::ClusterApi::new(&get("--api"), std::path::Path::new(&get("--identity")))
                .unwrap_or_else(|e| fail(&e));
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
            let router = tonic::transport::Server::builder()
                .add_service(pb::identity_server::IdentityServer::new(
                    controller::Identity {
                        plugin,
                        controller: true,
                    },
                ))
                .add_service(pb::controller_server::ControllerServer::new(
                    controller::Controller {
                        api: Arc::new(api),
                        cluster,
                    },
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
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap_or_else(|e| fail(&e.to_string()));
            let node = node::Node::new(plugin.clone(), node, host);
            let stop = node.stopper();
            let router = tonic::transport::Server::builder()
                .add_service(pb::identity_server::IdentityServer::new(
                    controller::Identity {
                        plugin: plugin.clone(),
                        controller: false,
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
