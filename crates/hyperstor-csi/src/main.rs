//! `hyperstor-csi controller --endpoint unix:///PATH --api HOST:PORT --identity DIR --cluster-id ID [--driver-name NAME]`
//!
//! The Kubernetes CSI driver (31-csi.md §34). `controller` serves CSI's
//! Identity and Controller services on `--endpoint` for Kubernetes'
//! sidecars, and calls the cluster API at `--api` with the management
//! client's certificate in `--identity` (`admin.crt`, `admin.key`,
//! `root.crt`, D393). `--cluster-id` names the Kubernetes cluster: volume
//! ids are derived from it and the volume's CSI name (D397).

use hyperstor_csi::{api, controller, pb};
use std::sync::Arc;

const USAGE: &str = "usage: hyperstor-csi controller --endpoint unix:///PATH --api HOST:PORT --identity DIR --cluster-id ID [--driver-name NAME]";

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
            "--endpoint" | "--api" | "--identity" | "--cluster-id" | "--driver-name" => {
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
        "-h" | "--help" => println!("{USAGE}"),
        m => fail(&format!("{m}: unknown mode\n{USAGE}")),
    }
}
