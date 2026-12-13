//! `hyperstor-fsmeta --meta ADDR[,ADDR...] (--identity DIR --api ADDR[,ADDR...] | --id NAME) [--listen ADDR] [--advertise ADDR] [--reactors N]`
//!
//! An hsfs metadata server (D469; 29-hsfs.md §32.4), until SIGINT or
//! SIGTERM. `--identity DIR` holds `fsmeta.crt`, `fsmeta.key` and
//! `root.crt`: a certificate of role `fsmeta` (D476), whose id names the
//! server, and with which it fetches the sealing keys from the cluster
//! API at `--api` to seal clients' capabilities (D363). `--id` names it
//! instead in a cluster whose data path is unauthenticated (mode `off`),
//! where it seals none.

use hyperstor_api::sealing::{self, Sealing};
use hyperstor_fsmeta::server::{Options, Server};
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;

const USAGE: &str = "usage: hyperstor-fsmeta --meta ADDR[,ADDR...] (--identity DIR --api ADDR[,ADDR...] | --id NAME) [--listen ADDR] [--advertise ADDR] [--reactors N]";

/// Where it listens unless told: below the S3 gateway's 8848 (D477).
const PORT: u16 = 8847;

fn usage() -> ! {
    eprintln!("{USAGE}");
    std::process::exit(2)
}

fn fail(e: impl std::fmt::Display) -> ! {
    eprintln!("hyperstor-fsmeta: {e}");
    std::process::exit(1)
}

fn addr(s: &str) -> SocketAddr {
    s.parse().unwrap_or_else(|_| usage())
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--help" || a == "-h") {
        println!("{USAGE}");
        return;
    }
    let known = [
        "--meta",
        "--identity",
        "--api",
        "--id",
        "--listen",
        "--advertise",
        "--reactors",
    ];
    let mut i = 0;
    while i < args.len() {
        if !known.contains(&args[i].as_str()) || i + 1 == args.len() {
            usage();
        }
        i += 2;
    }
    let get = |flag: &str| {
        args.iter()
            .position(|a| a == flag)
            .and_then(|i| args.get(i + 1))
            .cloned()
    };
    let Some(meta) = get("--meta") else { usage() };
    let meta: Vec<SocketAddr> = meta.split(',').map(addr).collect();
    let (id, identity, sealing) = match (get("--identity"), get("--id")) {
        (Some(dir), None) => {
            let Some(api) = get("--api") else { usage() };
            let dir = PathBuf::from(dir);
            let tls = hyperstor_client::rpc::TlsIdentity::load(&dir, &["fsmeta".into()])
                .unwrap_or_else(|e| fail(format!("{}: {e}", dir.display())));
            if tls.who.role != hyperstor_client::rpc::Role::Fsmeta {
                fail(format!(
                    "{}: {} is no metadata server's certificate (role fsmeta)",
                    dir.display(),
                    tls.who.uri()
                ));
            }
            hyperstor_client::set_process_identity(tls.clone());
            // The same certificate for the cluster API: only a node's, a
            // member's or a metadata server's is served the keys.
            let (chain, key, root) = hyperstor_pki::identity_files(&dir, &["fsmeta".into()])
                .unwrap_or_else(|e| fail(format!("{}: {e}", dir.display())));
            let api_tls = hyperstor_pki::client_config(&chain, &key, &root)
                .unwrap_or_else(|e| fail(format!("{}: {e}", dir.display())));
            let held = Sealing::new();
            sealing::start(
                format!("hyperstor-fsmeta: {}", tls.who.id),
                held.clone(),
                sealing::Source {
                    addrs: api.split(',').map(str::to_string).collect(),
                    tls: std::sync::Arc::new(api_tls),
                    reload: Some({
                        let dir = dir.clone();
                        Box::new(move || {
                            let (chain, key, root) =
                                hyperstor_pki::identity_files(&dir, &["fsmeta".into()])?;
                            hyperstor_pki::client_config(&chain, &key, &root)
                                .map(std::sync::Arc::new)
                        })
                    }),
                    every: sealing::EVERY,
                    retry: sealing::RETRY,
                },
            );
            (tls.who.id.clone(), Some(tls), Some(held))
        }
        (None, Some(id)) => {
            if get("--api").is_some() {
                usage();
            }
            (id, None, None)
        }
        _ => usage(),
    };
    let listen = get("--listen")
        .map(|a| addr(&a))
        .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], PORT)));
    let mut o = Options::new(&id, listen, meta);
    o.advertise = get("--advertise").map(|a| addr(&a));
    o.identity = identity;
    o.sealing = sealing;
    if let Some(n) = get("--reactors") {
        o.reactors = n
            .parse()
            .ok()
            .filter(|n| (1..=64).contains(n))
            .unwrap_or_else(|| usage());
    }
    let stop = stop_on_signal();
    let server = Server::start(o).unwrap_or_else(|e| fail(e));
    println!("hyperstor-fsmeta: {id} on {}", server.addr());
    let _ = std::io::stdout().flush();
    let _ = stop.recv();
    server.stop();
}

/// A channel that receives on SIGINT or SIGTERM. The signals are blocked
/// in every thread (this one's mask is inherited) and waited for by one.
fn stop_on_signal() -> std::sync::mpsc::Receiver<()> {
    // SAFETY: sigset operations on a local set, and a mask change of
    // this thread before any other is started.
    let set = unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGINT);
        libc::sigaddset(&mut set, libc::SIGTERM);
        libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
        set
    };
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut sig = 0;
        // SAFETY: waits for one of the blocked signals in `set`.
        unsafe { libc::sigwait(&set, &mut sig) };
        let _ = tx.send(());
    });
    rx
}
