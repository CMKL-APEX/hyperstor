//! `hyperstor-ublk attach --meta ADDR[,ADDR...] --id ID [--take-over] [--preempt] [--depth N] [--hold-outage SECS] [--host NAME] [--identity DIR]`
//! `hyperstor-ublk delete --dev N`
//!
//! `attach` takes volume ID's `rw` lease (refused while another client
//! holds it; `--take-over` waits out a dead holder's lease and blocklists
//! it, `--preempt` blocklists a live one first) and serves the volume as
//! `/dev/ublkbN` until SIGINT or SIGTERM, then detaches (04-decisions.md D95).
//! A request the cluster can't serve now (no primary, nodes or the map
//! service unreachable) is held and tried again every second, for up to
//! `--hold-outage` seconds (300 by default, 0–86400), then fails with
//! `EIO` (#701). The device grows when the volume does, where the
//! kernel can resize it (Linux 6.16).
//! `delete` removes device N left behind by a server that died. Both need
//! root and the `ublk_drv` module.

use hyperstor_ublk::hold::{DEFAULT_HOLD_OUTAGE, MAX_HOLD_OUTAGE};
use hyperstor_ublk::{Options, Take, ctrl::Control, parse_id, serve};
use std::io::Write;

const USAGE: &str = "usage: hyperstor-ublk attach --meta ADDR[,ADDR...] --id ID [--take-over] [--preempt] [--depth N] [--hold-outage SECS] [--host NAME] [--identity DIR] | delete --dev N";

fn usage() -> ! {
    eprintln!("{USAGE}");
    std::process::exit(2)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let get = |flag: &str| {
        args.iter()
            .position(|a| a == flag)
            .and_then(|i| args.get(i + 1))
            .cloned()
    };
    let has = |flag: &str| args.iter().any(|a| a == flag);
    match args.first().map(String::as_str) {
        Some("attach") => {
            let meta = get("--meta").unwrap_or_else(|| usage());
            let meta: Vec<std::net::SocketAddr> = meta
                .split(',')
                .map(|a| a.parse().unwrap_or_else(|_| usage()))
                .collect();
            let volume = get("--id")
                .and_then(|s| parse_id(&s))
                .unwrap_or_else(|| usage());
            let take = match (has("--take-over"), has("--preempt")) {
                (false, false) => Take::Attach,
                (true, false) => Take::TakeOver,
                (false, true) => Take::Preempt,
                (true, true) => usage(),
            };
            let depth = match get("--depth") {
                None => 64,
                Some(d) => d
                    .parse()
                    .ok()
                    .filter(|d| (1..=4096).contains(d))
                    .unwrap_or_else(|| usage()),
            };
            let hold_outage = match get("--hold-outage") {
                None => DEFAULT_HOLD_OUTAGE,
                Some(s) => s
                    .parse()
                    .ok()
                    .filter(|s| *s <= MAX_HOLD_OUTAGE)
                    .unwrap_or_else(|| usage()),
            };
            let stop = stop_on_signal();
            // The host's identity on the data path (D373, D375): its own
            // `host` certificate, else its storage node's or member's.
            if let Some(dir) = get("--identity") {
                if let Err(e) = hyperstor_client::load_process_identity(
                    std::path::Path::new(&dir),
                    &["host", "node", "api"],
                ) {
                    eprintln!("hyperstor-ublk: --identity: {e}");
                    std::process::exit(2)
                }
                // Renewed certificates are taken in as they come (D56):
                // the installer restarts nothing for them.
                hyperstor_client::follow_process_identity(
                    "hyperstor-ublk",
                    hyperstor_client::IDENTITY_EVERY,
                );
            }
            let r = serve(
                Options {
                    meta,
                    volume,
                    take,
                    depth,
                    host: get("--host").unwrap_or_else(hyperstor_client::Client::this_host),
                    hold_outage: std::time::Duration::from_secs(hold_outage),
                    label: "ublk".into(),
                    preempt_only: None,
                },
                |s| {
                    println!(
                        "volume {:032x} ({} bytes) served as /dev/ublkb{}",
                        s.volume.id, s.volume.size, s.dev
                    );
                    let _ = std::io::stdout().flush();
                },
                stop,
            );
            if let Err(e) = r {
                eprintln!("hyperstor-ublk: {e}");
                std::process::exit(1);
            }
        }
        Some("delete") => {
            let dev: u32 = get("--dev")
                .and_then(|d| d.parse().ok())
                .unwrap_or_else(|| usage());
            let r = Control::open().and_then(|mut c| {
                let _ = c.stop(dev);
                c.delete(dev)
            });
            if let Err(e) = r {
                eprintln!("hyperstor-ublk: device {dev}: {e}");
                std::process::exit(1);
            }
        }
        _ => usage(),
    }
}

/// A channel that receives on SIGINT or SIGTERM. The signals are blocked
/// in every thread (they inherit the mask) and taken by one with sigwait.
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
