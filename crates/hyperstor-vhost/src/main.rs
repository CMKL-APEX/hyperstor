//! `hyperstor-vhost serve --meta ADDR[,ADDR...] [--dir DIR] [--allow-uid UID]... [--group GID] [--queues N] [--hold-full SECS] [--hold-outage SECS] [--hold-standby SECS] [--networks NAME[,NAME...]] [--host NAME] [--identity DIR] [--cpus LIST] [--poll-us N] [--metrics IP:PORT]`
//! `hyperstor-vhost ctl [--dir DIR] hello | list | attach ID [--serial S] [--take-over | --preempt | --delegate D] [--holder NAME] [--poll] [--for USER] | detach ID [--force] | delegate ID | undelegate ID D | promote ID | fs-attach FILESYSTEM NAME [--readonly] [--owner OWNER [--group GUEST:STORED]... | --passthrough] [--for USER] | fs-detach NAME [--force]`
//!
//! `serve` runs the service (11-frontends.md §11.1) until SIGINT or SIGTERM,
//! then detaches every volume. `ctl` sends one request to a running
//! service's control socket and prints the reply (04-decisions.md D117).
//! `fs-attach` mounts a filesystem (its 32-digit id) for one VM as NAME,
//! served over virtio-fs on `<dir>/fs-NAME.sock` with tag NAME (H2e, D487).

use hyperstor_vhost::{Options, control_path, serve};
use serde_json::json;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;

const USAGE: &str = "usage: hyperstor-vhost serve --meta ADDR[,ADDR...] [--dir DIR] [--allow-uid UID]... [--group GID] [--queues N] [--hold-full SECS] [--hold-outage SECS] [--hold-standby SECS] [--networks NAME[,NAME...]] [--host NAME] [--identity DIR] [--cpus LIST] [--poll-us N] [--metrics IP:PORT] | ctl [--dir DIR] hello | list | attach ID [--serial S] [--take-over | --preempt | --delegate D] [--holder NAME] [--poll] [--for USER] | detach ID [--force] | delegate ID | undelegate ID D | promote ID | fs-attach FILESYSTEM NAME [--readonly] [--owner OWNER [--group GUEST:STORED]... | --passthrough] [--for USER] | fs-detach NAME [--force]";
const DIR: &str = "/run/hyperstor/vhost";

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
    let dir = PathBuf::from(get("--dir").unwrap_or_else(|| DIR.into()));
    match args.first().map(String::as_str) {
        Some("serve") => {
            let meta = get("--meta").unwrap_or_else(|| usage());
            let meta = meta
                .split(',')
                .map(|a| a.parse().unwrap_or_else(|_| usage()))
                .collect();
            let allow_uids = args
                .windows(2)
                .filter(|w| w[0] == "--allow-uid")
                .map(|w| w[1].parse().unwrap_or_else(|_| usage()))
                .collect();
            let group = get("--group").map(|g| g.parse().unwrap_or_else(|_| usage()));
            let queues = match get("--queues") {
                None => 1,
                Some(q) => q
                    .parse()
                    .ok()
                    .filter(|q| (1..=64).contains(q))
                    .unwrap_or_else(|| usage()),
            };
            // D183: 300 s unless set (G46), at most an hour.
            let hold_full = match get("--hold-full") {
                None => 300,
                Some(s) => s
                    .parse()
                    .ok()
                    .filter(|s| *s <= 3600)
                    .unwrap_or_else(|| usage()),
            };
            // D354: an hour unless set, at most a day.
            let hold_outage = match get("--hold-outage") {
                None => 3600,
                Some(s) => s
                    .parse()
                    .ok()
                    .filter(|s| *s <= 86_400)
                    .unwrap_or_else(|| usage()),
            };
            // D381: 30 s unless set, at most an hour.
            let hold_standby = match get("--hold-standby") {
                None => 30,
                Some(s) => s
                    .parse()
                    .ok()
                    .filter(|s| *s <= 3600)
                    .unwrap_or_else(|| usage()),
            };
            // D290: a reactor on each CPU listed (`0,64`, `0-1`); by
            // default the first CPU of each NUMA node.
            let cpus = get("--cpus").map(|l| {
                hyperstor_vhost::numa::parse_cpulist(&l)
                    .ok()
                    .filter(|c| !c.is_empty())
                    .unwrap_or_else(|| usage())
            });
            // D293: how long a polled disk's queues stay polled after
            // they were last busy.
            let poll_us: u64 = match get("--poll-us") {
                None => 50,
                Some(s) => s
                    .parse()
                    .ok()
                    .filter(|n| (1..=10_000).contains(n))
                    .unwrap_or_else(|| usage()),
            };
            // #809: Prometheus metrics, over plain HTTP.
            let metrics = get("--metrics").map(|a| a.parse().unwrap_or_else(|_| usage()));
            let stop = stop_on_signal();
            // The host's identity on the data path (D373, D375): its own
            // `host` certificate, else its storage node's or member's.
            if let Some(dir) = get("--identity") {
                if let Err(e) = hyperstor_client::load_process_identity(
                    std::path::Path::new(&dir),
                    &["host", "node", "api"],
                ) {
                    eprintln!("hyperstor-vhost: --identity: {e}");
                    std::process::exit(2)
                }
                // Renewed certificates are taken in as they come (D56):
                // the installer restarts nothing for them.
                hyperstor_client::follow_process_identity(
                    "hyperstor-vhost",
                    hyperstor_client::IDENTITY_EVERY,
                );
            }
            let r = serve(
                Options {
                    meta,
                    metrics,
                    dir,
                    allow_uids,
                    group,
                    queues,
                    hold_full: std::time::Duration::from_secs(hold_full),
                    hold_outage: std::time::Duration::from_secs(hold_outage),
                    hold_standby: std::time::Duration::from_secs(hold_standby),
                    networks: get("--networks")
                        .map(|s| {
                            s.split(',')
                                .filter(|n| !n.is_empty())
                                .map(str::to_string)
                                .collect()
                        })
                        .unwrap_or_default(),
                    host: get("--host").unwrap_or_else(hyperstor_client::Client::this_host),
                    cpus,
                    poll: std::time::Duration::from_micros(poll_us),
                },
                |p| {
                    println!("hyperstor-vhost: control socket {}", p.display());
                    let _ = std::io::stdout().flush();
                },
                stop,
            );
            if let Err(e) = r {
                eprintln!("hyperstor-vhost: {e}");
                std::process::exit(1);
            }
        }
        Some("ctl") => {
            let rest: Vec<&str> = args[1..]
                .iter()
                .enumerate()
                .filter(|(i, a)| {
                    let prev = i.checked_sub(1).map(|p| args[1 + p].as_str());
                    !a.starts_with("--")
                        && !matches!(
                            prev,
                            Some(
                                "--dir"
                                    | "--serial"
                                    | "--delegate"
                                    | "--holder"
                                    | "--for"
                                    | "--owner"
                                    | "--group"
                            )
                        )
                })
                .map(|(_, a)| a.as_str())
                .collect();
            let req = match rest.as_slice() {
                ["hello"] => json!({"id": 1, "op": "hello"}),
                ["list"] => json!({"id": 1, "op": "list"}),
                ["delegate", id] => json!({"id": 1, "op": "delegate", "args": {"volume": id}}),
                ["undelegate", id, d] => json!({"id": 1, "op": "undelegate", "args": {
                    "volume": id,
                    "delegate": d,
                }}),
                ["promote", id] => json!({"id": 1, "op": "promote", "args": {"volume": id}}),
                ["detach", id] => json!({"id": 1, "op": "detach", "args": {
                    "volume": id,
                    "force": has("--force"),
                }}),
                ["fs-attach", fs, name] => json!({"id": 1, "op": "fs_attach", "args": {
                    "filesystem": fs,
                    "name": name,
                    "readonly": has("--readonly"),
                    "ids": fs_ids(&args),
                    "for": for_user(get("--for")),
                }}),
                ["fs-detach", name] => json!({"id": 1, "op": "fs_detach", "args": {
                    "name": name,
                    "force": has("--force"),
                }}),
                ["attach", id] => {
                    let delegate = get("--delegate");
                    let take = match (has("--take-over"), has("--preempt"), &delegate) {
                        (false, false, _) => "attach",
                        (true, false, None) => "take_over",
                        (false, true, None) => "preempt",
                        _ => usage(),
                    };
                    let user = for_user(get("--for"));
                    json!({"id": 1, "op": "attach", "args": {
                        "volume": id,
                        "serial": get("--serial").unwrap_or_default(),
                        "take": take,
                        "holder": get("--holder").unwrap_or_default(),
                        "poll": has("--poll"),
                        "delegate": delegate,
                        "for": user,
                    }})
                }
                _ => usage(),
            };
            let path = control_path(&dir);
            let ask = |req: &serde_json::Value| {
                std::os::unix::net::UnixStream::connect(&path).and_then(|mut s| {
                    writeln!(s, "{req}")?;
                    let mut line = String::new();
                    BufReader::new(s).read_line(&mut line)?;
                    Ok(line)
                })
            };
            // A service from before `ids` ignores it, and would mount with
            // every id as it is (D590).
            if !req["args"]["ids"].is_null()
                && let Ok(line) = ask(&json!({"id": 0, "op": "hello"}))
                && !serde_json::from_str::<serde_json::Value>(&line).is_ok_and(|v| {
                    v["ok"]["features"]
                        .as_array()
                        .is_some_and(|f| f.iter().any(|f| f == "fs_ids"))
                })
            {
                eprintln!(
                    "hyperstor-vhost: the service running is older and knows no --owner or --passthrough: restart it first"
                );
                std::process::exit(1);
            }
            let reply = ask(&req);
            match reply {
                Ok(line) => {
                    print!("{line}");
                    let failed = serde_json::from_str::<serde_json::Value>(&line)
                        .map_or(true, |v| v.get("error").is_some());
                    if failed {
                        std::process::exit(1);
                    }
                }
                Err(e) => {
                    eprintln!("hyperstor-vhost: {}: {e}", path.display());
                    std::process::exit(1);
                }
            }
        }
        _ => usage(),
    }
}

/// Whose a VM's ids are (D590), as `fs_attach` takes it.
fn fs_ids(args: &[String]) -> serde_json::Value {
    let of = |flag: &str| -> Vec<&str> {
        args.windows(2)
            .filter(|w| w[0] == flag)
            .map(|w| w[1].as_str())
            .collect()
    };
    let (owner, groups) = (of("--owner"), of("--group"));
    let named = |f: &str| args.iter().filter(|a| *a == f).count();
    let passthrough = named("--passthrough") > 0;
    // A flag without its value names nothing.
    if named("--owner") != owner.len() || named("--group") != groups.len() {
        usage();
    }
    match owner.as_slice() {
        [] if groups.is_empty() && passthrough => json!("passthrough"),
        [] if groups.is_empty() => serde_json::Value::Null,
        [o] if !passthrough => {
            let groups: Vec<_> = groups
                .iter()
                .map(|g| {
                    let (guest, stored) = g.split_once(':').unwrap_or_else(|| usage());
                    let id = |s: &str| s.parse::<u32>().unwrap_or_else(|_| usage());
                    json!({"guest": id(guest), "stored": id(stored)})
                })
                .collect();
            json!({"owner": o, "groups": groups})
        }
        _ => usage(),
    }
}

/// The user root attaches for (D355), by name, as the request names it.
fn for_user(name: Option<String>) -> Option<serde_json::Value> {
    name.map(|name| match user_ids(&name) {
        Some((uid, gid)) => json!({"uid": uid, "gid": gid}),
        None => {
            eprintln!("hyperstor-vhost: --for {name}: no such user");
            std::process::exit(2)
        }
    })
}

/// A user's uid and primary gid.
fn user_ids(name: &str) -> Option<(u32, u32)> {
    let c = std::ffi::CString::new(name).ok()?;
    // SAFETY: getpwnam with a NUL-terminated name; the entry is read
    // before any other call can replace it.
    let pw = unsafe { libc::getpwnam(c.as_ptr()) };
    // SAFETY: a non-null result points to a valid passwd entry.
    (!pw.is_null()).then(|| unsafe { ((*pw).pw_uid, (*pw).pw_gid) })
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
