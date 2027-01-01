//! `hyperstord --node N --meta ADDR --shard [ID@]ADDR=PATH:SIZE_GIB [--shard ...]
//!            [--cpus 2,3] [--buffered] [--hdd] [--spin-us N] [--peer-timeout-ms N]
//!            [--admin ADDR] [--io-timeout-secs N] [--read-timeout-ms N]
//!            [--index-cache-mib N]
//!            [--no-discard ID[,ID...]|all] [--api ADDR[,ADDR...] --identity DIR]`
//!
//! Runs storage node N: one reactor per `--shard`, listening at ADDR (as in
//! the cluster file) as device ID (default `N * 1000 +` its position among
//! the `--shard` options; D169), which the map must have on node N at ADDR,
//! and storing on PATH (a file, created and extended to
//! SIZE_GIB if needed, or a block device), opened `O_DIRECT` through
//! io_uring unless `--buffered`. Formats unformatted devices. Stops on
//! SIGINT or SIGTERM by exiting; the engine recovers on the next start.
//! `--spin-us N` sets the reactors' adaptive polling window (default 200;
//! 0 sleeps in the kernel whenever idle, 04-decisions.md D41 and D49).
//! `--peer-timeout-ms N` reports a peer that doesn't answer pings for N ms
//! to the map service (default 300; 0 turns it off, 04-decisions.md D40 and
//! D48).
//! `--admin ADDR` serves metrics in Prometheus format (`GET /metrics`) and
//! a liveness answer (`GET /health`) there, from a thread of its own
//! (19-administration.md §23.3).
//! Scrub follows each pool's settings in the map (04-decisions.md D224;
//! `hsctl scrub set`): the `--scrub-hours` and `--hole-repair` of
//! earlier builds are accepted, ignored and logged.
//! `--io-timeout-secs N` fails a device whose commit (its writes and
//! flush) takes longer than N seconds (default 30, 04-decisions.md D166).
//! `--read-timeout-ms N`: a read that waits longer for its device is
//! served from a member, and three in a row fail the device (default 2000,
//! 04-decisions.md D190).
//! `--hdd` marks the devices as hard disks, which defer small overwrites
//! through the log (04-decisions.md D38); flash redirects every write.
//! Every device discards the blocks it frees, in batches after each
//! checkpoint (a deallocate on a drive, a punched hole in a file;
//! 04-decisions.md D275); `--no-discard` names devices that don't, for
//! drives that handle a discard slowly, or `all`. A start discards the
//! free space once more only if it wasn't all discarded before the stop
//! (D545).
//! `--api ADDR[,ADDR...] --identity DIR`: the node fetches the cluster's
//! sealing keys from the cluster API at those addresses, tried in turn, as
//! the identity in DIR (the node's own `node-N.crt` and `node-N.key`, else
//! `node.crt` and `node.key`, else a map service member's `api.crt` and
//! `api.key`; with `root.crt`), at start and every
//! 30 s (04-decisions.md D370). Without them it holds no key and opens no
//! sealed capability.

use hyperstor_daemon::*;
use std::path::PathBuf;

/// `hyperstord check-copies` (#827): see [`hyperstor_daemon::check`]. Exits
/// 0 when every copy was read whole, 1 when some can't be, 2 when it
/// stopped before its end.
fn check_copies(args: &[String]) -> ! {
    let usage = || -> ! {
        eprintln!(
            "usage: hyperstord check-copies --node N --meta ADDR --pool P [--from-pg N] [--pgs N] [--rate MIB] [--busy-ms N] [--primaries] [--identity DIR]"
        );
        std::process::exit(2)
    };
    let known = [
        "--node",
        "--meta",
        "--pool",
        "--from-pg",
        "--pgs",
        "--rate",
        "--busy-ms",
        "--identity",
    ];
    let mut opts = std::collections::HashMap::new();
    let mut primaries = false;
    let mut rest = args.iter();
    while let Some(a) = rest.next() {
        if a == "--primaries" {
            primaries = true;
        } else if let Some(k) = known.iter().find(|k| *k == a) {
            opts.insert(*k, rest.next().unwrap_or_else(|| usage()).clone());
        } else {
            usage()
        }
    }
    let number = |k: &str| {
        opts.get(k)
            .map(|v| v.parse::<u32>().unwrap_or_else(|_| usage()))
    };
    let node = number("--node").unwrap_or_else(|| usage());
    let cfg = check::Config {
        pool: number("--pool").unwrap_or_else(|| usage()),
        from_pg: number("--from-pg").unwrap_or(0),
        pgs: number("--pgs"),
        rate_mib: number("--rate").unwrap_or(64).max(1),
        busy: std::time::Duration::from_millis(number("--busy-ms").unwrap_or(100).into()),
        primaries,
    };
    let meta: Vec<std::net::SocketAddr> = opts
        .get("--meta")
        .unwrap_or_else(|| usage())
        .split(',')
        .map(|a| a.parse().unwrap_or_else(|_| usage()))
        .collect();
    // The node's own certificate and key, read where they are, as the
    // node reads them.
    if let Some(dir) = opts.get("--identity") {
        let names = sealing::identity_names(node);
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        if let Err(e) = hyperstor_client::load_process_identity(std::path::Path::new(dir), &names) {
            eprintln!("hyperstord: --identity: {e}");
            std::process::exit(2)
        }
    }
    let code = hyperstor_reactor::block_on(async move {
        let client = match hyperstor_client::Client::connect_members(meta, 0).await {
            Ok(c) => c,
            Err(e) => {
                eprintln!("hyperstord: map service: {e}");
                return 2;
            }
        };
        let (r, ended) = check::run(&client, &cfg, |line| println!("{line}")).await;
        println!(
            "pool {}: {} PG(s) checked, {} copies, {} MiB read, {} can't be read whole; waited {} time(s) for busy devices",
            cfg.pool,
            r.pgs,
            r.copies,
            r.bytes >> 20,
            r.bad.len(),
            r.backed_off
        );
        match ended {
            Err(s) => {
                println!("stopped: {}; go on with --from-pg {}", s.why, s.pg);
                2
            }
            Ok(()) if r.bad.is_empty() => 0,
            Ok(()) => 1,
        }
    });
    std::process::exit(code)
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).is_some_and(|a| a == "check-copies") {
        check_copies(&args[2..]);
    }
    let get = |flag: &str| {
        args.iter()
            .position(|a| a == flag)
            .and_then(|i| args.get(i + 1))
            .cloned()
    };
    let usage = || -> ! {
        eprintln!(
            "usage: hyperstord --node N --meta ADDR --shard [ID@]ADDR=PATH:SIZE_GIB [--shard ...] [--cpus 2,3] [--buffered] [--hdd] [--admin ADDR] [--io-timeout-secs N] [--read-timeout-ms N] [--index-cache-mib N] [--no-discard ID[,ID...]|all] [--endpoint DEV=ADDR ...] [--networks NAME[,NAME...]] [--api ADDR[,ADDR...] --identity DIR]"
        );
        std::process::exit(2)
    };
    let node: u32 = get("--node")
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| usage());
    for gone in ["--scrub-hours", "--hole-repair"] {
        if args.iter().any(|a| a == gone) {
            eprintln!(
                "hyperstord: {gone} is ignored: each pool's scrub settings are in the map \
                 now (hsctl scrub set)"
            );
        }
    }
    // One map service member, or several separated by commas (D72).
    let meta: Vec<std::net::SocketAddr> = get("--meta")
        .map(|s| {
            s.split(',')
                .map(|a| a.parse().unwrap_or_else(|_| usage()))
                .collect()
        })
        .filter(|v: &Vec<_>| !v.is_empty())
        .unwrap_or_else(|| usage());
    let direct = !args.iter().any(|a| a == "--buffered");
    let cpus: Vec<usize> = get("--cpus")
        .map(|s| s.split(',').filter_map(|c| c.parse().ok()).collect())
        .unwrap_or_default();
    let mut shards = Vec::new();
    // Device ids as named (`ID@`), else by position (D169).
    let mut named = Vec::new();
    for (i, w) in args.windows(2).enumerate() {
        if w[0] != "--shard" {
            continue;
        }
        let (addr, rest) = w[1].split_once('=').unwrap_or_else(|| usage());
        let (id, addr) = hyperstor_meta::split_device_id(addr).unwrap_or_else(|e| fail_args(&e));
        named.push(id);
        let (path, gib) = rest.rsplit_once(':').unwrap_or_else(|| usage());
        let gib: u64 = gib.parse().unwrap_or_else(|_| usage());
        // Served by a reactor: wait a moment if a previous instance's
        // still holds it (hyperstor_reactor::net::bind_retrying).
        let addr: std::net::SocketAddr = addr.parse().unwrap_or_else(|_| usage());
        let listener = hyperstor_reactor::net::bind_retrying(addr).unwrap_or_else(|e| {
            eprintln!("bind {addr}: {e}");
            std::process::exit(1)
        });
        shards.push(ShardSpec {
            // Set below, once every --shard is read.
            device_id: 0,
            device: DeviceSpec::File {
                path: PathBuf::from(path),
                bytes: gib << 30,
                direct,
                uring: true,
            },
            listener,
        });
        let _ = i;
    }
    if shards.is_empty() {
        usage();
    }
    let ids = hyperstor_meta::device_ids(node, &named).unwrap_or_else(|e| fail_args(&e));
    // A drive whose configured path is gone, found by its superblock's
    // label instead (D353); its superblock is checked at open as any is.
    let by_label =
        std::env::var_os("HS_BY_LABEL").map_or_else(|| PathBuf::from(BY_LABEL), PathBuf::from);
    for (s, id) in shards.iter_mut().zip(ids) {
        s.device_id = id;
        if let DeviceSpec::File { path, .. } = &mut s.device
            && let Some(found) = find_moved(path, id, &by_label)
        {
            eprintln!(
                "hyperstord: device {id}: {} is gone; serving the drive labelled device-{id}, now {}; run hyperstor-install with its new path to record it",
                path.display(),
                found.display()
            );
            *path = found;
        }
    }
    // D166: how long a commit's writes and flush may take before the
    // device is failed.
    let io_timeout = std::time::Duration::from_secs(
        get("--io-timeout-secs")
            .map(|s| {
                s.parse::<u64>()
                    .ok()
                    .filter(|n| *n > 0)
                    .unwrap_or_else(|| usage())
            })
            .unwrap_or(hyperstor_daemon::IO_TIMEOUT.as_secs()),
    );
    // D190: how long a read may wait for the device.
    let read_timeout = std::time::Duration::from_millis(
        get("--read-timeout-ms")
            .map(|s| {
                s.parse::<u64>()
                    .ok()
                    .filter(|n| *n > 0)
                    .unwrap_or_else(|| usage())
            })
            .unwrap_or(hyperstor_daemon::READ_TIMEOUT.as_millis() as u64),
    );
    // HS22 (D442): the on-device index's page cache per device, in MiB;
    // without it, sized from each device's data (D454).
    let index_cache = get("--index-cache-mib")
        .map(|s| {
            s.parse::<u64>()
                .ok()
                .filter(|n| *n > 0)
                .unwrap_or_else(|| usage())
        })
        .map_or(0, |m| m << 20);
    // More addresses a device's reactor listens on, one per endpoint in
    // the map (26-networks.md §29.5, D207).
    let mut endpoints = Vec::new();
    for w in args.windows(2).filter(|w| w[0] == "--endpoint") {
        let (dev, addr) = w[1].split_once('=').unwrap_or_else(|| usage());
        let dev: u32 = dev.parse().unwrap_or_else(|_| usage());
        if !shards.iter().any(|s| s.device_id == dev) {
            fail_args(&format!("--endpoint {dev}: not one of this node's devices"));
        }
        let addr: std::net::SocketAddr = addr.parse().unwrap_or_else(|_| usage());
        let l = hyperstor_reactor::net::bind_retrying(addr).unwrap_or_else(|e| {
            eprintln!("bind {addr}: {e}");
            std::process::exit(1)
        });
        endpoints.push((dev, l));
    }
    // The data networks to reach peers on, in order (D206).
    let networks: Vec<String> = get("--networks")
        .map(|s| {
            s.split(',')
                .filter(|n| !n.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    // D370: where the sealing keys come from, and as whom.
    let sealing = match (get("--api"), get("--identity")) {
        (None, None) => None,
        (Some(api), Some(dir)) => {
            let tls = sealing::identity(std::path::Path::new(&dir), node).unwrap_or_else(|e| {
                eprintln!("hyperstord: --identity: {e}");
                std::process::exit(2)
            });
            // The same identity on the data path (D373): what the node
            // answers `StartTls` with and calls its peers with.
            let names = sealing::identity_names(node);
            let names: Vec<&str> = names.iter().map(String::as_str).collect();
            if let Err(e) =
                hyperstor_client::load_process_identity(std::path::Path::new(&dir), &names)
            {
                eprintln!("hyperstord: --identity: {e}");
                std::process::exit(2)
            }
            let addrs: Vec<String> = api
                .split(',')
                .filter(|a| !a.is_empty())
                .map(str::to_string)
                .collect();
            if addrs.is_empty() {
                usage()
            }
            // Renewed certificates are taken in as they come (D56): the
            // installer restarts no node for them.
            hyperstor_client::follow_process_identity(
                &format!("hyperstord: node {node}"),
                hyperstor_client::IDENTITY_EVERY,
            );
            Some(sealing::Source {
                addrs,
                tls,
                reload: Some({
                    let dir = std::path::PathBuf::from(&dir);
                    Box::new(move || sealing::identity(&dir, node))
                }),
                every: sealing::EVERY,
                retry: sealing::RETRY,
            })
        }
        _ => {
            eprintln!("hyperstord: --api and --identity go together");
            std::process::exit(2)
        }
    };
    let admin = get("--admin").map(|a| {
        std::net::TcpListener::bind(&a).unwrap_or_else(|e| {
            eprintln!("bind {a}: {e}");
            std::process::exit(1)
        })
    });
    eprintln!(
        "hyperstord: node {node}, {} shard(s), map service {}",
        shards.len(),
        meta.iter()
            .map(|a| a.to_string())
            .collect::<Vec<_>>()
            .join(",")
    );
    // D275: devices that don't discard what they free.
    let no_discard: Vec<u32> = match get("--no-discard").as_deref() {
        None => Vec::new(),
        Some("all") => shards.iter().map(|s| s.device_id).collect(),
        Some(list) => list
            .split(',')
            .map(|d| {
                d.parse()
                    .ok()
                    .filter(|d| shards.iter().any(|s| s.device_id == *d))
                    .unwrap_or_else(|| {
                        eprintln!(
                            "hyperstord: --no-discard: {d} is not one of this node's devices"
                        );
                        std::process::exit(2)
                    })
            })
            .collect(),
    };
    // The keys the reactors open capabilities with (D363), fetched from
    // a thread of their own (D370).
    let held = sealing.map(|src| {
        let held = sealing::Sealing::new();
        sealing::start(format!("hyperstord: node {node}"), held.clone(), src);
        held
    });
    let h = start(NodeConfig {
        no_discard,
        endpoints,
        networks,
        push_part_bytes: 0,
        stray_grace: std::time::Duration::ZERO,
        io_timeout,
        read_timeout,
        index_cache,
        perf_every: std::time::Duration::ZERO,
        usage_every: std::time::Duration::ZERO,
        commit_delays: None,
        pings: None,
        older: None,
        sealing: held.clone(),
        tls: hyperstor_client::process_identity(),
        kv: Default::default(),
        partitions: None,
        node_id: node,
        meta,
        shards,
        cpus,
        meta_blocked: None,
        spin: std::time::Duration::from_micros(
            get("--spin-us").and_then(|s| s.parse().ok()).unwrap_or(200),
        ),
        peer_timeout: std::time::Duration::from_millis(
            get("--peer-timeout-ms")
                .and_then(|s| s.parse().ok())
                .unwrap_or(300),
        ),
        defer_max: args
            .iter()
            .any(|a| a == "--hdd")
            .then_some(hyperstor_engine::DEFER_MAX),
        scrub_interval: std::time::Duration::ZERO,
        no_digests: false,
    });
    if let Some(l) = admin {
        hyperstor_daemon::metrics::serve(l, node, h.metrics.clone(), held);
    }
    // Run until killed; a reactor that fails to start ends the process.
    for r in h.stop_when_any_fails() {
        if let Err(e) = r {
            eprintln!("hyperstord: reactor failed: {e}");
            std::process::exit(1);
        }
    }
}

/// A `--shard` the node can't use: says why and exits as `usage` does.
fn fail_args(why: &str) -> ! {
    eprintln!("hyperstord: --shard: {why}");
    std::process::exit(2)
}
