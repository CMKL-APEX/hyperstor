//! `hyperstor-meta --listen ADDR[,ADDR...] --cluster FILE [--data DIR] [--id N] [--member N=RAFT/MAP ...] [--api ADDR[,ADDR...]] [--api-tls DIR] [--api-socket PATH] [--ca DIR] [--backup-dir DIR] [--backup-every SECS] [--backup-keep N] [--restore FILE] [--force-alone CLUSTER_ID] [--lease-ms L] [--down-after-ms N] [--down-out-secs S]`
//!
//! Serves the cluster map described by FILE (see
//! `hyperstor_meta::parse_cluster`), grants map leases of L ms (default
//! 600), marks nodes down after N ms without a heartbeat (default 800,
//! at least 1.25 × L; 04-decisions.md D48), and moves their PGs, fencing the
//! nodes that lose a role before publishing (04-decisions.md D42). A node
//! down for S seconds (default 600) has its devices marked out, so its
//! PGs are placed elsewhere; they are marked in when it returns
//! (07-placement.md §5.3). With
//! `--api ADDR[,ADDR...]`, also serves the cluster API (`hyperstor.v1`;
//! spec/19-administration.md §23.5) there: over mutual TLS with
//! `--api-tls DIR` (`api.crt`, `api.key`, `root.crt`; §23.8), else plain
//! HTTP for loopback and tests. `--api-socket PATH` also serves it on a
//! local Unix socket, for root, the service's user and the
//! `hyperstor-admin` group, without certificates (break-glass, §23.6).
//!
//! With `--data DIR` the published map is kept in a replicated store in DIR
//! (04-decisions.md D20, D71): the cluster file only seeds it, and later adds
//! the hosts and pools it gains. Without `--member` this is a group of one.
//! With `--member N=RAFT_ADDR/MAP_ADDR` for every member (this one, `--id
//! N`, included) the members elect a leader that keeps liveness, leases and
//! fencing; the others serve the map and redirect the rest to it (D72).
//! Members talk Raft on RAFT_ADDR, over mutual TLS with the `--api-tls`
//! certificates.
//!
//! With `--backup-dir DIR`, the leader writes a backup of the store there
//! when it has changed, at most every `--backup-every` seconds (default
//! 300), keeping the last `--backup-keep` (default 24) (04-decisions.md D86).
//! `--restore FILE` starts a group of one from a backup, into an empty
//! `--data` directory; the cluster file must be the same cluster's.
//!
//! `--force-alone CLUSTER_ID` recovers a group that lost its majority for
//! good (04-decisions.md D85), on one survivor, stopped: it refuses while
//! another member answers; it revokes every other member's recorded
//! certificate, so none rejoins with its old log; it keeps its store
//! aside (`DATA.forced-<time>`) and starts from it as a group of one.
//! Other members then join again (D87).
//!
//! With `--ca DIR` (`intermediate.crt`, `intermediate.key`; the key is
//! read from `$CREDENTIALS_DIRECTORY` first, where systemd's
//! `LoadCredential=` puts it), this member signs certificates for hosts
//! that join with a token and renews them (spec/19-administration.md
//! §23.4.2, §23.8). `cluster.key`, read the same way where it exists, is
//! the cluster key (04-decisions.md D162) that seals S3's secrets (D231).

use std::time::Duration;

fn main() {
    // The map service's sessions are control traffic, which stays on TCP
    // (D206; 13-protocol.md §13.2): it never moves one to RDMA.
    hyperstor_rpc::verbs::set_enabled(false);
    // openraft's warnings and errors (I259).
    hyperstor_meta::raft_log::init();
    let args: Vec<String> = std::env::args().collect();
    let get = |flag: &str| {
        args.iter()
            .position(|a| a == flag)
            .and_then(|i| args.get(i + 1))
            .cloned()
    };
    let usage = || -> ! {
        eprintln!(
            "usage: hyperstor-meta --listen ADDR[,ADDR...] --cluster FILE [--data DIR] [--id N] [--member N=RAFT/MAP ...] [--api ADDR[,ADDR...]] [--api-tls DIR] [--api-socket PATH] [--ca DIR] [--backup-dir DIR] [--backup-every SECS] [--backup-keep N] [--restore FILE] [--force-alone CLUSTER_ID] [--lease-ms L] [--down-after-ms N] [--down-out-secs S]"
        );
        std::process::exit(2)
    };
    let (Some(listen), Some(file)) = (get("--listen"), get("--cluster")) else {
        usage()
    };
    let lease: u64 = get("--lease-ms")
        .and_then(|s| s.parse().ok())
        .unwrap_or(600);
    let down: u64 = get("--down-after-ms")
        .and_then(|s| s.parse().ok())
        .unwrap_or(800);
    let down_out: u64 = get("--down-out-secs")
        .and_then(|s| s.parse().ok())
        .unwrap_or(hyperstor_meta::DOWN_OUT.as_secs());
    if down * 4 < lease * 5 {
        eprintln!("--down-after-ms must be at least 1.25 x --lease-ms");
        std::process::exit(2);
    }
    let text = std::fs::read_to_string(&file).unwrap_or_else(|e| {
        eprintln!("{file}: {e}");
        std::process::exit(1)
    });
    let map = hyperstor_meta::parse_cluster(&text).unwrap_or_else(|e| {
        eprintln!("{file}: {e}");
        std::process::exit(1)
    });
    eprintln!(
        "hyperstor-meta: {} nodes, {} devices, {} pools, {} PGs, epoch {}, lease {lease} ms",
        map.nodes.len(),
        map.devices.len(),
        map.pools.len(),
        map.pgs.len(),
        map.epoch
    );
    // One address, or several (D457): the first is the member's own,
    // the one Raft records; the map is served the same on each.
    let mut listens = listen.split(',').map(|a| {
        a.parse::<std::net::SocketAddr>().unwrap_or_else(|_| {
            eprintln!("--listen: not an address: {a}");
            std::process::exit(2)
        })
    });
    let addr = listens.next().expect("split gives one");
    let listen_more: Vec<std::net::SocketAddr> = listens.collect();
    // Bound before anything starts, so a taken port fails at once.
    // One address, or several (D455): the first is the one the API is
    // advertised at; each is served the same.
    let mut api_more = Vec::new();
    let api = get("--api").map(|list| {
        let mut bound = list.split(',').map(|a| {
            std::net::TcpListener::bind(a).unwrap_or_else(|e| {
                eprintln!("--api {a}: {e}");
                std::process::exit(1)
            })
        });
        let first = bound.next().expect("split gives one");
        api_more = bound.collect();
        first
    });
    let tls = get("--api-tls").map(|d| {
        hyperstor_meta::api::tls_from_dir(std::path::Path::new(&d), map.cluster_id).unwrap_or_else(
            |e| {
                eprintln!("--api-tls: {e}");
                std::process::exit(1)
            },
        )
    });
    // The member's identity on the data path too (D373): what it
    // answers `StartTls` with and calls storage nodes with.
    if let Some(d) = get("--api-tls")
        && let Err(e) = hyperstor_client::load_process_identity(std::path::Path::new(&d), &["api"])
    {
        eprintln!("hyperstor-meta: no identity for the data path: {e}");
    }
    let socket = get("--api-socket").map(|p| {
        let _ = std::fs::remove_file(&p);
        let l = std::os::unix::net::UnixListener::bind(&p).unwrap_or_else(|e| {
            eprintln!("--api-socket {p}: {e}");
            std::process::exit(1)
        });
        // Anyone may connect; each request is checked by the caller's uid.
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o666));
        l
    });
    let signing = get("--ca").map(|d| {
        let dir = std::path::Path::new(&d);
        let read = |p: std::path::PathBuf| {
            std::fs::read_to_string(&p).unwrap_or_else(|e| {
                eprintln!("--ca: {}: {e}", p.display());
                std::process::exit(1)
            })
        };
        // A credential systemd handed over, else the file in DIR.
        let secret = |name: &str| {
            std::env::var_os("CREDENTIALS_DIRECTORY")
                .map(|c| std::path::Path::new(&c).join(name))
                .filter(|p| p.exists())
                .unwrap_or_else(|| dir.join(name))
        };
        let key = secret("intermediate.key");
        // The cluster key (D162), if this member has one: without it, S3's
        // keys can't be made or served here.
        let cluster_key = std::fs::read_to_string(secret("cluster.key"))
            .ok()
            .map(|t| {
                std::sync::Arc::new(hyperstor_pki::ClusterKey::parse(&t).unwrap_or_else(|| {
                    eprintln!("--ca: cluster.key: not a cluster key");
                    std::process::exit(1)
                }))
            });
        hyperstor_meta::api::Signing {
            ca: hyperstor_pki::Pem {
                cert: read(dir.join("intermediate.crt")),
                key: read(key),
            },
            cluster_file: text.clone(),
            map_addresses: String::new(),
            // Replaced by the replicated store once it is open.
            tokens: std::sync::Arc::new(hyperstor_meta::tokens::Tokens::in_memory()),
            certs: std::sync::Arc::new(hyperstor_meta::certs::Certs::in_memory()),
            store: None,
            members: None,
            mgmt: None,
            settings: None,
            cluster_key,
        }
    });
    if signing.is_some() && tls.is_none() {
        eprintln!("--ca needs --api-tls");
        std::process::exit(2);
    }
    if socket.is_some() && api.is_none() {
        eprintln!("--api-socket needs --api");
        std::process::exit(2);
    }
    if api.is_some() && tls.is_none() {
        eprintln!(
            "hyperstor-meta: the cluster API has no TLS and no authentication: loopback only"
        );
    }
    // The replicated store and its Raft member (D20, D71), on their own
    // runtime; their state reaches the reactor through `Meta::follow`.
    let data = get("--data");
    let id: u64 = get("--id")
        .map(|s| s.parse().unwrap_or_else(|_| usage()))
        .unwrap_or(1);
    let mut members: Vec<hyperstor_meta::replica::Member> = args
        .windows(2)
        .filter(|w| w[0] == "--member")
        .map(|w| {
            parse_member(&w[1]).unwrap_or_else(|e| {
                eprintln!("--member {}: {e}", w[1]);
                std::process::exit(2)
            })
        })
        .collect();
    if !members.is_empty() && data.is_none() {
        eprintln!("--member needs --data");
        std::process::exit(2);
    }
    // A forced start alone (D85): this member's own store, as a backup to
    // restore into a group of one.
    let forced = get("--force-alone").map(|cid| {
        let fail = |e: String| -> ! {
            eprintln!("--force-alone: {e}");
            std::process::exit(1)
        };
        if cid != map.cluster_id.to_string() {
            fail(format!(
                "{cid} isn't this cluster ({}): name the cluster id to confirm",
                map.cluster_id
            ));
        }
        if get("--restore").is_some() {
            fail("--force-alone and --restore don't go together".into());
        }
        let Some(d) = data.clone() else {
            eprintln!("--force-alone needs --data");
            std::process::exit(2)
        };
        let me = members
            .iter()
            .find(|m| m.id == id)
            .copied()
            .unwrap_or_else(|| fail(format!("--id {id} is not one of the --member entries")));
        if members.len() < 2 {
            fail("this member is already a group of one".into());
        }
        // Never while another member answers: that would split the group.
        // An answer, not a connection: a stopped member's port accepts for
        // a moment after it exits (I100).
        for m in members.iter().filter(|m| m.id != id) {
            if answers(m.map) {
                fail(format!(
                    "member {} answers at {}: forcing this member alone would split the group",
                    m.id, m.map
                ));
            }
        }
        let dir = std::path::PathBuf::from(&d);
        // What the log committed past the store's last checkpoint (I341).
        hyperstor_meta::replica::catch_up(&dir, id).unwrap_or_else(|e| fail(e));
        let db = std::sync::Arc::new(
            hyperstor_meta::store::Db::create(dir.join("map.redb"))
                .unwrap_or_else(|e| fail(format!("{}: {e}", dir.display()))),
        );
        // Every other member's certificates issued until now are revoked,
        // the new generation: an old member that comes back with its log
        // is refused, and joins again afresh, with a new certificate.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |t| t.as_secs());
        let certs = hyperstor_meta::certs::Certs::replicated(db.clone());
        for m in members.iter().filter(|m| m.id != id) {
            let who = format!("hyperstor://{}/meta/{}", map.cluster_id, m.id);
            certs
                .revoke_identity(&who, "force-alone", now)
                .unwrap_or_else(|e| fail(format!("revoking {who}: {e:?}")));
            eprintln!("hyperstor-meta: --force-alone: revoked {who}'s certificates");
        }
        let b = hyperstor_meta::backup::Backup::take(&db).unwrap_or_else(|e| fail(e));
        drop(certs);
        drop(db);
        let aside = std::path::PathBuf::from(format!("{d}.forced-{now}"));
        std::fs::rename(&dir, &aside)
            .unwrap_or_else(|e| fail(format!("moving {} aside: {e}", dir.display())));
        // Into the audit log too, once the map service runs (D112).
        hyperstor_meta::audit_log::record(
            "local:force-alone",
            "ForceAlone",
            &format!("member {id}"),
            &format!(
                "ok, map epoch {}, old store kept in {}",
                b.epoch,
                aside.display()
            ),
        );
        (me, b)
    });
    if let Some((me, _)) = &forced {
        members = vec![*me];
    }
    // A restore (D86): a group of one, into an empty store, of this
    // cluster; its map is the seed.
    let restore = get("--restore").map(|f| {
        let fail = |e: String| -> ! {
            eprintln!("--restore {f}: {e}");
            std::process::exit(1)
        };
        let Some(d) = &data else {
            eprintln!("--restore needs --data");
            std::process::exit(2)
        };
        if members.len() > 1 {
            eprintln!(
                "--restore starts a group of one: restore one member, then add the others (hsctl member add)"
            );
            std::process::exit(2);
        }
        if std::path::Path::new(d).join("map.redb").exists() {
            fail(format!(
                "{d} already holds a store: restore into an empty directory"
            ));
        }
        let bytes = std::fs::read(&f).unwrap_or_else(|e| fail(e.to_string()));
        let b = hyperstor_meta::backup::Backup::decode(&bytes).unwrap_or_else(|e| fail(e));
        if b.cluster_id != map.cluster_id {
            fail(format!(
                "the backup is cluster {}'s, the cluster file {}'s",
                b.cluster_id, map.cluster_id
            ));
        }
        b
    });
    let restore = restore.or(forced.map(|(_, b)| b));
    // A restore, or a forced start: the store is empty until the group's
    // first commit writes the backup (I111).
    let restoring = restore.is_some();
    let map = match &restore {
        Some(b) => b.map().unwrap_or_else(|e| {
            eprintln!("--restore: {e}");
            std::process::exit(1)
        }),
        None => map,
    };
    let num = |flag: &str, default: u64| -> u64 {
        get(flag)
            .map(|v| v.parse().unwrap_or_else(|_| usage()))
            .unwrap_or(default)
    };
    let backup = get("--backup-dir").map(|d| hyperstor_meta::backup::Schedule {
        dir: std::path::PathBuf::from(d),
        every: Duration::from_secs(num("--backup-every", 300).max(1)),
        keep: num("--backup-keep", 24).max(1) as usize,
    });
    if backup.is_some() && data.is_none() {
        eprintln!("--backup-dir needs --data");
        std::process::exit(2);
    }
    let raft = data.map(|dir| {
        if members.is_empty() {
            // A group of one: its Raft port only answers itself.
            members.push(hyperstor_meta::replica::Member {
                id,
                raft: "127.0.0.1:0".parse().unwrap(),
                map: addr,
            });
        }
        let me = members.iter().find(|m| m.id == id).unwrap_or_else(|| {
            eprintln!("--id {id} is not one of the --member entries");
            std::process::exit(2)
        });
        let listener = std::net::TcpListener::bind(me.raft).unwrap_or_else(|e| {
            eprintln!("Raft {}: {e}", me.raft);
            std::process::exit(1)
        });
        let peer_tls = get("--api-tls").map(|d| {
            hyperstor_meta::replica::peer_tls_from_dir(std::path::Path::new(&d), map.cluster_id)
                .unwrap_or_else(|e| {
                    eprintln!("--api-tls: {e}");
                    std::process::exit(1)
                })
        });
        if peer_tls.is_none() && members.len() > 1 {
            eprintln!(
                "hyperstor-meta: Raft between members has no TLS and no authentication: tests only"
            );
        }
        let cfg = hyperstor_meta::replica::Config {
            id,
            members: members.clone(),
            dir: std::path::PathBuf::from(dir),
            tls: peer_tls,
            settings: hyperstor_meta::replica::settings(),
            backup: backup.clone(),
            restore: restore.clone(),
        };
        (cfg, listener)
    });
    let mut signing = signing;
    if let Some(s) = &mut signing {
        // Where joining storage nodes find the map service: every member.
        s.map_addresses = match &raft {
            Some((cfg, _)) if cfg.members.len() > 1 => cfg
                .members
                .iter()
                .map(|m| m.map.to_string())
                .collect::<Vec<_>>()
                .join(","),
            _ => addr.to_string(),
        };
    }
    hyperstor_reactor::block_on(async move {
        let bind = |a: std::net::SocketAddr| {
            hyperstor_reactor::net::TcpListener::bind(a).unwrap_or_else(|e| {
                eprintln!("--listen {a}: {e}");
                std::process::exit(1)
            })
        };
        let l = bind(addr);
        let more: Vec<_> = listen_more.iter().map(|a| bind(*a)).collect();
        // The cluster's settings, the trash's among them (D54): in the
        // replicated store when there is one, else the defaults.
        let mut settings: Option<std::sync::Arc<hyperstor_meta::settings::Settings>> = None;
        let (meta, replica) = match raft {
            None => (
                hyperstor_meta::Meta::with_lease(map, Duration::from_millis(lease)),
                None,
            ),
            Some((cfg, listener)) => {
                let (to_reactor, from_raft) = hyperstor_reactor::chan::channel();
                let n = cfg.members.len();
                // The member that forms the group keeps the tokens made
                // before it has a map (D81).
                let first = cfg.members.iter().map(|m| m.id).min() == Some(cfg.id);
                let bootstrap = first.then(|| cfg.dir.join("bootstrap-tokens"));
                let r =
                    hyperstor_meta::replica::spawn(cfg, listener, to_reactor).unwrap_or_else(|e| {
                        eprintln!("hyperstor-meta: {e}");
                        std::process::exit(1)
                    });
                let meta = hyperstor_meta::Meta::replicated(
                    map,
                    Duration::from_millis(lease),
                    r.commits.clone(),
                );
                meta.keep_scrubs(r.db.clone());
                meta.keep_sweeps(r.db.clone());
                meta.keep_timestamps(r.db.clone());
                meta.keep_map_addresses(r.db.clone(), addr, listen_more.clone());
                hyperstor_reactor::spawn(meta.clone().follow(from_raft));
                settings = Some(std::sync::Arc::new(
                    hyperstor_meta::settings::Settings::new(r.db.clone()),
                ));
                if let Some(s) = &mut signing {
                    s.settings = settings.clone();
                    s.tokens = std::sync::Arc::new(hyperstor_meta::tokens::Tokens::replicated(
                        r.db.clone(),
                        bootstrap,
                    ));
                    s.certs =
                        std::sync::Arc::new(hyperstor_meta::certs::Certs::replicated(r.db.clone()));
                    s.store = Some(r.db.clone());
                    s.members = Some(r.members.clone());
                    s.mgmt = Some(std::sync::Arc::new(
                        hyperstor_meta::mgmt_store::MgmtStore::new(r.db.clone()),
                    ));
                }
                eprintln!("hyperstor-meta: member {id} of {n}");
                (meta, Some(r))
            }
        };
        meta.set_down_out(Duration::from_secs(down_out));
        hyperstor_reactor::spawn(meta.clone().liveness(Duration::from_millis(down)));
        hyperstor_reactor::spawn(meta.clone().publisher());
        // Scrub records (D227) written at most once a minute
        // (HS_SCRUB_WRITE_MS for tests).
        let scrub_every = std::env::var("HS_SCRUB_WRITE_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .map_or(Duration::from_secs(60), Duration::from_millis);
        hyperstor_reactor::spawn(meta.clone().scrub_writer(scrub_every));
        // Dedup's sweeps, daily (HS_DEDUP_SWEEP_MS for tests).
        if let Some(every) = std::env::var("HS_DEDUP_SWEEP_MS")
            .ok()
            .and_then(|v| v.parse().ok())
        {
            meta.set_sweep_every(Duration::from_millis(every));
        }
        // A recovered PG is scrubbed once clean a minute (D230).
        hyperstor_reactor::spawn(meta.clone().recovery_scrubs(Duration::from_secs(60)));
        // The volumes' catalog for the space counts (D335), every 30 s
        // (HS_SPACE_CATALOG_MS for tests).
        let space_every = std::env::var("HS_SPACE_CATALOG_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .map_or(Duration::from_secs(30), Duration::from_millis);
        hyperstor_reactor::spawn(meta.clone().space_catalog(space_every, addr));
        if let Some(api) = api {
            let (tx, rx) = hyperstor_reactor::chan::channel();
            hyperstor_reactor::spawn(meta.clone().admin(rx, addr));
            // The trash's purger (D54), on the API's thread, every minute
            // (HS_TRASH_SCAN_MS for tests).
            let every = std::env::var("HS_TRASH_SCAN_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .map_or(Duration::from_secs(60), Duration::from_millis);
            // The audit log in .meta (D112): this member's records, and
            // on the leader the daily pruning (D113).
            hyperstor_reactor::spawn(hyperstor_meta::audit_log::writer(addr, id));
            hyperstor_reactor::spawn(hyperstor_meta::audit_log::pruner(
                meta.clone(),
                addr,
                settings.clone(),
                Duration::from_secs(3600),
            ));
            // Restored, the API opens once the backup is in the store
            // (#344): until then the store has no tokens, no revocations
            // and no settings, and health would answer from the backup's
            // map alone. The group's first commit writes it, at once.
            // Its own task: the map port serves storage nodes meanwhile.
            let store = replica.as_ref().map(|r| r.db.clone());
            hyperstor_reactor::spawn(async move {
                if restoring && let Some(db) = &store {
                    eprintln!("hyperstor-meta: the cluster API opens once the backup is written");
                    while !hyperstor_meta::store::has_map(db).unwrap_or(false) {
                        hyperstor_reactor::time::sleep(Duration::from_millis(20)).await;
                    }
                }
                let on: Vec<String> = std::iter::once(&api)
                    .chain(&api_more)
                    .map(|l| l.local_addr().expect("address").to_string())
                    .collect();
                eprintln!("hyperstor-meta: cluster API on {}", on.join(", "));
                hyperstor_meta::api::spawn(
                    api, api_more, socket, tx, addr, tls, signing, store, every,
                );
            });
        }
        if !listen_more.is_empty() {
            let on: Vec<String> = listen_more.iter().map(|a| a.to_string()).collect();
            eprintln!("hyperstor-meta: the map service also on {}", on.join(", "));
        }
        for l in more {
            hyperstor_reactor::spawn(hyperstor_meta::serve(l, meta.clone()));
        }
        hyperstor_meta::serve(l, meta).await
    });
}

/// Whether a map service answers a ping at `addr` within a second.
fn answers(addr: std::net::SocketAddr) -> bool {
    use std::io::{Read, Write};
    let t = Duration::from_secs(1);
    let Ok(mut s) = std::net::TcpStream::connect_timeout(&addr, t) else {
        return false;
    };
    let _ = s.set_read_timeout(Some(t));
    let _ = s.set_write_timeout(Some(t));
    let ping = hyperstor_proto::encode_frame(1, &hyperstor_proto::Msg::Ping, &[]);
    let mut head = [0u8; hyperstor_proto::HEADER_LEN];
    s.write_all(&ping).is_ok() && s.read_exact(&mut head).is_ok()
}

/// `N=RAFT_ADDR/MAP_ADDR`.
fn parse_member(s: &str) -> Result<hyperstor_meta::replica::Member, String> {
    let (id, addrs) = s.split_once('=').ok_or("expected N=RAFT_ADDR/MAP_ADDR")?;
    let (raft, map) = addrs
        .split_once('/')
        .ok_or("expected N=RAFT_ADDR/MAP_ADDR")?;
    Ok(hyperstor_meta::replica::Member {
        id: id
            .parse()
            .map_err(|_| format!("{id}: not a member number"))?,
        raft: raft
            .parse()
            .map_err(|_| format!("{raft}: not an address"))?,
        map: map.parse().map_err(|_| format!("{map}: not an address"))?,
    })
}
