//! `hyperstor-fuse FILESYSTEM MOUNTPOINT [-o OPTIONS] [-f]`, installed as
//! `/sbin/mount.fuse.hsfs` too (cargo names no binary with dots): mounts an
//! hsfs filesystem through FUSE over io_uring (H2d; 29-hsfs.md §32.10;
//! D361, D470, D484, D485). `mount -t fuse.hsfs` and `/etc/fstab` lines
//! run it, as `SOURCE TARGET -o OPTIONS` (G64).
//!
//! FILESYSTEM is the filesystem's id, as `hsfs list` shows it (32 hex
//! digits, `fs-` before them allowed), with `@SNAPSHOT` after it for one
//! of its snapshots, mounted read only (D510); `hsfs mount NAME PATH`
//! finds it by name. Root only (D485). It returns once the mount serves, and keeps
//! serving from the background until it is unmounted; `-f` serves in the
//! foreground.
//!
//! Options, after `/etc/hyperstor/hsfs.conf`'s (`key=value` lines, which
//! the installer writes):
//!
//! - `meta=ADDR[+ADDR…]`: the map service's members.
//! - `identity=DIR`: the host's certificate there (`host`, else its
//!   node's or member's), for the data path's mutual TLS (D373).
//! - `host=NAME`: the host's name in sessions; its hostname by default.
//! - `idmap=passthrough`: ids pass as they are, said so, for a filesystem
//!   that wants it said (`idmap=required`, D590). A host whose root is a
//!   user's must not mount such a filesystem at all (D593).
//! - `ro`, `rw`; `depth=N`: entries per CPU's queue (2).
//! - `retry=SECONDS` (60): how long to keep trying while the map service
//!   or a metadata server can't be reached, as at boot on a host that
//!   runs them (D486, G64); `0` tries once. A refusal fails at once.
//! - Ignored: `defaults`, `auto`, `noauto`, `_netdev`, `nofail`, `x-*`,
//!   `comment=`, and the access-time, `suid`, `dev` and `exec` options
//!   (every mount is `nosuid`, `nodev`).

use hyperstor_client::{Client, ClientError, rpc::RpcError};
use hyperstor_fsmeta::Errno;
use hyperstor_fsmeta::client::{Ids, Mount, MountError};
use hyperstor_fuse::{FuseFs, session, sys};
use hyperstor_proto::Code;
use std::io::{Read, Write};
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::rc::Rc;
use std::time::{Duration, Instant};

const USAGE: &str = "usage: mount.fuse.hsfs FILESYSTEM MOUNTPOINT [-o OPTIONS] [-f]";
const CONF: &str = "/etc/hyperstor/hsfs.conf";

struct Opts {
    source: String,
    fs: u128,
    /// The snapshot shown, by name (D510): a read-only mount.
    snapshot: Option<String>,
    target: PathBuf,
    meta: Vec<SocketAddr>,
    identity: Option<PathBuf>,
    host: String,
    /// Whose its ids are, if said (D590): never an owner's here (D593).
    ids: Ids,
    readonly: bool,
    depth: usize,
    /// How long to keep trying while the cluster can't be reached (D486).
    retry: Duration,
    foreground: bool,
}

/// What `retry=` waits out: the map service unreachable or without a
/// leader yet. Anything else (a bad certificate, a refusal) is final.
fn passing(e: &ClientError) -> bool {
    match e {
        ClientError::Rpc(RpcError::Io(_) | RpcError::Closed | RpcError::Timeout) => true,
        ClientError::Server { code, .. } => {
            matches!(code, Code::Unavailable | Code::NotLeader | Code::Busy)
        }
        _ => false,
    }
}

/// Between tries while the cluster can't be reached.
const RETRY_EVERY: Duration = Duration::from_secs(1);

fn fail(why: impl std::fmt::Display) -> ! {
    eprintln!("mount.fuse.hsfs: {why}");
    std::process::exit(1)
}

fn usage() -> ! {
    eprintln!("{USAGE}");
    std::process::exit(2)
}

fn fs_id(s: &str) -> Option<u128> {
    let hex = s.strip_prefix("fs-").unwrap_or(s);
    (hex.len() == 32)
        .then(|| u128::from_str_radix(hex, 16).ok())
        .flatten()
}

fn addrs(s: &str) -> Result<Vec<SocketAddr>, String> {
    let mut out = Vec::new();
    for a in s.split(['+', ',']).filter(|a| !a.is_empty()) {
        let found = a.to_socket_addrs().map_err(|e| format!("meta={a}: {e}"))?;
        out.extend(found.take(1));
    }
    if out.is_empty() {
        return Err("no map service address (meta=)".into());
    }
    Ok(out)
}

/// Applies one `key=value` option; `Err` for one it doesn't know.
fn apply(o: &mut Opts, opt: &str) -> Result<(), String> {
    let (k, v) = opt.split_once('=').unwrap_or((opt, ""));
    match k {
        "meta" => o.meta = addrs(v)?,
        "identity" => o.identity = Some(PathBuf::from(v)),
        "host" => o.host = v.to_string(),
        // The host is the tenant's own: its ids pass as they are (D590).
        "idmap" => match v {
            "passthrough" => o.ids = Ids::Passthrough,
            _ => return Err(format!("idmap={v}: passthrough")),
        },
        "ro" => o.readonly = true,
        "rw" => o.readonly = false,
        "depth" => {
            o.depth = v
                .parse()
                .ok()
                .filter(|d| (1..=64).contains(d))
                .ok_or(format!("depth={v}: 1 to 64"))?
        }
        "retry" => {
            o.retry = v
                .parse()
                .ok()
                .filter(|s| *s <= 3600)
                .map(Duration::from_secs)
                .ok_or(format!("retry={v}: seconds, 0 to 3600"))?
        }
        "defaults" | "auto" | "noauto" | "_netdev" | "nofail" | "comment" => {}
        "atime" | "noatime" | "relatime" | "norelatime" | "strictatime" | "diratime"
        | "nodiratime" | "lazytime" | "nolazytime" => {}
        "suid" | "nosuid" | "dev" | "nodev" | "exec" | "noexec" | "async" | "sync" => {}
        k if k.starts_with("x-") => {}
        _ => return Err(format!("unknown option {opt}")),
    }
    Ok(())
}

fn parse() -> Opts {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut pos = Vec::new();
    let mut given = Vec::new();
    let mut foreground = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-o" => {
                i += 1;
                given.extend(
                    args.get(i)
                        .unwrap_or_else(|| usage())
                        .split(',')
                        .map(String::from),
                );
            }
            "-f" => foreground = true,
            // mount(8)'s: no mtab, sloppy, verbose.
            "-n" | "-s" | "-v" => {}
            "-h" | "--help" => {
                println!("{USAGE}");
                std::process::exit(0)
            }
            a if a.starts_with('-') => usage(),
            a => pos.push(a.to_string()),
        }
        i += 1;
    }
    let [source, target] = <[String; 2]>::try_from(pos).unwrap_or_else(|_| usage());
    let (id, snapshot) = match source.split_once('@') {
        Some((id, s)) if !s.is_empty() => (id, Some(s.to_string())),
        Some(_) => fail(format!("{source}: a snapshot is named FILESYSTEM@SNAPSHOT")),
        None => (source.as_str(), None),
    };
    let fs = fs_id(id).unwrap_or_else(|| {
        fail(format!(
            "{source}: a filesystem's id (32 hex digits); `hsfs mount NAME PATH` finds it by name"
        ))
    });
    let mut o = Opts {
        source: source.clone(),
        fs,
        snapshot,
        target: PathBuf::from(target),
        meta: Vec::new(),
        identity: None,
        host: Client::this_host(),
        ids: Ids::Unsaid,
        readonly: false,
        depth: session::Config::default().depth,
        retry: Duration::from_secs(60),
        foreground,
    };
    if let Ok(conf) = std::fs::read_to_string(CONF) {
        for l in conf.lines().map(str::trim) {
            if l.is_empty() || l.starts_with('#') {
                continue;
            }
            apply(&mut o, l).unwrap_or_else(|e| fail(format!("{CONF}: {e}")));
        }
    }
    for opt in given.iter().filter(|g| !g.is_empty()) {
        apply(&mut o, opt).unwrap_or_else(|e| fail(e));
    }
    if o.meta.is_empty() {
        fail(format!("no map service address: meta= in {CONF} or -o"));
    }
    // A snapshot never changes (D510).
    if o.snapshot.is_some() {
        if given.iter().any(|g| g == "rw") {
            fail("a snapshot is mounted read only");
        }
        o.readonly = true;
    }
    o
}

/// Mounts and serves until unmounted; `ready` once the mount serves.
fn run(o: &Opts, ready: impl FnOnce() + 'static) -> Result<(), String> {
    if let Some(dir) = &o.identity {
        hyperstor_client::load_process_identity(dir, &["host", "node", "api"])
            .map_err(|e| format!("identity {}: {e}", dir.display()))?;
        hyperstor_client::follow_process_identity(
            "mount.fuse.hsfs",
            hyperstor_client::IDENTITY_EVERY,
        );
    }
    let (meta, fs, ro, host) = (o.meta.clone(), o.fs, o.readonly, o.host.clone());
    let snapshot = o.snapshot.clone();
    let (source, target, depth) = (o.source.clone(), o.target.clone(), o.depth);
    let retry = o.retry;
    let ids = o.ids.clone();
    hyperstor_reactor::block_on(async move {
        // Until the deadline, what can pass is tried again: at boot, the
        // map service and the metadata server may be starting (D486).
        let until = Instant::now() + retry;
        let client = loop {
            match Client::connect_members(meta.clone(), std::process::id() as u64).await {
                Ok(c) => break c,
                Err(e) if passing(&e) && Instant::now() < until => {
                    hyperstor_reactor::time::sleep(RETRY_EVERY).await
                }
                Err(e) => return Err(format!("map service: {e}")),
            }
        };
        client.set_host(&host);
        // A metadata server just started is listed within seconds: wait
        // for it at least that long, whatever retry= says.
        let listed_by = until.max(Instant::now() + Duration::from_secs(30));
        let mount = loop {
            if client.map().fsmeta.is_empty() {
                if Instant::now() > listed_by {
                    return Err("no metadata server is listed in the cluster map".to_string());
                }
                hyperstor_reactor::time::sleep(Duration::from_millis(500)).await;
                let _ = client.refresh_map().await;
                continue;
            }
            match Mount::mount_as(client.clone(), fs, ro, false, 0, &ids).await {
                Ok(m) => break m,
                Err(MountError::Unreachable(_)) if Instant::now() < until => {
                    hyperstor_reactor::time::sleep(RETRY_EVERY).await;
                    let _ = client.refresh_map().await;
                }
                Err(MountError::Refused(Errno::Acces)) if ids == Ids::Unsaid => {
                    return Err(format!(
                        "filesystem {fs:032x}: permission denied (if it has idmap=required, a host of the tenant's own mounts with -o idmap=passthrough)"
                    ));
                }
                Err(e) => return Err(format!("filesystem {fs:032x}: {e}")),
            }
        };
        let mount = match &snapshot {
            Some(s) => match mount.into_snapshot(s.as_bytes()).await {
                Ok(m) => m,
                // The session made for it is left to expire.
                Err(e) => return Err(format!("filesystem {fs:032x} snapshot {s}: {e:?}")),
            },
            None => mount,
        };
        let mount = Rc::new(mount);
        hyperstor_reactor::spawn(mount.clone().keep_alive());
        let dev = sys::open_dev().map_err(|e| format!("/dev/fuse: {e}"))?;
        use std::os::fd::AsRawFd;
        let shown = format!("hsfs:{source}");
        if let Err(e) = sys::mount(&shown, &target, dev.as_raw_fd(), ro) {
            let _ = mount.unmount().await;
            return Err(format!("mounting at {}: {e}", target.display()));
        }
        let ffs = Rc::new(FuseFs::new(mount.clone(), Default::default()));
        hyperstor_reactor::spawn(FuseFs::watch_rollbacks(Rc::downgrade(&ffs)));
        let cfg = session::Config {
            depth,
            ..Default::default()
        };
        let r = session::serve(ffs, &dev, cfg, ready).await;
        if r.is_err() {
            let _ = sys::unmount(&target, true);
        }
        let _ = mount.unmount().await;
        r
    })
}

fn main() {
    let o = parse();
    if !sys::is_root() {
        fail("mounts are made by root (D485)");
    }
    // FUSE over io_uring, the only way the mount is served (D470), is
    // turned on where it is off (D484).
    match sys::uring_enabled() {
        Some(true) => {}
        Some(false) => sys::enable_uring()
            .unwrap_or_else(|e| fail(format!("turning on the fuse module's enable_uring: {e}"))),
        None => fail(
            "this kernel has no FUSE over io_uring (Linux 6.14 or later, with the fuse module)",
        ),
    }
    if o.foreground {
        if let Err(e) = run(&o, || {}) {
            fail(e)
        }
        return;
    }
    // In the background, once it serves: mount(8) waits for the parent,
    // which waits for the child to say so.
    let (r, w) = sys::pipe().unwrap_or_else(|e| fail(format!("pipe: {e}")));
    match sys::fork().unwrap_or_else(|e| fail(format!("fork: {e}"))) {
        0 => {
            drop(r);
            let _ = sys::null_stdio(&[0, 1]);
            let w = Rc::new(std::cell::RefCell::new(Some(std::fs::File::from(w))));
            let w2 = w.clone();
            let res = run(&o, move || {
                if let Some(mut f) = w2.borrow_mut().take() {
                    let _ = f.write_all(b"ok\n");
                }
                // Serving: what it would say later has no one to read it.
                let _ = sys::null_stdio(&[2]);
            });
            if let Err(e) = res {
                // The parent says it, once; after serving, no one listens.
                if let Some(mut f) = w.borrow_mut().take() {
                    let _ = writeln!(f, "{}: {e}", o.target.display());
                }
                std::process::exit(1)
            }
        }
        _ => {
            drop(w);
            let mut said = String::new();
            let _ = std::fs::File::from(r).read_to_string(&mut said);
            match said.lines().next() {
                Some("ok") => {}
                Some(e) => fail(e),
                None => fail("the mount's process ended before it served"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts() -> Opts {
        Opts {
            source: String::new(),
            fs: 0,
            snapshot: None,
            target: PathBuf::new(),
            meta: Vec::new(),
            identity: None,
            host: String::new(),
            ids: Ids::Unsaid,
            readonly: false,
            depth: 2,
            retry: Duration::from_secs(60),
            foreground: false,
        }
    }

    /// D486: `retry=` in seconds, up to an hour; `0` tries once.
    #[test]
    fn retry_is_seconds_up_to_an_hour() {
        let mut o = opts();
        apply(&mut o, "retry=0").unwrap();
        assert_eq!(o.retry, Duration::ZERO);
        apply(&mut o, "retry=3600").unwrap();
        assert_eq!(o.retry, Duration::from_secs(3600));
        for bad in ["retry=3601", "retry=-1", "retry=1m", "retry="] {
            assert!(apply(&mut o, bad).is_err(), "{bad}");
        }
        assert_eq!(o.retry, Duration::from_secs(3600));
    }

    /// What can pass is retried; refusals and bad answers are not.
    #[test]
    fn only_what_can_pass_is_retried() {
        let server = |code| ClientError::Server {
            code,
            detail: String::new(),
        };
        for e in [
            ClientError::Rpc(RpcError::Io("refused".into())),
            ClientError::Rpc(RpcError::Closed),
            ClientError::Rpc(RpcError::Timeout),
            server(Code::Unavailable),
            server(Code::NotLeader),
            server(Code::Busy),
        ] {
            assert!(passing(&e), "{e}");
        }
        for e in [
            ClientError::Rpc(RpcError::Protocol("bad frame".into())),
            server(Code::Denied),
            server(Code::NotFound),
            server(Code::Invalid),
        ] {
            assert!(!passing(&e), "{e}");
        }
    }
}
