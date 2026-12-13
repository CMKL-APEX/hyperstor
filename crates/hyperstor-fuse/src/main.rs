//! `hyperstor-fuse FILESYSTEM MOUNTPOINT [-o OPTIONS] [-f]`, installed as
//! `/sbin/mount.fuse.hsfs` too (cargo names no binary with dots): mounts an
//! hsfs filesystem through FUSE over io_uring (H2d; 29-hsfs.md §32.10;
//! D361, D470, D484, D485). `mount -t fuse.hsfs` and `/etc/fstab` lines
//! run it, as `SOURCE TARGET -o OPTIONS` (G64).
//!
//! FILESYSTEM is the filesystem's id, as `hsfs list` shows it (32 hex
//! digits, `fs-` before them allowed); `hsfs mount NAME PATH` finds it
//! by name. Root only (D485). It returns once the mount serves, and keeps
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
//! - `ro`, `rw`; `depth=N`: entries per CPU's queue (2).
//! - Ignored: `defaults`, `auto`, `noauto`, `_netdev`, `nofail`, `x-*`,
//!   `comment=`, and the access-time, `suid`, `dev` and `exec` options
//!   (every mount is `nosuid`, `nodev`).

use hyperstor_client::Client;
use hyperstor_fsmeta::client::Mount;
use hyperstor_fuse::{FuseFs, session, sys};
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
    target: PathBuf,
    meta: Vec<SocketAddr>,
    identity: Option<PathBuf>,
    host: String,
    readonly: bool,
    depth: usize,
    foreground: bool,
}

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
        "ro" => o.readonly = true,
        "rw" => o.readonly = false,
        "depth" => {
            o.depth = v
                .parse()
                .ok()
                .filter(|d| (1..=64).contains(d))
                .ok_or(format!("depth={v}: 1 to 64"))?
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
    let fs = fs_id(&source).unwrap_or_else(|| {
        fail(format!(
            "{source}: a filesystem's id (32 hex digits); `hsfs mount NAME PATH` finds it by name"
        ))
    });
    let mut o = Opts {
        source,
        fs,
        target: PathBuf::from(target),
        meta: Vec::new(),
        identity: None,
        host: Client::this_host(),
        readonly: false,
        depth: session::Config::default().depth,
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
    let (source, target, depth) = (o.source.clone(), o.target.clone(), o.depth);
    hyperstor_reactor::block_on(async move {
        let client = Client::connect_members(meta, std::process::id() as u64)
            .await
            .map_err(|e| format!("map service: {e}"))?;
        client.set_host(&host);
        let until = Instant::now() + Duration::from_secs(30);
        while client.map().fsmeta.is_empty() {
            if Instant::now() > until {
                return Err("no metadata server is listed in the cluster map".to_string());
            }
            hyperstor_reactor::time::sleep(Duration::from_millis(500)).await;
            let _ = client.refresh_map().await;
        }
        let mount = Mount::mount(client, fs, ro)
            .await
            .map_err(|e| format!("filesystem {fs:032x}: {e}"))?;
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
                if let Some(mut f) = w.borrow_mut().take() {
                    let _ = writeln!(f, "{e}");
                }
                eprintln!("mount.fuse.hsfs: {}: {e}", o.target.display());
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
