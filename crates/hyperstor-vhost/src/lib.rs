//! `hyperstor-vhost` serves the volumes attached on this node to its VMs
//! over vhost-user-blk (11-frontends.md §11.1, 04-decisions.md D1, D26, D116).
//!
//! The first reactor runs a client of the cluster, a control socket
//! (D117) through which glidex attaches and detaches volumes, and a
//! vhost-user socket per attached volume, `<dir>/<volume id>.sock`, which
//! the hypervisor connects to (and reconnects to after either side
//! restarts). There is a reactor per NUMA node, each pinned to one CPU
//! (D290, [`reactors`]); a disk runs whole on one of them, that of the
//! node its guest's memory is bound to (D291, D292): its connection and
//! its lease move there when the hypervisor's memory table comes. Each
//! queue of a connected disk is a task on that reactor.
//!
//! Stopping the service leaves its volumes attached (04-decisions.md D143):
//! `<dir>/state.json` names them and the instance that held them, and the
//! next start takes them back from that instance, which the hypervisors
//! then reconnect to. A volume another client took meanwhile is dropped.
//!
//! Filesystems are served to VMs too, over virtio-fs (H2e, [`vfs`]): each
//! `fs_attach` is a mount of its own, for one VM, with its socket
//! `<dir>/fs-<name>.sock` (D487). The state file names them, and the next
//! start mounts them again, its file handles opened again from what they
//! carry (D488).

pub mod blk;
pub mod budget;
pub mod control;
pub mod device;
pub mod errors;
pub mod inflight;
pub mod metrics;
pub mod numa;
pub mod reactors;
pub mod vfs;

use control::{Reply, Request, Take};
use device::Disk;
use hyperstor_client::{Client, ClientError};
use hyperstor_fsmeta::client::Ids;
use hyperstor_fuse::nodeid::{Key, NodeIds};
use hyperstor_reactor::fd;
use reactors::Reactors;
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::rc::Rc;

pub struct Options {
    /// The map service's members.
    pub meta: Vec<SocketAddr>,
    /// Where the metrics are served (#809); None: nowhere.
    pub metrics: Option<SocketAddr>,
    /// Where the control and disk sockets go.
    pub dir: PathBuf,
    /// Users allowed on the control socket and the disks' sockets besides
    /// root and our own.
    pub allow_uids: Vec<u32>,
    /// The group of the volumes a state file from before D355 names no
    /// user for: they go to the first allowed user and this group, as
    /// D144 gave every socket.
    pub group: Option<u32>,
    /// Queues each disk offers.
    pub queues: u16,
    /// How long a write refused for space is held before the guest sees
    /// an I/O error (04-decisions.md D183; 0: at once).
    pub hold_full: std::time::Duration,
    /// How long a request is held while the cluster can't serve it (no
    /// primary, no map service, nodes unreachable) before the guest sees
    /// an I/O error (D354; 0: the client's own tries only).
    pub hold_outage: std::time::Duration,
    /// How long a migration's target holds a guest's writes before its
    /// promotion, then fails them (D381; 0: at once).
    pub hold_standby: std::time::Duration,
    /// The data networks it reaches storage nodes on, in order
    /// (26-networks.md §29.5, D207); none: devices' addresses.
    pub networks: Vec<String>,
    /// The host it names to storage nodes, for realm bindings (`--host`,
    /// D259, D261); empty: none.
    pub host: String,
    /// The reactors' CPUs, one reactor each (`--cpus`, D290); None: the
    /// first CPU of each NUMA node with CPUs.
    pub cpus: Option<Vec<usize>>,
    /// How long a polled disk's queues stay polled after they were last
    /// busy (`--poll-us`, D293).
    pub poll: std::time::Duration,
}

/// The reactors' CPUs and nodes: `cpus` as given, or the first CPU of
/// each node; one reactor, not pinned, on a host that lists no nodes.
pub fn reactor_cpus(cpus: Option<&[usize]>, sys: &Path) -> Vec<(Option<usize>, Option<u32>)> {
    let nodes = numa::nodes(sys);
    let cpus = cpus.map_or_else(|| numa::default_cpus(&nodes), <[usize]>::to_vec);
    if cpus.is_empty() {
        return vec![(None, None)];
    }
    cpus.iter()
        .map(|&c| (Some(c), numa::node_of(&nodes, c)))
        .collect()
}

/// The control socket's path in `dir`.
pub fn control_path(dir: &Path) -> PathBuf {
    dir.join("control.sock")
}

/// The state file's path in `dir`.
pub fn state_path(dir: &Path) -> PathBuf {
    dir.join("state.json")
}

/// Who a volume's socket is for (D355): the user who attached it, or the
/// one root named with `for`. Its socket has that user's group; `gid`
/// None keeps the service's own (root's volumes, and the service user's).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Owner {
    pub uid: u32,
    pub gid: Option<u32>,
}

/// What survives a restart (D143): the instance that held the volumes,
/// and each volume with its serial and lease.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct State {
    pub instance: u64,
    /// Each disk: its volume, serial, the identity of its lease (D150; 0
    /// in a file written before identities, whose leases have the
    /// instance as their identity), its label (D153), whether its
    /// rings are polled (D293) and who it is for (D355; None in a file
    /// written before).
    pub disks: Vec<(u128, String, u64, String, bool, Option<Owner>)>,
    /// The filesystems' mounts (H2e, D488).
    pub filesystems: Vec<FsState>,
}

/// A filesystem's mount, as the state file names it (D488).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FsState {
    pub name: String,
    pub filesystem: u128,
    pub readonly: bool,
    pub owner: Owner,
    /// Whose its VM's uids and gids are (D590).
    pub ids: Ids,
    /// What its node ids are encrypted under (D594), for a mapped mount:
    /// they outlive this process in the guest.
    pub key: Option<Key>,
    /// The number the process serving it put in its file handles: the
    /// next takes the one after.
    pub epoch: u16,
    /// Its session at the metadata servers, which the next process
    /// resumes, its locks and opens kept (D499); 0 for none.
    pub session: u64,
    /// The filesystem's children served with it on its device (D551), in
    /// their slots' order: the next process serves the same, whatever
    /// was made or destroyed since, as the guest holds their node ids.
    pub children: Vec<FsChild>,
}

/// A child of a filesystem served on its device (D551).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FsChild {
    pub filesystem: u128,
    /// Its name below the filesystem: where it is mounted (`a`, `a/b`).
    pub path: String,
    /// Its session, as [`FsState::session`]; 0 while not mounted.
    pub session: u64,
}

/// The epoch after `e`, never 0 (which names none, D488).
pub fn next_epoch(e: u16) -> u16 {
    e.wrapping_add(1).max(1)
}

impl State {
    pub fn to_json(&self) -> String {
        let disks: Vec<serde_json::Value> = self
            .disks
            .iter()
            .map(|(v, s, l, label, poll, owner)| {
                let mut d = serde_json::json!({
                    "volume": format!("{v:032x}"),
                    "serial": s,
                    "lease": format!("{l:016x}"),
                    "label": label,
                    "poll": poll,
                });
                if let Some(o) = owner {
                    d["uid"] = o.uid.into();
                    d["gid"] = o.gid.into();
                }
                d
            })
            .collect();
        // Mapped mounts under a name of their own (D594): a service from
        // before them would mount one with every id as it is.
        let list = |mapped: bool| -> Vec<serde_json::Value> {
            let of = self
                .filesystems
                .iter()
                .filter(|f| f.key.is_some() == mapped);
            of.map(|f| {
                let mut j = serde_json::json!({
                    "name": f.name,
                    "filesystem": format!("{:032x}", f.filesystem),
                    "readonly": f.readonly,
                    "uid": f.owner.uid,
                    "gid": f.owner.gid,
                    "epoch": f.epoch,
                    "session": format!("{:016x}", f.session),
                });
                if f.ids != Ids::Unsaid {
                    j["ids"] = control::ids_json(&f.ids);
                }
                if let Some(k) = &f.key {
                    let hex: String = k.0.iter().map(|b| format!("{b:02x}")).collect();
                    j["node_key"] = format!("{NODE_CIPHER}:{hex}").into();
                }
                // Left out when none, as in a file from before D551.
                if !f.children.is_empty() {
                    j["children"] = f
                        .children
                        .iter()
                        .map(|c| {
                            serde_json::json!({
                                "filesystem": format!("{:032x}", c.filesystem),
                                "path": c.path,
                                "session": format!("{:016x}", c.session),
                            })
                        })
                        .collect();
                }
                j
            })
            .collect()
        };
        serde_json::json!({
            "instance": format!("{:016x}", self.instance),
            "disks": disks,
            "filesystems": list(false),
            "mapped_filesystems": list(true),
        })
        .to_string()
    }

    pub fn parse(text: &str) -> Result<State, String> {
        let v: serde_json::Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let hex = |v: &serde_json::Value, what: &str| {
            v.as_str()
                .ok_or_else(|| format!("no {what}"))
                .map(str::to_string)
        };
        let instance = u64::from_str_radix(&hex(&v["instance"], "instance")?, 16)
            .map_err(|e| format!("instance: {e}"))?;
        let mut disks = Vec::new();
        for d in v["disks"].as_array().ok_or("no disks")? {
            let volume = u128::from_str_radix(&hex(&d["volume"], "volume")?, 16)
                .map_err(|e| format!("volume: {e}"))?;
            let lease = match d["lease"].as_str() {
                Some(l) => u64::from_str_radix(l, 16).map_err(|e| format!("lease: {e}"))?,
                None => 0,
            };
            let label = d["label"].as_str().unwrap_or("vhost").to_string();
            let poll = d["poll"].as_bool().unwrap_or(false);
            let id = |what: &str| match &d[what] {
                serde_json::Value::Null => Ok(None),
                v => v
                    .as_u64()
                    .and_then(|n| u32::try_from(n).ok())
                    .map(Some)
                    .ok_or_else(|| format!("{what}: {v}")),
            };
            let owner = match (id("uid")?, id("gid")?) {
                (Some(uid), gid) => Some(Owner { uid, gid }),
                (None, _) => None,
            };
            disks.push((
                volume,
                hex(&d["serial"], "serial")?,
                lease,
                label,
                poll,
                owner,
            ));
        }
        let mut filesystems = Vec::new();
        // None in a file from before H2e.
        let both = [&v["filesystems"], &v["mapped_filesystems"]];
        for f in both.into_iter().filter_map(|l| l.as_array()).flatten() {
            let name = hex(&f["name"], "name")?;
            if !control::fs_name_ok(&name) {
                return Err(format!("filesystem mount name {name:?}"));
            }
            let filesystem = u128::from_str_radix(&hex(&f["filesystem"], "filesystem")?, 16)
                .map_err(|e| format!("filesystem: {e}"))?;
            let num = |what: &str| {
                f[what]
                    .as_u64()
                    .ok_or_else(|| format!("filesystem mount {name}: {what}"))
            };
            let uid = u32::try_from(num("uid")?).map_err(|e| format!("uid: {e}"))?;
            let gid = match &f["gid"] {
                serde_json::Value::Null => None,
                g => Some(
                    g.as_u64()
                        .and_then(|g| u32::try_from(g).ok())
                        .ok_or_else(|| format!("filesystem mount {name}: gid"))?,
                ),
            };
            let epoch = u16::try_from(num("epoch")?).map_err(|e| format!("epoch: {e}"))?;
            // Absent in state written before D499.
            let session = match &f["session"] {
                serde_json::Value::Null => 0,
                v => v
                    .as_str()
                    .and_then(|v| u64::from_str_radix(v, 16).ok())
                    .ok_or_else(|| format!("filesystem mount {name}: session"))?,
            };
            let mut children = Vec::new();
            for c in f["children"].as_array().into_iter().flatten() {
                let bad = || format!("filesystem mount {name}: a child");
                let id = |v: &serde_json::Value| v.as_str().map(str::to_string).ok_or_else(bad);
                children.push(FsChild {
                    filesystem: u128::from_str_radix(&id(&c["filesystem"])?, 16)
                        .map_err(|_| bad())?,
                    path: id(&c["path"])?,
                    session: u64::from_str_radix(&id(&c["session"])?, 16).map_err(|_| bad())?,
                });
            }
            let ids =
                control::ids(f.get("ids")).map_err(|e| format!("filesystem mount {name}: {e}"))?;
            let key = match &f["node_key"] {
                serde_json::Value::Null => None,
                k => Some(
                    k.as_str()
                        .and_then(node_key)
                        .ok_or_else(|| format!("filesystem mount {name}: node_key"))?,
                ),
            };
            // One without the other would serve plain ids to a guest that
            // may make them up.
            if matches!(ids, Ids::Owner { .. }) != key.is_some() {
                return Err(format!(
                    "filesystem mount {name}: an owner and a node_key go together"
                ));
            }
            filesystems.push(FsState {
                name,
                ids,
                key,
                filesystem,
                readonly: f["readonly"].as_bool().unwrap_or(false),
                owner: Owner { uid, gid },
                epoch,
                session,
                children,
            });
        }
        Ok(State {
            instance,
            disks,
            filesystems,
        })
    }
}

/// The cipher of a mapped mount's node ids (D594), named with its key so
/// that another may follow.
const NODE_CIPHER: &str = "ff1";

/// The key a state file has as `ff1:<64 hex digits>`.
fn node_key(s: &str) -> Option<Key> {
    let hex = s.strip_prefix(NODE_CIPHER)?.strip_prefix(':')?;
    if hex.len() != 64 || !hex.is_ascii() {
        return None;
    }
    let mut k = [0; 32];
    for (i, b) in k.iter_mut().enumerate() {
        *b = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(Key(k))
}

/// A disk socket's path in `dir`.
pub fn disk_path(dir: &Path, volume: u128) -> PathBuf {
    dir.join(format!("{volume:032x}.sock"))
}

/// A filesystem mount's socket path in `dir` (D487).
pub fn fs_path(dir: &Path, name: &str) -> PathBuf {
    dir.join(format!("fs-{name}.sock"))
}

/// A filesystem's mount served here (H2e, D487).
struct ServedFs {
    filesystem: u128,
    readonly: bool,
    owner: Owner,
    ids: Ids,
    key: Option<Key>,
    /// The number in its file handles (D488).
    epoch: u16,
    /// Its session (D499), once mounted.
    session: Rc<Cell<u64>>,
    /// Its children served with it (D551), once mounted.
    children: Rc<RefCell<Vec<FsChild>>>,
    /// The reactor its mount is on; it stays there.
    home: usize,
    /// Mounted: false while a restart is still mounting it again, its
    /// socket listening meanwhile.
    mounted: Rc<Cell<bool>>,
    socket: PathBuf,
    listener: UnixListener,
    conn: Rc<RefCell<Option<UnixStream>>>,
    stopping: Rc<Cell<bool>>,
    task: hyperstor_reactor::JoinHandle<()>,
}

/// The code and message a failed mount answers with.
fn mount_refused(
    filesystem: u128,
    ids: &Ids,
    e: &hyperstor_fsmeta::client::MountError,
) -> (&'static str, String) {
    use hyperstor_fsmeta::Errno;
    use hyperstor_fsmeta::client::MountError;
    let code = match e {
        MountError::Refused(Errno::NoEnt) => "not_found",
        MountError::Refused(Errno::Acces | Errno::Perm) => "denied",
        // What the metadata server couldn't ask or read now: an election,
        // say, mustn't drop a VM's mount after a restart.
        MountError::Refused(Errno::Io | Errno::Again) => "unavailable",
        MountError::Refused(_) => "invalid",
        MountError::Unreachable(_) => "unavailable",
    };
    let hint = match (code, ids) {
        ("denied", Ids::Unsaid) => {
            " (if it has idmap=required, the attach must name its VM's owner or passthrough)"
        }
        ("denied", Ids::Owner { .. }) => " (an owner or a shared group it can't mount with?)",
        _ => "",
    };
    (code, format!("filesystem {filesystem:032x}: {e}{hint}"))
}

struct Served {
    /// The reactor that holds the disk and its lease (D291).
    home: Rc<Cell<usize>>,
    serial: String,
    /// Its lease's identity and label, for the state file (D150, D153).
    lease: u64,
    label: String,
    /// Its rings are polled while busy (D293).
    poll: bool,
    /// Who its socket is for (D355).
    owner: Owner,
    /// Attached as a delegate waiting for promotion, a live migration's
    /// target (D350): not in the state file, since it holds no lease.
    delegate: Rc<Cell<bool>>,
    socket: PathBuf,
    listener: UnixListener,
    /// The connected frontend, if any, to cut off at detach.
    conn: Rc<RefCell<Option<UnixStream>>>,
    stopping: Rc<Cell<bool>>,
    task: hyperstor_reactor::JoinHandle<()>,
}

/// Why an `attach` was refused: held (by whom, D153), or another code.
enum Refused {
    Held { message: String, holder: String },
    Other(&'static str, String),
}

impl From<(&'static str, String)> for Refused {
    fn from((code, msg): (&'static str, String)) -> Self {
        Refused::Other(code, msg)
    }
}

struct Service {
    opts: Options,
    client: Rc<Client>,
    disks: RefCell<BTreeMap<u128, Served>>,
    /// Filesystems' mounts, by name (H2e, D487).
    filesystems: RefCell<BTreeMap<String, ServedFs>>,
    /// Volumes a restart is still taking back (I507): kept in the state
    /// file and listed, their sockets listening, until taken or given up.
    pending: RefCell<BTreeMap<u128, Pending>>,
    reactors: Reactors,
    /// Connections each reactor serves, for placing the next (D292).
    load: RefCell<Vec<usize>>,
}

/// A volume a restart is still taking back (I507), as the state file
/// names it; `cancel` is set by a forced detach.
struct Pending {
    serial: String,
    lease: u64,
    label: String,
    poll: bool,
    owner: Owner,
    cancel: Rc<Cell<bool>>,
}

/// How long a start waits for its volumes to be taken back before it
/// answers on its control socket; the rest go on in the background (I507).
const TAKE_BACK_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// How often a take-back that failed for a passing reason is tried again.
const TAKE_BACK_RETRY: std::time::Duration = std::time::Duration::from_secs(5);

/// Whether a take-back that failed may succeed if tried again (I507): the
/// cluster can't serve the volume yet (no map leader, a node without its
/// map lease, no primary, a connection lost), as against a volume gone or
/// held by someone else.
fn passing(e: &ClientError) -> bool {
    use hyperstor_proto::Code;
    match e {
        ClientError::Rpc(_)
        | ClientError::NoPrimary(..)
        | ClientError::Exhausted(..)
        | ClientError::OldPeer { .. } => true,
        ClientError::Server { code, .. } => matches!(
            code,
            Code::Unavailable
                | Code::StaleMap
                | Code::NotPrimary
                | Code::NotLeader
                | Code::Busy
                | Code::Io
        ),
        _ => false,
    }
}

/// A disk on the reactor this runs on, around its attached volume.
fn new_disk(
    volume: Rc<hyperstor_client::volume::Attached>,
    serial: String,
    queues: u16,
    (hold, hold_outage): (std::time::Duration, std::time::Duration),
    poll: bool,
) -> Rc<Disk> {
    let id = volume.volume().id;
    Rc::new(Disk {
        errors: errors::of(id),
        holds: metrics::of(id),
        volume,
        serial,
        queues,
        poll,
        locks: Default::default(),
        hold,
        hold_outage,
        held: Default::default(),
        stalled: Default::default(),
        hold_now: Default::default(),
    })
}

/// Runs the service on this thread until `stop` receives (or is dropped),
/// then detaches every volume. Calls `ready` once the control socket
/// listens.
pub fn serve(
    opts: Options,
    ready: impl FnOnce(&Path) + 'static,
    stop: std::sync::mpsc::Receiver<()>,
) -> Result<(), String> {
    // A volume's socket must fit a Unix socket's path (107 bytes).
    device::set_poll_window(opts.poll);
    let longest = disk_path(&opts.dir, u128::MAX);
    if longest.as_os_str().len() > 107 {
        return Err(format!(
            "{}: too long for the volumes' sockets (a socket's path is at most 107 bytes)",
            opts.dir.display()
        ));
    }
    std::fs::create_dir_all(&opts.dir).map_err(|e| format!("{}: {e}", opts.dir.display()))?;
    // Anyone may pass through to a socket they know the name of; only
    // this service lists them (D355). Never given to another group:
    // systemd would then reset what is in it at the next start (G60).
    std::fs::set_permissions(&opts.dir, std::fs::Permissions::from_mode(0o711))
        .map_err(|e| format!("{}: {e}", opts.dir.display()))?;
    let previous = match std::fs::read_to_string(state_path(&opts.dir)) {
        Ok(t) => State::parse(&t)
            .map_err(|e| {
                eprintln!(
                    "hyperstor-vhost: {}: {e}; ignored",
                    state_path(&opts.dir).display()
                )
            })
            .ok(),
        Err(_) => None,
    };
    let path = control_path(&opts.dir);
    // Every allowed user reaches it; they share no group, so its uid
    // check is the gate (D355).
    let listener = bind_shared(&path, 0o666, None)?;
    if let Some(a) = opts.metrics {
        metrics::serve(a);
    }
    let (tx, mut rx) = hyperstor_reactor::chan::channel::<()>();
    std::thread::spawn(move || {
        let _ = stop.recv();
        let _ = tx.send(());
    });
    let cpus = reactor_cpus(opts.cpus.as_deref(), Path::new(numa::SYS_NODES));
    hyperstor_reactor::block_on(async move {
        let id = instance_id();
        let client = Client::connect_members(opts.meta.clone(), id)
            .await
            .map_err(|e| format!("map service: {e}"))?;
        client.set_networks(opts.networks.clone());
        client.set_host(&opts.host);
        let spec = reactors::ClientSpec {
            meta: opts.meta.clone(),
            id,
            instance: client.instance,
            networks: opts.networks.clone(),
            host: opts.host.clone(),
        };
        let (reactors, jobs) = Reactors::start(&cpus, spec, client.clone());
        let _jobs = hyperstor_reactor::spawn(jobs);
        let listed: Vec<String> = reactors
            .all
            .iter()
            .map(|r| match (r.cpu, r.node) {
                (Some(c), Some(n)) => format!("CPU {c} (node {n})"),
                (Some(c), None) => format!("CPU {c}"),
                _ => "not pinned".into(),
            })
            .collect();
        eprintln!("hyperstor-vhost: reactors on {}", listed.join(", "));
        let n = reactors.all.len();
        let svc = Rc::new(Service {
            opts,
            client,
            disks: RefCell::new(BTreeMap::new()),
            filesystems: RefCell::new(BTreeMap::new()),
            pending: RefCell::new(BTreeMap::new()),
            reactors,
            load: RefCell::new(vec![0; n]),
        });
        // Take-backs still trying when the control socket answers.
        let mut background = Vec::new();
        // Before glidex can ask: the volumes the last instance had.
        if let Some(prev) = &previous {
            // Mounted again in the background, each socket listening from
            // now (D488).
            for f in prev.filesystems.clone() {
                svc.remount(f);
            }
        }
        if let Some(prev) = previous {
            // A file from before D355: D144's owner, the first allowed user
            // and the sockets' group.
            let before = Owner {
                // SAFETY: getuid has no preconditions.
                uid: (svc.opts.allow_uids.first().copied()).unwrap_or(unsafe { libc::getuid() }),
                gid: svc.opts.group,
            };
            // Every socket listens first, within a second of the start: a
            // hypervisor's connect then succeeds and its handshake waits
            // in the backlog until the volume is taken back. Cloud
            // Hypervisor tries to connect for only 60 s, then gives the
            // disk up for good (#525).
            let disks: Vec<_> = prev
                .disks
                .into_iter()
                .map(|(volume, serial, lease, label, poll, owner)| {
                    let owner = owner.unwrap_or(before);
                    let socket = disk_path(&svc.opts.dir, volume);
                    let early = bind_shared(&socket, 0o660, owner.gid)
                        .map_err(|e| eprintln!("hyperstor-vhost: volume {volume:032x}: {e}"))
                        .ok();
                    let old = if lease == 0 { prev.instance } else { lease };
                    (volume, serial, old, label, poll, owner, early)
                })
                .collect();
            for (volume, serial, old, label, poll, owner, _) in &disks {
                svc.pending.borrow_mut().insert(
                    *volume,
                    Pending {
                        serial: serial.clone(),
                        lease: *old,
                        label: label.clone(),
                        poll: *poll,
                        owner: *owner,
                        cancel: Rc::new(Cell::new(false)),
                    },
                );
            }
            // Together: one slow volume doesn't hold the others back.
            let left = Rc::new(Cell::new(disks.len()));
            let tasks: Vec<_> = disks
                .into_iter()
                .map(|(volume, serial, old, label, poll, owner, early)| {
                    let svc = svc.clone();
                    let left = left.clone();
                    hyperstor_reactor::spawn(async move {
                        let r = svc
                            .reclaim(volume, serial, old, &label, poll, owner, early)
                            .await;
                        match r {
                            Ok(()) => {
                                eprintln!("hyperstor-vhost: volume {volume:032x}: taken back")
                            }
                            Err(e) => {
                                eprintln!("hyperstor-vhost: volume {volume:032x}: dropped: {e}");
                                // Its hypervisor's connection is cut off with
                                // the listener; the socket goes too, unless
                                // a new attach (after a forced detach) has
                                // bound it again.
                                if !svc.disks.borrow().contains_key(&volume) {
                                    let _ = std::fs::remove_file(disk_path(&svc.opts.dir, volume));
                                }
                            }
                        }
                        svc.pending.borrow_mut().remove(&volume);
                        svc.save_state();
                        left.set(left.get() - 1);
                    })
                })
                .collect();
            // The control socket answers once they are all taken back, or
            // after TAKE_BACK_WAIT: those the cluster can't serve yet are
            // tried again in the background (I507), listed meanwhile.
            let t0 = std::time::Instant::now();
            while left.get() > 0 && t0.elapsed() < TAKE_BACK_WAIT {
                hyperstor_reactor::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            if left.get() > 0 {
                eprintln!(
                    "hyperstor-vhost: {} volume(s) not taken back yet; trying again in the background",
                    left.get()
                );
            }
            background = tasks;
        }
        svc.save_state();
        ready(&path);
        let _accept = hyperstor_reactor::spawn(accept_control(svc.clone(), listener));
        let _background = background;
        let _ = rx.recv().await;
        svc.refuse_connections();
        // What guests wrote is committed before the process goes; the
        // next one opens their files again (D488).
        svc.commit_filesystems().await;
        // The volumes stay attached for the next start (D143): their
        // leases lapse with this process, and the state file names them.
        let _ = std::fs::remove_file(&path);
        Ok(())
    })
}

/// This instance's id in the cluster (its leases and blocklist entry).
fn instance_id() -> u64 {
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    (t.as_nanos() as u64) ^ ((std::process::id() as u64) << 40)
}

/// Binds a socket at `path` that `group` can open from the moment it is
/// there: bound under a temporary name, given `mode` and the group, then
/// renamed over `path`. A hypervisor reconnecting after a restart finds the
/// old socket (refused) or the new one, never one it can't open: Cloud
/// Hypervisor gives up on EACCES and the guest loses its disk (glidex #584).
fn bind_shared(path: &Path, mode: u32, group: Option<u32>) -> Result<UnixListener, String> {
    let tmp = path.with_extension("part");
    let _ = std::fs::remove_file(&tmp);
    let listener = UnixListener::bind(&tmp).map_err(|e| format!("{}: {e}", tmp.display()))?;
    let shared = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(mode))
        .map_err(|e| format!("{}: {e}", tmp.display()))
        .and_then(|()| group.map_or(Ok(()), |g| chown_group(&tmp, g)))
        .and_then(|()| std::fs::rename(&tmp, path).map_err(|e| format!("{}: {e}", path.display())));
    if let Err(e) = shared {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    Ok(listener)
}

fn chown_group(path: &Path, gid: u32) -> Result<(), String> {
    std::os::unix::fs::chown(path, None, Some(gid)).map_err(|e| format!("{}: {e}", path.display()))
}

/// Writes `path` through `<path>.new`, created with mode 0600: the file is
/// never readable by the sockets' group, even while it is written.
fn write_private(path: &Path, text: &str) -> std::io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let tmp = path.with_extension("json.new");
    // One left by a crash keeps its mode through open; start afresh.
    let _ = std::fs::remove_file(&tmp);
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)
        .and_then(|mut f| f.write_all(text.as_bytes()))
        .and_then(|()| std::fs::rename(&tmp, path))
}

/// Whether `peer` may use the control socket (`allowed`: the users of
/// `--allow-uid`) or a disk's (`allowed`: the one it is for, D355): root,
/// the service's own user, or one of `allowed`. A socket's group alone
/// isn't enough: anyone in it could otherwise open the disk.
fn may_use(peer: Option<u32>, own: u32, allowed: &[u32]) -> bool {
    peer.is_some_and(|u| u == 0 || u == own || allowed.contains(&u))
}

/// Who a volume attached by `peer` (uid, gid) is for (D355): `peer`, or
/// the user root names with `for`, one of `allowed`. Root's volumes and
/// the service user's keep the service's group.
fn owner_for(
    peer: (u32, u32),
    own: u32,
    allowed: &[u32],
    named: Option<(u32, u32)>,
) -> Result<Owner, (&'static str, String)> {
    match named {
        Some(_) if peer.0 != 0 => Err(("denied", "only root attaches for another user".into())),
        Some((uid, _)) if !allowed.contains(&uid) => Err((
            "invalid",
            format!("uid {uid} may not use hyperstor-vhost (--allow-uid)"),
        )),
        Some((uid, gid)) => Ok(Owner {
            uid,
            gid: Some(gid),
        }),
        None if peer.0 == 0 || peer.0 == own => Ok(Owner {
            uid: peer.0,
            gid: None,
        }),
        None => Ok(Owner {
            uid: peer.0,
            gid: Some(peer.1),
        }),
    }
}

/// Why a volume attached here for one user isn't answered to another.
fn for_another(volume: u128) -> String {
    format!("volume {volume:032x} is attached here for another user")
}

/// The uid and gid at the other end of a Unix socket.
fn peer_cred(s: &UnixStream) -> Option<(u32, u32)> {
    let mut cred = libc::ucred {
        pid: 0,
        uid: 0,
        gid: 0,
    };
    let mut len = size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: getsockopt writes at most `len` bytes into `cred`, a local
    // of that size.
    let r = unsafe {
        libc::getsockopt(
            s.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&mut cred as *mut libc::ucred).cast(),
            &mut len,
        )
    };
    (r == 0).then_some((cred.uid, cred.gid))
}

async fn accept_control(svc: Rc<Service>, listener: UnixListener) {
    // SAFETY: getuid has no preconditions.
    let own = unsafe { libc::getuid() };
    loop {
        if fd::readable(listener.as_raw_fd()).await.is_err() {
            return;
        }
        let Ok((mut s, _)) = listener.accept() else {
            continue;
        };
        let peer = peer_cred(&s);
        let Some(peer) = peer.filter(|p| may_use(Some(p.0), own, &svc.opts.allow_uids)) else {
            let r = Reply::error(0, "denied", "this user may not use hyperstor-vhost");
            let _ = writeln!(s, "{}", r.line());
            continue;
        };
        hyperstor_reactor::spawn(control_conn(svc.clone(), s, peer));
    }
}

/// One control connection from `peer` (uid, gid): a request per line, a
/// reply per line.
async fn control_conn(svc: Rc<Service>, mut s: UnixStream, peer: (u32, u32)) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        if fd::readable(s.as_raw_fd()).await.is_err() {
            return;
        }
        let n = match s.read(&mut chunk) {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        buf.extend_from_slice(&chunk[..n]);
        if buf.len() > 64 << 10 {
            return;
        }
        while let Some(i) = buf.iter().position(|b| *b == b'\n') {
            let line: Vec<u8> = buf.drain(..=i).collect();
            let reply = match control::parse(&line[..line.len() - 1]) {
                Ok((id, req)) => svc.handle(id, req, peer).await,
                Err(e) => Reply::error(0, "invalid", &e),
            };
            if writeln!(s, "{}", reply.line()).is_err() {
                return;
            }
        }
    }
}

impl Service {
    async fn handle(self: &Rc<Self>, id: u64, req: Request, peer: (u32, u32)) -> Reply {
        match req {
            Request::Hello => Reply::ok(
                id,
                control::hello(
                    hyperstor_client::process_identity()
                        .map(|t| t.who.uri())
                        .as_deref(),
                ),
            ),
            Request::List => Reply::ok(
                id,
                control::list(self.list().await, self.list_filesystems().await),
            ),
            Request::FsAttach {
                filesystem,
                name,
                readonly,
                ids,
                user,
            } => {
                // SAFETY: getuid has no preconditions.
                let own = unsafe { libc::getuid() };
                let owner = match owner_for(peer, own, &self.opts.allow_uids, user) {
                    Ok(o) => o,
                    Err((code, msg)) => return Reply::error(id, code, &msg),
                };
                match self.fs_attach(filesystem, name, readonly, ids, owner).await {
                    Ok(v) => Reply::ok(id, v),
                    Err((code, msg)) => Reply::error(id, code, &msg),
                }
            }
            Request::FsDetach { name, force } => match self.fs_detach(&name, force).await {
                Ok(()) => Reply::ok(id, control::detached()),
                Err((code, msg)) => Reply::error(id, code, &msg),
            },
            Request::Attach {
                volume,
                serial,
                take,
                holder,
                poll,
                delegate,
                user,
            } => {
                // SAFETY: getuid has no preconditions.
                let own = unsafe { libc::getuid() };
                let owner = match owner_for(peer, own, &self.opts.allow_uids, user) {
                    Ok(o) => o,
                    Err((code, msg)) => return Reply::error(id, code, &msg),
                };
                let label = if holder.is_empty() {
                    "vhost".to_string()
                } else {
                    format!("vhost:{holder}")
                };
                let attached = match delegate {
                    Some(d) => {
                        self.attach_delegate(volume, serial, d, &label, poll, owner)
                            .await
                    }
                    None => self.attach(volume, serial, take, &label, poll, owner).await,
                };
                match attached {
                    Ok(v) => Reply::ok(id, v),
                    Err(Refused::Held { message, holder }) => Reply::held(id, &message, &holder),
                    Err(Refused::Other(code, msg)) => Reply::error(id, code, &msg),
                }
            }
            Request::Detach { volume, force } => match self.detach(volume, force).await {
                Ok(()) => Reply::ok(id, control::detached()),
                Err((code, msg)) => Reply::error(id, code, &msg),
            },
            Request::Delegate { volume } => match self.delegate(volume, None).await {
                Ok(d) => Reply::ok(id, control::delegated(d)),
                Err((code, msg)) => Reply::error(id, code, &msg),
            },
            Request::Undelegate { volume, delegate } => {
                match self.delegate(volume, Some(delegate)).await {
                    Ok(_) => Reply::ok(id, control::detached()),
                    Err((code, msg)) => Reply::error(id, code, &msg),
                }
            }
            Request::Promote { volume } => match self.promote(volume).await {
                Ok(fenced) => Reply::ok(id, control::promoted(&fenced)),
                Err((code, msg)) => Reply::error(id, code, &msg),
            },
        }
    }

    /// On the source of a migration (D350): adds a delegate to the lease
    /// of `volume`, attached here as its holder, and answers it; with
    /// `remove`, removes and fences that delegate instead.
    async fn delegate(
        &self,
        volume: u128,
        remove: Option<u64>,
    ) -> Result<u64, (&'static str, String)> {
        let Some(home) = self.disks.borrow().get(&volume).map(|d| d.home.get()) else {
            return Err((
                "not_attached",
                format!("volume {volume:032x} isn't attached here"),
            ));
        };
        self.reactors
            .run_on(home, move || async move {
                let Some(disk) = device::local_disk(volume) else {
                    return Err((
                        "not_attached",
                        format!("volume {volume:032x} isn't attached here"),
                    ));
                };
                let v = &disk.volume;
                if v.is_delegate() {
                    return Err((
                        "invalid",
                        format!(
                            "volume {volume:032x} is attached here as a delegate, not its holder"
                        ),
                    ));
                }
                let r = match remove {
                    Some(d) => v.remove_delegate(d).await.map(|()| d),
                    None => v.add_delegate().await,
                };
                r.map_err(|e| (control::error_code(&e), e.to_string()))
            })
            .await
            .unwrap_or_else(|| Err(("internal", "its reactor stopped".into())))
    }

    /// On a migration's target (D350): attaches `volume` as delegate
    /// `delegate` of its holder, standing by: its socket takes the
    /// receiving hypervisor, and it writes nothing until promoted. Checked
    /// first with the header's storage node, so a cluster that can't
    /// promote refuses before the copy starts (D352).
    async fn attach_delegate(
        self: &Rc<Self>,
        volume: u128,
        serial: String,
        delegate: u64,
        label: &str,
        poll: bool,
        owner: Owner,
    ) -> Result<control::Value, Refused> {
        let found = self
            .disks
            .borrow()
            .get(&volume)
            .map(|d| (d.socket.clone(), d.lease, d.delegate.get(), d.owner));
        if let Some((socket, lease, standing, was)) = found {
            if was != owner {
                return Err(Refused::Other("denied", for_another(volume)));
            }
            match self.status(volume).await {
                // A retry.
                Some((false, size, _)) if standing && lease == delegate => {
                    return Ok(control::attached(&socket, size));
                }
                Some((false, _, _)) => {
                    return Err(Refused::Other(
                        "invalid",
                        format!("volume {volume:032x} is attached here already"),
                    ));
                }
                _ => self.detach(volume, true).await.map_err(Refused::from)?,
            }
        }
        let fail = |e: ClientError| Refused::Other(control::error_code(&e), e.to_string());
        let att = self.client.delegate(volume, delegate).await.map_err(fail)?;
        att.set_standby().map_err(fail)?;
        att.set_standby_hold(self.opts.hold_standby);
        *att.label_mut() = hyperstor_client::cut_label(label);
        if let Err(e) = att.check_promote().await {
            att.detach().await.ok();
            return Err(fail(e));
        }
        self.open_disk(volume, serial, att, poll, owner, None)
            .await
            .map_err(Refused::from)
    }

    /// On a migration's target, at the switch (D351): promotes the
    /// delegate attached here to the volume's holder. Answers the
    /// identities being fenced in the background.
    async fn promote(&self, volume: u128) -> Result<Vec<u64>, (&'static str, String)> {
        let Some((home, delegate)) = self
            .disks
            .borrow()
            .get(&volume)
            .map(|d| (d.home.get(), d.delegate.clone()))
        else {
            return Err((
                "not_attached",
                format!("volume {volume:032x} isn't attached here"),
            ));
        };
        if !delegate.get() {
            // Promoted already: a retry.
            return Ok(Vec::new());
        }
        let fenced = self
            .reactors
            .run_on(home, move || async move {
                let Some(disk) = device::local_disk(volume) else {
                    return Err((
                        "not_attached",
                        format!("volume {volume:032x} isn't attached here"),
                    ));
                };
                let label = disk.volume.label();
                disk.volume
                    .promote(&label)
                    .await
                    .map_err(|e| (control::error_code(&e), e.to_string()))
            })
            .await
            .unwrap_or_else(|| Err(("internal", "its reactor stopped".into())))?;
        delegate.set(false);
        self.save_state();
        // Requests the guest made available before the switch, whose
        // notification went to the source, are taken now (#738).
        device::wake_rings(volume);
        Ok(fenced)
    }

    async fn list(&self) -> Vec<control::Listed> {
        let disks: Vec<(u128, PathBuf, bool, usize, bool, bool)> = self
            .disks
            .borrow()
            .iter()
            .map(|(id, d)| {
                (
                    *id,
                    d.socket.clone(),
                    d.conn.borrow().is_some(),
                    d.home.get(),
                    d.poll,
                    d.delegate.get(),
                )
            })
            .collect();
        let mut out = Vec::new();
        // Those still being taken back (I507), not served yet.
        for (volume, p) in self.pending.borrow().iter() {
            if self.disks.borrow().contains_key(volume) {
                continue;
            }
            out.push(control::Listed {
                volume: *volume,
                socket: disk_path(&self.opts.dir, *volume),
                size: 0,
                connected: false,
                lost: false,
                reactor: 0,
                node: None,
                poll: p.poll,
                delegate: false,
                taking_back: true,
                held: None,
                errors: Default::default(),
            });
        }
        for (volume, socket, connected, home, poll, delegate) in disks {
            // A reactor that doesn't answer (one held by a ring, I497)
            // doesn't hold the list: its disks show as lost.
            let (lost, size, held) = match hyperstor_reactor::time::timeout(
                LIST_WAIT,
                self.status(volume),
            )
            .await
            {
                Ok(s) => s.unwrap_or((true, 0, None)),
                Err(_) => {
                    eprintln!(
                        "hyperstor-vhost: volume {volume:032x}: its reactor {home} didn't answer \
                         in {} s; listed as lost",
                        LIST_WAIT.as_secs()
                    );
                    (true, 0, None)
                }
            };
            out.push(control::Listed {
                volume,
                socket,
                size,
                connected,
                lost,
                reactor: home,
                node: self.reactors.all[home].node,
                poll,
                delegate,
                taking_back: false,
                held,
                errors: errors::of(volume)
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone(),
            });
        }
        out
    }

    /// Whether `volume`'s lease is lost, its size, and its requests held
    /// now with what they wait on (#419), as the reactor holding it knows;
    /// None if it isn't attached.
    async fn status(&self, volume: u128) -> Option<(bool, u64, Option<control::Held>)> {
        let home = self.disks.borrow().get(&volume)?.home.get();
        self.reactors
            .run_on(home, move || async move {
                device::local_disk(volume).map(|d| {
                    let held = d.hold_now.borrow().clone().map(|h| control::Held {
                        requests: d.held.get() + d.stalled.get(),
                        kind: h.kind,
                        secs: h.since.elapsed().as_secs(),
                        cause: h.cause,
                    });
                    (d.volume.lost(), d.volume.volume().size, held)
                })
            })
            .await
            .flatten()
    }

    /// Writes the state file (D143): this instance and its volumes. A
    /// failure is reported, not fatal: only a restart needs the file.
    fn save_state(&self) {
        let state = State {
            instance: self.client.instance,
            disks: self
                .disks
                .borrow()
                .iter()
                // A delegate holds no lease to take back (D350).
                .filter(|(_, d)| !d.delegate.get())
                .map(|(v, d)| {
                    let (serial, label) = (d.serial.clone(), d.label.clone());
                    (*v, serial, d.lease, label, d.poll, Some(d.owner))
                })
                // Those still being taken back, as the last instance had
                // them, so a restart meanwhile doesn't forget them.
                .chain(
                    self.pending
                        .borrow()
                        .iter()
                        .filter(|(v, _)| !self.disks.borrow().contains_key(v))
                        .map(|(v, p)| {
                            (
                                *v,
                                p.serial.clone(),
                                p.lease,
                                p.label.clone(),
                                p.poll,
                                Some(p.owner),
                            )
                        }),
                )
                .collect(),
            filesystems: self
                .filesystems
                .borrow()
                .iter()
                .map(|(name, f)| FsState {
                    name: name.clone(),
                    filesystem: f.filesystem,
                    readonly: f.readonly,
                    owner: f.owner,
                    ids: f.ids.clone(),
                    key: f.key.clone(),
                    epoch: f.epoch,
                    session: f.session.get(),
                    children: f.children.borrow().clone(),
                })
                .collect(),
        };
        let path = state_path(&self.opts.dir);
        if let Err(e) = write_private(&path, &state.to_json()) {
            eprintln!("hyperstor-vhost: {}: {e}", path.display());
        }
    }

    /// Takes `volume` back after a restart, serving it on `early`, its
    /// socket bound already: from no one, or from `old`, the lease this
    /// service held it under before (it lapses within seconds of its
    /// exit; taking it fences only that lease, D150). A lease under this
    /// host's label (`vhost:<host>`) is this service's too, under an
    /// identity the state file missed (#525): it is waited out and taken
    /// over the same way, and left only if it is still renewed. Held by
    /// anyone else, it is left to them.
    #[allow(clippy::too_many_arguments)]
    async fn reclaim(
        self: &Rc<Self>,
        volume: u128,
        serial: String,
        old: u64,
        label: &str,
        poll: bool,
        owner: Owner,
        early: Option<UnixListener>,
    ) -> Result<(), String> {
        use hyperstor_client::volume::Take;
        let ours =
            |held: &str| held == hyperstor_client::cut_label(label) && label.starts_with("vhost:");
        // This service's own lease, still timed by the volume's primary: a
        // primary that restarted, or whose PG's epoch moved, gives a lease
        // it hadn't seen a fresh `LEASE_EXPIRES`, so during a roll the
        // take-over's wait for it to run out can end before it does. Tried
        // again, as an outage is (I510).
        let own = |e: &ClientError| {
            matches!(e, ClientError::LeaseHeld { holder, label: held, .. }
                if *holder == old || ours(held))
        };
        // Tried again while the cluster can't serve the volume yet, for as
        // long as an outage's I/O is held (D354): the socket listens all
        // the while, so the hypervisor's connection waits in its backlog
        // rather than failing (I507). Gone, or held by someone else: given
        // up at once. A forced detach cancels it.
        let cancel = self.pending.borrow().get(&volume).map(|p| p.cancel.clone());
        let until = std::time::Instant::now() + self.opts.hold_outage;
        let mut tries = 0u32;
        let att = loop {
            let r = match self.client.attach_as(volume, Take::Attach, label).await {
                Err(ClientError::LeaseHeld {
                    holder,
                    label: held,
                    ..
                }) if holder == old || ours(&held) => {
                    self.client.attach_as(volume, Take::TakeOver, label).await
                }
                r => r,
            };
            match r {
                Ok(a) => break a,
                Err(e) if (passing(&e) || own(&e)) && std::time::Instant::now() < until => {
                    tries += 1;
                    // The first, then about once a minute.
                    if tries == 1 || tries.is_multiple_of(12) {
                        eprintln!(
                            "hyperstor-vhost: volume {volume:032x}: not taken back yet ({e}); \
                             trying again every {} s",
                            TAKE_BACK_RETRY.as_secs()
                        );
                    }
                }
                Err(e) => return Err(e.to_string()),
            }
            hyperstor_reactor::time::sleep(TAKE_BACK_RETRY).await;
            if cancel.as_ref().is_some_and(|c| c.get()) {
                return Err("detached while being taken back".into());
            }
        };
        self.open_disk(volume, serial, att, poll, owner, early)
            .await
            .map(|_| ())
            .map_err(|(_, e)| e)
    }

    /// Attaches `volume` and opens its socket; for a volume attached here
    /// already, answers with its socket (a retry, or glidex restarting).
    /// One whose lease was taken elsewhere (D150) is let go first and
    /// attached afresh.
    async fn attach(
        self: &Rc<Self>,
        volume: u128,
        serial: String,
        take: Take,
        label: &str,
        poll: bool,
        owner: Owner,
    ) -> Result<control::Value, Refused> {
        // Still being taken back after a restart (I507): its socket is
        // the one the state file named; ask again once it is.
        if let Some(p) = self.pending.borrow().get(&volume) {
            if p.owner != owner {
                return Err(Refused::Other("denied", for_another(volume)));
            }
            return Err(Refused::Other(
                "busy",
                format!(
                    "volume {volume:032x} is being taken back after a restart; ask again shortly"
                ),
            ));
        }
        let found = self
            .disks
            .borrow()
            .get(&volume)
            .map(|d| (d.socket.clone(), d.owner));
        if let Some((socket, was)) = found {
            if was != owner {
                return Err(Refused::Other("denied", for_another(volume)));
            }
            match self.status(volume).await {
                Some((false, size, _)) => return Ok(control::attached(&socket, size)),
                // Lost, or its reactor gone: let go and attach afresh.
                _ => self.detach(volume, true).await.map_err(Refused::from)?,
            }
        }
        let how = match take {
            Take::Attach => hyperstor_client::volume::Take::Attach,
            Take::TakeOver => hyperstor_client::volume::Take::TakeOver,
            Take::Preempt => hyperstor_client::volume::Take::Preempt,
        };
        let att = self
            .client
            .attach_as(volume, how, label)
            .await
            .map_err(|e| match &e {
                ClientError::LeaseHeld { label, .. } => Refused::Held {
                    holder: label.clone(),
                    message: e.to_string(),
                },
                _ => Refused::Other(control::error_code(&e), e.to_string()),
            })?;
        self.open_disk(volume, serial, att, poll, owner, None)
            .await
            .map_err(Refused::from)
    }

    /// Opens the socket of `volume`, attached as `att`, and serves it;
    /// `early`, if bound already (a restart's, #525), is the socket.
    async fn open_disk(
        self: &Rc<Self>,
        volume: u128,
        serial: String,
        att: Rc<hyperstor_client::volume::Attached>,
        poll: bool,
        owner: Owner,
        early: Option<UnixListener>,
    ) -> Result<control::Value, (&'static str, String)> {
        // Another request may have attached it meanwhile.
        if let Some(d) = self.disks.borrow().get(&volume) {
            return Ok(control::attached(&d.socket, att.volume().size));
        }
        let socket = disk_path(&self.opts.dir, volume);
        let bound = match early {
            Some(l) => Ok(l),
            None => bind_shared(&socket, 0o660, owner.gid),
        };
        let opened = bound.and_then(|l| {
            let accepting = l
                .try_clone()
                .map_err(|e| format!("{}: {e}", socket.display()))?;
            Ok((accepting, l))
        });
        let (listener, accepting) = match opened {
            Ok(l) => l,
            Err(e) => {
                let _ = att.detach().await;
                let _ = std::fs::remove_file(&socket);
                return Err(("internal", e));
            }
        };
        let size = att.volume().size;
        let (lease, label) = (att.lease(), att.label());
        let delegate = Rc::new(Cell::new(att.is_delegate()));
        // Until a hypervisor connects, on this, the first, reactor (D292).
        device::hold_disk(new_disk(
            att,
            serial.clone(),
            self.opts.queues,
            (self.opts.hold_full, self.opts.hold_outage),
            poll,
        ));
        let home = Rc::new(Cell::new(0));
        let conn = Rc::new(RefCell::new(None));
        let stopping = Rc::new(Cell::new(false));
        let task = hyperstor_reactor::spawn(serve_disk(
            self.clone(),
            volume,
            home.clone(),
            accepting,
            owner.uid,
            conn.clone(),
            stopping.clone(),
        ));
        self.disks.borrow_mut().insert(
            volume,
            Served {
                home,
                serial,
                lease,
                label,
                poll,
                owner,
                delegate,
                socket: socket.clone(),
                listener,
                conn,
                stopping,
                task,
            },
        );
        self.save_state();
        Ok(control::attached(&socket, size))
    }

    /// Stops every disk's socket taking connections, before the process
    /// exits (I498). A listener left open until exit would take a
    /// hypervisor's reconnect into its backlog, its connection to this
    /// process having just closed, and reset it in the middle of the
    /// handshake: Cloud Hypervisor takes that as fatal and leaves the disk
    /// broken until the VM restarts. A refused connect it retries until the
    /// next process listens. The frontends stay connected until exit.
    fn refuse_connections(&self) {
        for d in self.disks.borrow().values() {
            d.stopping.set(true);
            // SAFETY: shutdown on a socket this service owns; later
            // connects to it are refused.
            unsafe { libc::shutdown(d.listener.as_raw_fd(), libc::SHUT_RDWR) };
        }
        for f in self.filesystems.borrow().values() {
            f.stopping.set(true);
            // SAFETY: as above.
            unsafe { libc::shutdown(f.listener.as_raw_fd(), libc::SHUT_RDWR) };
        }
    }

    /// Closes the volume's socket, cuts off its frontend, and detaches it.
    /// Refused (`busy`) while a hypervisor is connected, unless `force` or
    /// the volume was taken elsewhere (D256): a client's mistake must not
    /// pull a running VM's disk. One that hangs up within [`HANGUP_GRACE`]
    /// is let go.
    async fn detach(&self, volume: u128, force: bool) -> Result<(), (&'static str, String)> {
        // Still being taken back (I507): its hypervisor may be waiting on
        // the socket, so only with force; that ends the take-back, which
        // then closes the socket.
        if let Some(cancel) = self.pending.borrow().get(&volume).map(|p| p.cancel.clone()) {
            if !force {
                return Err((
                    "busy",
                    format!(
                        "volume {volume:032x} is being taken back after a restart; its hypervisor may be waiting: detach with force to give it up"
                    ),
                ));
            }
            cancel.set(true);
            self.pending.borrow_mut().remove(&volume);
            self.save_state();
            return Ok(());
        }
        if !force && self.still_connected(volume).await {
            return Err((
                "busy",
                format!(
                    "volume {volume:032x}: a hypervisor is connected; stop it first, or detach with force"
                ),
            ));
        }
        let Some(d) = self.disks.borrow_mut().remove(&volume) else {
            return Err((
                "not_attached",
                format!("volume {volume:032x} isn't attached here"),
            ));
        };
        d.stopping.set(true);
        // SAFETY: shutdown on sockets this service owns; it wakes the
        // accept and the connection's read, which then end.
        unsafe {
            libc::shutdown(d.listener.as_raw_fd(), libc::SHUT_RDWR);
            if let Some(c) = d.conn.borrow().as_ref() {
                libc::shutdown(c.as_raw_fd(), libc::SHUT_RDWR);
            }
        }
        d.task.await;
        let _ = std::fs::remove_file(&d.socket);
        self.save_state();
        let let_go = self
            .reactors
            .run_on(d.home.get(), move || async move {
                match device::drop_disk(volume) {
                    Some(disk) => disk.volume.detach().await.map_err(|e| e.to_string()),
                    None => Ok(()),
                }
            })
            .await
            .unwrap_or(Ok(()));
        metrics::forget(volume);
        errors::forget(volume);
        let_go.map_err(|e| ("internal", e))
    }

    /// Whether a frontend stays connected to `volume`'s disk through
    /// [`HANGUP_GRACE`], checked every 50 ms without holding the reactor.
    /// A volume not attached, or taken elsewhere (D150), has none.
    async fn still_connected(&self, volume: u128) -> bool {
        let t = std::time::Instant::now();
        loop {
            let connected = self
                .disks
                .borrow()
                .get(&volume)
                .is_some_and(|d| d.conn.borrow().as_ref().is_some_and(peer_open));
            let open = connected && self.status(volume).await.is_some_and(|(lost, _, _)| !lost);
            if !open || t.elapsed() >= HANGUP_GRACE {
                return open;
            }
            hyperstor_reactor::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
}

/// How long a detach waits for a connected frontend to hang up before it
/// answers `busy` (D256): a hypervisor that was just stopped closes its
/// socket only once its process has exited, which takes a large VM a
/// while, and a process forked meanwhile holds the socket until it execs.
/// How long `list` waits for a disk's reactor (I497).
const LIST_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

const HANGUP_GRACE: std::time::Duration = std::time::Duration::from_secs(2);

/// Whether the frontend on `s` is still there: a hypervisor that exited
/// has hung up, though the disk's task may not have read the end yet.
fn peer_open(s: &UnixStream) -> bool {
    let mut p = libc::pollfd {
        fd: s.as_raw_fd(),
        events: libc::POLLRDHUP,
        revents: 0,
    };
    // SAFETY: one pollfd on a socket this service owns, no wait.
    let n = unsafe { libc::poll(&mut p, 1, 0) };
    n == 0 || p.revents & (libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR) == 0
}

/// Accepts one frontend at a time on a disk's socket, until detached.
/// Each connection starts here, on the first reactor, and goes on on the
/// reactor its guest's memory says once its memory table comes (D292);
/// the disk and its lease move there first (D291).
async fn serve_disk(
    svc: Rc<Service>,
    volume: u128,
    home: Rc<Cell<usize>>,
    listener: UnixListener,
    user: u32,
    conn: Rc<RefCell<Option<UnixStream>>>,
    stopping: Rc<Cell<bool>>,
) {
    // SAFETY: getuid has no preconditions.
    let own = unsafe { libc::getuid() };
    loop {
        if fd::readable(listener.as_raw_fd()).await.is_err() || stopping.get() {
            return;
        }
        let Ok((s, _)) = listener.accept() else {
            if stopping.get() {
                return;
            }
            continue;
        };
        if !may_use(peer_cred(&s).map(|p| p.0), own, &[user]) {
            eprintln!(
                "hyperstor-vhost: volume {volume:032x}: refused a connection from a user it isn't for"
            );
            continue;
        }
        let Ok(keep) = s.try_clone() else { continue };
        *conn.borrow_mut() = Some(keep);
        device::settled(volume, &stopping).await;
        let size = svc.status(volume).await.map_or(0, |(_, size, _)| size);
        let mut ended = device::serve_connection(volume, size, svc.opts.queues, s).await;
        // Placed at its first memory table, and again, once, if its
        // guest's memory isn't bound and its pages are elsewhere (D292).
        let r = loop {
            let (moving, policy) = match ended {
                device::Ended::Closed(r) => break r,
                device::Ended::Place(m, p) => (m, p),
            };
            let to = {
                let load = svc.load.borrow();
                numa::place(&policy, &svc.reactors.nodes(), &load)
            };
            let at = svc.move_disk(volume, home.get(), to).await;
            home.set(at);
            let node = svc.reactors.all[at].node;
            svc.load.borrow_mut()[at] += 1;
            ended = svc
                .reactors
                .run_on(at, move || device::resume(moving, node))
                .await
                .unwrap_or_else(|| device::Ended::Closed(Err("its reactor stopped".into())));
            svc.load.borrow_mut()[at] -= 1;
        };
        *conn.borrow_mut() = None;
        if stopping.get() {
            return;
        }
        if let Err(e) = r {
            eprintln!("hyperstor-vhost: volume {volume:032x}: connection ended: {e}");
        }
    }
}

impl Service {
    /// Moves `volume`'s disk from reactor `from` to reactor `to` (D291):
    /// `to`'s client takes over renewing its lease, then `from` lets go of
    /// its handle without detaching. Returns where the disk is: `from`,
    /// if `to` couldn't take it.
    async fn move_disk(&self, volume: u128, from: usize, to: usize) -> usize {
        if from == to {
            return to;
        }
        let Some((serial, lease, label, poll, delegate)) =
            self.disks.borrow().get(&volume).map(|d| {
                (
                    d.serial.clone(),
                    d.lease,
                    d.label.clone(),
                    d.poll,
                    d.delegate.get(),
                )
            })
        else {
            return from;
        };
        let (spec, queues) = (self.reactors.spec(), self.opts.queues);
        let hold = (self.opts.hold_full, self.opts.hold_outage);
        let hold_standby = self.opts.hold_standby;
        let taken = self
            .reactors
            .run_on(to, move || async move {
                let client = reactors::client(&spec).await?;
                // A migration's target stands by on the new reactor too.
                let att = if delegate {
                    let att = client
                        .delegate(volume, lease)
                        .await
                        .map_err(|e| e.to_string())?;
                    att.set_standby().map_err(|e| e.to_string())?;
                    att.set_standby_hold(hold_standby);
                    *att.label_mut() = label;
                    att
                } else {
                    client
                        .adopt(volume, lease, &label)
                        .await
                        .map_err(|e| e.to_string())?
                };
                device::hold_disk(new_disk(att, serial, queues, hold, poll));
                Ok::<(), String>(())
            })
            .await
            .unwrap_or_else(|| Err("its reactor stopped".into()));
        if let Err(e) = taken {
            eprintln!(
                "hyperstor-vhost: volume {volume:032x}: stays on reactor {from}, reactor {to} couldn't take it: {e}"
            );
            return from;
        }
        // Requests still running there finish on the handle they hold.
        self.reactors
            .run_on(from, move || async move {
                device::drop_disk(volume);
            })
            .await;
        to
    }
}

/// How often a mount a restart is mounting again is tried, while the
/// cluster can't serve it yet (D488, D486).
const REMOUNT_EVERY: std::time::Duration = std::time::Duration::from_secs(1);

/// How a device is served: whose its ids are, and its node ids' cipher if
/// they are an
/// owner's (D590, D594).
struct Whose {
    /// The number in its file handles (D488).
    epoch: u16,
    ids: Ids,
    nodes: Option<Rc<NodeIds>>,
}

/// How often a mapped mount is looked at for a guest that makes node ids
/// up (D594). Its requests fail at once meanwhile.
const CUT_OFF_LOOK: std::time::Duration = std::time::Duration::from_millis(500);

/// Mounts `filesystem` for mount `name` as slot `slot` of its device
/// (D551), resuming session `resume` if not 0 (D499) or, once it ended,
/// with a new one: served, its session kept alive. Its server and its
/// session.
async fn mount_one(
    client: &Rc<Client>,
    name: &str,
    filesystem: u128,
    readonly: bool,
    resume: u64,
    slot: u16,
    whose: &Whose,
) -> Result<(Rc<hyperstor_fuse::FuseFs>, u64), hyperstor_fsmeta::client::MountError> {
    use hyperstor_fsmeta::client::{Mount, MountError};
    let m = match Mount::mount_as(
        client.clone(),
        filesystem,
        readonly,
        true,
        resume,
        &whose.ids,
    )
    .await
    {
        Err(MountError::Refused(hyperstor_fsmeta::Errno::Stale)) if resume != 0 => {
            eprintln!(
                "hyperstor-vhost: filesystem mount {name}: session {resume:x} of {filesystem:032x} ended; mounted with a new one, without the guest's locks"
            );
            Mount::mount_as(client.clone(), filesystem, readonly, true, 0, &whose.ids).await
        }
        m => m,
    }?;
    let session = m.session();
    let m = Rc::new(m);
    hyperstor_reactor::spawn(m.clone().keep_alive());
    let opts = hyperstor_fuse::Options {
        max_write: hyperstor_fuse::virtio::MAX_WRITE,
        // The guest's processes aren't this host's.
        proc_groups: false,
        notify: false,
        fh_epoch: whose.epoch,
        slot: Some(slot),
        ids: whose.nodes.clone(),
        ..Default::default()
    };
    let ffs = Rc::new(hyperstor_fuse::FuseFs::new(m, opts));
    if session == resume
        && let Err(e) = ffs.load_held().await
    {
        // Its closes then don't let go of the locks it had; its
        // session's end does.
        eprintln!("hyperstor-vhost: filesystem mount {name}: its locks: {e:?}");
    }
    Ok((ffs, session))
}

impl Service {
    /// Mounts `filesystem` for a VM as `name` and opens its socket (D487);
    /// for a name attached here already to the same filesystem, mode and
    /// user, answers with its socket (a retry, or glidex restarting).
    async fn fs_attach(
        self: &Rc<Self>,
        filesystem: u128,
        name: String,
        readonly: bool,
        ids: Ids,
        owner: Owner,
    ) -> Result<control::Value, (&'static str, String)> {
        let socket = fs_path(&self.opts.dir, &name);
        if let Some(f) = self.filesystems.borrow().get(&name) {
            if f.owner != owner {
                return Err((
                    "denied",
                    format!("{name} is attached here for another user"),
                ));
            }
            if f.filesystem != filesystem || f.readonly != readonly {
                return Err((
                    "invalid",
                    format!(
                        "{name} is attached here already, to filesystem {:032x}{}",
                        f.filesystem,
                        if f.readonly { ", read-only" } else { "" }
                    ),
                ));
            }
            if f.ids != ids {
                return Err((
                    "invalid",
                    format!(
                        "{name} is attached here already, its ids {}",
                        match &f.ids {
                            Ids::Unsaid => "as they are".to_string(),
                            i => control::ids_json(i).to_string(),
                        }
                    ),
                ));
            }
            return Ok(control::fs_attached(&f.socket, &name));
        }
        if socket.as_os_str().len() > 107 {
            return Err((
                "invalid",
                format!(
                    "{}: too long for a socket (at most 107 bytes)",
                    socket.display()
                ),
            ));
        }
        let home = self.least_loaded();
        let epoch = 1;
        let key = matches!(ids, Ids::Owner { .. }).then(Key::random);
        let (session, children) = self
            .mount_fs(
                home,
                &name,
                filesystem,
                readonly,
                (ids.clone(), key.clone()),
                epoch,
                0,
                None,
            )
            .await?;
        let listener = match bind_shared(&socket, 0o660, owner.gid) {
            Ok(l) => l,
            Err(e) => {
                self.unmount_fs(home, &name).await;
                return Err(("internal", e));
            }
        };
        let f = FsState {
            name: name.clone(),
            filesystem,
            readonly,
            owner,
            ids,
            key,
            epoch,
            session,
            children,
        };
        if let Err(e) = self.serve_fs(f, home, listener, true) {
            self.unmount_fs(home, &name).await;
            return Err(("internal", e));
        }
        self.save_state();
        Ok(control::fs_attached(&socket, &name))
    }

    /// The reactor serving the fewest connections and mounts: a new mount
    /// goes there and stays.
    fn least_loaded(&self) -> usize {
        let load = self.load.borrow();
        (0..load.len()).min_by_key(|&i| load[i]).unwrap_or(0)
    }

    /// Mounts `filesystem` on reactor `home` as `name`, through that
    /// reactor's client, its file handles numbered `epoch` (D488).
    /// With `resume`, the session an earlier process had: resumed, with
    /// the guest's locks and opens (D499), or, once it ended, a new one.
    /// With it its children (D551): `known`, as an earlier process served
    /// them, else those it has now. The session it mounted with, and its
    /// children's.
    #[allow(clippy::too_many_arguments)]
    async fn mount_fs(
        &self,
        home: usize,
        name: &str,
        filesystem: u128,
        readonly: bool,
        (ids, key): (Ids, Option<Key>),
        epoch: u16,
        resume: u64,
        known: Option<Vec<FsChild>>,
    ) -> Result<(u64, Vec<FsChild>), (&'static str, String)> {
        let spec = self.reactors.spec();
        let name = name.to_string();
        self.reactors
            .run_on(home, move || async move {
                let client = reactors::client(&spec)
                    .await
                    .map_err(|e| ("unavailable", e))?;
                let whose = Whose {
                    epoch,
                    nodes: key.map(|k| Rc::new(NodeIds::new(&k))),
                    ids,
                };
                let (ffs, top_session) = mount_one(
                    &client, &name, filesystem, readonly,  resume, 0, &whose,
                )
                .await
                .map_err(|e| mount_refused(filesystem, &whose.ids, &e))?;
                let kids = match known {
                    Some(k) => k,
                    None => match ffs.mount().children().await {
                        Ok(c) => c
                            .into_iter()
                            .map(|(filesystem, path)| FsChild {
                                filesystem,
                                path,
                                session: 0,
                            })
                            .collect(),
                        Err(e) => {
                            eprintln!(
                                "hyperstor-vhost: filesystem mount {name}: its children: {e:?}; served without them"
                            );
                            Vec::new()
                        }
                    },
                };
                let mut tree = hyperstor_fuse::Tree::new(ffs);
                let mut children = Vec::new();
                for k in kids {
                    let slot = tree.next_slot();
                    let m = mount_one(
                        &client,
                        &name,
                        k.filesystem,
                        readonly,
                        k.session,
                        slot,
                        &whose,
                    )
                    .await;
                    let (fs, session) = match m {
                        Ok((f, s)) => (Some(f), s),
                        Err(e) => {
                            eprintln!(
                                "hyperstor-vhost: filesystem mount {name}: child {}: {e}",
                                k.path
                            );
                            (None, 0)
                        }
                    };
                    let session = match tree.add(&k.path, fs.clone(), !readonly).await {
                        Ok(()) => session,
                        Err(e) => {
                            eprintln!("hyperstor-vhost: filesystem mount {name}: child {e}");
                            if let Some(f) = fs {
                                let _ = f.mount().unmount().await;
                            }
                            0
                        }
                    };
                    children.push(FsChild { session, ..k });
                }
                vfs::hold_fs(
                    &name,
                    Rc::new(vfs::FsDev {
                        tree,
                        filesystem,
                    }),
                );
                Ok((top_session, children))
            })
            .await
            .unwrap_or_else(|| Err(("internal", "its reactor stopped".into())))
    }

    /// Lets go of mount `name` on reactor `home`: its opens' writes
    /// committed, its sessions ended, its children's too.
    async fn unmount_fs(&self, home: usize, name: &str) {
        let name = name.to_string();
        self.reactors
            .run_on(home, move || async move {
                if let Some(f) = vfs::drop_fs(&name) {
                    for ffs in f.tree.mounts() {
                        let _ = ffs.commit_all().await;
                        if let Err(e) = ffs.mount().unmount().await {
                            eprintln!("hyperstor-vhost: filesystem mount {name}: unmount: {e:?}");
                        }
                    }
                }
            })
            .await;
    }

    /// Serves `f`'s socket from `listener`: recorded, and its connections
    /// accepted once it is mounted.
    fn serve_fs(
        self: &Rc<Self>,
        f: FsState,
        home: usize,
        listener: UnixListener,
        mounted: bool,
    ) -> Result<(), String> {
        let socket = fs_path(&self.opts.dir, &f.name);
        let accepting = listener
            .try_clone()
            .map_err(|e| format!("{}: {e}", socket.display()))?;
        let mounted = Rc::new(Cell::new(mounted));
        let conn = Rc::new(RefCell::new(None));
        let stopping = Rc::new(Cell::new(false));
        let task = hyperstor_reactor::spawn(serve_fs_socket(
            self.clone(),
            f.name.clone(),
            home,
            accepting,
            f.owner.uid,
            mounted.clone(),
            conn.clone(),
            stopping.clone(),
        ));
        self.load.borrow_mut()[home] += 1;
        if f.key.is_some() {
            hyperstor_reactor::spawn(self.clone().watch_guest(
                f.name.clone(),
                home,
                Rc::downgrade(&mounted),
            ));
        }
        self.filesystems.borrow_mut().insert(
            f.name,
            ServedFs {
                filesystem: f.filesystem,
                readonly: f.readonly,
                owner: f.owner,
                ids: f.ids,
                key: f.key,
                epoch: f.epoch,
                // The last process's until this one's mount says (D499),
                // so a restart meanwhile still resumes it.
                session: Rc::new(Cell::new(f.session)),
                children: Rc::new(RefCell::new(f.children)),
                home,
                mounted,
                socket,
                listener,
                conn,
                stopping,
                task,
            },
        );
        Ok(())
    }

    /// Detaches mapped mount `name` on reactor `home` once its guest was
    /// cut off for the node ids it made up (D594); ends with the mount,
    /// whose `mounted` it holds weakly.
    async fn watch_guest(
        self: Rc<Self>,
        name: String,
        home: usize,
        mounted: std::rc::Weak<Cell<bool>>,
    ) {
        loop {
            hyperstor_reactor::time::sleep(CUT_OFF_LOOK).await;
            let Some(m) = mounted.upgrade() else {
                return;
            };
            if !m.get() {
                continue;
            }
            let n = name.clone();
            let cut = self
                .reactors
                .run_on(home, move || async move {
                    vfs::local_fs(&n).is_some_and(|f| f.tree.cut_off())
                })
                .await;
            // Still this mount, not one attached since under its name.
            let same = self
                .filesystems
                .borrow()
                .get(&name)
                .is_some_and(|f| Rc::ptr_eq(&f.mounted, &m));
            if cut == Some(true) && same {
                eprintln!(
                    "hyperstor-vhost: filesystem mount {name}: detached: its VM sent {} node ids it was never given (D594)",
                    hyperstor_fuse::nodeid::STRAYS_MAX
                );
                let _ = self.fs_detach(&name, true).await;
                return;
            }
        }
    }

    /// After a restart: mounts `f` again in the background (D488), its
    /// socket listening at once so the hypervisor's reconnect waits in its
    /// backlog. Tried again while the cluster can't serve it, for as long
    /// as an outage's I/O is held (D354); given up otherwise.
    fn remount(self: &Rc<Self>, mut f: FsState) {
        f.epoch = next_epoch(f.epoch);
        let socket = fs_path(&self.opts.dir, &f.name);
        let listener = match bind_shared(&socket, 0o660, f.owner.gid) {
            Ok(l) => l,
            Err(e) => {
                eprintln!("hyperstor-vhost: filesystem mount {}: dropped: {e}", f.name);
                return;
            }
        };
        let home = self.least_loaded();
        let (name, filesystem, readonly, epoch, resume) =
            (f.name.clone(), f.filesystem, f.readonly, f.epoch, f.session);
        // The same children in the same slots (D551), whatever was made
        // since: the guest holds their node ids.
        let known = f.children.clone();
        let whose = (f.ids.clone(), f.key.clone());
        if let Err(e) = self.serve_fs(f, home, listener, false) {
            eprintln!("hyperstor-vhost: filesystem mount {name}: dropped: {e}");
            return;
        }
        let svc = self.clone();
        hyperstor_reactor::spawn(async move {
            let until = std::time::Instant::now() + svc.opts.hold_outage;
            let mut tries = 0u32;
            let r = loop {
                match svc
                    .mount_fs(
                        home,
                        &name,
                        filesystem,
                        readonly,
                        whose.clone(),
                        epoch,
                        resume,
                        Some(known.clone()),
                    )
                    .await
                {
                    Ok(mounted) => break Ok(mounted),
                    Err(("unavailable", e)) if std::time::Instant::now() < until => {
                        tries += 1;
                        if tries == 1 || tries.is_multiple_of(60) {
                            eprintln!(
                                "hyperstor-vhost: filesystem mount {name}: not mounted again yet ({e}); trying again"
                            );
                        }
                    }
                    Err((_, e)) => break Err(e),
                }
                hyperstor_reactor::time::sleep(REMOUNT_EVERY).await;
                // Detached meanwhile.
                if !svc.filesystems.borrow().contains_key(&name) {
                    return;
                }
            };
            let served = svc
                .filesystems
                .borrow()
                .get(&name)
                .map(|f| (f.mounted.clone(), f.session.clone(), f.children.clone()));
            match (r, served) {
                (Ok((session, children)), Some((m, s, c))) => {
                    s.set(session);
                    *c.borrow_mut() = children;
                    m.set(true);
                    eprintln!("hyperstor-vhost: filesystem mount {name}: mounted again");
                }
                // Detached while it mounted.
                (Ok(_), None) => svc.unmount_fs(home, &name).await,
                (Err(e), _) => {
                    eprintln!("hyperstor-vhost: filesystem mount {name}: dropped: {e}");
                    let _ = svc.fs_detach(&name, true).await;
                }
            }
            svc.save_state();
        });
        self.save_state();
    }

    /// Closes mount `name`'s socket, cuts off its frontend and unmounts
    /// it. Refused (`busy`) while a hypervisor is connected, unless
    /// `force` (D256).
    async fn fs_detach(&self, name: &str, force: bool) -> Result<(), (&'static str, String)> {
        if !force {
            let t = std::time::Instant::now();
            loop {
                let connected = self
                    .filesystems
                    .borrow()
                    .get(name)
                    .is_some_and(|f| f.conn.borrow().as_ref().is_some_and(peer_open));
                if !connected {
                    break;
                }
                if t.elapsed() >= HANGUP_GRACE {
                    return Err((
                        "busy",
                        format!(
                            "{name}: a hypervisor is connected; stop it first, or detach with force"
                        ),
                    ));
                }
                hyperstor_reactor::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
        let Some(f) = self.filesystems.borrow_mut().remove(name) else {
            return Err(("not_attached", format!("{name} isn't attached here")));
        };
        f.stopping.set(true);
        // SAFETY: shutdown on sockets this service owns; it wakes the
        // accept and the connection's read, which then end.
        unsafe {
            libc::shutdown(f.listener.as_raw_fd(), libc::SHUT_RDWR);
            if let Some(c) = f.conn.borrow().as_ref() {
                libc::shutdown(c.as_raw_fd(), libc::SHUT_RDWR);
            }
        }
        f.task.await;
        let _ = std::fs::remove_file(&f.socket);
        self.load.borrow_mut()[f.home] -= 1;
        self.save_state();
        if f.mounted.get() {
            self.unmount_fs(f.home, name).await;
        }
        Ok(())
    }

    async fn list_filesystems(&self) -> Vec<control::ListedFs> {
        #[allow(clippy::type_complexity)]
        let served: Vec<(
            String,
            u128,
            PathBuf,
            bool,
            Ids,
            bool,
            usize,
            bool,
            Vec<FsChild>,
        )> = self
            .filesystems
            .borrow()
            .iter()
            .map(|(n, f)| {
                (
                    n.clone(),
                    f.filesystem,
                    f.socket.clone(),
                    f.readonly,
                    f.ids.clone(),
                    f.conn.borrow().is_some(),
                    f.home,
                    f.mounted.get(),
                    f.children.borrow().clone(),
                )
            })
            .collect();
        let mut out = Vec::new();
        for (name, filesystem, socket, readonly, ids, connected, home, mounted, children) in served
        {
            let opens = if mounted {
                let n = name.clone();
                let ask = self.reactors.run_on(home, move || async move {
                    vfs::local_fs(&n).map(|f| f.tree.mounts().map(|m| m.handles()).sum())
                });
                hyperstor_reactor::time::timeout(LIST_WAIT, ask)
                    .await
                    .ok()
                    .flatten()
                    .flatten()
                    .or(Some(0))
            } else {
                None
            };
            out.push(control::ListedFs {
                name,
                filesystem,
                socket,
                readonly,
                ids,
                connected,
                reactor: home,
                opens,
                children: children
                    .into_iter()
                    .map(|c| (c.filesystem, c.path, mounted && c.session != 0))
                    .collect(),
            });
        }
        out
    }

    /// Commits what every mount's opens wrote, before the process exits
    /// (D488). The sessions are left to lapse: the next process opens the
    /// files again, and a file only its guest still held open is kept
    /// meanwhile.
    async fn commit_filesystems(&self) {
        let mounts: Vec<(String, usize)> = self
            .filesystems
            .borrow()
            .iter()
            .filter(|(_, f)| f.mounted.get())
            .map(|(n, f)| (n.clone(), f.home))
            .collect();
        for (name, home) in mounts {
            let n = name.clone();
            let done = self
                .reactors
                .run_on(home, move || async move {
                    let Some(f) = vfs::local_fs(&n) else {
                        return true;
                    };
                    let mut ok = true;
                    for m in f.tree.mounts() {
                        ok &= m.commit_all().await.is_ok();
                    }
                    ok
                })
                .await;
            if done != Some(true) {
                eprintln!(
                    "hyperstor-vhost: filesystem mount {name}: not every write was committed before the stop"
                );
            }
        }
    }
}

/// Accepts one frontend at a time on a filesystem mount's socket, once
/// it is mounted, until detached. Each connection starts on the first
/// reactor and goes on on the mount's (D292).
#[allow(clippy::too_many_arguments)]
async fn serve_fs_socket(
    svc: Rc<Service>,
    name: String,
    home: usize,
    listener: UnixListener,
    user: u32,
    mounted: Rc<Cell<bool>>,
    conn: Rc<RefCell<Option<UnixStream>>>,
    stopping: Rc<Cell<bool>>,
) {
    // SAFETY: getuid has no preconditions.
    let own = unsafe { libc::getuid() };
    // A restart's connection waits in the backlog until it is mounted.
    while !mounted.get() {
        if stopping.get() {
            return;
        }
        hyperstor_reactor::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let queues = 1 + svc.opts.queues;
    loop {
        if fd::readable(listener.as_raw_fd()).await.is_err() || stopping.get() {
            return;
        }
        let Ok((s, _)) = listener.accept() else {
            if stopping.get() {
                return;
            }
            continue;
        };
        if !may_use(peer_cred(&s).map(|p| p.0), own, &[user]) {
            eprintln!(
                "hyperstor-vhost: filesystem mount {name}: refused a connection from a user it isn't for"
            );
            continue;
        }
        let Ok(keep) = s.try_clone() else { continue };
        *conn.borrow_mut() = Some(keep);
        let mut ended = device::serve_fs_connection(name.clone(), queues, s).await;
        let r = loop {
            let moving = match ended {
                device::Ended::Closed(r) => break r,
                device::Ended::Place(m, _) => m,
            };
            let node = svc.reactors.all[home].node;
            ended = svc
                .reactors
                .run_on(home, move || device::resume(moving, node))
                .await
                .unwrap_or_else(|| device::Ended::Closed(Err("its reactor stopped".into())));
        };
        *conn.borrow_mut() = None;
        if stopping.get() {
            return;
        }
        if let Err(e) = r {
            eprintln!("hyperstor-vhost: filesystem mount {name}: connection ended: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_state_file_round_trips_and_bad_ones_say_why() {
        let s = State {
            instance: 0x0123_4567_89ab_cdef,
            disks: vec![
                (
                    u128::MAX,
                    "serial-1".into(),
                    9,
                    "vhost:node-1".into(),
                    true,
                    Some(Owner {
                        uid: 994,
                        gid: Some(984),
                    }),
                ),
                (
                    7,
                    String::new(),
                    1,
                    "vhost".into(),
                    false,
                    Some(Owner { uid: 0, gid: None }),
                ),
                (8, String::new(), 2, "vhost".into(), false, None),
            ],
            filesystems: vec![
                FsState {
                    name: "vm1-data".into(),
                    filesystem: u128::MAX - 1,
                    readonly: false,
                    owner: Owner {
                        uid: 994,
                        gid: Some(984),
                    },
                    ids: Ids::Owner {
                        owner: "alice".into(),
                        groups: vec![hyperstor_fsmeta::idmap::SharedGroup {
                            guest: 5000,
                            stored: 500,
                        }],
                    },
                    key: Some(Key([0xa5; 32])),
                    epoch: 7,
                    session: u64::MAX,
                    children: vec![
                        FsChild {
                            filesystem: 5,
                            path: "a".into(),
                            session: 9,
                        },
                        FsChild {
                            filesystem: u128::MAX - 2,
                            path: "a/b c".into(),
                            session: 0,
                        },
                    ],
                },
                FsState {
                    name: "vm2.ro".into(),
                    filesystem: 3,
                    readonly: true,
                    owner: Owner { uid: 0, gid: None },
                    ids: Ids::Passthrough,
                    key: None,
                    epoch: u16::MAX,
                    session: 0,
                    children: Vec::new(),
                },
            ],
        };
        let text = s.to_json();
        let mut back = State::parse(&text).unwrap();
        // Mapped mounts are listed apart, after the others (D594).
        back.filesystems.sort_by(|a, b| a.name.cmp(&b.name));
        assert_eq!(back, s);
        // An owner's mount without its key, or with a bad one, isn't
        // served with plain node ids.
        assert!(text.contains("\"ff1:a5a5"));
        for bad in ["node_kex", "\"node_key\":null,\"x"] {
            let bad = match bad {
                "node_kex" => text.replace("node_key", bad),
                b => text.replace("\"node_key", b),
            };
            assert!(State::parse(&bad).is_err(), "{bad}");
        }
        assert!(State::parse(&text.replace("ff1:a5", "ff1:zz")).is_err());
        // A file from before H2e has no filesystems; a bad name is refused.
        assert!(
            State::parse(r#"{"instance": "1", "disks": []}"#)
                .unwrap()
                .filesystems
                .is_empty()
        );
        assert!(
            State::parse(
                r#"{"instance": "1", "disks": [], "filesystems": [{"name": "../x", "filesystem": "1", "uid": 0, "epoch": 1}]}"#
            )
            .is_err()
        );
        // The epoch after the last is 1: 0 names none (D488).
        assert_eq!((next_epoch(1), next_epoch(u16::MAX)), (2, 1));
        // A file from before lease identities: their leases are the
        // instance's (D150).
        let old = State::parse(r#"{"instance": "5", "disks": [{"volume": "1", "serial": "s"}]}"#)
            .unwrap();
        assert_eq!(
            old.disks,
            vec![(1, "s".to_string(), 0, "vhost".to_string(), false, None)]
        );
        assert!(
            State::parse(
                r#"{"instance": "1", "disks": [{"volume": "1", "serial": "", "uid": "x"}]}"#
            )
            .unwrap_err()
            .contains("uid")
        );
        assert!(State::parse("{}").is_err());
        assert!(State::parse(r#"{"instance": "zz", "disks": []}"#).is_err());
        assert!(
            State::parse(r#"{"instance": "1", "disks": [{"volume": "1"}]}"#)
                .unwrap_err()
                .contains("serial")
        );
    }

    #[test]
    fn only_root_the_service_and_allowed_users_use_its_sockets() {
        assert!(may_use(Some(0), 990, &[994]));
        assert!(may_use(Some(990), 990, &[]));
        assert!(may_use(Some(994), 990, &[994, 1000]));
        assert!(may_use(Some(1000), 990, &[994, 1000]));
        // In the sockets' group, say, but not named.
        assert!(!may_use(Some(995), 990, &[994]));
        assert!(!may_use(None, 990, &[994]));
    }

    /// A volume is for the user who attached it, or the one root names
    /// (D355).
    #[test]
    fn a_volume_is_for_who_attached_it_or_whom_root_names() {
        let (own, allowed) = (990, &[994, 1000][..]);
        let o = |uid, gid| Ok(Owner { uid, gid });
        assert_eq!(owner_for((994, 984), own, allowed, None), o(994, Some(984)));
        assert_eq!(
            owner_for((1000, 1000), own, allowed, None),
            o(1000, Some(1000))
        );
        // Root's and the service's own keep the service's group.
        assert_eq!(owner_for((0, 0), own, allowed, None), o(0, None));
        assert_eq!(owner_for((990, 980), own, allowed, None), o(990, None));
        assert_eq!(
            owner_for((0, 0), own, allowed, Some((994, 984))),
            o(994, Some(984))
        );
        // Only root names another, and only an allowed one.
        assert_eq!(
            owner_for((994, 984), own, allowed, Some((1000, 1000)))
                .unwrap_err()
                .0,
            "denied"
        );
        assert_eq!(
            owner_for((0, 0), own, allowed, Some((995, 995)))
                .unwrap_err()
                .0,
            "invalid"
        );
    }

    /// The state file is never readable but by the service, even while it
    /// is written, nor after a crash left a readable `.new` behind.
    #[test]
    fn the_state_file_is_never_readable_by_others() {
        use std::os::unix::fs::MetadataExt;
        let dir = std::env::temp_dir().join(format!("hs-vhost-state-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = state_path(&dir);
        let tmp = path.with_extension("json.new");
        std::fs::write(&tmp, "left by a crash").unwrap();
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o644)).unwrap();
        write_private(&path, "{}").unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
        assert!(!tmp.exists());
        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let watcher = {
            let (dir, done) = (dir.clone(), done.clone());
            std::thread::spawn(move || {
                let (mut seen, mut wrong) = (0u64, Vec::new());
                while !done.load(std::sync::atomic::Ordering::Relaxed) {
                    for e in std::fs::read_dir(&dir).unwrap().flatten() {
                        if let Ok(m) = e.metadata() {
                            seen += 1;
                            if m.mode() & 0o077 != 0 {
                                wrong.push(format!("{:?} {:o}", e.file_name(), m.mode() & 0o777));
                            }
                        }
                    }
                }
                (seen, wrong)
            })
        };
        for i in 0..2000 {
            write_private(&path, &format!("{{\"n\": {i}}}")).unwrap();
        }
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        let (seen, wrong) = watcher.join().unwrap();
        assert!(seen > 0);
        assert!(wrong.is_empty(), "seen {wrong:?}");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), r#"{"n": 1999}"#);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A socket is never seen at its path before it has its mode and group
    /// (glidex #584), even while it is replaced again and again.
    #[test]
    fn a_socket_appears_only_once_its_group_can_open_it() {
        use std::os::unix::fs::MetadataExt;
        let dir = std::env::temp_dir().join(format!("hs-vhost-bind-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let gid = std::fs::metadata(&dir).unwrap().gid();
        let path = dir.join("v.sock");
        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let watcher = {
            let (path, done) = (path.clone(), done.clone());
            std::thread::spawn(move || {
                let (mut seen, mut wrong) = (0u64, Vec::new());
                while !done.load(std::sync::atomic::Ordering::Relaxed) {
                    if let Ok(m) = std::fs::symlink_metadata(&path) {
                        seen += 1;
                        if m.mode() & 0o777 != 0o660 || m.gid() != gid {
                            wrong.push(format!("{:o}", m.mode() & 0o777));
                        }
                    }
                }
                (seen, wrong)
            })
        };
        for _ in 0..2000 {
            drop(bind_shared(&path, 0o660, Some(gid)).unwrap());
        }
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        let (seen, wrong) = watcher.join().unwrap();
        assert!(seen > 0);
        assert!(wrong.is_empty(), "seen with modes {wrong:?}");
        let m = std::fs::symlink_metadata(&path).unwrap();
        assert_eq!(m.mode() & 0o777, 0o660);
        assert!(!dir.join("v.part").exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
