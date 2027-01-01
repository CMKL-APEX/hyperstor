//! The node plugin's Node service (31-csi.md §34.4, D394, D399): a
//! volume staged on a node is attached there (its `rw` lease, labelled
//! `csi:<node>`) and served as a ublk device; a filesystem is made on it
//! if it is blank and mounted at the staging path, and each pod's target
//! is a bind mount of that (or of the device, for raw block).
//!
//! What the node does to its host (attach, mkfs, mount) is behind
//! [`Host`], so that the service's bookkeeping is tested against a model
//! with a fake host and its host is tested end to end. Each staging call
//! does what is left of its steps, so a call that failed halfway is
//! finished by Kubernetes' retry or undone by its unstage.

use crate::controller::{Plugin, supported};
use crate::pb;
use pb::volume_capability::AccessType;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tonic::{Request, Response, Status};

/// Lease labels of the node plugins (D153): `csi:<node>`. Volumes held
/// under one are taken over by another node's plugin (D399).
pub const LABEL_PREFIX: &str = "csi:";

/// The filesystem made on a blank volume when none is named.
pub const DEFAULT_FS: &str = "ext4";

/// How long an expansion waits for the device to reach its new size: the
/// header's watch sees the growth, and the device follows it within a
/// second (`hyperstor-ublk`).
pub const GROW_WAIT: Duration = Duration::from_secs(30);

/// Why attaching failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttachError {
    /// Held by something that isn't a node plugin: its label.
    Held(String),
    NoVolume,
    Other(String),
}

/// A filesystem's or a device's use, for `NodeGetVolumeStats`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Stats {
    pub bytes_total: u64,
    pub bytes_available: u64,
    pub bytes_used: u64,
    /// Zero for a raw device.
    pub inodes_total: u64,
    pub inodes_free: u64,
    pub inodes_used: u64,
}

/// What the node plugin does to its host. Every method blocks; the
/// service calls them off its runtime's threads.
pub trait Host: Send + Sync + 'static {
    /// A volume served as a block device.
    type Dev: Send + 'static;
    /// Takes volume `id`'s lease, labelled `csi:<node>`, from a node
    /// plugin that holds it if one does, and serves it as a device.
    fn attach(&self, id: u128) -> Result<Self::Dev, AttachError>;
    /// Stops the device and releases the lease.
    fn detach(&self, dev: Self::Dev) -> Result<(), String>;
    fn path(&self, dev: &Self::Dev) -> PathBuf;
    /// Why the device's server stopped, if it did.
    fn failed(&self, dev: &Self::Dev) -> Option<String>;
    /// A block device's size in bytes.
    fn size(&self, dev: &Path) -> Result<u64, String>;
    /// The filesystem on a device, `None` if it is blank.
    fn fs_type(&self, dev: &Path) -> Result<Option<String>, String>;
    /// How many bytes of `dev` the filesystem on it takes up.
    fn fs_size(&self, dev: &Path) -> Result<u64, String>;
    fn mkfs(&self, dev: &Path, fs: &str) -> Result<(), String>;
    fn mounted(&self, target: &Path) -> Result<bool, String>;
    /// Where a device is mounted, its bind mounts included.
    fn mounts_of(&self, dev: &Path) -> Result<Vec<PathBuf>, String>;
    /// Mounts a filesystem at `target`, made as a directory if missing.
    fn mount(&self, dev: &Path, target: &Path, fs: &str, flags: &[String]) -> Result<(), String>;
    /// Bind mounts `src` at `target`, made as a directory or (for a
    /// device) a file if missing.
    fn bind(&self, src: &Path, target: &Path, read_only: bool, device: bool) -> Result<(), String>;
    fn unmount(&self, target: &Path) -> Result<(), String>;
    /// Removes a target path (an empty directory or a file); gone is fine.
    fn remove(&self, target: &Path) -> Result<(), String>;
    /// Grows the filesystem on `dev`, mounted at `at`, to the device.
    fn grow(&self, dev: &Path, at: &Path, fs: &str) -> Result<(), String>;
    /// The use of the filesystem at `path`, or of the device bound there.
    fn stats(&self, path: &Path, device: bool) -> Result<Option<Stats>, String>;
}

/// A volume staged on this node.
struct Staged<D> {
    dev: D,
    staging: PathBuf,
    /// The filesystem, for a mount volume; `None` for raw block.
    fs: Option<String>,
}

/// The Node service.
pub struct Node<H: Host> {
    pub plugin: Plugin,
    /// The Kubernetes node's name: the plugin's CSI node id, its lease
    /// label `csi:<node>` and its host name to storage nodes (D261).
    pub node: String,
    pub host: Arc<H>,
    staged: Arc<Mutex<HashMap<u128, Staged<H::Dev>>>>,
    /// Volumes with a call in flight: another is `ABORTED` (CSI 1.11).
    busy: Arc<Mutex<HashSet<u128>>>,
}

impl<H: Host> Node<H> {
    pub fn new(plugin: Plugin, node: String, host: H) -> Self {
        Node {
            plugin,
            node,
            host: Arc::new(host),
            staged: Arc::default(),
            busy: Arc::default(),
        }
    }

    /// What stops every device and releases its lease as the plugin
    /// exits. Devices don't outlive their plugin in C1: a restart loses
    /// what was staged until it is staged again; user recovery keeps them
    /// (C3, D394).
    pub fn stopper(&self) -> impl FnOnce() + Send + 'static {
        let (host, staged) = (self.host.clone(), self.staged.clone());
        move || {
            let all: Vec<_> = staged.lock().unwrap().drain().collect();
            for (id, st) in all {
                if let Err(e) = host.detach(st.dev) {
                    eprintln!("hyperstor-csi: volume {id:032x}: {e}");
                }
            }
        }
    }

    /// The volumes staged here, for tests.
    pub fn staged(&self) -> Vec<(u128, PathBuf)> {
        let s = self.staged.lock().unwrap();
        let mut v: Vec<_> = s.iter().map(|(id, st)| (*id, st.staging.clone())).collect();
        v.sort();
        v
    }

    /// Runs `f` for volume `id` on a blocking thread, alone: a second call
    /// for the same volume while one runs is `ABORTED`.
    async fn exclusive<T: Send + 'static>(
        &self,
        id: u128,
        f: impl FnOnce(&H, &Mutex<HashMap<u128, Staged<H::Dev>>>) -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        if !self.busy.lock().unwrap().insert(id) {
            return Err(Status::aborted(format!(
                "volume {id:032x}: another call for it is in progress"
            )));
        }
        let (host, staged, busy) = (self.host.clone(), self.staged.clone(), self.busy.clone());
        let r = tokio::task::spawn_blocking(move || {
            // Freed however `f` ends, a panic included.
            struct Free(Arc<Mutex<HashSet<u128>>>, u128);
            impl Drop for Free {
                fn drop(&mut self) {
                    self.0.lock().unwrap().remove(&self.1);
                }
            }
            let _free = Free(busy, id);
            f(&host, &staged)
        })
        .await;
        r.unwrap_or_else(|e| Err(Status::internal(format!("volume {id:032x}: {e}"))))
    }
}

/// A request names a volume. Each call checks that its required fields are
/// there before it looks at what they name, so a request missing one is
/// `INVALID_ARGUMENT` whatever its volume is (CSI 1.11).
fn some_id(s: &str) -> Result<(), Status> {
    if s.is_empty() {
        return Err(Status::invalid_argument("no volume id"));
    }
    Ok(())
}

fn volume_id(s: &str) -> Result<u128, Status> {
    some_id(s)?;
    if !crate::id::is_volume_id(s) {
        return Err(Status::not_found(format!(
            "{s}: not a volume of this driver"
        )));
    }
    u128::from_str_radix(s, 16).map_err(|_| Status::not_found(format!("{s}: not a volume id")))
}

fn path_of(what: &str, p: &str) -> Result<PathBuf, Status> {
    if p.is_empty() {
        return Err(Status::invalid_argument(format!("no {what}")));
    }
    if !p.starts_with('/') {
        return Err(Status::invalid_argument(format!(
            "{what} {p}: not absolute"
        )));
    }
    Ok(PathBuf::from(p))
}

fn internal(e: String) -> Status {
    Status::internal(e)
}

/// The filesystem a capability asks for: `None` for raw block.
fn fs_of(
    cap: &pb::VolumeCapability,
    context: &HashMap<String, String>,
) -> Result<(Option<String>, Vec<String>), Status> {
    supported(cap).map_err(Status::invalid_argument)?;
    match &cap.access_type {
        Some(AccessType::Block(_)) => Ok((None, Vec::new())),
        Some(AccessType::Mount(m)) => {
            let fs = [
                m.fs_type.as_str(),
                context
                    .get(crate::controller::param::FS_TYPE)
                    .map_or("", |s| s),
            ]
            .into_iter()
            .find(|f| !f.is_empty())
            .unwrap_or(DEFAULT_FS)
            .to_string();
            if fs != "ext4" && fs != "xfs" {
                return Err(Status::invalid_argument(format!(
                    "filesystem {fs:?}: ext4 or xfs"
                )));
            }
            Ok((Some(fs), m.mount_flags.clone()))
        }
        None => Err(Status::invalid_argument("no access type")),
    }
}

fn read_only(cap: &pb::VolumeCapability, readonly: bool) -> bool {
    use pb::volume_capability::access_mode::Mode;
    readonly
        || cap
            .access_mode
            .as_ref()
            .is_some_and(|m| m.mode() == Mode::SingleNodeReaderOnly)
}

/// Whether a capability is ReadWriteOncePod's: one pod on the node.
fn single_writer(cap: &pb::VolumeCapability) -> bool {
    use pb::volume_capability::access_mode::Mode;
    cap.access_mode
        .as_ref()
        .is_some_and(|m| m.mode() == Mode::SingleNodeSingleWriter)
}

#[tonic::async_trait]
impl<H: Host> pb::node_server::Node for Node<H> {
    async fn node_stage_volume(
        &self,
        req: Request<pb::NodeStageVolumeRequest>,
    ) -> Result<Response<pb::NodeStageVolumeResponse>, Status> {
        let r = req.into_inner();
        some_id(&r.volume_id)?;
        let staging = path_of("staging target path", &r.staging_target_path)?;
        let cap = r
            .volume_capability
            .ok_or_else(|| Status::invalid_argument("no volume capability"))?;
        let (fs, flags) = fs_of(&cap, &r.volume_context)?;
        let id = volume_id(&r.volume_id)?;
        self.exclusive(id, move |host, staged| {
            // Attached once; a retry goes on from there.
            let dev = {
                let s = staged.lock().unwrap();
                match s.get(&id) {
                    Some(st) if st.staging != staging => {
                        return Err(Status::already_exists(format!(
                            "volume {id:032x} is staged at {}",
                            st.staging.display()
                        )));
                    }
                    Some(st) if st.fs != fs => {
                        return Err(Status::already_exists(format!(
                            "volume {id:032x} is staged as {}",
                            st.fs.as_deref().unwrap_or("a raw device")
                        )));
                    }
                    Some(st) => Some(host.path(&st.dev)),
                    None => None,
                }
            };
            let dev = match dev {
                Some(d) => d,
                None => {
                    let d = host.attach(id).map_err(|e| match e {
                        AttachError::Held(l) => Status::failed_precondition(format!(
                            "volume {id:032x} is attached by {l:?}, not by a node plugin: detach it there first"
                        )),
                        AttachError::NoVolume => {
                            Status::not_found(format!("volume {id:032x}: no such volume"))
                        }
                        AttachError::Other(m) => Status::unavailable(m),
                    })?;
                    let path = host.path(&d);
                    staged.lock().unwrap().insert(
                        id,
                        Staged {
                            dev: d,
                            staging: staging.clone(),
                            fs: fs.clone(),
                        },
                    );
                    path
                }
            };
            let Some(fs) = fs else {
                // Raw block: nothing at the staging path.
                return Ok(());
            };
            if !host.mounted(&staging).map_err(internal)? {
                match host.fs_type(&dev).map_err(internal)? {
                    None => host.mkfs(&dev, &fs).map_err(internal)?,
                    Some(f) if f == fs => {}
                    Some(f) => {
                        return Err(Status::failed_precondition(format!(
                            "volume {id:032x} holds {f}, not {fs}"
                        )));
                    }
                }
                host.mount(&dev, &staging, &fs, &flags).map_err(internal)?;
            }
            // A restored or cloned volume may be larger than the filesystem
            // it came with (§34.5), and Kubernetes doesn't ask to grow it.
            // Only then: growing refuses a filesystem with errors, which
            // mounts.
            if !flags.iter().any(|f| f == "ro")
                && host.fs_size(&dev).map_err(internal)? < host.size(&dev).map_err(internal)?
            {
                host.grow(&dev, &staging, &fs).map_err(internal)?;
            }
            Ok(())
        })
        .await?;
        Ok(Response::new(pb::NodeStageVolumeResponse {}))
    }

    async fn node_unstage_volume(
        &self,
        req: Request<pb::NodeUnstageVolumeRequest>,
    ) -> Result<Response<pb::NodeUnstageVolumeResponse>, Status> {
        let r = req.into_inner();
        some_id(&r.volume_id)?;
        let staging = path_of("staging target path", &r.staging_target_path)?;
        let id = volume_id(&r.volume_id)?;
        self.exclusive(id, move |host, staged| {
            let dev = staged.lock().unwrap().get(&id).map(|s| host.path(&s.dev));
            if let Some(dev) = &dev {
                // Pods' mounts go first (CSI 1.11): refused, and the
                // staging mount kept, while any is left.
                let left = host.mounts_of(dev).map_err(internal)?;
                if let Some(m) = left.iter().find(|m| **m != staging) {
                    return Err(Status::failed_precondition(format!(
                        "volume {id:032x} is still mounted at {}: unpublish it first",
                        m.display()
                    )));
                }
            }
            if host.mounted(&staging).map_err(internal)? {
                host.unmount(&staging).map_err(internal)?;
            }
            if dev.is_none() {
                // Not staged by this plugin: nothing more to undo.
                return Ok(());
            }
            let st = staged.lock().unwrap().remove(&id).expect("staged");
            host.detach(st.dev).map_err(internal)
        })
        .await?;
        Ok(Response::new(pb::NodeUnstageVolumeResponse {}))
    }

    async fn node_publish_volume(
        &self,
        req: Request<pb::NodePublishVolumeRequest>,
    ) -> Result<Response<pb::NodePublishVolumeResponse>, Status> {
        let r = req.into_inner();
        some_id(&r.volume_id)?;
        let target = path_of("target path", &r.target_path)?;
        let cap = r
            .volume_capability
            .ok_or_else(|| Status::invalid_argument("no volume capability"))?;
        let (fs, _) = fs_of(&cap, &r.volume_context)?;
        let staging = path_of("staging target path", &r.staging_target_path)?;
        let id = volume_id(&r.volume_id)?;
        let ro = read_only(&cap, r.readonly);
        let single = single_writer(&cap);
        self.exclusive(id, move |host, staged| {
            let dev = {
                let s = staged.lock().unwrap();
                let st = s.get(&id).ok_or_else(|| {
                    Status::failed_precondition(format!("volume {id:032x} is not staged here"))
                })?;
                if st.staging != staging {
                    return Err(Status::failed_precondition(format!(
                        "volume {id:032x} is staged at {}",
                        st.staging.display()
                    )));
                }
                if st.fs.is_some() != fs.is_some() {
                    return Err(Status::already_exists(format!(
                        "volume {id:032x} is staged as {}",
                        st.fs.as_deref().unwrap_or("a raw device")
                    )));
                }
                host.path(&st.dev)
            };
            if host.mounted(&target).map_err(internal)? {
                return Ok(());
            }
            if single {
                // ReadWriteOncePod: one target at a time.
                let at = host.mounts_of(&dev).map_err(internal)?;
                if let Some(m) = at.iter().find(|m| **m != staging) {
                    return Err(Status::failed_precondition(format!(
                        "volume {id:032x} is for one pod and is published at {}",
                        m.display()
                    )));
                }
            }
            match fs {
                Some(_) => host.bind(&staging, &target, ro, false),
                None => host.bind(&dev, &target, ro, true),
            }
            .map_err(internal)
        })
        .await?;
        Ok(Response::new(pb::NodePublishVolumeResponse {}))
    }

    async fn node_unpublish_volume(
        &self,
        req: Request<pb::NodeUnpublishVolumeRequest>,
    ) -> Result<Response<pb::NodeUnpublishVolumeResponse>, Status> {
        let r = req.into_inner();
        some_id(&r.volume_id)?;
        let target = path_of("target path", &r.target_path)?;
        let id = volume_id(&r.volume_id)?;
        self.exclusive(id, move |host, _| {
            if host.mounted(&target).map_err(internal)? {
                host.unmount(&target).map_err(internal)?;
            }
            host.remove(&target).map_err(internal)
        })
        .await?;
        Ok(Response::new(pb::NodeUnpublishVolumeResponse {}))
    }

    async fn node_get_volume_stats(
        &self,
        req: Request<pb::NodeGetVolumeStatsRequest>,
    ) -> Result<Response<pb::NodeGetVolumeStatsResponse>, Status> {
        let r = req.into_inner();
        some_id(&r.volume_id)?;
        if r.volume_path.is_empty() {
            return Err(Status::invalid_argument("no volume path"));
        }
        let id = volume_id(&r.volume_id)?;
        // Nothing is published at a path that isn't absolute.
        let path = path_of("volume path", &r.volume_path)
            .map_err(|e| Status::not_found(e.message().to_string()))?;
        let (host, staged) = (self.host.clone(), self.staged.clone());
        // Not exclusive: stats are read while other calls run.
        let (stats, failed) = tokio::task::spawn_blocking(move || {
            let (device, failed) = {
                let s = staged.lock().unwrap();
                let st = s.get(&id).ok_or_else(|| {
                    Status::not_found(format!("volume {id:032x} is not staged here"))
                })?;
                (st.fs.is_none(), host.failed(&st.dev))
            };
            let stats = host
                .stats(&path, device)
                .map_err(internal)?
                .ok_or_else(|| Status::not_found(format!("{}: not found", path.display())))?;
            Ok::<_, Status>((stats, failed))
        })
        .await
        .map_err(|e| Status::internal(e.to_string()))??;
        use pb::volume_usage::Unit;
        let mut usage = vec![pb::VolumeUsage {
            available: stats.bytes_available as i64,
            total: stats.bytes_total as i64,
            used: stats.bytes_used as i64,
            unit: Unit::Bytes as i32,
        }];
        if stats.inodes_total > 0 {
            usage.push(pb::VolumeUsage {
                available: stats.inodes_free as i64,
                total: stats.inodes_total as i64,
                used: stats.inodes_used as i64,
                unit: Unit::Inodes as i32,
            });
        }
        Ok(Response::new(pb::NodeGetVolumeStatsResponse {
            usage,
            volume_condition: Some(pb::VolumeCondition {
                abnormal: failed.is_some(),
                message: failed
                    .map_or_else(|| "served".into(), |m| format!("its device stopped: {m}")),
            }),
        }))
    }

    async fn node_expand_volume(
        &self,
        req: Request<pb::NodeExpandVolumeRequest>,
    ) -> Result<Response<pb::NodeExpandVolumeResponse>, Status> {
        let r = req.into_inner();
        some_id(&r.volume_id)?;
        if r.volume_path.is_empty() {
            return Err(Status::invalid_argument("no volume path"));
        }
        let id = volume_id(&r.volume_id)?;
        let want = r
            .capacity_range
            .as_ref()
            .map_or(0, |c| c.required_bytes.max(0) as u64);
        let bytes = self
            .exclusive(id, move |host, staged| {
                let (dev, staging, fs) = {
                    let s = staged.lock().unwrap();
                    let st = s.get(&id).ok_or_else(|| {
                        Status::not_found(format!("volume {id:032x} is not staged here"))
                    })?;
                    (host.path(&st.dev), st.staging.clone(), st.fs.clone())
                };
                // The device follows the volume's header (hyperstor-ublk).
                let t = std::time::Instant::now();
                let mut size = host.size(&dev).map_err(internal)?;
                while size < want {
                    if t.elapsed() > GROW_WAIT {
                        return Err(Status::failed_precondition(format!(
                            "volume {id:032x}'s device is {size} bytes after {}s, not {want}: the kernel may not resize ublk devices (Linux 6.16 can); stage it again",
                            GROW_WAIT.as_secs()
                        )));
                    }
                    std::thread::sleep(Duration::from_millis(100));
                    size = host.size(&dev).map_err(internal)?;
                }
                if let Some(fs) = &fs {
                    host.grow(&dev, &staging, fs).map_err(internal)?;
                }
                Ok(size)
            })
            .await?;
        Ok(Response::new(pb::NodeExpandVolumeResponse {
            capacity_bytes: bytes as i64,
        }))
    }

    async fn node_get_capabilities(
        &self,
        _: Request<pb::NodeGetCapabilitiesRequest>,
    ) -> Result<Response<pb::NodeGetCapabilitiesResponse>, Status> {
        use pb::node_service_capability::{Rpc, Type, rpc};
        let capabilities = [
            rpc::Type::StageUnstageVolume,
            rpc::Type::ExpandVolume,
            rpc::Type::GetVolumeStats,
            rpc::Type::VolumeCondition,
            rpc::Type::SingleNodeMultiWriter,
        ]
        .into_iter()
        .map(|t| pb::NodeServiceCapability {
            r#type: Some(Type::Rpc(Rpc { r#type: t as i32 })),
        })
        .collect();
        Ok(Response::new(pb::NodeGetCapabilitiesResponse {
            capabilities,
        }))
    }

    async fn node_get_info(
        &self,
        _: Request<pb::NodeGetInfoRequest>,
    ) -> Result<Response<pb::NodeGetInfoResponse>, Status> {
        // No topology in C1 (D403).
        Ok(Response::new(pb::NodeGetInfoResponse {
            node_id: self.node.clone(),
            max_volumes_per_node: 0,
            accessible_topology: None,
        }))
    }
}
