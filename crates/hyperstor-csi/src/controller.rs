//! The controller's CSI services: Identity and Controller (31-csi.md
//! §34.1–§34.3, §34.5, D390–D393, D397, D398, D400, D403).
//!
//! Every call is idempotent as CSI asks: Kubernetes' sidecars retry after
//! a lost answer, and a retry must find what the first call did. Volume
//! ids are derived from CSI names (D397), so a retried `CreateVolume`
//! looks for its id before making one.

use crate::api::{Api, ApiError, NewClone, NewVolume, Snap, Vol};
use crate::id;
use crate::pb;
use pb::volume_capability::AccessType;
use pb::volume_capability::access_mode::Mode;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use tonic::{Request, Response, Status};

/// The volumes' block size: sizes are rounded up to it.
pub const BLOCK: u64 = 4096;

/// A volume's size when the request names none.
pub const DEFAULT_SIZE: u64 = 1 << 30;

/// The StorageClass's parameters (D393).
pub mod param {
    /// A hyperstor pool id; absent: the project's `pool` property (D360).
    pub const POOL: &str = "pool";
    /// A hyperstor project id.
    pub const PROJECT: &str = "project";
    /// The project by its id in a glidex directory (D311).
    pub const DIRECTORY_PROJECT: &str = "directoryProject";
    /// The filesystem the node makes: `ext4` (default) or `xfs`.
    pub const FS_TYPE: &str = "fsType";
}

/// What the driver calls itself, and its version.
#[derive(Debug, Clone)]
pub struct Plugin {
    /// The CSIDriver's name.
    pub name: String,
    pub version: String,
}

impl Default for Plugin {
    fn default() -> Self {
        Plugin {
            name: "csi.hyperstor.io".into(),
            version: env!("CARGO_PKG_VERSION").into(),
        }
    }
}

/// The Identity service: the same for the controller and the node.
pub struct Identity {
    pub plugin: Plugin,
}

#[tonic::async_trait]
impl pb::identity_server::Identity for Identity {
    async fn get_plugin_info(
        &self,
        _: Request<pb::GetPluginInfoRequest>,
    ) -> Result<Response<pb::GetPluginInfoResponse>, Status> {
        Ok(Response::new(pb::GetPluginInfoResponse {
            name: self.plugin.name.clone(),
            vendor_version: self.plugin.version.clone(),
            manifest: HashMap::new(),
        }))
    }

    async fn get_plugin_capabilities(
        &self,
        _: Request<pb::GetPluginCapabilitiesRequest>,
    ) -> Result<Response<pb::GetPluginCapabilitiesResponse>, Status> {
        use pb::plugin_capability::{Service, Type, VolumeExpansion, service, volume_expansion};
        // What the driver does as a whole, answered alike by both halves:
        // the node's process has a controller too, on another socket. No
        // topology in C1 (D403).
        let capabilities = vec![
            pb::PluginCapability {
                r#type: Some(Type::VolumeExpansion(VolumeExpansion {
                    r#type: volume_expansion::Type::Online as i32,
                })),
            },
            pb::PluginCapability {
                r#type: Some(Type::Service(Service {
                    r#type: service::Type::ControllerService as i32,
                })),
            },
        ];
        Ok(Response::new(pb::GetPluginCapabilitiesResponse {
            capabilities,
        }))
    }

    async fn probe(
        &self,
        _: Request<pb::ProbeRequest>,
    ) -> Result<Response<pb::ProbeResponse>, Status> {
        Ok(Response::new(pb::ProbeResponse { ready: Some(true) }))
    }
}

/// The Controller service, for one Kubernetes cluster (D393).
pub struct Controller<A> {
    pub api: Arc<A>,
    /// The Kubernetes cluster's id, which volume ids are derived with
    /// (D397).
    pub cluster: String,
    /// Held per volume by what takes, clones or deletes its snapshots, or
    /// deletes it: a volume isn't deleted under a snapshot being taken.
    busy: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
}

fn status(e: ApiError) -> Status {
    match e {
        ApiError::NotFound(m) => Status::not_found(m),
        ApiError::AlreadyExists(m) => Status::already_exists(m),
        ApiError::Precondition(m) => Status::failed_precondition(m),
        ApiError::Invalid(m) => Status::invalid_argument(m),
        ApiError::Denied(m) => Status::permission_denied(m),
        ApiError::Unavailable(m) => Status::unavailable(m),
        ApiError::Other(m) => Status::internal(m),
    }
}

/// Whether the driver serves `c` (D392): one node writing, or reading,
/// as a filesystem of a kind it makes or as a raw block device.
/// ReadOnlyMany comes with read-only snapshot attachments (C4).
pub fn supported(c: &pb::VolumeCapability) -> Result<(), String> {
    let mode = c
        .access_mode
        .as_ref()
        .map(|m| m.mode())
        .ok_or("a capability names no access mode")?;
    match mode {
        Mode::SingleNodeWriter
        | Mode::SingleNodeSingleWriter
        | Mode::SingleNodeMultiWriter
        | Mode::SingleNodeReaderOnly => {}
        m => {
            return Err(format!(
                "access mode {} is not served: one node at a time",
                m.as_str_name()
            ));
        }
    }
    match &c.access_type {
        Some(AccessType::Block(_)) => Ok(()),
        Some(AccessType::Mount(m)) => match m.fs_type.as_str() {
            "" | "ext4" | "xfs" => Ok(()),
            f => Err(format!("filesystem {f:?}: ext4 or xfs")),
        },
        None => Err("a capability names neither block nor mount".into()),
    }
}

fn check_all(caps: &[pb::VolumeCapability]) -> Result<(), Status> {
    if caps.is_empty() {
        return Err(Status::invalid_argument("no volume capabilities"));
    }
    for c in caps {
        supported(c).map_err(Status::invalid_argument)?;
    }
    Ok(())
}

/// The size to make for `range`: the required bytes, or the default,
/// rounded up to a block, within the limit.
pub fn size_for(range: Option<&pb::CapacityRange>) -> Result<u64, Status> {
    let (req, limit) = range.map_or((0, 0), |r| (r.required_bytes, r.limit_bytes));
    if req < 0 || limit < 0 {
        return Err(Status::invalid_argument("negative capacity"));
    }
    let (req, limit) = (req as u64, limit as u64);
    let want = if req == 0 {
        if limit != 0 {
            limit.min(DEFAULT_SIZE)
        } else {
            DEFAULT_SIZE
        }
    } else {
        req
    };
    let size = want.div_ceil(BLOCK) * BLOCK;
    if limit != 0 && size > limit {
        return Err(Status::out_of_range(format!(
            "{req} bytes rounded to {size} is over the limit of {limit}"
        )));
    }
    if size == 0 {
        return Err(Status::out_of_range("the limit is under one block"));
    }
    Ok(size)
}

/// Whether a volume of `size` answers `range`.
fn fits(size: u64, range: Option<&pb::CapacityRange>) -> bool {
    let (req, limit) = range.map_or((0, 0), |r| {
        (r.required_bytes.max(0) as u64, r.limit_bytes.max(0) as u64)
    });
    size >= req && (limit == 0 || size <= limit)
}

fn parse_u32(params: &HashMap<String, String>, key: &str) -> Result<u32, Status> {
    match params.get(key) {
        None => Ok(0),
        Some(v) => v
            .parse()
            .map_err(|_| Status::invalid_argument(format!("parameter {key}={v:?}: a number"))),
    }
}

/// What a volume is made from.
enum Source {
    Snapshot(String, u64),
    Volume(String),
}

impl Source {
    fn of(s: &pb::VolumeContentSource) -> Result<Source, Status> {
        use pb::volume_content_source::Type;
        match &s.r#type {
            None => Err(Status::invalid_argument("a content source of no kind")),
            Some(Type::Snapshot(s)) if s.snapshot_id.is_empty() => {
                Err(Status::invalid_argument("no source snapshot id"))
            }
            Some(Type::Volume(v)) if v.volume_id.is_empty() => {
                Err(Status::invalid_argument("no source volume id"))
            }
            Some(Type::Snapshot(s)) => id::parse_snapshot_id(&s.snapshot_id)
                .map(|(v, e)| Source::Snapshot(v.to_string(), e))
                .ok_or_else(|| Status::not_found(format!("snapshot {:?}", s.snapshot_id))),
            Some(Type::Volume(v)) => Ok(Source::Volume(v.volume_id.clone())),
        }
    }

    fn volume(&self) -> &str {
        match self {
            Source::Snapshot(v, _) | Source::Volume(v) => v,
        }
    }
}

/// A snapshot as CSI has it: cut at once, so ready. `size` is its volume's
/// now, which is what a clone of it gets.
fn snapshot_pb(s: &Snap, size: u64) -> pb::Snapshot {
    pb::Snapshot {
        size_bytes: size as i64,
        snapshot_id: id::snapshot_id(&s.volume, s.epoch),
        source_volume_id: s.volume.clone(),
        creation_time: Some(prost_types::Timestamp {
            seconds: s.taken_unix as i64,
            nanos: 0,
        }),
        ready_to_use: true,
        group_snapshot_id: String::new(),
    }
}

impl<A: Api> Controller<A> {
    pub fn new(api: Arc<A>, cluster: String) -> Self {
        Controller {
            api,
            cluster,
            busy: Mutex::new(HashMap::new()),
        }
    }

    /// Volume `id`, kept from the other calls that hold it.
    async fn hold(&self, id: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = {
            let mut busy = self.busy.lock().unwrap();
            busy.retain(|_, l| l.strong_count() > 0);
            match busy.get(id).and_then(Weak::upgrade) {
                Some(l) => l,
                None => {
                    let l = Arc::new(tokio::sync::Mutex::new(()));
                    busy.insert(id.to_string(), Arc::downgrade(&l));
                    l
                }
            }
        };
        lock.lock_owned().await
    }

    /// Makes volume `new` from `source`, of at least `size` bytes, or goes
    /// on with the one a call before this made (§34.5). A clone is made in
    /// its source's pool and of its size, then grown.
    async fn create_from(
        &self,
        source: &Source,
        new: NewVolume,
        range: Option<&pb::CapacityRange>,
    ) -> Result<Vol, Status> {
        // No size asked: the source's. (`size_for` would give the default.)
        let asked = range
            .filter(|r| r.required_bytes > 0)
            .map_or(0, |_| new.size);
        let _held = self.hold(source.volume()).await;
        let v = match self.find(&new.id).await? {
            Some(v) => v,
            None => {
                let Some(from) = self.find(source.volume()).await? else {
                    return Err(Status::not_found(format!("volume {}", source.volume())));
                };
                if new.pool != 0 && new.pool != from.pool {
                    return Err(Status::invalid_argument(format!(
                        "the source is in pool {}, where a clone stays; the StorageClass names pool {}",
                        from.pool, new.pool
                    )));
                }
                if !fits(from.size.max(asked), range) {
                    return Err(Status::out_of_range(format!(
                        "the source has {} bytes, over the limit",
                        from.size
                    )));
                }
                let epoch = match source {
                    Source::Snapshot(v, epoch) => {
                        let snaps = self.api.list_snapshots(Some(v)).await.map_err(status)?;
                        if !snaps.iter().any(|s| s.epoch == *epoch) {
                            return Err(Status::not_found(format!(
                                "snapshot {}",
                                id::snapshot_id(v, *epoch)
                            )));
                        }
                        *epoch
                    }
                    // The sweep deletes it once the clone is gone.
                    Source::Volume(v) => {
                        let name = id::clone_snapshot(&self.cluster, &new.id);
                        self.api
                            .create_snapshot(v, &name)
                            .await
                            .map_err(status)?
                            .epoch
                    }
                };
                let made = self
                    .api
                    .clone_volume(NewClone {
                        volume: from.id,
                        epoch,
                        id: new.id.clone(),
                        name: new.name.clone(),
                        project: new.project,
                        directory_project: new.directory_project,
                    })
                    .await;
                match made {
                    Ok(v) => v,
                    // Made by a call whose answer was lost.
                    Err(ApiError::AlreadyExists(m)) => self
                        .find(&new.id)
                        .await?
                        .ok_or_else(|| Status::aborted(m))?,
                    Err(e) => return Err(status(e)),
                }
            }
        };
        if new.pool != 0 && v.pool != new.pool {
            return Err(Status::already_exists(format!(
                "volume {:?} exists in pool {}",
                new.name, v.pool
            )));
        }
        // Not grown yet: the call that made it stopped there.
        let v = if v.size < asked {
            self.api.expand_volume(&v.id, asked).await.map_err(status)?
        } else {
            v
        };
        if !fits(v.size, range) {
            return Err(Status::already_exists(format!(
                "volume {:?} exists with {} bytes",
                new.name, v.size
            )));
        }
        Ok(v)
    }

    /// Deletes the snapshots this driver took to clone volumes whose
    /// clones are gone, from the trash too: until then they are read
    /// through. Returns how many.
    pub async fn sweep(&self) -> Result<usize, Status> {
        let ours = |s: &Snap| id::cloned_for(&self.cluster, &s.name).map(str::to_string);
        let snaps = self.api.list_snapshots(None).await.map_err(status)?;
        let mut swept = 0;
        for s in &snaps {
            let Some(clone) = ours(s) else { continue };
            // Held: no clone is being made of it. The trash is read after
            // the volumes, so one on its way there isn't missed.
            let _held = self.hold(&s.volume).await;
            if self.find(&clone).await?.is_some()
                || self
                    .api
                    .list_trashed()
                    .await
                    .map_err(status)?
                    .contains(&clone)
            {
                continue;
            }
            match self.api.delete_snapshot(&s.volume, s.epoch).await {
                Ok(()) => swept += 1,
                // Another's clone of it, or already gone.
                Err(ApiError::Precondition(_) | ApiError::NotFound(_)) => {}
                Err(e) => return Err(status(e)),
            }
        }
        Ok(swept)
    }

    async fn find(&self, id: &str) -> Result<Option<Vol>, Status> {
        if !id::is_volume_id(id) {
            return Ok(None);
        }
        let vols = self.api.list_volumes(0).await.map_err(status)?;
        Ok(vols.into_iter().find(|v| v.id == id))
    }

    fn created(
        v: &Vol,
        params: &HashMap<String, String>,
        source: Option<pb::VolumeContentSource>,
    ) -> pb::CreateVolumeResponse {
        let mut context = HashMap::new();
        context.insert(param::POOL.to_string(), v.pool.to_string());
        if let Some(f) = params.get(param::FS_TYPE) {
            context.insert(param::FS_TYPE.to_string(), f.clone());
        }
        pb::CreateVolumeResponse {
            volume: Some(pb::Volume {
                capacity_bytes: v.size as i64,
                volume_id: v.id.clone(),
                volume_context: context,
                content_source: source,
                accessible_topology: vec![],
            }),
        }
    }
}

#[tonic::async_trait]
impl<A: Api> pb::controller_server::Controller for Controller<A> {
    async fn create_volume(
        &self,
        req: Request<pb::CreateVolumeRequest>,
    ) -> Result<Response<pb::CreateVolumeResponse>, Status> {
        let r = req.into_inner();
        if r.name.is_empty() {
            return Err(Status::invalid_argument("no name"));
        }
        check_all(&r.volume_capabilities)?;
        let source = r
            .volume_content_source
            .as_ref()
            .map(Source::of)
            .transpose()?;
        let size = size_for(r.capacity_range.as_ref())?;
        let pool = parse_u32(&r.parameters, param::POOL)?;
        let project = parse_u32(&r.parameters, param::PROJECT)?;
        let directory_project = r
            .parameters
            .get(param::DIRECTORY_PROJECT)
            .cloned()
            .unwrap_or_default();
        if let Some(f) = r.parameters.get(param::FS_TYPE)
            && !matches!(f.as_str(), "ext4" | "xfs")
        {
            return Err(Status::invalid_argument(format!(
                "{}={f:?}: ext4 or xfs",
                param::FS_TYPE
            )));
        }
        let id = id::volume_id(&self.cluster, &r.name);
        let new = NewVolume {
            id: id.clone(),
            pool,
            size,
            name: r.name.clone(),
            project,
            directory_project,
        };
        if let Some(source) = source {
            let v = self
                .create_from(&source, new, r.capacity_range.as_ref())
                .await?;
            return Ok(Response::new(Self::created(
                &v,
                &r.parameters,
                r.volume_content_source,
            )));
        }
        // A retry finds what the first call made (D397).
        let same = |v: &Vol| -> Result<(), Status> {
            if !fits(v.size, r.capacity_range.as_ref()) || (pool != 0 && v.pool != pool) {
                return Err(Status::already_exists(format!(
                    "volume {:?} exists with {} bytes in pool {}",
                    r.name, v.size, v.pool
                )));
            }
            Ok(())
        };
        if let Some(v) = self.find(&id).await? {
            same(&v)?;
            return Ok(Response::new(Self::created(&v, &r.parameters, None)));
        }
        let v = match self.api.create_volume(new).await {
            Ok(v) => v,
            // Made by a call whose answer was lost, or by one racing it.
            Err(ApiError::AlreadyExists(m)) => match self.find(&id).await? {
                Some(v) => v,
                None => return Err(Status::aborted(m)),
            },
            Err(e) => return Err(status(e)),
        };
        same(&v)?;
        Ok(Response::new(Self::created(&v, &r.parameters, None)))
    }

    async fn delete_volume(
        &self,
        req: Request<pb::DeleteVolumeRequest>,
    ) -> Result<Response<pb::DeleteVolumeResponse>, Status> {
        let id = req.into_inner().volume_id;
        if id.is_empty() {
            return Err(Status::invalid_argument("no volume id"));
        }
        // An id that isn't ours, or a volume already gone, is deleted.
        if !id::is_volume_id(&id) {
            return Ok(Response::new(pb::DeleteVolumeResponse {}));
        }
        // Its snapshots would go to the trash with it, and CSI has them
        // outlive it: refused, unchanged, while it has any. Those it was
        // cloned through don't count: the cluster refuses while the clones
        // read them.
        let _held = self.hold(&id).await;
        match self.api.list_snapshots(Some(&id)).await {
            Ok(s) => {
                let n = s.iter().filter(|s| !id::is_clone_snapshot(&s.name)).count();
                if n > 0 {
                    return Err(Status::failed_precondition(format!(
                        "volume {id} has {n} snapshots: delete them first"
                    )));
                }
            }
            Err(ApiError::NotFound(_)) => {
                return Ok(Response::new(pb::DeleteVolumeResponse {}));
            }
            Err(e) => return Err(status(e)),
        }
        match self.api.delete_volume(&id).await {
            Ok(()) | Err(ApiError::NotFound(_)) => Ok(Response::new(pb::DeleteVolumeResponse {})),
            Err(e) => Err(status(e)),
        }
    }

    async fn controller_publish_volume(
        &self,
        req: Request<pb::ControllerPublishVolumeRequest>,
    ) -> Result<Response<pb::ControllerPublishVolumeResponse>, Status> {
        let r = req.into_inner();
        if r.volume_id.is_empty() {
            return Err(Status::invalid_argument("no volume id"));
        }
        if r.node_id.is_empty() {
            return Err(Status::invalid_argument("no node id"));
        }
        let cap = r
            .volume_capability
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("no volume capability"))?;
        supported(cap).map_err(Status::invalid_argument)?;
        if self.find(&r.volume_id).await?.is_none() {
            return Err(Status::not_found(format!("volume {}", r.volume_id)));
        }
        // The attach itself happens on the node, when it stages the
        // volume (§34.4): Kubernetes keeps it on one node at a time.
        let mut context = HashMap::new();
        context.insert("host".to_string(), r.node_id.clone());
        Ok(Response::new(pb::ControllerPublishVolumeResponse {
            publish_context: context,
        }))
    }

    async fn controller_unpublish_volume(
        &self,
        req: Request<pb::ControllerUnpublishVolumeRequest>,
    ) -> Result<Response<pb::ControllerUnpublishVolumeResponse>, Status> {
        let r = req.into_inner();
        if r.volume_id.is_empty() {
            return Err(Status::invalid_argument("no volume id"));
        }
        // The node's unstage released the lease.
        Ok(Response::new(pb::ControllerUnpublishVolumeResponse {}))
    }

    async fn validate_volume_capabilities(
        &self,
        req: Request<pb::ValidateVolumeCapabilitiesRequest>,
    ) -> Result<Response<pb::ValidateVolumeCapabilitiesResponse>, Status> {
        let r = req.into_inner();
        if r.volume_id.is_empty() {
            return Err(Status::invalid_argument("no volume id"));
        }
        if r.volume_capabilities.is_empty() {
            return Err(Status::invalid_argument("no volume capabilities"));
        }
        if self.find(&r.volume_id).await?.is_none() {
            return Err(Status::not_found(format!("volume {}", r.volume_id)));
        }
        let unsupported = r
            .volume_capabilities
            .iter()
            .find_map(|c| supported(c).err());
        Ok(Response::new(match unsupported {
            Some(why) => pb::ValidateVolumeCapabilitiesResponse {
                confirmed: None,
                message: why,
            },
            None => pb::ValidateVolumeCapabilitiesResponse {
                confirmed: Some(pb::validate_volume_capabilities_response::Confirmed {
                    volume_context: r.volume_context,
                    volume_capabilities: r.volume_capabilities,
                    parameters: r.parameters,
                    mutable_parameters: r.mutable_parameters,
                }),
                message: String::new(),
            },
        }))
    }

    async fn list_volumes(
        &self,
        req: Request<pb::ListVolumesRequest>,
    ) -> Result<Response<pb::ListVolumesResponse>, Status> {
        let r = req.into_inner();
        if r.max_entries < 0 {
            return Err(Status::invalid_argument("negative max_entries"));
        }
        let mut vols = self.api.list_volumes(0).await.map_err(status)?;
        vols.sort_by(|a, b| a.id.cmp(&b.id));
        // The token is the last id given: volumes made or deleted between
        // pages don't shift the others.
        let start = if r.starting_token.is_empty() {
            0
        } else {
            if !id::is_volume_id(&r.starting_token) {
                return Err(Status::aborted(format!(
                    "starting token {:?}",
                    r.starting_token
                )));
            }
            vols.partition_point(|v| v.id.as_str() <= r.starting_token.as_str())
        };
        let max = if r.max_entries == 0 {
            usize::MAX
        } else {
            r.max_entries as usize
        };
        let page: Vec<_> = vols[start..].iter().take(max).collect();
        let next_token = if start + page.len() < vols.len() {
            page.last().map(|v| v.id.clone()).unwrap_or_default()
        } else {
            String::new()
        };
        Ok(Response::new(pb::ListVolumesResponse {
            entries: page
                .into_iter()
                .map(|v| pb::list_volumes_response::Entry {
                    volume: Some(pb::Volume {
                        capacity_bytes: v.size as i64,
                        volume_id: v.id.clone(),
                        ..Default::default()
                    }),
                    status: None,
                })
                .collect(),
            next_token,
        }))
    }

    async fn get_capacity(
        &self,
        req: Request<pb::GetCapacityRequest>,
    ) -> Result<Response<pb::GetCapacityResponse>, Status> {
        let r = req.into_inner();
        if let Some(c) = &r.volume_capabilities.first() {
            supported(c).map_err(Status::invalid_argument)?;
        }
        let pool = parse_u32(&r.parameters, param::POOL)?;
        // Without a pool, the project's pool property decides where a
        // volume goes, which the controller can't see: report none.
        let free = if pool == 0 {
            0
        } else {
            self.api.pool_free(pool).await.map_err(status)?.unwrap_or(0)
        };
        Ok(Response::new(pb::GetCapacityResponse {
            available_capacity: free.min(i64::MAX as u64) as i64,
            maximum_volume_size: None,
            minimum_volume_size: Some(BLOCK as i64),
        }))
    }

    async fn controller_get_capabilities(
        &self,
        _: Request<pb::ControllerGetCapabilitiesRequest>,
    ) -> Result<Response<pb::ControllerGetCapabilitiesResponse>, Status> {
        use pb::controller_service_capability::{Rpc, Type, rpc};
        let rpcs = [
            rpc::Type::CreateDeleteVolume,
            rpc::Type::PublishUnpublishVolume,
            rpc::Type::ListVolumes,
            rpc::Type::GetCapacity,
            rpc::Type::ExpandVolume,
            rpc::Type::SingleNodeMultiWriter,
            rpc::Type::CreateDeleteSnapshot,
            rpc::Type::ListSnapshots,
            rpc::Type::CloneVolume,
        ];
        Ok(Response::new(pb::ControllerGetCapabilitiesResponse {
            capabilities: rpcs
                .into_iter()
                .map(|t| pb::ControllerServiceCapability {
                    r#type: Some(Type::Rpc(Rpc { r#type: t as i32 })),
                })
                .collect(),
        }))
    }

    async fn create_snapshot(
        &self,
        req: Request<pb::CreateSnapshotRequest>,
    ) -> Result<Response<pb::CreateSnapshotResponse>, Status> {
        let r = req.into_inner();
        if r.source_volume_id.is_empty() {
            return Err(Status::invalid_argument("no source volume id"));
        }
        if r.name.is_empty() {
            return Err(Status::invalid_argument("no name"));
        }
        if id::is_clone_snapshot(&r.name) {
            return Err(Status::invalid_argument(format!(
                "{:?}: a name the driver keeps for its own",
                r.name
            )));
        }
        let _held = self.hold(&r.source_volume_id).await;
        let Some(v) = self.find(&r.source_volume_id).await? else {
            return Err(Status::not_found(format!("volume {}", r.source_volume_id)));
        };
        // The cluster keeps a name unique within its volume (D398); CSI,
        // across them.
        let all = self.api.list_snapshots(None).await.map_err(status)?;
        if let Some(s) = all.iter().find(|s| s.name == r.name && s.volume != v.id) {
            return Err(Status::already_exists(format!(
                "snapshot {:?} is of volume {}",
                r.name, s.volume
            )));
        }
        let s = self
            .api
            .create_snapshot(&v.id, &r.name)
            .await
            .map_err(status)?;
        Ok(Response::new(pb::CreateSnapshotResponse {
            snapshot: Some(snapshot_pb(&s, v.size)),
        }))
    }

    async fn delete_snapshot(
        &self,
        req: Request<pb::DeleteSnapshotRequest>,
    ) -> Result<Response<pb::DeleteSnapshotResponse>, Status> {
        let sid = req.into_inner().snapshot_id;
        if sid.is_empty() {
            return Err(Status::invalid_argument("no snapshot id"));
        }
        // An id that isn't ours, or a snapshot already gone, is deleted.
        let Some((volume, epoch)) = id::parse_snapshot_id(&sid) else {
            return Ok(Response::new(pb::DeleteSnapshotResponse {}));
        };
        let _held = self.hold(volume).await;
        match self.api.delete_snapshot(volume, epoch).await {
            Ok(()) | Err(ApiError::NotFound(_)) => Ok(Response::new(pb::DeleteSnapshotResponse {})),
            Err(e) => Err(status(e)),
        }
    }

    async fn list_snapshots(
        &self,
        req: Request<pb::ListSnapshotsRequest>,
    ) -> Result<Response<pb::ListSnapshotsResponse>, Status> {
        let r = req.into_inner();
        if r.max_entries < 0 {
            return Err(Status::invalid_argument("negative max_entries"));
        }
        // As the volumes' pages: the token is the last id given.
        let after = match r.starting_token.as_str() {
            "" => None,
            t => Some(
                id::parse_snapshot_id(t)
                    .ok_or_else(|| Status::aborted(format!("starting token {t:?}")))?,
            ),
        };
        // One snapshot, one volume's, or all; an id that isn't one names
        // none.
        let one = match r.snapshot_id.as_str() {
            "" => None,
            s => match id::parse_snapshot_id(s) {
                Some(s) => Some(s),
                None => return Ok(Response::new(Default::default())),
            },
        };
        let volume = match (one, r.source_volume_id.as_str()) {
            (Some((v, _)), s) if !s.is_empty() && s != v => {
                return Ok(Response::new(Default::default()));
            }
            (Some((v, _)), _) => Some(v),
            (None, "") => None,
            (None, s) if !id::is_volume_id(s) => {
                return Ok(Response::new(Default::default()));
            }
            (None, s) => Some(s),
        };
        let mut snaps = match self.api.list_snapshots(volume).await {
            Ok(s) => s,
            Err(ApiError::NotFound(_)) => vec![],
            Err(e) => return Err(status(e)),
        };
        let sizes: HashMap<String, u64> = self
            .api
            .list_volumes(0)
            .await
            .map_err(status)?
            .into_iter()
            .map(|v| (v.id, v.size))
            .collect();
        // One whose volume went between the two calls is gone too.
        snaps.retain(|s| {
            let at = (s.volume.as_str(), s.epoch);
            one.is_none_or(|o| o == at)
                && after.is_none_or(|a| at > a)
                && !id::is_clone_snapshot(&s.name)
                && sizes.contains_key(&s.volume)
        });
        snaps.sort_by(|a, b| (&a.volume, a.epoch).cmp(&(&b.volume, b.epoch)));
        let max = match r.max_entries {
            0 => usize::MAX,
            n => n as usize,
        };
        let more = snaps.len() > max;
        snaps.truncate(max);
        let next_token = match snaps.last() {
            Some(s) if more => id::snapshot_id(&s.volume, s.epoch),
            _ => String::new(),
        };
        Ok(Response::new(pb::ListSnapshotsResponse {
            entries: snaps
                .iter()
                .map(|s| pb::list_snapshots_response::Entry {
                    snapshot: Some(snapshot_pb(s, sizes[&s.volume])),
                })
                .collect(),
            next_token,
        }))
    }

    async fn controller_expand_volume(
        &self,
        req: Request<pb::ControllerExpandVolumeRequest>,
    ) -> Result<Response<pb::ControllerExpandVolumeResponse>, Status> {
        let r = req.into_inner();
        if r.volume_id.is_empty() {
            return Err(Status::invalid_argument("no volume id"));
        }
        if let Some(c) = &r.volume_capability {
            supported(c).map_err(Status::invalid_argument)?;
        }
        // Required here: without one, `size_for` would grow a small volume
        // to the default size.
        let range = r
            .capacity_range
            .filter(|c| c.required_bytes != 0 || c.limit_bytes != 0)
            .ok_or_else(|| Status::invalid_argument("no capacity range"))?;
        let size = size_for(Some(&range))?;
        let Some(v) = self.find(&r.volume_id).await? else {
            return Err(Status::not_found(format!("volume {}", r.volume_id)));
        };
        // A filesystem grows on the node; a raw block device needs
        // nothing more.
        let node = !matches!(
            r.volume_capability
                .as_ref()
                .and_then(|c| c.access_type.as_ref()),
            Some(AccessType::Block(_))
        );
        // Already as large: a retry, or a smaller ask, which never
        // shrinks it.
        let v = if v.size >= size {
            v
        } else {
            self.api.expand_volume(&v.id, size).await.map_err(status)?
        };
        Ok(Response::new(pb::ControllerExpandVolumeResponse {
            capacity_bytes: v.size as i64,
            node_expansion_required: node,
        }))
    }

    async fn controller_get_volume(
        &self,
        _: Request<pb::ControllerGetVolumeRequest>,
    ) -> Result<Response<pb::ControllerGetVolumeResponse>, Status> {
        Err(Status::unimplemented("not served"))
    }

    async fn controller_modify_volume(
        &self,
        _: Request<pb::ControllerModifyVolumeRequest>,
    ) -> Result<Response<pb::ControllerModifyVolumeResponse>, Status> {
        Err(Status::unimplemented("not served"))
    }
}
