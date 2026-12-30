//! `DatasetService` (29-hsfs.md §32.2, §32.3; 04-decisions.md D360, D361):
//! datasets by name and their properties, kept by `crate::datasets`.
//!
//! A tenant's properties are changed by whoever reaches the tenant; a
//! project's and a dataset's by whoever reaches the project, as for its
//! volumes and buckets (D301). One outside answers as one that doesn't
//! exist (D244).

use super::realms::Scope;
use super::{Api, audit, volume_result, with_reason};
use crate::datasets::{self, Entry, Id, Kind, Level, Path, Props, Source, Unresolved};
use crate::idowners;
use crate::tenancy::Tenancy;
use crate::tokens::TokenError;
use crate::{Admin, BucketDone, BucketOp, FsDone, FsOp, NameDone, NameOp};
use connectrpc::{ConnectError, RequestContext, ServiceRequest, ServiceResult};
use hyperstor_api::proto::hyperstor::v1 as pb;
use hyperstor_api::{DatasetService, DatasetServiceExt};
use hyperstor_reactor::chan::oneshot;
use hyperstor_s3::names::{Claim, Holder, Owner};
use std::collections::HashMap;
use std::sync::Arc;

/// How often the leader compares filesystems' counts with their quotas
/// (D558): as often as the walk counts their bytes (D339).
const QUOTA_EVERY_S: u64 = 30;

pub(super) fn register(api: Arc<Api>, router: connectrpc::Router) -> connectrpc::Router {
    DatasetServiceExt::register(api, router)
}

fn invalid(msg: impl Into<String>) -> ConnectError {
    with_reason(
        ConnectError::invalid_argument(msg.into()),
        "invalid_argument",
    )
}

fn not_found(what: &str) -> ConnectError {
    with_reason(ConnectError::not_found(format!("no {what}")), "not_found")
}

/// Extents as a request gives them: (guest, stored, len), 0 for a stored
/// start to pick and for the default length.
fn asks(e: impl Iterator<Item = (u32, u32, u32)>) -> Vec<idowners::Ask> {
    e.map(|(guest, stored, len)| idowners::Ask {
        guest,
        stored: (stored != 0).then_some(stored),
        len: if len == 0 { idowners::LEN } else { len },
    })
    .collect()
}

fn owner_pb(o: idowners::Owner) -> pb::FsOwner {
    pb::FsOwner {
        name: o.name,
        extents: o
            .extents
            .iter()
            .map(|e| pb::FsOwnerExtent {
                guest: e.guest,
                stored: e.stored,
                len: e.len,
                ..Default::default()
            })
            .collect(),
        created_unix: o.created_unix,
        created_by: o.created_by,
        deleted_unix: o.deleted_unix,
        ..Default::default()
    }
}

/// What a path resolved to, with what its properties come through.
struct Resolved {
    path: Path,
    name: String,
    kind: &'static str,
    chain: Vec<Level>,
    /// The tenant whose realm may use the pools named.
    tenant: u32,
    reached: bool,
}

impl Api {
    /// Runs `f` on the owners' rows (D591) off the API's thread.
    async fn owner_rows<T: Send + 'static>(
        &self,
        f: impl FnOnce(&crate::store::Db) -> Result<T, TokenError> + Send + 'static,
    ) -> Result<T, ConnectError> {
        let db = self.s3_store()?;
        match tokio::task::spawn_blocking(move || f(&db)).await {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(TokenError::NotFound)) => Err(not_found("such owner")),
            Ok(Err(TokenError::Refused {
                reason: reason @ ("already_exists" | "id_range_taken"),
                why,
            })) => Err(with_reason(ConnectError::already_exists(why), reason)),
            Ok(Err(TokenError::Refused {
                reason: "exhausted",
                why,
            })) => Err(with_reason(
                ConnectError::failed_precondition(why),
                "exhausted",
            )),
            Ok(Err(e)) => Err(self
                .store_error(e, "owners are written by the leader")
                .await),
            Err(e) => Err(ConnectError::internal(e.to_string())),
        }
    }

    /// Every live dataset: buckets and volumes not in the trash, with their
    /// tenant and project as the records say now (D300, D303).
    pub(super) async fn datasets(&self, tenancy: &Tenancy) -> Result<Vec<Entry>, ConnectError> {
        Ok(self.datasets_with(tenancy).await?.0)
    }

    /// As [`Self::datasets`], with each filesystem's own record (its
    /// layout, when it was made, what it was cloned from), by its id.
    pub(super) async fn datasets_with(
        &self,
        tenancy: &Tenancy,
    ) -> Result<(Vec<Entry>, HashMap<u128, hyperstor_fsmeta::FsInfo>), ConnectError> {
        let mut out = Vec::new();
        let mut infos = HashMap::new();
        let BucketDone::List(buckets) = self.bucket_op(BucketOp::List { tenant: None }).await?
        else {
            return Err(ConnectError::internal("a bucket list answered otherwise"));
        };
        for b in buckets {
            out.push(Entry {
                id: Id::Bucket(b.table),
                tenant: b.tenant,
                project: tenancy.bucket_project(b.tenant, b.project),
                name: b.name,
                pool: b.data_pool,
            });
        }
        let FsDone::List(filesystems) = self.fs_op(FsOp::List).await? else {
            return Err(ConnectError::internal(
                "a filesystem list answered otherwise",
            ));
        };
        for f in filesystems {
            let tenant = tenancy.tenant_of(f.tenant, f.project);
            out.push(Entry {
                id: Id::Filesystem(f.id),
                tenant,
                project: tenancy.project_of(tenant, f.project),
                name: f.name.clone(),
                pool: f.layout.pool,
            });
            infos.insert(f.id, f);
        }
        let (map, ..) = self.published().await?;
        for &pool in map.pools.keys().filter(|&&p| p != hyperstor_map::META_POOL) {
            let (reply, rx) = oneshot();
            self.tx
                .send(Admin::ListVolumes {
                    pool,
                    trash: false,
                    reply,
                })
                .map_err(|_| ConnectError::unavailable("map service stopped"))?;
            for v in volume_result(rx.recv().await)? {
                let tenant = tenancy.tenant_of(v.tenant, v.project);
                out.push(Entry {
                    id: Id::Volume(v.id),
                    tenant,
                    project: tenancy.project_of(tenant, v.project),
                    name: v.name,
                    pool: v.pool,
                });
            }
        }
        Ok((out, infos))
    }

    /// Claims `name` in `tenant`'s `project` for `owner` before it is made
    /// (D360, D424), refusing it when another live dataset there has it,
    /// audited as `op`. Datasets in no project, or unnamed, claim nothing.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn claim_name(
        &self,
        tenant: u32,
        project: u32,
        name: &str,
        owner: Owner,
        who: &str,
        op: &str,
        target: &str,
    ) -> Result<(), ConnectError> {
        let tenancy = self.tenancy().await?;
        let tenant = tenancy.tenant_of(tenant, project);
        let project = tenancy.project_of(tenant, project);
        if project == 0 || name.is_empty() {
            return Ok(());
        }
        match self
            .try_claim(&tenancy, tenant, project, name, owner)
            .await?
        {
            None => Ok(()),
            Some(why) => {
                audit(who, op, target, &format!("failed: {why}"));
                Err(with_reason(
                    ConnectError::already_exists(format!(
                        "{why}: a dataset's name is unique in its project"
                    )),
                    "dataset_exists",
                ))
            }
        }
    }

    /// Claims `name` in `project` (resolved) for `owner`, or says why not.
    /// A row held for a dataset that doesn't exist, past its grace, is
    /// taken over; until the index is complete the datasets are asked too.
    async fn try_claim(
        &self,
        tenancy: &Tenancy,
        tenant: u32,
        project: u32,
        name: &str,
        owner: Owner,
    ) -> Result<Option<String>, ConnectError> {
        let new = Holder {
            owner,
            claimed_ms: hyperstor_s3::now_ms(),
        };
        let mut replace = None;
        for _ in 0..8 {
            let claim = NameOp::Claim {
                project,
                name: name.into(),
                new,
                replace,
            };
            match self.name_op(claim).await? {
                NameDone::Claim(Claim::Claimed) => {
                    if !self.names_complete().await? {
                        let entries = self.datasets(tenancy).await?;
                        if let Some(why) = datasets::clash(tenancy, &entries, tenant, project, name)
                        {
                            self.release_resolved(project, name, owner).await;
                            return Ok(Some(why));
                        }
                    }
                    return Ok(None);
                }
                NameDone::Raced => replace = None,
                NameDone::Claim(Claim::Held(h)) => {
                    let entries = self.datasets(tenancy).await?;
                    if let Some(why) = datasets::clash(tenancy, &entries, tenant, project, name) {
                        return Ok(Some(why));
                    }
                    if h.fresh(new.claimed_ms) && h.owner != owner {
                        return Ok(Some(format!("{name:?} is being made in project {project}")));
                    }
                    replace = Some(h);
                }
                d => return Err(ConnectError::internal(format!("a claim answered {d:?}"))),
            }
        }
        Err(ConnectError::unavailable(format!(
            "name {name:?} kept changing in project {project}"
        )))
    }

    /// Frees `name` in `tenant`'s `project` if `owner` holds it (D424): its
    /// dataset was deleted, or never made. A failure is only logged: the
    /// next claim of the name finds its dataset gone.
    pub(super) async fn release_name(&self, tenant: u32, project: u32, name: &str, owner: Owner) {
        let Ok(tenancy) = self.tenancy().await else {
            return;
        };
        let tenant = tenancy.tenant_of(tenant, project);
        let project = tenancy.project_of(tenant, project);
        if project != 0 && !name.is_empty() {
            self.release_resolved(project, name, owner).await;
        }
    }

    async fn release_resolved(&self, project: u32, name: &str, owner: Owner) {
        let release = NameOp::Release {
            project,
            name: name.into(),
            owner,
        };
        if let Err(e) = self.name_op(release).await {
            eprintln!(
                "hyperstor-meta: name {name:?} of project {project} not freed: {}",
                e.message.as_deref().unwrap_or("")
            );
        }
    }

    /// The name a dataset of `tenant`'s `project` takes in place of `name`
    /// when its caller named none, claimed for `owner`: `name-SUFFIX`,
    /// `-2`… if `name` is taken in the project, else `name`.
    pub(super) async fn free_name(
        &self,
        tenant: u32,
        project: u32,
        name: &str,
        suffix: &str,
        owner: Owner,
    ) -> Result<String, ConnectError> {
        let tenancy = self.tenancy().await?;
        let tenant = tenancy.tenant_of(tenant, project);
        let project = tenancy.project_of(tenant, project);
        for _ in 0..8 {
            let entries = self.datasets(&tenancy).await?;
            let pick = if datasets::clash(&tenancy, &entries, tenant, project, name).is_none() {
                name.to_string()
            } else {
                datasets::free_name(&entries, tenant, project, name, suffix)
            };
            if project == 0
                || self
                    .try_claim(&tenancy, tenant, project, &pick, owner)
                    .await?
                    .is_none()
            {
                return Ok(pick);
            }
        }
        Err(ConnectError::unavailable(format!(
            "no free name for {name:?} in project {project}"
        )))
    }

    /// The filesystem `dataset` names (`tenant/project/name`, maybe with
    /// `@<id>`, or its id in hex) within `reach`: none for one outside,
    /// which answers as one that doesn't exist (D244).
    async fn filesystem_in(
        &self,
        reach: Option<Vec<String>>,
        dataset: &str,
    ) -> Result<Option<u128>, ConnectError> {
        let scope = self.scope(reach).await?;
        let tenancy = self.tenancy().await?;
        let entries = self.datasets(&tenancy).await?;
        let hex = dataset.len() == 32 && dataset.bytes().all(|b| b.is_ascii_hexdigit());
        let id = match datasets::resolve(&tenancy, &entries, dataset) {
            Ok(Path::Dataset(Id::Filesystem(id))) => Some(id),
            _ if hex => u128::from_str_radix(dataset, 16).ok(),
            _ => None,
        };
        Ok(id.filter(|id| {
            entries
                .iter()
                .any(|e| e.id == Id::Filesystem(*id) && scope.container(e.tenant, e.project))
        }))
    }

    /// Where a new filesystem named `dataset` (`tenant/project/name`)
    /// goes, as (tenant, project, name): a tenant's project, or its
    /// default one (`-`), within `scope` and owned as `who` may.
    async fn new_fs_place(
        &self,
        tenancy: &Tenancy,
        scope: &Scope,
        dataset: &str,
        who: &str,
        op: &str,
        target: &str,
    ) -> Result<(u32, u32, String, Option<Entry>), ConnectError> {
        let mut parts = dataset.splitn(3, '/');
        let (Some(tname), Some(pname), Some(name)) = (parts.next(), parts.next(), parts.next())
        else {
            return Err(invalid(format!(
                "{dataset:?}: a filesystem is named tenant/project/name"
            )));
        };
        if name.is_empty() || name.contains('@') || name.split('/').any(str::is_empty) {
            return Err(invalid(format!(
                "{name:?}: a filesystem's name is not empty, has no @, and no part of it \
                 between / is empty"
            )));
        }
        let entries = self.datasets(tenancy).await?;
        // A filesystem belongs to one tenant (20-tenants.md §24.3); its
        // project names it, or it is in the tenant's default project.
        let place = match pname {
            "-" => datasets::resolve(tenancy, &entries, tname).map(|p| match p {
                Path::Tenant(t) => Some((t, 0)),
                _ => None,
            }),
            _ => {
                datasets::resolve(tenancy, &entries, &format!("{tname}/{pname}")).map(|p| match p {
                    Path::Project(p) => Some((tenancy.tenant_of(0, p), p)),
                    _ => None,
                })
            }
        };
        match place {
            Ok(Some((t, p))) if t != 0 && scope.container(t, p) => {
                let (t, p) = super::project_owner(tenancy, t, p, who, op, target)?;
                // A child's parent is there already (D537).
                let parent = match datasets::parent_name(name) {
                    None => None,
                    // Only in a project (D553): one in none claims no
                    // name, so no destroy's mark guards it (D540, I622).
                    Some(_) if p == 0 => {
                        return Err(with_reason(
                            ConnectError::failed_precondition(format!(
                                "{dataset}: child filesystems are made in a project; \
                                 its tenant has no default project"
                            )),
                            "no_project",
                        ));
                    }
                    Some(pn) => {
                        let found = entries.iter().find(|e| {
                            e.id.kind() == Kind::Filesystem
                                && e.tenant == t
                                && e.project == p
                                && e.name == pn
                        });
                        match found {
                            Some(e) => Some(e.clone()),
                            None => {
                                return Err(with_reason(
                                    ConnectError::failed_precondition(format!(
                                        "{dataset}: no filesystem {} to be its parent: \
                                         make it first",
                                        dataset.rsplit_once('/').map(|x| x.0).unwrap_or("")
                                    )),
                                    "no_parent",
                                ));
                            }
                        }
                    }
                };
                Ok((t, p, name.to_string(), parent))
            }
            _ => Err(not_found(&format!("tenant or project of {dataset}"))),
        }
    }

    /// The full names (`tenant/project/name`) of filesystem `id`'s
    /// clones, of its snapshot `snapshot` or any (D528); their ids where
    /// they can't be read.
    async fn clone_names(&self, id: u128, snapshot: Option<&[u8]>) -> Vec<String> {
        let Ok(FsDone::Clones(clones)) = self.fs_op(FsOp::Clones(id)).await else {
            return Vec::new();
        };
        let tenancy = self.tenancy().await.ok();
        let mut out = Vec::new();
        for c in clones {
            if snapshot.is_some_and(|s| s != c.snapshot) {
                continue;
            }
            out.push(match (self.fs_op(FsOp::Get(c.id)).await, &tenancy) {
                (Ok(FsDone::Got(Some(info))), Some(tenancy)) => datasets::full_name(
                    tenancy,
                    &Entry {
                        id: Id::Filesystem(c.id),
                        tenant: info.tenant,
                        project: info.project,
                        name: info.name,
                        pool: info.layout.pool,
                    },
                    false,
                ),
                (Ok(FsDone::Got(Some(info))), None) => info.name,
                _ => format!("{:032x}", c.id),
            });
        }
        out
    }

    async fn fs_op(&self, op: FsOp) -> Result<FsDone, ConnectError> {
        volume_result(self.fs_op_raw(op).await?)
    }

    #[allow(clippy::type_complexity)]
    async fn fs_op_raw(
        &self,
        op: FsOp,
    ) -> Result<Option<Result<FsDone, (crate::VolumeFault, String)>>, ConnectError> {
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::Filesystems { op, reply })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        Ok(rx.recv().await)
    }

    /// Property `name` as `tenant`'s `project` inherits it, if set.
    async fn inherited(
        &self,
        tenant: u32,
        project: u32,
        name: &str,
    ) -> Result<Option<String>, ConnectError> {
        let tenancy = self.tenancy().await?;
        let tenant = tenancy.tenant_of(tenant, project);
        let project = tenancy.project_of(tenant, project);
        let props = self.realm_rows("properties", datasets::load).await?;
        Ok(props
            .get(&datasets::chain(None, tenant, project), name)
            .map(|v| v.to_string()))
    }

    async fn name_op(&self, op: NameOp) -> Result<NameDone, ConnectError> {
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::Names { op, reply })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        volume_result(rx.recv().await)
    }

    /// The full names of filesystem `id`'s children (D537), and of the
    /// names claimed below it lately that aren't yet: being made (D540).
    async fn children_of(
        &self,
        id: u128,
        info: &hyperstor_fsmeta::FsInfo,
        dataset: &str,
    ) -> Result<Vec<String>, ConnectError> {
        let tenancy = self.tenancy().await?;
        let entries = self.datasets(&tenancy).await?;
        let mut out = Vec::new();
        let mut known = Vec::new();
        if let Some(e) = entries.iter().find(|e| e.id == Id::Filesystem(id)) {
            let qualified = datasets::qualified(&entries);
            for k in datasets::descendants(&entries, e) {
                let i = entries.iter().position(|x| x.id == k.id).expect("listed");
                out.push(datasets::full_name(&tenancy, k, qualified[i]));
                known.push(k.name.clone());
            }
        }
        let np = self.name_project(info.tenant, info.project).await?;
        let below = match self
            .name_op(NameOp::ClaimedBelow {
                project: np,
                name: info.name.clone(),
            })
            .await?
        {
            NameDone::Below(b) => b,
            d => {
                return Err(ConnectError::internal(format!(
                    "a name scan answered {d:?}"
                )));
            }
        };
        // `tenant/project/` as the caller named this one.
        let base = dataset.strip_suffix(info.name.as_str()).unwrap_or("");
        for n in below {
            if !known.contains(&n) {
                out.push(format!("{base}{n} (being made)"));
            }
        }
        Ok(out)
    }

    /// A name operation answering whether a mark held or was made.
    async fn mark_op(&self, op: NameOp) -> Result<bool, ConnectError> {
        match self.name_op(op).await? {
            NameDone::Marked(m) | NameDone::Released(m) => Ok(m),
            d => Err(ConnectError::internal(format!(
                "a destroy's mark answered {d:?}"
            ))),
        }
    }

    /// The project as the name index keys it.
    async fn name_project(&self, tenant: u32, project: u32) -> Result<u32, ConnectError> {
        let tenancy = self.tenancy().await?;
        Ok(tenancy.project_of(tenancy.tenant_of(tenant, project), project))
    }

    async fn names_complete(&self) -> Result<bool, ConnectError> {
        match self.name_op(NameOp::Complete).await? {
            NameDone::Complete(c) => Ok(c),
            d => Err(ConnectError::internal(format!(
                "a name check answered {d:?}"
            ))),
        }
    }

    /// Indexes the datasets made before the name index (D424), on the
    /// leader, until it is complete: each named one of a project gets its
    /// row, with no grace, unless someone holds the name already.
    pub(super) async fn names_upkeep(self: Arc<Self>) {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            if !self.admin.runner.leads().await {
                continue;
            }
            match self.index_names().await {
                Ok(()) => return,
                Err(e) => eprintln!(
                    "hyperstor-meta: names not indexed yet: {}",
                    e.message.as_deref().unwrap_or("")
                ),
            }
        }
    }

    async fn index_names(&self) -> Result<(), ConnectError> {
        if self.names_complete().await? {
            return Ok(());
        }
        let tenancy = self.tenancy().await?;
        let mut n = 0;
        for e in self.datasets(&tenancy).await? {
            if e.project == 0 || e.name.is_empty() {
                continue;
            }
            let owner = match e.id {
                Id::Volume(id) => Owner::Volume(id),
                Id::Bucket(_) => Owner::Bucket,
                Id::Filesystem(id) => Owner::Filesystem(id),
            };
            let claim = NameOp::Claim {
                project: e.project,
                name: e.name.clone(),
                new: Holder {
                    owner,
                    claimed_ms: 0,
                },
                replace: None,
            };
            if let NameDone::Claim(Claim::Claimed) = self.name_op(claim).await? {
                n += 1;
            }
        }
        self.name_op(NameOp::MarkComplete).await?;
        eprintln!("hyperstor-meta: dataset names indexed ({n} added)");
        Ok(())
    }

    /// The pool a new volume of `tenant`'s `project` goes to when its
    /// creation names none: its project's or tenant's `pool` property.
    pub(super) async fn default_pool(
        &self,
        tenant: u32,
        project: u32,
    ) -> Result<Option<u32>, ConnectError> {
        let tenancy = self.tenancy().await?;
        let tenant = tenancy.tenant_of(tenant, project);
        let project = tenancy.project_of(tenant, project);
        let props = self.realm_rows("properties", datasets::load).await?;
        Ok(props
            .get(&datasets::chain(None, tenant, project), "pool")
            .and_then(|p| p.parse().ok()))
    }

    /// The volumes whose `readonly` is on, as their chunks are named
    /// (D420): all but those a running copy or move writes to, which take
    /// it once it is done.
    #[allow(clippy::type_complexity)]
    async fn readonly_volumes(
        &self,
    ) -> Result<
        (
            std::collections::BTreeSet<(u128, u32)>,
            std::collections::BTreeSet<(u32, String)>,
        ),
        ConnectError,
    > {
        use crate::operations::Work;
        let tenancy = self.tenancy().await?;
        let props = self.realm_rows("properties", datasets::load).await?;
        let busy: std::collections::BTreeSet<u128> = self
            .admin
            .runner
            .store(|s| s.list())
            .await
            .map_err(|e| ConnectError::unavailable(format!("operations: {e:?}")))?
            .into_iter()
            .filter(|o| o.running())
            .filter_map(|o| match o.spec.work {
                Work::Copy { new_id, .. } => Some(new_id),
                Work::Move { volume, .. } => Some(volume),
                _ => None,
            })
            .collect();
        let mut out = std::collections::BTreeSet::new();
        let (map, ..) = self.published().await?;
        for &pool in map.pools.keys().filter(|&&p| p != hyperstor_map::META_POOL) {
            let (reply, rx) = oneshot();
            self.tx
                .send(Admin::ListVolumes {
                    pool,
                    trash: false,
                    reply,
                })
                .map_err(|_| ConnectError::unavailable("map service stopped"))?;
            for v in volume_result(rx.recv().await)? {
                let tenant = tenancy.tenant_of(v.tenant, v.project);
                let project = tenancy.project_of(tenant, v.project);
                let at = datasets::chain(Some(Level::Volume(v.id)), tenant, project);
                if props.get(&at, "readonly") == Some("on") && !busy.contains(&v.id) {
                    out.insert((v.lineage, v.branch));
                }
            }
        }
        // Buckets by the name their gateways know them by.
        let BucketDone::List(list) = self.bucket_op(BucketOp::List { tenant: None }).await? else {
            return Err(ConnectError::internal("a bucket list answered otherwise"));
        };
        let buckets = list
            .into_iter()
            .filter(|b| {
                let project = tenancy.bucket_project(b.tenant, b.project);
                let at = datasets::chain(Some(Level::Bucket(b.table)), b.tenant, project);
                props.get(&at, "readonly") == Some("on")
            })
            .map(|b| (b.tenant, b.name))
            .collect();
        Ok((out, buckets))
    }

    /// Puts the read-only volumes in the map (D420), answered once storage
    /// nodes hold them.
    pub(super) async fn sync_readonly(&self) -> Result<(), ConnectError> {
        let (readonly, buckets) = self.readonly_volumes().await?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::SyncReadonly {
                readonly,
                buckets,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        match rx.recv().await {
            Some(Ok(_)) => Ok(()),
            Some(Err(e)) => Err(ConnectError::unavailable(e)),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    /// Keeps the map's read-only volumes current on the leader (D420):
    /// volumes made, cloned, copied or moved in a read-only project, and
    /// copies and moves that finished, are in it within 30 s.
    pub(super) async fn readonly_upkeep(self: Arc<Self>) {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            if self.admin.runner.leads().await
                && let Err(e) = self.sync_readonly().await
            {
                eprintln!(
                    "hyperstor-meta: read-only volumes not updated: {}",
                    e.message.as_deref().unwrap_or("")
                );
            }
        }
    }

    /// Puts the filesystems over a `quota` or `refquota` in the map (D558)
    /// and what `df` shows in each filesystem's mounts (D561), from the
    /// leader's space view: only once that view is complete, as short
    /// counts would let a filesystem out early.
    pub(super) async fn sync_quotas(&self) -> Result<(), ConnectError> {
        let view = self.space().await?;
        if !view.complete {
            return Ok(());
        }
        let tenancy = self.tenancy().await?;
        let (entries, _) = self.datasets_with(&tenancy).await?;
        let props = self.realm_rows("properties", datasets::load).await?;
        let limit = |id: u128, name: &str| {
            props
                .get(&[Level::Filesystem(id)], name)
                .and_then(datasets::parse_size)
        };
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::LeaderView(reply))
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let mut pool_free = HashMap::new();
        if let Some(v) = rx.recv().await.flatten() {
            let (map, ..) = self.published().await?;
            for (&id, info) in &map.pools {
                if let Some((_, free)) = super::pool_bytes(&map, info, &v.space) {
                    pool_free.insert(id, free);
                }
            }
        }
        let (over, rooms) = crate::quotas::limits(&entries, &view, limit, &pool_free);
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::SyncQuotas { over, rooms, reply })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        match rx.recv().await {
            Some(Ok(_)) => Ok(()),
            Some(Err(e)) => Err(ConnectError::unavailable(e)),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    /// Keeps the map's filesystems over a quota (D558) and their rooms
    /// (D561) current on the leader, every 30 s, as the counts are.
    pub(super) async fn quota_upkeep(self: Arc<Self>) {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(QUOTA_EVERY_S)).await;
            if self.admin.runner.leads().await
                && let Err(e) = self.sync_quotas().await
            {
                eprintln!(
                    "hyperstor-meta: filesystems' quotas not updated: {}",
                    e.message.as_deref().unwrap_or("")
                );
            }
        }
    }

    /// Refuses `op` on volume `v` while its `readonly` is on (D420), as its
    /// chunks' primaries refuse its writes: expanding, rolling back or
    /// flattening it would change what it reads.
    pub(super) async fn not_readonly(
        &self,
        v: &crate::Volume,
        who: &str,
        op: &str,
        target: &str,
    ) -> Result<(), ConnectError> {
        let tenancy = self.tenancy().await?;
        let tenant = tenancy.tenant_of(v.tenant, v.project);
        let project = tenancy.project_of(tenant, v.project);
        let props = self.realm_rows("properties", datasets::load).await?;
        let at = datasets::chain(Some(Level::Volume(v.id)), tenant, project);
        if props.get(&at, "readonly") != Some("on") {
            return Ok(());
        }
        let e = with_reason(
            ConnectError::failed_precondition(format!(
                "volume {:032x} is read-only (readonly=on): set readonly=off first",
                v.id
            )),
            "readonly",
        );
        super::refused(who, op, target, &e);
        Err(e)
    }

    async fn resolve(
        &self,
        scope: &Scope,
        tenancy: &Tenancy,
        path: &str,
    ) -> Result<Resolved, ConnectError> {
        let entries = self.datasets(tenancy).await?;
        let path = match datasets::resolve(tenancy, &entries, path) {
            Ok(p) => p,
            Err(Unresolved::NotFound(m)) => {
                return Err(with_reason(ConnectError::not_found(m), "not_found"));
            }
            Err(Unresolved::Ambiguous(names)) => {
                return Err(with_reason(
                    ConnectError::failed_precondition(format!(
                        "{path} names more than one dataset: {}",
                        names.join(", ")
                    )),
                    "ambiguous",
                ));
            }
        };
        Ok(match path {
            Path::Tenant(t) => Resolved {
                path,
                name: tenancy.tenant_label(t),
                kind: "tenant",
                chain: datasets::chain(None, t, 0),
                tenant: t,
                reached: scope.tenant(t),
            },
            Path::Project(p) => {
                let t = tenancy.tenant_of(0, p);
                Resolved {
                    path,
                    name: tenancy.project_label(p),
                    kind: "project",
                    chain: datasets::chain(Some(Level::Project(p)), t, p),
                    tenant: t,
                    reached: scope.container(t, p),
                }
            }
            Path::Dataset(id) => {
                let qualified = datasets::qualified(&entries);
                let (e, q) = entries
                    .iter()
                    .zip(qualified)
                    .find(|(e, _)| e.id == id)
                    .ok_or_else(|| not_found("dataset"))?;
                Resolved {
                    path,
                    name: datasets::full_name(tenancy, e, q),
                    kind: id.kind().name(),
                    chain: datasets::dataset_chain(&entries, e),
                    tenant: e.tenant,
                    reached: match id {
                        Id::Bucket(_) => scope.bucket_in(e.tenant, e.project),
                        Id::Volume(_) | Id::Filesystem(_) => scope.container(e.tenant, e.project),
                    },
                }
            }
        })
    }

    /// `dataset`, if `scope` reaches it; else as one that doesn't exist.
    async fn reached(
        &self,
        scope: &Scope,
        dataset: &str,
        who: &str,
        op: &str,
        target: &str,
    ) -> Result<(Tenancy, Resolved), ConnectError> {
        let tenancy = self.tenancy().await?;
        let r = self.resolve(scope, &tenancy, dataset).await;
        match r {
            Ok(r) if r.reached => Ok((tenancy, r)),
            Ok(_) => {
                let e = not_found(&format!("dataset {dataset}"));
                super::refused(who, op, target, &e);
                Err(e)
            }
            Err(e) => {
                super::refused(who, op, target, &e);
                Err(e)
            }
        }
    }

    fn property_pb(
        &self,
        tenancy: &Tenancy,
        map: &crate::ClusterMap,
        v: &datasets::Value,
        kind: Option<Kind>,
        filesystems: &[(u128, String)],
    ) -> pb::DatasetProperty {
        let value = if v.property.is_pool() && v.set.is_some() {
            pool_name(map, &v.value)
        } else {
            v.value.clone()
        };
        pb::DatasetProperty {
            name: v.property.name.into(),
            value,
            source: match v.source {
                Source::Local => "local".into(),
                Source::Default => "default".into(),
                Source::Inherited(Level::Tenant(t)) => tenancy.tenant_label(t),
                Source::Inherited(Level::Project(p)) => tenancy.project_label(p),
                // A child's parent or ancestor (D538), by its name.
                Source::Inherited(Level::Filesystem(id)) => filesystems
                    .iter()
                    .find(|(f, _)| *f == id)
                    .map_or_else(|| format!("{id:032x}"), |(_, n)| n.clone()),
                Source::Inherited(l) => format!("{l:?}"),
            },
            enforced: v.property.enforced_for(kind)
                && limit_enforced(v.property.name, kind, &v.source),
            set_by: v.set.as_ref().map(|s| s.set_by.clone()).unwrap_or_default(),
            set_unix: v.set.as_ref().map_or(0, |s| s.set_unix),
            ..Default::default()
        }
    }
}

/// Pool `id` (as text) by its name, or as it is if there is no such pool.
fn pool_name(map: &crate::ClusterMap, id: &str) -> String {
    id.parse::<u32>()
        .ok()
        .and_then(|i| map.pools.get(&i))
        .map_or_else(|| id.to_string(), |p| p.name.clone())
}

#[allow(refining_impl_trait)]
impl DatasetService for Api {
    async fn list_datasets(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ListDatasetsRequest>,
    ) -> ServiceResult<pb::ListDatasetsResponse> {
        let target = if req.under.is_empty() {
            "datasets".to_string()
        } else {
            format!("datasets under {}", req.under)
        };
        let (who, reach) = self.authorize_in(&ctx, "ListDatasets", &target, false)?;
        let scope = self.scope(reach).await?;
        let kind = match req.kind {
            "" => None,
            "volume" => Some(Kind::Volume),
            "filesystem" => Some(Kind::Filesystem),
            "bucket" => Some(Kind::Bucket),
            t => {
                return Err(invalid(format!(
                    "{t:?}: a type is volume, filesystem or bucket"
                )));
            }
        };
        let tenancy = self.tenancy().await?;
        let (entries, infos) = self.datasets_with(&tenancy).await?;
        // Under a filesystem: it and its children (D537).
        let mut only: Option<Vec<Id>> = None;
        let under = match req.under {
            "" => None,
            u => match datasets::resolve(&tenancy, &entries, u) {
                Ok(Path::Tenant(t)) if scope.tenant(t) => Some((t, None)),
                Ok(Path::Project(p)) if scope.container(tenancy.tenant_of(0, p), p) => {
                    Some((tenancy.tenant_of(0, p), Some(p)))
                }
                Ok(Path::Dataset(id @ Id::Filesystem(_)))
                    if entries
                        .iter()
                        .any(|e| e.id == id && scope.container(e.tenant, e.project)) =>
                {
                    let e = entries.iter().find(|e| e.id == id).expect("found");
                    let mut ids = vec![id];
                    ids.extend(datasets::descendants(&entries, e).iter().map(|d| d.id));
                    only = Some(ids);
                    Some((e.tenant, Some(e.project)))
                }
                _ => {
                    let e = not_found(&format!("tenant, project or filesystem {u}"));
                    super::refused(&who, "ListDatasets", &target, &e);
                    return Err(e);
                }
            },
        };
        let (map, ..) = self.published().await?;
        let names = self.realm_names(&scope).await;
        let qualified = datasets::qualified(&entries);
        // A filesystem by its id, by its full name: a clone's origin.
        let fs_names: HashMap<u128, String> = entries
            .iter()
            .zip(&qualified)
            .filter_map(|(e, &q)| match e.id {
                Id::Filesystem(id) => Some((id, datasets::full_name(&tenancy, e, q))),
                _ => None,
            })
            .collect();
        // Usage, from the leader's counts (D560); unknown elsewhere.
        // Files from the catalog it read (D557), complete or not.
        let view = self.space().await.ok();
        let files = view.as_ref().map(files).unwrap_or_default();
        let usage = view
            .as_ref()
            .filter(|v| v.complete)
            .map(|v| usage(&entries, v));
        let mut out: Vec<pb::Dataset> = entries
            .iter()
            .zip(qualified)
            .filter(|(e, _)| match e.id {
                Id::Bucket(_) => scope.bucket_in(e.tenant, e.project),
                Id::Volume(_) | Id::Filesystem(_) => scope.container(e.tenant, e.project),
            })
            .filter(|(e, _)| kind.is_none_or(|k| e.id.kind() == k))
            .filter(|(e, _)| {
                under.is_none_or(|(t, p)| e.tenant == t && p.is_none_or(|p| e.project == p))
            })
            .filter(|(e, _)| only.as_ref().is_none_or(|ids| ids.contains(&e.id)))
            .map(|(e, q)| pb::Dataset {
                name: datasets::full_name(&tenancy, e, q),
                kind: e.id.kind().name().into(),
                id: match e.id {
                    Id::Volume(v) | Id::Filesystem(v) => format!("{v:032x}"),
                    Id::Bucket(b) => b.to_string(),
                },
                tenant: e.tenant,
                project: e.project,
                realm: names.realm_name(e.tenant),
                pool: e.pool,
                pool_name: pool_name(&map, &e.pool.to_string()),
                files: files.get(&e.id).copied(),
                ..usage_fields(e, usage.as_ref(), filesystem_fields(e, &infos, &fs_names))
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(pb::ListDatasetsResponse {
            datasets: out,
            ..Default::default()
        }
        .into())
    }

    async fn get_dataset_properties(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::GetDatasetPropertiesRequest>,
    ) -> ServiceResult<pb::GetDatasetPropertiesResponse> {
        let target = format!("dataset {}", req.dataset);
        let (who, reach) = self.authorize_in(&ctx, "GetDatasetProperties", &target, false)?;
        let scope = self.scope(reach).await?;
        for n in &req.names {
            if datasets::property(n).is_none() {
                return Err(invalid(format!(
                    "no property {n:?}: one of {}",
                    datasets::names().join(", ")
                )));
            }
        }
        let (tenancy, r) = self
            .reached(&scope, req.dataset, &who, "GetDatasetProperties", &target)
            .await?;
        let props: Props = self.realm_rows("properties", datasets::load).await?;
        let (map, ..) = self.published().await?;
        let kind = match r.path {
            Path::Dataset(id) => Some(id.kind()),
            _ => None,
        };
        if let Some(k) = kind
            && let Some(n) = req
                .names
                .iter()
                .find(|n| datasets::property(n).is_some_and(|p| !p.applies_to(k)))
        {
            return Err(invalid(format!("{n} doesn't apply to a {}", k.name())));
        }
        // The names of the filesystems it inherits from.
        let mut filesystems = Vec::new();
        if r.chain
            .iter()
            .skip(1)
            .any(|l| matches!(l, Level::Filesystem(_)))
        {
            let entries = self.datasets(&tenancy).await?;
            let qualified = datasets::qualified(&entries);
            for (e, q) in entries.iter().zip(qualified) {
                if let Id::Filesystem(id) = e.id {
                    filesystems.push((id, datasets::full_name(&tenancy, e, q)));
                }
            }
        }
        Ok(pb::GetDatasetPropertiesResponse {
            dataset: r.name.clone(),
            kind: r.kind.into(),
            properties: props
                .values(&r.chain, kind)
                .iter()
                .filter(|v| req.names.is_empty() || req.names.contains(&v.property.name))
                .map(|v| self.property_pb(&tenancy, &map, v, kind, &filesystems))
                .collect(),
            ..Default::default()
        }
        .into())
    }

    async fn set_dataset_property(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::SetDatasetPropertyRequest>,
    ) -> ServiceResult<pb::SetDatasetPropertyResponse> {
        let target = format!("dataset {}: {}={}", req.dataset, req.name, req.value);
        let (who, reach) = self.authorize_in(&ctx, "SetDatasetProperty", &target, true)?;
        let scope = self.scope(reach).await?;
        let (tenancy, r) = self
            .reached(&scope, req.dataset, &who, "SetDatasetProperty", &target)
            .await?;
        let set_kind = match r.path {
            Path::Dataset(id) => Some(id.kind()),
            _ => None,
        };
        let (map, ..) = self.published().await?;
        let r = async {
            let p = datasets::property(req.name).ok_or_else(|| {
                invalid(format!(
                    "no property {:?}: one of {}",
                    req.name,
                    datasets::names().join(", ")
                ))
            })?;
            let mut value = req.value.to_string();
            // A pool by its name or id, kept by its id; only one the
            // tenant's realm may use (D249).
            if p.is_pool() {
                let id = map
                    .pools
                    .iter()
                    .find(|(id, x)| x.name == value || id.to_string() == value)
                    .map(|(id, _)| *id)
                    .filter(|&id| id != hyperstor_map::META_POOL)
                    .ok_or_else(|| invalid(format!("no pool {value:?} takes datasets")))?;
                let realms = self.realms().await?;
                let realm = realms.realm_of(r.tenant);
                if !realms.may_use(realm, id) {
                    return Err(with_reason(
                        ConnectError::failed_precondition(format!(
                            "realm {} may not use pool {value}",
                            realms.name(realm)
                        )),
                        "pool_not_in_realm",
                    ));
                }
                value = id.to_string();
            }
            let level = r.chain[0];
            datasets::check(level, req.name, &value).map_err(invalid)?;
            let (name, by) = (req.name.to_string(), who.clone());
            let stored = self
                .realm_rows("dataset", move |db| {
                    datasets::set(db, level, &name, &value, super::admin::now_unix(), &by)
                })
                .await?;
            Ok(datasets::Value {
                property: p,
                value: stored.clone(),
                source: Source::Local,
                set: Some(datasets::Set {
                    value: stored,
                    set_unix: super::admin::now_unix(),
                    set_by: who.clone(),
                }),
            })
        }
        .await;
        let v = Self::audited(&who, "SetDatasetProperty", &target, r)?;
        // Storage nodes refuse a read-only volume's writes once they hold
        // the map that says so (D420): answered then.
        if req.name == "readonly" {
            self.sync_readonly().await?;
        }
        Ok(pb::SetDatasetPropertyResponse {
            property: buffa::MessageField::some(self.property_pb(
                &tenancy,
                &map,
                &v,
                set_kind,
                &[],
            )),
            ..Default::default()
        }
        .into())
    }

    async fn inherit_dataset_property(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::InheritDatasetPropertyRequest>,
    ) -> ServiceResult<pb::InheritDatasetPropertyResponse> {
        let target = format!("dataset {}: {}", req.dataset, req.name);
        let (who, reach) = self.authorize_in(&ctx, "InheritDatasetProperty", &target, true)?;
        let scope = self.scope(reach).await?;
        let (_, r) = self
            .reached(&scope, req.dataset, &who, "InheritDatasetProperty", &target)
            .await?;
        if datasets::property(req.name).is_none() {
            return Err(invalid(format!(
                "no property {:?}: one of {}",
                req.name,
                datasets::names().join(", ")
            )));
        }
        let (level, name) = (r.chain[0], req.name.to_string());
        let was = self
            .realm_rows("dataset", move |db| datasets::inherit(db, level, &name))
            .await;
        let was_set = Self::audited(&who, "InheritDatasetProperty", &target, was)?;
        if was_set && req.name == "readonly" {
            self.sync_readonly().await?;
        }
        Ok(pb::InheritDatasetPropertyResponse {
            was_set,
            ..Default::default()
        }
        .into())
    }

    async fn create_filesystem(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::CreateFilesystemRequest>,
    ) -> ServiceResult<pb::CreateFilesystemResponse> {
        const OP: &str = "CreateFilesystem";
        let mut target = format!("filesystem {}", req.dataset);
        if !req.pool.is_empty() {
            target.push_str(&format!(" pool {}", req.pool));
        }
        let (who, reach) = self.authorize_in(&ctx, OP, &target, true)?;
        let refuse = |e: ConnectError| {
            super::refused(&who, OP, &target, &e);
            Err(e)
        };
        if req.mode > 0o7777 {
            return refuse(invalid(format!("mode {:o}: at most 07777", req.mode)));
        }
        let scope = self.scope(reach).await?;
        let tenancy = self.tenancy().await?;
        let (tenant, project, name, parent) = match self
            .new_fs_place(&tenancy, &scope, req.dataset, &who, OP, &target)
            .await
        {
            Ok(p) => p,
            Err(e) => return refuse(e),
        };
        let name = name.as_str();
        // A child's layout (D538): what its parent or an ancestor sets,
        // else its parent's own, which its project's and tenant's
        // properties made; its index pool, else as any filesystem's.
        let around = datasets::chain(None, tenant, project);
        let levels = match &parent {
            Some(p) => {
                let entries = self.datasets(&tenancy).await?;
                datasets::dataset_chain(&entries, p)
                    .into_iter()
                    .filter(|l| matches!(l, Level::Filesystem(_)))
                    .collect()
            }
            None => around.clone(),
        };
        let props = self.realm_rows("properties", datasets::load).await?;
        let inherited = |n: &str| props.get(&levels, n).map(|v| v.to_string());
        let parent_layout = match &parent {
            Some(Entry {
                id: Id::Filesystem(id),
                ..
            }) => match self.fs_op(FsOp::Get(*id)).await? {
                FsDone::Got(Some(i)) => Some(i.layout),
                _ => None,
            },
            _ => None,
        };
        let (map, ..) = self.published().await?;
        let pool = match req.pool {
            "" => match inherited("pool")
                .and_then(|p| p.parse().ok())
                .or(parent_layout.as_ref().map(|l| l.pool))
            {
                Some(p) => p,
                None => {
                    return refuse(with_reason(
                        ConnectError::invalid_argument(
                            "name a pool, or set the pool property of the filesystem's \
                             project or tenant",
                        ),
                        "no_pool",
                    ));
                }
            },
            p => match map
                .pools
                .iter()
                .find(|(id, pool)| pool.name == p || id.to_string() == p)
            {
                Some((&id, _)) if id != hyperstor_map::META_POOL => id,
                _ => return refuse(not_found(&format!("pool {p}"))),
            },
        };
        if !map.pools.contains_key(&pool) {
            return refuse(not_found(&format!("pool {pool}")));
        }
        let realms = self.realms().await?;
        if !realms.may_use(realms.realm_of(tenant), pool) {
            return refuse(with_reason(
                ConnectError::failed_precondition(format!(
                    "realm {} of tenant {tenant} may not use pool {pool}",
                    realms.name(realms.realm_of(tenant)),
                )),
                "pool_not_in_realm",
            ));
        }
        // Its metadata table's pool (D481): named, inherited, else the
        // data pool. Never `.meta`, which serves every client and so can't
        // require capabilities (D479), nor a cache pool, which may evict.
        let index_pool = match req.index_pool {
            "" => match inherited("index_pool")
                .or_else(|| props.get(&around, "index_pool").map(|v| v.to_string()))
            {
                Some(v) => v.parse().unwrap_or(pool),
                None => pool,
            },
            p => match map
                .pools
                .iter()
                .find(|(id, q)| q.name == p || id.to_string() == p)
            {
                Some((&id, _)) => id,
                None => return refuse(not_found(&format!("pool {p}"))),
            },
        };
        match map.pools.get(&index_pool) {
            None => return refuse(not_found(&format!("pool {index_pool}"))),
            Some(_) if index_pool == hyperstor_map::META_POOL => {
                return refuse(invalid(
                    "index pool .meta: it serves every client, so a filesystem's metadata \
                     goes in a pool of its own",
                ));
            }
            Some(q) if q.kind == crate::PoolKind::Cache => {
                return refuse(invalid(format!(
                    "index pool {}: a cache pool may evict the metadata",
                    q.name
                )));
            }
            Some(_) if !realms.may_use(realms.realm_of(tenant), index_pool) => {
                return refuse(with_reason(
                    ConnectError::failed_precondition(format!(
                        "realm {} of tenant {tenant} may not use pool {index_pool}",
                        realms.name(realms.realm_of(tenant)),
                    )),
                    "pool_not_in_realm",
                ));
            }
            Some(_) => {}
        }
        let chunk = match req.chunk {
            0 => match inherited("chunk") {
                Some(v) => datasets::parse_size(&v).unwrap_or(4 << 20) as u32,
                None => parent_layout.as_ref().map_or(4 << 20, |l| l.chunk),
            },
            c if c.is_power_of_two() && (4096..=64 << 20).contains(&c) => c,
            c => {
                return refuse(invalid(format!(
                    "chunk {c}: a power of two from 4096 to 64 MiB"
                )));
            }
        };
        let stripe = match req.stripe {
            0 => match inherited("stripe") {
                Some(v) => v.parse().unwrap_or(16),
                None => parent_layout.as_ref().map_or(16, |l| l.stripe),
            },
            w @ 1..=256 => w,
            w => return refuse(invalid(format!("stripe {w}: from 1 to 256"))),
        };
        let random = || u128::from_be_bytes(super::admin::random_bytes(16).try_into().unwrap());
        let info = hyperstor_fsmeta::FsInfo {
            id: random(),
            name: name.to_string(),
            tenant,
            project,
            lineage: random(),
            created_ms: hyperstor_s3::now_ms(),
            layout: hyperstor_fsmeta::Layout {
                pool,
                chunk,
                stripe,
            },
            clone: None,
        };
        // Unique in its project: claimed for its id before it is made,
        // freed if it isn't (D424, D474).
        let owner = Owner::Filesystem(info.id);
        self.claim_name(tenant, project, name, owner, &who, OP, &target)
            .await?;
        // With its name claimed, its parent is still there and not being
        // destroyed (D540): a destroy that marked it first refuses this,
        // one that marks it after finds this name claimed.
        if let Some(Entry {
            id: Id::Filesystem(pid),
            name: pname,
            ..
        }) = &parent
        {
            let np = self.name_project(tenant, project).await?;
            let gone = match self
                .mark_op(NameOp::Destroying {
                    project: np,
                    name: pname.clone(),
                    id: *pid,
                })
                .await
            {
                Ok(true) => Some("is being destroyed"),
                Ok(false) => match self.fs_op(FsOp::Get(*pid)).await {
                    Ok(FsDone::Got(Some(_))) => None,
                    Ok(_) => Some("is gone"),
                    Err(e) => {
                        self.release_name(tenant, project, name, owner).await;
                        return Err(e);
                    }
                },
                Err(e) => {
                    self.release_name(tenant, project, name, owner).await;
                    return Err(e);
                }
            };
            if let Some(why) = gone {
                self.release_name(tenant, project, name, owner).await;
                return refuse(with_reason(
                    ConnectError::failed_precondition(format!(
                        "{}: its parent {} {why}",
                        req.dataset,
                        req.dataset.rsplit_once('/').map(|x| x.0).unwrap_or("")
                    )),
                    "no_parent",
                ));
            }
        }
        let r = self
            .fs_op(FsOp::Create {
                info: info.clone(),
                index_pool,
                uid: req.uid,
                gid: req.gid,
                mode: if req.mode == 0 {
                    0o755
                } else {
                    req.mode as u16
                },
            })
            .await;
        audit(
            &who,
            OP,
            &target,
            &match &r {
                Ok(_) => format!("ok, filesystem {:032x}", info.id),
                Err(e) => format!("failed: {}", e.message.as_deref().unwrap_or("")),
            },
        );
        if r.is_err() {
            self.release_name(tenant, project, name, owner).await;
        }
        r?;
        let entry = Entry {
            id: Id::Filesystem(info.id),
            tenant,
            project,
            name: info.name.clone(),
            pool,
        };
        let names = self.realm_names(&scope).await;
        Ok(pb::CreateFilesystemResponse {
            filesystem: buffa::MessageField::some(pb::Dataset {
                name: datasets::full_name(&tenancy, &entry, false),
                kind: Kind::Filesystem.name().into(),
                id: format!("{:032x}", info.id),
                tenant,
                project,
                realm: names.realm_name(tenant),
                pool,
                pool_name: pool_name(&map, &pool.to_string()),
                ..Default::default()
            }),
            ..Default::default()
        }
        .into())
    }

    async fn delete_filesystem(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::DeleteFilesystemRequest>,
    ) -> ServiceResult<pb::DeleteFilesystemResponse> {
        const OP: &str = "DeleteFilesystem";
        let target = format!("filesystem {}", req.dataset);
        let (who, reach) = self.authorize_in(&ctx, OP, &target, true)?;
        let refuse = |e: ConnectError| {
            super::refused(&who, OP, &target, &e);
            Err(e)
        };
        let Some(id) = self.filesystem_in(reach, req.dataset).await? else {
            return refuse(not_found(&format!("filesystem {}", req.dataset)));
        };
        let FsDone::Got(found) = self.fs_op(FsOp::Get(id)).await? else {
            return Err(ConnectError::internal(
                "a filesystem read answered otherwise",
            ));
        };
        let Some(info) = found else {
            return refuse(not_found(&format!("filesystem {}", req.dataset)));
        };
        // Not while it has children (D540): destroyed first, each. Marked
        // being destroyed before they are looked for, so a child being
        // made either is seen here, claimed, or sees the mark.
        let np = self.name_project(info.tenant, info.project).await?;
        let marked = NameOp::MarkDestroying {
            project: np,
            name: info.name.clone(),
            id,
        };
        if !self.mark_op(marked).await? {
            return refuse(with_reason(
                ConnectError::failed_precondition(format!(
                    "filesystem {} is being destroyed",
                    req.dataset
                )),
                "in_use",
            ));
        }
        let unmark = async || {
            let op = NameOp::Unmark {
                project: np,
                name: info.name.clone(),
                id,
            };
            if let Err(e) = self.mark_op(op).await {
                eprintln!(
                    "hyperstor-meta: filesystem {:032x}'s destroy mark not freed: {}",
                    id,
                    e.message.as_deref().unwrap_or("")
                );
            }
        };
        let kids = match self.children_of(id, &info, req.dataset).await {
            Ok(k) => k,
            Err(e) => {
                unmark().await;
                return Err(e);
            }
        };
        if !kids.is_empty() {
            unmark().await;
            return refuse(with_reason(
                ConnectError::failed_precondition(format!(
                    "filesystem {} has children: destroy them first ({})",
                    req.dataset,
                    kids.join(", ")
                )),
                "has_children",
            ));
        }
        let r = self.fs_op_raw(FsOp::Delete(id)).await;
        unmark().await;
        let r = r?;
        audit(
            &who,
            OP,
            &target,
            &match &r {
                Some(Ok(_)) => "ok".into(),
                Some(Err((_, e))) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        if let Some(Err((crate::VolumeFault::InUse, why))) = &r
            && why.starts_with(crate::FS_FREEING)
        {
            return Err(with_reason(
                ConnectError::failed_precondition(format!(
                    "filesystem {}: {why}; try again once it is freed",
                    req.dataset
                )),
                "in_use",
            ));
        }
        if let Some(Err((crate::VolumeFault::InUse, _))) = r {
            let clones = self.clone_names(id, None).await;
            if !clones.is_empty() {
                return Err(with_reason(
                    ConnectError::failed_precondition(format!(
                        "filesystem {} has clones: delete them first ({})",
                        req.dataset,
                        clones.join(", ")
                    )),
                    "has_clones",
                ));
            }
            return Err(with_reason(
                ConnectError::failed_precondition(format!(
                    "filesystem {} isn't empty, or has snapshots",
                    req.dataset
                )),
                "filesystem_not_empty",
            ));
        }
        volume_result(r)?;
        self.release_name(info.tenant, info.project, &info.name, Owner::Filesystem(id))
            .await;
        Ok(pb::DeleteFilesystemResponse::default().into())
    }

    async fn create_filesystem_snapshot(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::CreateFilesystemSnapshotRequest>,
    ) -> ServiceResult<pb::CreateFilesystemSnapshotResponse> {
        const OP: &str = "CreateFilesystemSnapshot";
        let target = format!("filesystem {}@{}", req.dataset, req.name);
        let (who, reach) = self.authorize_in(&ctx, OP, &target, true)?;
        let refuse = |e: ConnectError| {
            super::refused(&who, OP, &target, &e);
            Err(e)
        };
        if !hyperstor_fsmeta::snapshot::valid_name(req.name.as_bytes()) {
            return refuse(invalid(format!(
                "{:?}: a snapshot's name is 1 to 255 bytes, with no /, @ or NUL, and not . or ..",
                req.name
            )));
        }
        let Some(id) = self.filesystem_in(reach, req.dataset).await? else {
            return refuse(not_found(&format!("filesystem {}", req.dataset)));
        };
        // With its children, parents first (D539).
        let mut children = Vec::new();
        let mut ids = vec![id];
        if req.recursive {
            let tenancy = self.tenancy().await?;
            let entries = self.datasets(&tenancy).await?;
            let qualified = datasets::qualified(&entries);
            if let Some(e) = entries.iter().find(|e| e.id == Id::Filesystem(id)) {
                for k in datasets::descendants(&entries, e) {
                    let Id::Filesystem(kid) = k.id else { continue };
                    let i = entries.iter().position(|x| x.id == k.id).expect("listed");
                    children.push(datasets::full_name(&tenancy, k, qualified[i]));
                    ids.push(kid);
                }
            }
        }
        let name = req.name.as_bytes().to_vec();
        let op = if ids.len() == 1 {
            FsOp::Snapshot { id, name }
        } else {
            FsOp::SnapshotAll { ids, name }
        };
        let r = self.fs_op_raw(op).await?;
        let first = |d: &FsDone| match d {
            FsDone::Snapshot(s) => Some(s.clone()),
            FsDone::Snapshots(v) => v.first().cloned(),
            _ => None,
        };
        audit(
            &who,
            OP,
            &target,
            &match &r {
                Some(Ok(d)) => match first(d) {
                    Some(s) if children.is_empty() => format!("ok, epoch {}", s.epoch),
                    Some(s) => format!(
                        "ok, epoch {}, with {} children: {}",
                        s.epoch,
                        children.len(),
                        children.join(", ")
                    ),
                    None => "ok".into(),
                },
                Some(Err((_, e))) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        let Some(s) = first(&volume_result(r)?) else {
            return Err(ConnectError::internal("a snapshot answered otherwise"));
        };
        Ok(pb::CreateFilesystemSnapshotResponse {
            snapshot: buffa::MessageField::some(fs_snapshot(&s)),
            children,
            ..Default::default()
        }
        .into())
    }

    async fn list_filesystem_snapshots(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ListFilesystemSnapshotsRequest>,
    ) -> ServiceResult<pb::ListFilesystemSnapshotsResponse> {
        const OP: &str = "ListFilesystemSnapshots";
        let target = format!("filesystem {}", req.dataset);
        let (who, reach) = self.authorize_in(&ctx, OP, &target, false)?;
        let Some(id) = self.filesystem_in(reach, req.dataset).await? else {
            let e = not_found(&format!("filesystem {}", req.dataset));
            super::refused(&who, OP, &target, &e);
            return Err(e);
        };
        let FsDone::Snapshots(all) = self.fs_op(FsOp::Snapshots(id)).await? else {
            return Err(ConnectError::internal("a snapshot list answered otherwise"));
        };
        Ok(pb::ListFilesystemSnapshotsResponse {
            snapshots: all.iter().map(fs_snapshot).collect(),
            ..Default::default()
        }
        .into())
    }

    async fn delete_filesystem_snapshot(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::DeleteFilesystemSnapshotRequest>,
    ) -> ServiceResult<pb::DeleteFilesystemSnapshotResponse> {
        const OP: &str = "DeleteFilesystemSnapshot";
        let target = format!("filesystem {}@{}", req.dataset, req.name);
        let (who, reach) = self.authorize_in(&ctx, OP, &target, true)?;
        let Some(id) = self.filesystem_in(reach, req.dataset).await? else {
            let e = not_found(&format!("filesystem {}", req.dataset));
            super::refused(&who, OP, &target, &e);
            return Err(e);
        };
        let r = self
            .fs_op_raw(FsOp::DeleteSnapshot {
                id,
                name: req.name.as_bytes().to_vec(),
            })
            .await?;
        audit(
            &who,
            OP,
            &target,
            &match &r {
                Some(Ok(FsDone::SnapshotDeleted(s))) => format!("ok, epoch {}", s.epoch),
                Some(Ok(_)) => "ok".into(),
                Some(Err((_, e))) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        if let Some(Err((crate::VolumeFault::NotFound, _))) = r {
            return Err(not_found(&format!("snapshot {}@{}", req.dataset, req.name)));
        }
        if let Some(Err((crate::VolumeFault::InUse, _))) = r {
            let clones = self.clone_names(id, Some(req.name.as_bytes())).await;
            if !clones.is_empty() {
                return Err(with_reason(
                    ConnectError::failed_precondition(format!(
                        "clones read through snapshot {}@{}: delete them first ({})",
                        req.dataset,
                        req.name,
                        clones.join(", ")
                    )),
                    "has_clones",
                ));
            }
        }
        let FsDone::SnapshotDeleted(s) = volume_result(r)? else {
            return Err(ConnectError::internal(
                "a snapshot deletion answered otherwise",
            ));
        };
        Ok(pb::DeleteFilesystemSnapshotResponse {
            snapshot: buffa::MessageField::some(fs_snapshot(&s)),
            ..Default::default()
        }
        .into())
    }

    async fn clone_filesystem(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::CloneFilesystemRequest>,
    ) -> ServiceResult<pb::CloneFilesystemResponse> {
        const OP: &str = "CloneFilesystem";
        let target = format!(
            "filesystem {}@{} to {}",
            req.dataset, req.snapshot, req.name
        );
        let (who, reach) = self.authorize_in(&ctx, OP, &target, true)?;
        let refuse = |e: ConnectError| {
            super::refused(&who, OP, &target, &e);
            Err(e)
        };
        let Some(origin) = self.filesystem_in(reach.clone(), req.dataset).await? else {
            return refuse(not_found(&format!("filesystem {}", req.dataset)));
        };
        let FsDone::Got(Some(info)) = self.fs_op(FsOp::Get(origin)).await? else {
            return refuse(not_found(&format!("filesystem {}", req.dataset)));
        };
        let FsDone::Snapshots(snaps) = self.fs_op(FsOp::Snapshots(origin)).await? else {
            return Err(ConnectError::internal("a snapshot list answered otherwise"));
        };
        if !snaps.iter().any(|s| s.name == req.snapshot.as_bytes()) {
            return refuse(not_found(&format!(
                "snapshot {}@{}",
                req.dataset, req.snapshot
            )));
        }
        if info.chain().len() >= hyperstor_fsmeta::info::CHAIN_MAX {
            return refuse(invalid(format!(
                "{} is a clone {} deep: clones go at most {} deep",
                req.dataset,
                info.chain().len(),
                hyperstor_fsmeta::info::CHAIN_MAX
            )));
        }
        let scope = self.scope(reach).await?;
        let tenancy = self.tenancy().await?;
        let (tenant, project, name, _parent) = match self
            .new_fs_place(&tenancy, &scope, req.name, &who, OP, &target)
            .await
        {
            Ok(p) => p,
            Err(e) => return refuse(e),
        };
        // Its files' data is the origin's tenant's (D528).
        if tenancy.tenant_of(tenant, project) != tenancy.tenant_of(info.tenant, info.project) {
            return refuse(with_reason(
                ConnectError::failed_precondition(format!(
                    "{}: a clone stays in its origin's tenant",
                    req.name
                )),
                "other_tenant",
            ));
        }
        let index_pool = match self.inherited(tenant, project, "index_pool").await? {
            Some(v) => v.parse().unwrap_or(info.layout.pool),
            None => info.layout.pool,
        };
        let id = u128::from_be_bytes(super::admin::random_bytes(16).try_into().unwrap());
        let owner = Owner::Filesystem(id);
        self.claim_name(tenant, project, &name, owner, &who, OP, &target)
            .await?;
        let named_in = tenancy.project_of(tenancy.tenant_of(tenant, project), project);
        let op = self
            .start_op(
                &who,
                OP,
                crate::operations::Work::CloneFilesystem {
                    origin,
                    snapshot: req.snapshot.to_string(),
                    clone: id,
                    name: name.clone(),
                    tenant,
                    project,
                    index_pool,
                    created_ms: hyperstor_s3::now_ms(),
                    named_in,
                },
                target.clone(),
                format!("copying the metadata of {}@{}", req.dataset, req.snapshot),
                Some(tenancy.tenant_of(tenant, project)),
            )
            .await;
        let op = match op {
            Ok(op) => op,
            Err(e) => {
                self.release_name(tenant, project, &name, owner).await;
                return Err(e);
            }
        };
        let entry = Entry {
            id: Id::Filesystem(id),
            tenant,
            project,
            name: name.clone(),
            pool: info.layout.pool,
        };
        let (map, ..) = self.published().await?;
        let names = self.realm_names(&scope).await;
        Ok(pb::CloneFilesystemResponse {
            filesystem: buffa::MessageField::some(pb::Dataset {
                name: datasets::full_name(&tenancy, &entry, false),
                kind: Kind::Filesystem.name().into(),
                id: format!("{id:032x}"),
                tenant,
                project,
                realm: names.realm_name(tenant),
                pool: info.layout.pool,
                pool_name: pool_name(&map, &info.layout.pool.to_string()),
                ..Default::default()
            }),
            operation: buffa::MessageField::some(op),
            ..Default::default()
        }
        .into())
    }

    async fn rollback_filesystem(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::RollbackFilesystemRequest>,
    ) -> ServiceResult<pb::RollbackFilesystemResponse> {
        use hyperstor_fsmeta::rollback::Begun;
        const OP: &str = "RollbackFilesystem";
        /// How often the answer looks whether the rollback ended.
        const LOOK: std::time::Duration = std::time::Duration::from_millis(200);
        /// How long a rollback may wait for a metadata server to take it
        /// before the answer says none did.
        const UNTAKEN: std::time::Duration = std::time::Duration::from_secs(60);
        let target = format!("filesystem {}@{}", req.dataset, req.snapshot);
        let (who, reach) = self.authorize_in(&ctx, OP, &target, true)?;
        let refuse = |e: ConnectError| {
            super::refused(&who, OP, &target, &e);
            Err(e)
        };
        let Some(id) = self.filesystem_in(reach, req.dataset).await? else {
            return refuse(not_found(&format!("filesystem {}", req.dataset)));
        };
        let r = self
            .fs_op_raw(FsOp::Rollback {
                id,
                name: req.snapshot.as_bytes().to_vec(),
            })
            .await?;
        let r = match r {
            Some(Ok(FsDone::Rollback(Begun::Newer(names)))) => {
                let names: Vec<String> = names
                    .iter()
                    .map(|n| String::from_utf8_lossy(n).into_owned())
                    .collect();
                return refuse(with_reason(
                    ConnectError::failed_precondition(format!(
                        "{} isn't the newest snapshot of {}: delete the newer ones first ({})",
                        req.snapshot,
                        req.dataset,
                        names.join(", ")
                    )),
                    "newer_snapshots",
                ));
            }
            Some(Err((crate::VolumeFault::NotFound, _))) => {
                return refuse(not_found(&format!(
                    "snapshot {}@{}",
                    req.dataset, req.snapshot
                )));
            }
            r => r,
        };
        audit(
            &who,
            OP,
            &target,
            &match &r {
                Some(Ok(FsDone::Rollback(Begun::Started(r)))) => {
                    format!("ok, from epoch {} to {}", r.from, r.snapshot.epoch)
                }
                Some(Ok(_)) => "ok".into(),
                Some(Err((_, e))) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        let FsDone::Rollback(Begun::Started(started)) = volume_result(r)? else {
            return Err(ConnectError::internal("a rollback answered otherwise"));
        };
        // Done by the metadata servers (D523): answered once it ends.
        let t0 = std::time::Instant::now();
        loop {
            let FsDone::Rolling(now) = self.fs_op(FsOp::Rolling(id)).await? else {
                return Err(ConnectError::internal(
                    "a rollback's state answered otherwise",
                ));
            };
            match now {
                Some(r) if r.head == started.head => {
                    if r.owner == 0 && t0.elapsed() > UNTAKEN {
                        return Err(with_reason(
                            ConnectError::unavailable(format!(
                                "no metadata server has taken the rollback of {} yet: it runs once one does",
                                req.dataset
                            )),
                            "unavailable",
                        ));
                    }
                }
                _ => break,
            }
            tokio::time::sleep(LOOK).await;
        }
        Ok(pb::RollbackFilesystemResponse {
            snapshot: buffa::MessageField::some(fs_snapshot(&started.snapshot)),
            ..Default::default()
        }
        .into())
    }

    async fn flatten_filesystem(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::FlattenFilesystemRequest>,
    ) -> ServiceResult<pb::FlattenFilesystemResponse> {
        const OP: &str = "FlattenFilesystem";
        let target = format!("filesystem {}", req.dataset);
        let (who, reach) = self.authorize_in(&ctx, OP, &target, true)?;
        let refuse = |e: ConnectError| {
            super::refused(&who, OP, &target, &e);
            Err(e)
        };
        let Some(id) = self.filesystem_in(reach, req.dataset).await? else {
            return refuse(not_found(&format!("filesystem {}", req.dataset)));
        };
        let FsDone::Got(Some(info)) = self.fs_op(FsOp::Get(id)).await? else {
            return refuse(not_found(&format!("filesystem {}", req.dataset)));
        };
        if info.clone.is_none() {
            return refuse(with_reason(
                ConnectError::failed_precondition(format!(
                    "{} isn't a clone: nothing to flatten",
                    req.dataset
                )),
                "not_a_clone",
            ));
        }
        // Marked here, so a refusal is the call's; the operation follows
        // it to its end (D532).
        let r = self.fs_op_raw(FsOp::Flatten(id)).await?;
        if let Some(Err((crate::VolumeFault::InUse, why))) = &r {
            let clones = self.clone_names(id, None).await;
            if !clones.is_empty() {
                return refuse(with_reason(
                    ConnectError::failed_precondition(format!(
                        "clones read through {}: flatten or delete them first ({})",
                        req.dataset,
                        clones.join(", ")
                    )),
                    "has_clones",
                ));
            }
            return refuse(with_reason(
                ConnectError::failed_precondition(format!(
                    "filesystem {}: {why}: its copy, a snapshot's deletion or a rollback isn't done; try again once it is",
                    req.dataset
                )),
                "in_use",
            ));
        }
        volume_result(r)?;
        let tenancy = self.tenancy().await?;
        let op = self
            .start_op(
                &who,
                OP,
                crate::operations::Work::FlattenFilesystem {
                    fs: id,
                    name: req.dataset.to_string(),
                },
                target.clone(),
                format!("copying what {} reads through its origin", req.dataset),
                Some(tenancy.tenant_of(info.tenant, info.project)),
            )
            .await?;
        Ok(pb::FlattenFilesystemResponse {
            operation: buffa::MessageField::some(op),
            ..Default::default()
        }
        .into())
    }

    async fn list_fs_owners(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ListFsOwnersRequest>,
    ) -> ServiceResult<pb::ListFsOwnersResponse> {
        self.authorize(&ctx, "ListFsOwners", "owners", false)?;
        let mut owners = self.owner_rows(idowners::all).await?;
        owners.retain(|o| req.deleted || o.deleted_unix == 0);
        Ok(pb::ListFsOwnersResponse {
            owners: owners.into_iter().map(owner_pb).collect(),
            ..Default::default()
        }
        .into())
    }

    async fn create_fs_owner(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::CreateFsOwnerRequest>,
    ) -> ServiceResult<pb::CreateFsOwnerResponse> {
        const OP: &str = "CreateFsOwner";
        let name = req.name.to_string();
        let target = format!("owner {name}");
        let who = self.authorize(&ctx, OP, &target, true)?;
        let mut asks = asks(req.extents.iter().map(|e| (e.guest, e.stored, e.len)));
        if asks.is_empty() {
            asks = self::asks([(0, 0, 0)].into_iter());
        }
        let by = who.clone();
        let r = self
            .owner_rows(move |db| idowners::create(db, &name, &asks, super::admin::now_unix(), &by))
            .await;
        let o = Self::audited(&who, OP, &target, r)?;
        Ok(pb::CreateFsOwnerResponse {
            owner: buffa::MessageField::some(owner_pb(o)),
            ..Default::default()
        }
        .into())
    }

    async fn extend_fs_owner(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ExtendFsOwnerRequest>,
    ) -> ServiceResult<pb::ExtendFsOwnerResponse> {
        const OP: &str = "ExtendFsOwner";
        let name = req.name.to_string();
        let target = format!("owner {name}");
        let who = self.authorize(&ctx, OP, &target, true)?;
        let asks = asks(req.extents.iter().map(|e| (e.guest, e.stored, e.len)));
        let r = if asks.is_empty() {
            Err(invalid("no extent to add"))
        } else {
            self.owner_rows(move |db| idowners::extend(db, &name, &asks))
                .await
        };
        let o = Self::audited(&who, OP, &target, r)?;
        Ok(pb::ExtendFsOwnerResponse {
            owner: buffa::MessageField::some(owner_pb(o)),
            ..Default::default()
        }
        .into())
    }

    async fn delete_fs_owner(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::DeleteFsOwnerRequest>,
    ) -> ServiceResult<pb::DeleteFsOwnerResponse> {
        const OP: &str = "DeleteFsOwner";
        let name = req.name.to_string();
        let target = format!("owner {name}");
        let who = self.authorize(&ctx, OP, &target, true)?;
        let r = self
            .owner_rows(move |db| idowners::delete(db, &name, super::admin::now_unix()))
            .await;
        let o = Self::audited(&who, OP, &target, r)?;
        Ok(pb::DeleteFsOwnerResponse {
            owner: buffa::MessageField::some(owner_pb(o)),
            ..Default::default()
        }
        .into())
    }
}

/// A filesystem's snapshot as the API shows it.
fn fs_snapshot(s: &hyperstor_fsmeta::snapshot::Snapshot) -> pb::FilesystemSnapshot {
    pb::FilesystemSnapshot {
        name: String::from_utf8_lossy(&s.name).into_owned(),
        epoch: s.epoch,
        created_ms: s.created_ms,
        ..Default::default()
    }
}

/// Whether a limit's value acts where it is shown (D558): `quota` and
/// `refquota` only on a filesystem, as set on it, and a `quota` also as
/// set on an ancestor, whose `used` counts this one; a tenant's or
/// project's is HS15's, not kept yet. Other properties as their kinds say.
fn limit_enforced(name: &str, kind: Option<Kind>, source: &Source) -> bool {
    match name {
        "quota" | "refquota" => {
            kind == Some(Kind::Filesystem)
                && match source {
                    Source::Local | Source::Default => true,
                    Source::Inherited(Level::Filesystem(_)) => name == "quota",
                    Source::Inherited(_) => false,
                }
        }
        _ => true,
    }
}

/// Each filesystem's files, where known (D557).
fn files(view: &crate::space::SpaceView) -> HashMap<Id, u64> {
    view.filesystems
        .iter()
        .filter_map(|f| Some((Id::Filesystem(f.id), f.files?)))
        .collect()
}

/// A filesystem's fields of its [`pb::Dataset`] (D547): its layout, when
/// it was made, and a clone's origin until flattened (D532), from its own
/// record; none for a volume or a bucket.
/// Each volume's and filesystem's bytes as (referenced, snapshot-only,
/// used), by id (D560): a filesystem's `used` adds its children's, by
/// their names (D537), so a child made, deleted or moved counts at once.
/// Volumes in the trash or being deleted aren't datasets.
fn usage(entries: &[Entry], view: &crate::space::SpaceView) -> HashMap<Id, (u64, u64, u64)> {
    let mut own: HashMap<Id, (u64, u64)> = HashMap::new();
    for v in &view.volumes {
        own.insert(Id::Volume(v.id), (v.head_bytes, v.snapshot_bytes));
    }
    for f in &view.filesystems {
        own.insert(Id::Filesystem(f.id), (f.referenced, f.snapshots));
    }
    let mut out = HashMap::new();
    for e in entries {
        if matches!(e.id, Id::Bucket(_)) {
            continue;
        }
        let (r, s) = own.get(&e.id).copied().unwrap_or_default();
        let children: u64 = datasets::descendants(entries, e)
            .iter()
            .map(|c| own.get(&c.id).map_or(0, |(r, s)| r + s))
            .sum();
        out.insert(e.id, (r, s, r + s + children));
    }
    out
}

/// `base` with `e`'s usage, if known.
fn usage_fields(
    e: &Entry,
    usage: Option<&HashMap<Id, (u64, u64, u64)>>,
    base: pb::Dataset,
) -> pb::Dataset {
    match (e.id, usage) {
        (Id::Bucket(_), _) | (_, None) => base,
        (id, Some(u)) => {
            let (referenced, snapshots, used) = u.get(&id).copied().unwrap_or_default();
            pb::Dataset {
                referenced,
                snapshots,
                used,
                usage_known: true,
                ..base
            }
        }
    }
}

fn filesystem_fields(
    e: &Entry,
    infos: &HashMap<u128, hyperstor_fsmeta::FsInfo>,
    names: &HashMap<u128, String>,
) -> pb::Dataset {
    let Id::Filesystem(id) = e.id else {
        return pb::Dataset::default();
    };
    let Some(f) = infos.get(&id) else {
        return pb::Dataset::default();
    };
    let origin = match &f.clone {
        Some(c) if !f.flattened() => {
            let name = names
                .get(&c.origin)
                .cloned()
                .unwrap_or_else(|| format!("{:032x}", c.origin));
            format!("{name}@{}", String::from_utf8_lossy(&c.snapshot))
        }
        _ => String::new(),
    };
    pb::Dataset {
        chunk: f.layout.chunk,
        stripe: f.layout.stripe,
        origin,
        created_ms: f.created_ms,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::space::{FsSpace, SpaceView};

    /// D558: a limit acts on a filesystem as set on it, and a `quota` as
    /// set on an ancestor; a tenant's or project's isn't enforced yet,
    /// nor a parent's `refquota`. Other properties as their kinds say.
    #[test]
    fn limits_are_enforced_as_set_on_filesystems() {
        let fs = Some(Kind::Filesystem);
        let parent = Source::Inherited(Level::Filesystem(7));
        let project = Source::Inherited(Level::Project(3));
        assert!(limit_enforced("quota", fs, &Source::Local));
        assert!(limit_enforced("refquota", fs, &Source::Local));
        assert!(limit_enforced("quota", fs, &parent));
        assert!(!limit_enforced("refquota", fs, &parent));
        assert!(!limit_enforced("quota", fs, &project));
        assert!(!limit_enforced("quota", None, &Source::Local));
        assert!(!limit_enforced("quota", Some(Kind::Volume), &Source::Local));
        assert!(limit_enforced("pool", None, &project));
    }

    /// A filesystem's `used` adds its children's, every depth, by name in
    /// its project (D560); `referenced` and `snapshots` are its own.
    #[test]
    fn used_sums_children_by_name() {
        let e = |id, project, name: &str| Entry {
            id: Id::Filesystem(id),
            tenant: 1,
            project,
            name: name.into(),
            pool: 1,
        };
        let entries = vec![
            e(1, 2, "home"),
            e(2, 2, "home/alice"),
            e(3, 2, "home/alice/x"),
            e(4, 2, "homes"),
            e(5, 3, "home/bob"),
        ];
        let f = |id, referenced, snapshots| FsSpace {
            id,
            pool: 1,
            tenant: 1,
            project: 2,
            name: String::new(),
            referenced,
            snapshots,
            files: (id != 4).then_some(id as u64 * 7),
        };
        let view = SpaceView {
            filesystems: vec![
                f(1, 10, 1),
                f(2, 20, 2),
                f(3, 30, 3),
                f(4, 40, 4),
                f(5, 50, 5),
            ],
            ..Default::default()
        };
        let u = usage(&entries, &view);
        assert_eq!(u[&Id::Filesystem(1)], (10, 1, 66));
        assert_eq!(u[&Id::Filesystem(2)], (20, 2, 55));
        assert_eq!(u[&Id::Filesystem(3)], (30, 3, 33));
        assert_eq!(u[&Id::Filesystem(4)], (40, 4, 44));
        assert_eq!(u[&Id::Filesystem(5)], (50, 5, 55));
        // Files are each filesystem's own, where known (D557).
        let n = files(&view);
        assert_eq!(n.get(&Id::Filesystem(2)), Some(&14));
        assert_eq!(n.get(&Id::Filesystem(4)), None);
    }
}
