//! What the controller asks of the cluster API (31-csi.md §34.2, §34.3):
//! a trait, so its idempotency can be tested against a model, and its
//! implementation over the API's mutual TLS as a management client (D393).

use connectrpc::client::{ClientConfig, HttpClient};
use std::future::Future;

/// A volume as the controller sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Vol {
    /// 32 hexadecimal digits.
    pub id: String,
    pub pool: u32,
    pub size: u64,
    pub name: String,
}

/// What `CreateVolume` asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewVolume {
    pub id: String,
    /// 0: the project's `pool` property (D360).
    pub pool: u32,
    pub size: u64,
    pub name: String,
    pub project: u32,
    pub directory_project: String,
}

/// A snapshot of a volume (§34.5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snap {
    /// Its volume's id.
    pub volume: String,
    pub epoch: u64,
    pub name: String,
    /// Unix seconds; 0: taken before the cluster recorded it.
    pub taken_unix: u64,
}

/// What `CloneVolume` asks for: a volume sharing a snapshot's blocks, in
/// its pool and of its volume's size.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewClone {
    pub volume: String,
    pub epoch: u64,
    pub id: String,
    pub name: String,
    pub project: u32,
    pub directory_project: String,
}

/// A refusal or failure of the API, by what CSI makes of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApiError {
    NotFound(String),
    AlreadyExists(String),
    /// The volume is attached, the pool is full, and the like.
    Precondition(String),
    Invalid(String),
    Denied(String),
    /// Worth a retry: the map service has no leader, the call timed out.
    Unavailable(String),
    Other(String),
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ApiError::NotFound(m)
            | ApiError::AlreadyExists(m)
            | ApiError::Precondition(m)
            | ApiError::Invalid(m)
            | ApiError::Denied(m)
            | ApiError::Unavailable(m)
            | ApiError::Other(m) => f.write_str(m),
        }
    }
}

/// The cluster API's calls the controller makes.
pub trait Api: Send + Sync + 'static {
    fn create_volume(&self, v: NewVolume) -> impl Future<Output = Result<Vol, ApiError>> + Send;
    /// To the trash, with the pool's grace (D400).
    fn delete_volume(&self, id: &str) -> impl Future<Output = Result<(), ApiError>> + Send;
    fn expand_volume(
        &self,
        id: &str,
        size: u64,
    ) -> impl Future<Output = Result<Vol, ApiError>> + Send;
    /// Every volume the client reaches; `pool` 0: in every pool.
    fn list_volumes(&self, pool: u32) -> impl Future<Output = Result<Vec<Vol>, ApiError>> + Send;
    /// The ids of the volumes in the trash the client reaches.
    fn list_trashed(&self) -> impl Future<Output = Result<Vec<String>, ApiError>> + Send;
    /// Takes a snapshot, or finds the volume's of that name (D398).
    fn create_snapshot(
        &self,
        volume: &str,
        name: &str,
    ) -> impl Future<Output = Result<Snap, ApiError>> + Send;
    /// To the trash; refused while a clone reads through it.
    fn delete_snapshot(
        &self,
        volume: &str,
        epoch: u64,
    ) -> impl Future<Output = Result<(), ApiError>> + Send;
    /// A volume's snapshots, or with None every volume's, less the trash's.
    fn list_snapshots(
        &self,
        volume: Option<&str>,
    ) -> impl Future<Output = Result<Vec<Snap>, ApiError>> + Send;
    fn clone_volume(&self, c: NewClone) -> impl Future<Output = Result<Vol, ApiError>> + Send;
    /// Bytes `pool` can still take, counting its copies; None while the
    /// map service doesn't know yet.
    fn pool_free(&self, pool: u32) -> impl Future<Output = Result<Option<u64>, ApiError>> + Send;
}

use hyperstor_api::proto::hyperstor::v1 as pb;

/// The cluster API over mutual TLS, with a management client's
/// certificate (19-administration.md §23.12).
pub struct ClusterApi {
    /// Each member's API.
    uris: Vec<http::Uri>,
    /// The one that served last.
    at: std::sync::atomic::AtomicUsize,
    /// Replaced as the certificate is renewed (D599).
    tls: std::sync::RwLock<std::sync::Arc<connectrpc::rustls::ClientConfig>>,
    timeout: std::time::Duration,
}

impl ClusterApi {
    /// `addrs`: the cluster API's addresses (`host:port`), separated by
    /// commas: each map service member's.
    pub fn new(addrs: &str, identity: &crate::client::Files) -> Result<ClusterApi, String> {
        let tls = Self::tls(identity)?;
        let uris = addrs
            .split(',')
            .map(|a| {
                format!("https://{a}")
                    .parse::<http::Uri>()
                    .ok()
                    .filter(|u| u.port().is_some())
                    .ok_or_else(|| format!("{a:?}: not HOST:PORT"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(ClusterApi {
            uris,
            at: std::sync::atomic::AtomicUsize::new(0),
            tls: std::sync::RwLock::new(tls),
            timeout: std::time::Duration::from_secs(30),
        })
    }

    /// Makes a call on the member that served the last one, going on to
    /// the next while one is unreachable or isn't the leader for what only
    /// the leader does (both `unavailable`). A call may so be made twice
    /// when its first answer was lost, as by Kubernetes' own retries.
    async fn call<T, F>(
        &self,
        f: impl Fn(HttpClient, ClientConfig) -> F,
    ) -> Result<T, connectrpc::ConnectError>
    where
        F: Future<Output = Result<T, connectrpc::ConnectError>>,
    {
        use std::sync::atomic::Ordering::Relaxed;
        let first = self.at.load(Relaxed);
        let mut tried = 0;
        loop {
            let at = (first + tried) % self.uris.len();
            let http = HttpClient::with_tls(self.tls.read().unwrap().clone());
            let config =
                ClientConfig::new(self.uris[at].clone()).with_default_timeout(self.timeout);
            let r = f(http, config).await;
            tried += 1;
            match r {
                Err(e)
                    if e.code == connectrpc::ErrorCode::Unavailable && tried < self.uris.len() => {}
                r => {
                    if r.is_ok() {
                        self.at.store(at, Relaxed);
                    }
                    return r;
                }
            }
        }
    }

    fn tls(
        f: &crate::client::Files,
    ) -> Result<std::sync::Arc<connectrpc::rustls::ClientConfig>, String> {
        hyperstor_pki::client_config(&f.cert, &f.key, &f.root).map(std::sync::Arc::new)
    }

    /// Calls from now on are made with this certificate.
    pub fn use_identity(&self, f: &crate::client::Files) -> Result<(), String> {
        let tls = Self::tls(f)?;
        *self.tls.write().unwrap() = tls;
        Ok(())
    }

    /// Renews the certificate in use, with itself, for the key that made
    /// `csr`.
    pub async fn renew_certificate(&self, csr: String) -> Result<String, String> {
        let r = {
            let req = pb::RenewCertificateRequest {
                csr,
                ..Default::default()
            };
            self.call(|h, c| {
                let req = req.clone();
                async move {
                    hyperstor_api::CaServiceClient::new(h, c)
                        .renew_certificate(req)
                        .await
                        .map(|r| r.into_owned())
                }
            })
            .await
        }
        .map_err(|e| api_error(e).to_string())?;
        Ok(r.certificate)
    }
}

fn api_error(e: connectrpc::ConnectError) -> ApiError {
    use connectrpc::ErrorCode as Code;
    let msg = match hyperstor_api::reason_of(&e) {
        Some(r) => format!("{} ({r})", e.message.as_deref().unwrap_or("refused")),
        None => e.message.clone().unwrap_or_else(|| format!("{:?}", e.code)),
    };
    match e.code {
        Code::NotFound => ApiError::NotFound(msg),
        Code::AlreadyExists => ApiError::AlreadyExists(msg),
        Code::FailedPrecondition | Code::ResourceExhausted => ApiError::Precondition(msg),
        Code::InvalidArgument | Code::OutOfRange => ApiError::Invalid(msg),
        Code::PermissionDenied | Code::Unauthenticated => ApiError::Denied(msg),
        Code::Unavailable | Code::DeadlineExceeded | Code::Aborted => ApiError::Unavailable(msg),
        _ => ApiError::Other(msg),
    }
}

fn vol(v: &pb::Volume) -> Vol {
    Vol {
        id: v.id.clone(),
        pool: v.pool,
        size: v.size,
        name: v.name.clone(),
    }
}

fn snap(s: &pb::Snapshot) -> Snap {
    Snap {
        volume: s.volume.clone(),
        epoch: s.epoch,
        name: s.name.clone(),
        taken_unix: s.taken_unix,
    }
}

impl Api for ClusterApi {
    async fn create_volume(&self, v: NewVolume) -> Result<Vol, ApiError> {
        let r = {
            let req = pb::CreateVolumeRequest {
                pool: v.pool,
                size: v.size,
                name: v.name,
                id: v.id,
                project: v.project,
                directory_project: v.directory_project,
                ..Default::default()
            };
            self.call(|h, c| {
                let req = req.clone();
                async move {
                    hyperstor_api::ClusterServiceClient::new(h, c)
                        .create_volume(req)
                        .await
                        .map(|r| r.into_owned())
                }
            })
            .await
        }
        .map_err(api_error)?;
        r.volume
            .into_option()
            .map(|v| vol(&v))
            .ok_or_else(|| ApiError::Other("CreateVolume answered no volume".into()))
    }

    async fn delete_volume(&self, id: &str) -> Result<(), ApiError> {
        {
            let req = pb::DeleteVolumeRequest {
                id: id.to_string(),
                force: false,
                ..Default::default()
            };
            self.call(|h, c| {
                let req = req.clone();
                async move {
                    hyperstor_api::ClusterServiceClient::new(h, c)
                        .delete_volume(req)
                        .await
                        .map(|r| r.into_owned())
                }
            })
            .await
        }
        .map_err(api_error)?;
        Ok(())
    }

    async fn expand_volume(&self, id: &str, size: u64) -> Result<Vol, ApiError> {
        let r = {
            let req = pb::ExpandVolumeRequest {
                id: id.to_string(),
                size,
                ..Default::default()
            };
            self.call(|h, c| {
                let req = req.clone();
                async move {
                    hyperstor_api::ClusterServiceClient::new(h, c)
                        .expand_volume(req)
                        .await
                        .map(|r| r.into_owned())
                }
            })
            .await
        }
        .map_err(api_error)?;
        r.volume
            .into_option()
            .map(|v| vol(&v))
            .ok_or_else(|| ApiError::Other("ExpandVolume answered no volume".into()))
    }

    async fn list_volumes(&self, pool: u32) -> Result<Vec<Vol>, ApiError> {
        let r = {
            let req = pb::ListVolumesRequest {
                pool,
                ..Default::default()
            };
            self.call(|h, c| {
                let req = req.clone();
                async move {
                    hyperstor_api::ClusterServiceClient::new(h, c)
                        .list_volumes(req)
                        .await
                        .map(|r| r.into_owned())
                }
            })
            .await
        }
        .map_err(api_error)?;
        Ok(r.volumes.iter().map(vol).collect())
    }

    async fn list_trashed(&self) -> Result<Vec<String>, ApiError> {
        let r = self
            .call(|h, c| async move {
                hyperstor_api::TrashServiceClient::new(h, c)
                    .list_trash(pb::ListTrashRequest::default())
                    .await
                    .map(|r| r.into_owned())
            })
            .await
            .map_err(api_error)?;
        Ok(r.items
            .iter()
            .filter(|t| t.kind == "volume")
            .map(|t| t.id.clone())
            .collect())
    }

    async fn create_snapshot(&self, volume: &str, name: &str) -> Result<Snap, ApiError> {
        let req = pb::CreateSnapshotRequest {
            id: volume.to_string(),
            name: name.to_string(),
            once: true,
            ..Default::default()
        };
        let r = self
            .call(|h, c| {
                let req = req.clone();
                async move {
                    hyperstor_api::ClusterServiceClient::new(h, c)
                        .create_snapshot(req)
                        .await
                        .map(|r| r.into_owned())
                }
            })
            .await
            .map_err(api_error)?;
        r.snapshot
            .into_option()
            .map(|s| snap(&s))
            .ok_or_else(|| ApiError::Other("CreateSnapshot answered no snapshot".into()))
    }

    async fn delete_snapshot(&self, volume: &str, epoch: u64) -> Result<(), ApiError> {
        let req = pb::DeleteSnapshotRequest {
            id: volume.to_string(),
            epoch,
            ..Default::default()
        };
        self.call(|h, c| {
            let req = req.clone();
            async move {
                hyperstor_api::ClusterServiceClient::new(h, c)
                    .delete_snapshot(req)
                    .await
                    .map(|r| r.into_owned())
            }
        })
        .await
        .map_err(api_error)?;
        Ok(())
    }

    async fn list_snapshots(&self, volume: Option<&str>) -> Result<Vec<Snap>, ApiError> {
        let req = pb::ListSnapshotsRequest {
            id: volume.unwrap_or_default().to_string(),
            ..Default::default()
        };
        let r = self
            .call(|h, c| {
                let req = req.clone();
                async move {
                    hyperstor_api::ClusterServiceClient::new(h, c)
                        .list_snapshots(req)
                        .await
                        .map(|r| r.into_owned())
                }
            })
            .await
            .map_err(api_error)?;
        Ok(r.snapshots
            .iter()
            .filter(|s| s.state == "active")
            .map(snap)
            .collect())
    }

    async fn clone_volume(&self, n: NewClone) -> Result<Vol, ApiError> {
        let req = pb::CloneVolumeRequest {
            id: n.volume,
            epoch: n.epoch,
            name: n.name,
            new_id: n.id,
            project: n.project,
            directory_project: n.directory_project,
            ..Default::default()
        };
        let r = self
            .call(|h, c| {
                let req = req.clone();
                async move {
                    hyperstor_api::ClusterServiceClient::new(h, c)
                        .clone_volume(req)
                        .await
                        .map(|r| r.into_owned())
                }
            })
            .await
            .map_err(api_error)?;
        r.volume
            .into_option()
            .map(|v| vol(&v))
            .ok_or_else(|| ApiError::Other("CloneVolume answered no volume".into()))
    }

    async fn pool_free(&self, pool: u32) -> Result<Option<u64>, ApiError> {
        let r = {
            let req = pb::GetStatusRequest::default();
            self.call(|h, c| {
                let req = req.clone();
                async move {
                    hyperstor_api::ClusterServiceClient::new(h, c)
                        .get_status(req)
                        .await
                        .map(|r| r.into_owned())
                }
            })
            .await
        }
        .map_err(api_error)?;
        match r.pools.iter().find(|p| p.id == pool) {
            Some(p) => Ok(p.free_bytes),
            None => Err(ApiError::NotFound(format!("pool {pool}"))),
        }
    }
}

/// Node identities through the API (D402, D597, D598).
impl crate::identities::Hosts for ClusterApi {
    async fn tokens(&self) -> Result<Vec<crate::identities::HostToken>, String> {
        let r = {
            let req = pb::ListTokensRequest::default();
            self.call(|h, c| {
                let req = req.clone();
                async move {
                    hyperstor_api::TokenServiceClient::new(h, c)
                        .list_tokens(req)
                        .await
                        .map(|r| r.into_owned())
                }
            })
            .await
        }
        .map_err(|e| api_error(e).to_string())?;
        Ok(r.tokens
            .iter()
            .filter(|t| t.role == "host")
            .map(|t| crate::identities::HostToken {
                id: t.id.clone(),
                name: t.name.clone(),
                used: t.used,
                revoked: t.revoked,
                expires_unix: t.expires_unix,
            })
            .collect())
    }

    async fn create(&self, name: &str) -> Result<String, String> {
        let r = {
            let req = pb::CreateTokenRequest {
                role: "host".into(),
                name: name.to_string(),
                ..Default::default()
            };
            self.call(|h, c| {
                let req = req.clone();
                async move {
                    hyperstor_api::TokenServiceClient::new(h, c)
                        .create_token(req)
                        .await
                        .map(|r| r.into_owned())
                }
            })
            .await
        }
        .map_err(|e| api_error(e).to_string())?;
        Ok(r.token)
    }

    async fn revoke(&self, name: &str) -> Result<(), String> {
        {
            let req = pb::RevokeHostRequest {
                host: name.to_string(),
                ..Default::default()
            };
            self.call(|h, c| {
                let req = req.clone();
                async move {
                    hyperstor_api::CaServiceClient::new(h, c)
                        .revoke_host(req)
                        .await
                        .map(|r| r.into_owned())
                }
            })
            .await
        }
        .map_err(|e| api_error(e).to_string())?;
        Ok(())
    }
}
