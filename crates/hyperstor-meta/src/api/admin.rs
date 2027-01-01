//! Joining hosts, renewing certificates and long operations
//! (spec/19-administration.md §23.4.2, §23.5, §23.6, §23.8): `TokenService`,
//! `CaService`, `NodeService` and `OperationService`.
//!
//! - **Join tokens** (D57) are `hsj1-<root fingerprint>-<secret>`. Only
//!   the secret's SHA-256, the role, the expiry and whether it was used
//!   are kept, in the replicated store (D81, `crate::tokens`): the leader
//!   makes, burns and revokes them (D82), any member lists them. A token
//!   is single-use and burnt by its first join, successful or not;
//!   burning is a Raft write, so a join through a follower is refused
//!   without burning it.
//! - **A join** needs no client certificate. The host pinned the root by
//!   the token's fingerprint before it sent anything, and sends a
//!   certificate request; only the request's key is used, and the token
//!   decides the identity. A storage host is added to the map and gets
//!   `node/<N>`; a map service member gets `meta/<id>` and the
//!   intermediate CA, which every member holds (§23.8).
//! - **Renewal** signs a new key for the caller's own identity and
//!   addresses, read from the certificate it connected with (D56).
//! - **Operations** (D120, D121) are rows of the replicated store, run by
//!   `super::ops`: a drain takes a node's devices out and follows its PGs
//!   until none still lives on the node and none is moving. Any member
//!   answers for them; `WatchOperation` streams one's changes.

use super::{Api, Need, audit, meta_error, refused, with_reason};
use crate::Admin;
use crate::sealkeys::{self, SealKeyRow};
use crate::tokens::{Record, TokenError};
use connectrpc::{ConnectError, RequestContext, ServiceRequest, ServiceResult};
use hyperstor_api::proto::hyperstor::v1 as pb;
use hyperstor_api::{
    CaService, CaServiceExt, MapService, MapServiceExt, MemberService, MemberServiceExt,
    MgmtStoreService, MgmtStoreServiceExt, NodeService, NodeServiceExt, OperationService,
    OperationServiceExt, TokenService, TokenServiceExt,
};
use hyperstor_pki::{Identity, Pem, Role};
use hyperstor_reactor::chan::oneshot;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// How long `CancelOperation` waits for the runner to end what it asked to
/// stop (I474).
const CANCEL_WAIT: Duration = Duration::from_secs(30);

/// What a member needs to sign joins and renewals.
pub struct Signing {
    /// The intermediate CA (§23.8).
    pub ca: Pem,
    /// The cluster file the group was seeded from, for joining members.
    pub cluster_file: String,
    /// Where storage nodes reach the map service: every member's map
    /// address, separated by commas.
    pub map_addresses: String,
    /// Where join tokens are kept.
    pub tokens: Arc<crate::tokens::Tokens>,
    /// Certificates issued and the revocation list (D93).
    pub certs: Arc<crate::certs::Certs>,
    /// The replicated store, for backups (D86); none without `--data`.
    pub store: Option<Arc<crate::store::Db>>,
    /// mgmt's rows (D98); none without `--data`.
    pub mgmt: Option<Arc<crate::mgmt_store::MgmtStore>>,
    /// Member changes (D87); none without `--data`.
    pub members: Option<tokio::sync::mpsc::UnboundedSender<crate::replica::MemberOp>>,
    /// The cluster's settings, the trash's among them (D54, D115); none
    /// without `--data` (then the defaults).
    pub settings: Option<Arc<crate::settings::Settings>>,
    /// The cluster key (D162), which seals S3's secrets (D231); none
    /// where `cluster.key` isn't beside the intermediate CA.
    pub cluster_key: Option<Arc<hyperstor_pki::ClusterKey>>,
}

/// Tokens live an hour by default and a week at most.
const TOKEN_TTL: u32 = 3600;
const TOKEN_TTL_MAX: u32 = 7 * 86400;
/// How long a token waits for a group that has just formed to commit its
/// first map (I275): under the 5 s that hsctl and mgmt give a
/// call, so they get `not_formed` rather than a timeout.
const FORMING_WAIT: Duration = Duration::from_secs(4);

pub(super) struct State {
    pub(super) signing: Option<Signing>,
    root: Option<String>,
    api_address: String,
    pub(super) runner: super::ops::Runner,
}

impl State {
    /// Whether the certificate `der` is revoked (by serial or identity);
    /// false when this member keeps no list (no `--ca`).
    pub(super) fn is_revoked(&self, der: &[u8]) -> bool {
        self.signing
            .as_ref()
            .is_some_and(|s| s.certs.is_revoked_cert(der, now_unix()))
    }

    pub(super) fn new(
        signing: Option<Signing>,
        root: Option<String>,
        api_address: String,
        runner: super::ops::Runner,
    ) -> Self {
        State {
            signing,
            root,
            api_address,
            runner,
        }
    }
}

pub(super) fn register(api: Arc<Api>, router: connectrpc::Router) -> connectrpc::Router {
    let router = TokenServiceExt::register(api.clone(), router);
    let router = CaServiceExt::register(api.clone(), router);
    let router = NodeServiceExt::register(api.clone(), router);
    let router = MapServiceExt::register(api.clone(), router);
    let router = MemberServiceExt::register(api.clone(), router);
    let router = MgmtStoreServiceExt::register(api.clone(), router);
    OperationServiceExt::register(api, router)
}

pub(super) fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub(super) fn random_hex(bytes: usize) -> String {
    random_bytes(bytes)
        .iter()
        .map(|x| format!("{x:02x}"))
        .collect()
}

/// `len` bytes from the kernel's random source.
pub(super) fn random_bytes(len: usize) -> Vec<u8> {
    let mut b = vec![0u8; len];
    // SAFETY: getrandom writes at most `b.len()` bytes into `b`.
    let n = unsafe { libc::getrandom(b.as_mut_ptr() as *mut libc::c_void, b.len(), 0) };
    assert_eq!(n, b.len() as isize, "getrandom");
    b
}

/// A join token's parts: the root's fingerprint and the secret.
pub fn parse_token(t: &str) -> Option<(&str, &str)> {
    hyperstor_pki::parse_join_token(t)
}

/// The first certificate of a PEM chain, in DER.
fn rustls_pemfile_first(pem: &str) -> Option<Vec<u8>> {
    use rustls::pki_types::pem::PemObject;
    rustls::pki_types::CertificateDer::pem_slice_iter(pem.as_bytes())
        .next()?
        .ok()
        .map(|c| c.to_vec())
}

pub(super) fn invalid(msg: impl Into<String>, reason: &str) -> ConnectError {
    with_reason(ConnectError::invalid_argument(msg.into()), reason)
}

impl Api {
    /// Pool `pool`'s trash settings: the store's, else the defaults.
    pub(super) fn trash_settings(&self, pool: u32) -> crate::settings::Trash {
        self.admin
            .signing
            .as_ref()
            .and_then(|s| s.settings.as_ref())
            .and_then(|s| s.trash(pool).ok())
            .unwrap_or_default()
    }

    /// The settings store, for a read (none without `--data`).
    pub(super) fn admin_settings(&self) -> Option<Arc<crate::settings::Settings>> {
        self.admin.signing.as_ref().and_then(|s| s.settings.clone())
    }

    /// The settings store, for a write.
    pub(super) fn settings_store(&self) -> Result<Arc<crate::settings::Settings>, ConnectError> {
        self.admin
            .signing
            .as_ref()
            .and_then(|s| s.settings.clone())
            .ok_or_else(|| {
                with_reason(
                    ConnectError::failed_precondition(
                        "this map service keeps no store (no --data)",
                    ),
                    "no_store",
                )
            })
    }

    /// A refused write to the replicated store; `what` says what the
    /// leader writes, for a member that isn't it.
    pub(super) async fn store_error(&self, e: TokenError, what: &str) -> ConnectError {
        self.write_error(e, what).await
    }

    fn signing(&self) -> Result<(&Signing, &str), ConnectError> {
        match (&self.admin.signing, &self.admin.root) {
            (Some(s), Some(r)) => Ok((s, r)),
            _ => Err(with_reason(
                ConnectError::failed_precondition(
                    "this map service member can't sign certificates (no --ca, or no TLS)",
                ),
                "no_ca",
            )),
        }
    }

    async fn ask<T>(
        &self,
        make: impl FnOnce(hyperstor_reactor::chan::OneSender<T>) -> Admin,
    ) -> Result<T, ConnectError> {
        let (reply, rx) = oneshot();
        self.tx
            .send(make(reply))
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        rx.recv()
            .await
            .ok_or_else(|| ConnectError::unavailable("map service stopped"))
    }

    /// Runs `f` on the token store off the API's thread: a write waits
    /// for Raft to commit it.
    async fn tokens<T: Send + 'static>(
        &self,
        f: impl FnOnce(&crate::tokens::Tokens) -> Result<T, TokenError> + Send + 'static,
    ) -> Result<T, ConnectError> {
        let (signing, _) = self.signing()?;
        let t = signing.tokens.clone();
        match tokio::task::spawn_blocking(move || f(&t)).await {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(e)) => Err(self.token_error(e).await),
            Err(e) => Err(ConnectError::internal(e.to_string())),
        }
    }

    /// Adds a token's record. A group that has just formed commits its
    /// first map at once, and until then the store refuses tokens
    /// (`not_formed`): a call made in that moment, by an operator right
    /// after installing, waits for it, asking the store again every
    /// 100 ms for up to [`FORMING_WAIT`] (I275).
    async fn create_token_record(&self, rec: Record, now: u64) -> Result<(), ConnectError> {
        let deadline = std::time::Instant::now() + FORMING_WAIT;
        loop {
            let r = rec.clone();
            match self.tokens(move |t| Ok(t.create(r, now))).await? {
                Ok(()) => return Ok(()),
                Err(TokenError::NotFormed) if std::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => return Err(self.token_error(e).await),
            }
        }
    }

    async fn token_error(&self, e: TokenError) -> ConnectError {
        self.write_error(e, "tokens and revocations are written by the leader")
            .await
    }

    async fn write_error(&self, e: TokenError, what: &str) -> ConnectError {
        match e {
            TokenError::NotLeader => {
                let mut why = match self.ask(Admin::Leads).await {
                    Ok(Err(e)) => e,
                    _ => "this map service member isn't the leader".into(),
                };
                // The hint is the leader's map address; a caller without a
                // certificate (a host joining) can't list the members to
                // find its API, so the refusal names that too.
                if let Some(map) = leader_named(&why)
                    && let Some(api) = self.admin.runner.member_api(map).await
                {
                    why = format!("{why}, its API at {api}");
                }
                meta_error(
                    format!("{why}: {what}"),
                    ConnectError::unavailable,
                    "not_leader",
                )
            }
            TokenError::NotFormed => with_reason(
                ConnectError::unavailable(
                    "the map service has no leader yet: until it has, only the first member makes tokens, and only meta ones",
                ),
                "not_formed",
            ),
            TokenError::Refused {
                reason: "invalid_argument",
                why,
            } => invalid(why, "invalid_argument"),
            TokenError::Refused { reason, why } => {
                with_reason(ConnectError::permission_denied(why), reason)
            }
            TokenError::NotFound => {
                with_reason(ConnectError::not_found("no such token"), "not_found")
            }
            TokenError::Store(e) => ConnectError::internal(e),
        }
    }

    /// Records a certificate the API issued (D93), off the API's thread.
    /// Best effort: only the leader records, and a renewal through another
    /// member is signed all the same.
    async fn record_issued(&self, chain: &str, by: &str) {
        let Ok((signing, _)) = self.signing() else {
            return;
        };
        let der = rustls_pemfile_first(chain);
        let (Some(serial), Some(identity), Some(not_after)) = (
            der.as_deref().and_then(hyperstor_pki::serial_of),
            der.as_deref().and_then(hyperstor_pki::identity_of),
            der.as_deref().and_then(hyperstor_pki::not_after_unix),
        ) else {
            return;
        };
        let rec = crate::certs::Issued {
            serial,
            identity: identity.uri(),
            not_after_unix: not_after,
            issued_unix: now_unix(),
            by: by.to_string(),
        };
        let certs = signing.certs.clone();
        let now = now_unix();
        let _ = tokio::task::spawn_blocking(move || certs.record(rec, now)).await;
    }

    /// Whether a `host` certificate was issued under `name` and hasn't
    /// expired: the host joined before. From the leader's record of what
    /// it signed (D93), so a host whose only certificates came from
    /// renewals through another member isn't known; a store that can't
    /// be read knows none.
    async fn host_known(&self, name: &str) -> bool {
        let Ok((signing, _)) = self.signing() else {
            return false;
        };
        let uri = Identity {
            cluster: self.cluster.clone().unwrap_or_default(),
            role: Role::Host,
            id: name.to_string(),
        }
        .uri();
        let (certs, now) = (signing.certs.clone(), now_unix());
        tokio::task::spawn_blocking(move || certs.list())
            .await
            .ok()
            .and_then(|r| r.ok())
            .is_some_and(|(issued, _)| {
                issued
                    .iter()
                    .any(|i| i.identity == uri && i.not_after_unix > now)
            })
    }

    /// Checks and burns a join token; returns its record.
    async fn redeem(&self, token: &str, root: &str) -> Result<Record, ConnectError> {
        let (pin, secret) =
            parse_token(token).ok_or_else(|| invalid("not a join token", "token_invalid"))?;
        let ours = hyperstor_pki::fingerprint(root).map_err(ConnectError::internal)?;
        if pin != ours {
            return Err(invalid(
                "the token is for another cluster's root",
                "token_invalid",
            ));
        }
        let hash = hyperstor_pki::sha256_hex(secret.as_bytes());
        let now = now_unix();
        match self.tokens(move |t| t.redeem(&hash, now)).await {
            Err(e) if hyperstor_api::reason_of(&e).as_deref() == Some("not_found") => {
                Err(with_reason(
                    ConnectError::permission_denied("unknown token"),
                    "token_invalid",
                ))
            }
            r => r,
        }
    }

    async fn op(&self, id: &str) -> Result<crate::operations::Op, ConnectError> {
        let key = id.to_string();
        let r = self.admin.runner.store(move |s| s.get(&key)).await;
        match r {
            Ok(Some(o)) => Ok(o),
            Ok(None) => Err(with_reason(
                ConnectError::not_found(format!("no operation {id}")),
                "not_found",
            )),
            Err(e) => Err(self.token_error(e).await),
        }
    }
}

#[allow(refining_impl_trait)]
impl TokenService for Api {
    async fn create_token(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::CreateTokenRequest>,
    ) -> ServiceResult<pb::CreateTokenResponse> {
        let target = format!("role {}", req.role);
        let (who, reach) = self.authorize_reach(&ctx, "CreateToken", &target, Need::Write)?;
        // A token reaches the cluster as a whole, so whoever acts only in
        // realms makes none; but a management client an administrator let
        // make a VM host's (D382).
        // The realms the join binds the host to (D383): the client's.
        let mut bind: Vec<u32> = Vec::new();
        let mut bind_names: Vec<String> = Vec::new();
        if let Some(realms) = reach {
            let client = Identity::parse(&who).filter(|i| i.is_mgmt_client());
            let granted = client
                .as_ref()
                .is_some_and(|i| self.client_may_token(&i.id, req.role));
            if granted && let Some(i) = &client {
                let all = self.realms().await?;
                bind = all
                    .clients
                    .get(&i.id)
                    .map_or(Vec::new(), |c| c.realms.clone());
                bind_names = bind.iter().map(|r| all.name(*r)).collect();
                // Refused now rather than at the join, which would burn
                // the token: a name that isn't a host's to bind, one bound
                // past the client's realms, or one every realm shares.
                let name = req.name.to_string();
                let r = if !crate::realms::valid_host(&name) {
                    Err(invalid(
                        format!(
                            "{name:?}: a host a management client joins is bound to its realms, and a bound host's name is 1-64 of letters, digits, '.', '-' and '_'"
                        ),
                        "invalid_argument",
                    ))
                } else {
                    let known = self.host_known(&name).await;
                    all.joined_host(&name, &bind, known)
                        .map(|_| ())
                        .map_err(|e| match e {
                            TokenError::Refused { reason, why } => {
                                with_reason(ConnectError::permission_denied(why), reason)
                            }
                            e => ConnectError::internal(format!("{e:?}")),
                        })
                };
                if let Err(e) = r {
                    refused(&who, "CreateToken", &target, &e);
                    return Err(e);
                }
            }
            if !granted || bind.is_empty() {
                let e = with_reason(
                    ConnectError::permission_denied(format!(
                        "CreateToken reaches the cluster as a whole, and {who} acts only in realms {}: a management client makes host tokens once an administrator lets it (hsctl realm client-tokens)",
                        realms.join(", ")
                    )),
                    "outside_realm",
                );
                refused(&who, "CreateToken", &target, &e);
                return Err(e);
            }
        }
        let (_, root) = self.signing()?;
        if !matches!(
            req.role,
            "node" | "meta" | "mgmt" | "s3" | "fsmeta" | "metrics" | "orchestrator" | "host"
        ) {
            return Err(invalid(
                format!(
                    "{}: a token is for role node, meta, mgmt, s3, fsmeta, metrics, orchestrator or host",
                    req.role
                ),
                "invalid_argument",
            ));
        }
        // A management client's, gateway's or scraper's token names the
        // identity it enrolls (D122, D233, D234), as do an orchestrator's
        // (D205) and a metadata server's (D476).
        let name = req.name.to_string();
        if matches!(
            req.role,
            "mgmt" | "s3" | "fsmeta" | "metrics" | "orchestrator"
        ) {
            let ok = (1..=32).contains(&name.len())
                && name
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
            if !ok {
                return Err(invalid(
                    format!(
                        "{name:?}: a {} token names its identity: 1-32 of a-z, 0-9 and -",
                        req.role
                    ),
                    "invalid_argument",
                ));
            }
            // hyperstor-mgmt's own identities (I396): a token's would act
            // for people.
            if req.role == "mgmt" && hyperstor_pki::MGMT_RESERVED.contains(&name.as_str()) {
                return Err(invalid(
                    format!("{name:?} is hyperstor-mgmt's own identity: name the client otherwise"),
                    "invalid_argument",
                ));
            }
        } else if req.role == "host" {
            // A client host's token names the host (D375): the name it
            // gives storage nodes (`--host`, D261), which its certificate
            // then carries (D377). Host names, as they are.
            let ok = (1..=hyperstor_pki::seal::HOST_MAX).contains(&name.len())
                && !name.starts_with(['-', '.'])
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'));
            if !ok {
                return Err(invalid(
                    format!(
                        "{name:?}: a host token names the host: 1-{} of letters, digits, -, . and _",
                        hyperstor_pki::seal::HOST_MAX
                    ),
                    "invalid_argument",
                ));
            }
        } else if !name.is_empty() {
            return Err(invalid(
                "only a mgmt, s3, fsmeta, metrics, orchestrator or host token takes a name",
                "invalid_argument",
            ));
        }
        let ttl = match req.ttl_seconds {
            0 => TOKEN_TTL,
            t if t <= TOKEN_TTL_MAX => t,
            _ => {
                return Err(invalid(
                    format!("a token lives at most {TOKEN_TTL_MAX} s"),
                    "invalid_argument",
                ));
            }
        };
        let secret = random_hex(32);
        let pin = hyperstor_pki::fingerprint(root).map_err(ConnectError::internal)?;
        let hash = hyperstor_pki::sha256_hex(secret.as_bytes());
        let info = pb::Token {
            id: hash[..12].to_string(),
            role: req.role.to_string(),
            expires_unix: now_unix() + u64::from(ttl),
            created_by: who.clone(),
            name: name.clone(),
            bind_realms: bind_names,
            ..Default::default()
        };
        let rec = Record {
            hash,
            id: info.id.clone(),
            role: info.role.clone(),
            expires_unix: info.expires_unix,
            used: false,
            revoked: false,
            created_by: who.clone(),
            name,
            realms: bind,
        };
        let now = now_unix();
        if let Err(e) = self.create_token_record(rec, now).await {
            audit(
                &who,
                "CreateToken",
                &target,
                &format!("failed: {}", e.message.as_deref().unwrap_or("")),
            );
            return Err(e);
        }
        audit(
            &who,
            "CreateToken",
            &target,
            &format!("ok, token {} for {ttl} s", info.id),
        );
        Ok(pb::CreateTokenResponse {
            token: format!("hsj1-{pin}-{secret}"),
            info: buffa::MessageField::some(info),
            api_address: self.admin.api_address.clone(),
            ..Default::default()
        }
        .into())
    }

    async fn list_tokens(
        &self,
        ctx: RequestContext,
        _req: ServiceRequest<'_, pb::ListTokensRequest>,
    ) -> ServiceResult<pb::ListTokensResponse> {
        let (who, reach) = self.authorize_reach(&ctx, "ListTokens", "tokens", Need::Read)?;
        // A management client bound to realms sees the tokens it made
        // itself (D598): the CSI controller learns its nodes joined.
        // Anyone else limited to realms sees none, as the list reaches the
        // cluster as a whole.
        let mine = match reach {
            None => false,
            Some(_) if Identity::parse(&who).is_some_and(|i| i.is_mgmt_client()) => true,
            Some(realms) => {
                let e = with_reason(
                    ConnectError::permission_denied(format!(
                        "ListTokens reaches the cluster as a whole, and {who} acts only in realms {}",
                        realms.join(", ")
                    )),
                    "outside_realm",
                );
                refused(&who, "ListTokens", "tokens", &e);
                return Err(e);
            }
        };
        let mut tokens = self.tokens(|t| t.list()).await?;
        if mine {
            tokens.retain(|t| t.created_by == who);
        }
        // Named only when a token binds any; "default" for all if the
        // realms can't be read, rather than no list.
        let realms = if tokens.iter().any(|t| !t.realms.is_empty()) {
            self.realms().await.unwrap_or_default()
        } else {
            Default::default()
        };
        Ok(pb::ListTokensResponse {
            tokens: tokens
                .into_iter()
                .map(|r| pb::Token {
                    id: r.id,
                    role: r.role,
                    expires_unix: r.expires_unix,
                    used: r.used,
                    revoked: r.revoked,
                    created_by: r.created_by,
                    name: r.name,
                    bind_realms: r.realms.iter().map(|id| realms.name(*id)).collect(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
        .into())
    }

    async fn revoke_token(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::RevokeTokenRequest>,
    ) -> ServiceResult<pb::RevokeTokenResponse> {
        let target = format!("token {}", req.id);
        let who = self.authorize(&ctx, "RevokeToken", &target, true)?;
        let (id, now) = (req.id.to_string(), now_unix());
        let r = self.tokens(move |t| t.revoke(&id, now)).await;
        audit(
            &who,
            "RevokeToken",
            &target,
            &match &r {
                Ok(()) => "ok".to_string(),
                Err(e) => format!("failed: {}", e.message.as_deref().unwrap_or("")),
            },
        );
        r?;
        Ok(pb::RevokeTokenResponse::default().into())
    }

    async fn join(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::JoinRequest>,
    ) -> ServiceResult<pb::JoinResponse> {
        let peer = ctx.peer_addr().map_or("?".into(), |a| a.to_string());
        let caller = self.authorize_as(&ctx, "Join", "cluster", Need::Anyone)?;
        let (signing, root) = self.signing()?;
        let cluster = self.cluster.clone().unwrap_or_default();
        let r = async {
            // Burnt through the leader (a follower refuses and burns
            // nothing), which then adds the storage host itself.
            let token = self.redeem(req.token, root).await?;
            let who_token = format!("token {} from {peer}", token.id);
            match token.role.as_str() {
                "node" => {
                    let addrs: Vec<SocketAddr> = req
                        .addresses
                        .iter()
                        .map(|a| {
                            a.parse::<SocketAddr>()
                                .ok()
                                .filter(|a| !a.ip().is_unspecified() && a.port() != 0)
                                .ok_or_else(|| {
                                    invalid(
                                        format!("{a}: not an address a node can listen on"),
                                        "invalid_argument",
                                    )
                                })
                        })
                        .collect::<Result<_, _>>()?;
                    let rack = req.rack;
                    let node = self
                        .ask(|reply| Admin::AddNode {
                            rack,
                            addrs: addrs.clone(),
                            reply,
                        })
                        .await?
                        .map_err(|e| {
                            meta_error(e, ConnectError::failed_precondition, "node_conflict")
                        })?;
                    let mut ips: Vec<IpAddr> = addrs.iter().map(|a| a.ip()).collect();
                    ips.sort();
                    ips.dedup();
                    let who = Identity {
                        cluster: cluster.clone(),
                        role: Role::Node,
                        id: node.to_string(),
                    };
                    let certificate = hyperstor_pki::sign_request(
                        &signing.ca,
                        req.csr,
                        &who,
                        &ips,
                        &[],
                        hyperstor_pki::LEAF_DAYS,
                    )
                    .map_err(|e| invalid(e, "bad_request"))?;
                    Ok((
                        format!("{who_token}: node {node}"),
                        pb::JoinResponse {
                            cluster_id: cluster.clone(),
                            certificate,
                            root: root.to_string(),
                            node,
                            map_addresses: signing.map_addresses.clone(),
                            identity: who.uri(),
                            ..Default::default()
                        },
                    ))
                }
                role @ ("mgmt" | "metrics" | "orchestrator" | "host") => {
                    // A management client (D122), a scraper of the map
                    // service's metrics (D234), or an orchestrator (D205):
                    // a client certificate
                    // naming no address, the root, and the map service's
                    // addresses for a management client's data path.
                    let who = Identity {
                        cluster: cluster.clone(),
                        role: match role {
                            "mgmt" => Role::Mgmt,
                            "metrics" => Role::Metrics,
                            // A client host (D375): what it shows storage
                            // nodes on the data path (30-data-path-tls.md
                            // §33.6).
                            "host" => Role::Host,
                            _ => Role::Orchestrator,
                        },
                        id: token.name.clone(),
                    };
                    // A host joined by a management client bound to
                    // realms is bound to them (D383), before anything is
                    // signed, and storage nodes hold the binding before
                    // the host has its certificate.
                    let mut bound = String::new();
                    if role == "host" && !token.realms.is_empty() {
                        let known = self.host_known(&token.name).await;
                        let (host, realms) = (token.name.clone(), token.realms.clone());
                        let now = self
                            .realm_rows("such realm", move |db| {
                                crate::realms::bind_joined_host(db, &host, &realms, known)
                            })
                            .await?;
                        self.sync_realms().await?;
                        let all = self.realms().await?;
                        let names: Vec<String> = now.iter().map(|r| all.name(*r)).collect();
                        bound = format!(", bound to realms {}", names.join(","));
                    }
                    let certificate = hyperstor_pki::sign_request(
                        &signing.ca,
                        req.csr,
                        &who,
                        &[],
                        &[],
                        hyperstor_pki::LEAF_DAYS,
                    )
                    .map_err(|e| invalid(e, "bad_request"))?;
                    Ok((
                        format!("{who_token}: {role} {}{bound}", token.name),
                        pb::JoinResponse {
                            cluster_id: cluster.clone(),
                            certificate,
                            root: root.to_string(),
                            map_addresses: signing.map_addresses.clone(),
                            identity: who.uri(),
                            ..Default::default()
                        },
                    ))
                }
                role @ ("s3" | "fsmeta") => {
                    // An S3 gateway (D233): its certificate names the
                    // gateway's addresses, so it may serve HTTPS with it
                    // where the site brings no certificate of its own. A
                    // metadata server (D476) likewise, which answers TLS
                    // on the data path.
                    let mut ips: Vec<IpAddr> = req
                        .gateway_ips
                        .iter()
                        .map(|a| {
                            a.parse::<IpAddr>().map_err(|_| {
                                invalid(format!("{a}: not an IP address"), "invalid_argument")
                            })
                        })
                        .collect::<Result<_, _>>()?;
                    ips.push(IpAddr::from([127, 0, 0, 1]));
                    ips.sort();
                    ips.dedup();
                    let who = Identity {
                        cluster: cluster.clone(),
                        role: if role == "s3" { Role::S3 } else { Role::Fsmeta },
                        id: token.name.clone(),
                    };
                    let certificate = hyperstor_pki::sign_request(
                        &signing.ca,
                        req.csr,
                        &who,
                        &ips,
                        &["localhost".to_string()],
                        hyperstor_pki::LEAF_DAYS,
                    )
                    .map_err(|e| invalid(e, "bad_request"))?;
                    Ok((
                        format!("{who_token}: {role} {}", token.name),
                        pb::JoinResponse {
                            cluster_id: cluster.clone(),
                            certificate,
                            root: root.to_string(),
                            map_addresses: signing.map_addresses.clone(),
                            identity: who.uri(),
                            ..Default::default()
                        },
                    ))
                }
                _ => {
                    if req.member_id == 0 {
                        return Err(invalid(
                            "a member joins with its member_id",
                            "invalid_argument",
                        ));
                    }
                    let mut ips: Vec<IpAddr> = req
                        .member_ips
                        .iter()
                        .map(|a| {
                            a.parse::<IpAddr>().map_err(|_| {
                                invalid(format!("{a}: not an IP address"), "invalid_argument")
                            })
                        })
                        .collect::<Result<_, _>>()?;
                    ips.push(IpAddr::from([127, 0, 0, 1]));
                    ips.sort();
                    ips.dedup();
                    let who = Identity {
                        cluster: cluster.clone(),
                        role: Role::Meta,
                        id: req.member_id.to_string(),
                    };
                    let certificate = hyperstor_pki::sign_request(
                        &signing.ca,
                        req.csr,
                        &who,
                        &ips,
                        &["localhost".to_string()],
                        hyperstor_pki::LEAF_DAYS,
                    )
                    .map_err(|e| invalid(e, "bad_request"))?;
                    Ok((
                        format!("{who_token}: member {}", req.member_id),
                        pb::JoinResponse {
                            cluster_id: cluster.clone(),
                            certificate,
                            root: root.to_string(),
                            map_addresses: signing.map_addresses.clone(),
                            intermediate: signing.ca.cert.clone(),
                            intermediate_key: signing.ca.key.clone(),
                            cluster_file: signing.cluster_file.clone(),
                            identity: who.uri(),
                            cluster_key: signing
                                .cluster_key
                                .as_ref()
                                .map(|k| k.text())
                                .unwrap_or_default(),
                            ..Default::default()
                        },
                    ))
                }
            }
        }
        .await;
        match r {
            Ok((what, resp)) => {
                audit(&caller, "Join", "cluster", &format!("ok, {what}"));
                self.record_issued(&resp.certificate, &caller).await;
                Ok(resp.into())
            }
            Err(e) => {
                audit(
                    &caller,
                    "Join",
                    "cluster",
                    &format!("refused: {}", e.message.as_deref().unwrap_or("")),
                );
                Err(e)
            }
        }
    }
}

/// "1st", "2nd", …, for the audit's line.
fn ordinal(n: u64) -> String {
    let suffix = match (n % 10, n % 100) {
        (_, 11..=13) => "th",
        (1, _) => "st",
        (2, _) => "nd",
        (3, _) => "rd",
        _ => "th",
    };
    format!("{n}{suffix}")
}

/// The leader's map address a follower's refusal names ("… the leader is
/// ADDR"), if it names one.
fn leader_named(why: &str) -> Option<String> {
    let a = why
        .split("the leader is ")
        .nth(1)?
        .split_whitespace()
        .next()?;
    let a = a.trim_end_matches([')', '.', ',', ':']);
    a.parse::<std::net::SocketAddr>().ok()?;
    Some(a.to_string())
}

fn sealing_keys_pb(keys: &[SealKeyRow]) -> Vec<pb::SealingKey> {
    let newest = keys.last().map(|k| k.seq);
    keys.iter()
        .map(|k| pb::SealingKey {
            id: u32::from(k.id),
            seq: k.seq,
            created_unix: k.created_unix,
            created_by: k.created_by.clone(),
            current: Some(k.seq) == newest,
            ..Default::default()
        })
        .collect()
}

impl Api {
    /// Runs `f` on the replicated store off the API's thread.
    async fn seal_rows<T: Send + 'static>(
        &self,
        f: impl FnOnce(&crate::store::Db) -> Result<T, TokenError> + Send + 'static,
    ) -> Result<T, ConnectError> {
        let db = self.s3_store()?;
        match tokio::task::spawn_blocking(move || f(&db)).await {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(e)) => Err(self
                .store_error(e, "sealing keys are written by the leader")
                .await),
            Err(e) => Err(ConnectError::internal(e.to_string())),
        }
    }

    /// Makes the next sealing key, sealed under the cluster key, and
    /// writes it through the leader; the keys valid afterwards. A caller
    /// that lost a race with another rotation is refused (`aborted`).
    async fn new_sealing_key(&self, who: &str) -> Result<Vec<SealKeyRow>, ConnectError> {
        let cluster_key = self.cluster_key()?;
        let have = self.seal_rows(sealkeys::keys).await?;
        let seq = have.last().map_or(1, |k| k.seq + 1);
        let id = sealkeys::id_of(seq);
        let key = hyperstor_pki::seal::SealingKey::generate(id).map_err(ConnectError::internal)?;
        let row = SealKeyRow {
            seq,
            id,
            created_unix: now_unix(),
            created_by: who.to_string(),
            sealed: cluster_key
                .seal(&sealkeys::context(seq, id), key.bytes())
                .map_err(ConnectError::internal)?,
        };
        self.seal_rows(move |db| sealkeys::add(db, &row)).await
    }
}

impl Api {
    /// Mirrors the revoked certificates into the cluster map (D384) and
    /// waits until storage nodes hold them: where the data path refuses
    /// them now, or `pending` if the map service didn't say.
    async fn sync_revoked(&self) -> String {
        let Ok((signing, _)) = self.signing() else {
            return "pending".into();
        };
        let certs = signing.certs.clone();
        let revoked = tokio::task::spawn_blocking(move || certs.revoked())
            .await
            .ok()
            .and_then(|r| r.ok())
            .unwrap_or_default();
        let (reply, rx) = oneshot();
        if self.tx.send(Admin::SyncRevoked { revoked, reply }).is_err() {
            return "pending".into();
        }
        match rx.recv().await {
            Some(Ok(on)) => on.as_str().into(),
            _ => "pending".into(),
        }
    }
}

#[allow(refining_impl_trait)]
impl CaService for Api {
    async fn get_cluster_key(
        &self,
        ctx: RequestContext,
        _req: ServiceRequest<'_, pb::GetClusterKeyRequest>,
    ) -> ServiceResult<pb::GetClusterKeyResponse> {
        let who = self.authorize_as(&ctx, "GetClusterKey", "cluster key", Need::Member)?;
        let key = self
            .admin
            .signing
            .as_ref()
            .and_then(|s| s.cluster_key.as_ref())
            .map(|k| k.text());
        // Audited either way: it is a secret handed over.
        let Some(cluster_key) = key else {
            audit(&who, "GetClusterKey", "cluster key", "failed: none here");
            return Err(with_reason(
                ConnectError::failed_precondition("this map service member has no cluster key"),
                "no_cluster_key",
            ));
        };
        audit(&who, "GetClusterKey", "cluster key", "ok");
        Ok(pb::GetClusterKeyResponse {
            cluster_key,
            ..Default::default()
        }
        .into())
    }

    async fn rotate_sealing_key(
        &self,
        ctx: RequestContext,
        _req: ServiceRequest<'_, pb::RotateSealingKeyRequest>,
    ) -> ServiceResult<pb::RotateSealingKeyResponse> {
        let who = self.authorize(&ctx, "RotateSealingKey", "sealing keys", true)?;
        let r = self.new_sealing_key(&who).await;
        // The audit names the key by its id, never its bytes.
        let target = match &r {
            Ok(keys) => match keys.last() {
                Some(k) => format!("sealing key {} (the cluster's {})", k.id, ordinal(k.seq)),
                None => "sealing keys".to_string(),
            },
            Err(_) => "sealing keys".to_string(),
        };
        let keys = Self::audited(&who, "RotateSealingKey", &target, r)?;
        Ok(pb::RotateSealingKeyResponse {
            keys: sealing_keys_pb(&keys),
            ..Default::default()
        }
        .into())
    }

    async fn list_sealing_keys(
        &self,
        ctx: RequestContext,
        _req: ServiceRequest<'_, pb::ListSealingKeysRequest>,
    ) -> ServiceResult<pb::ListSealingKeysResponse> {
        self.authorize(&ctx, "ListSealingKeys", "sealing keys", false)?;
        let keys = self.seal_rows(sealkeys::keys).await?;
        Ok(pb::ListSealingKeysResponse {
            keys: sealing_keys_pb(&keys),
            ..Default::default()
        }
        .into())
    }

    async fn get_sealing_keys(
        &self,
        ctx: RequestContext,
        _req: ServiceRequest<'_, pb::GetSealingKeysRequest>,
    ) -> ServiceResult<pb::GetSealingKeysResponse> {
        // Every storage node asks, again and again: refusals are audited
        // (by `authorize_as`), answers aren't, as for a gateway's keys.
        let who = self.authorize_as(&ctx, "GetSealingKeys", "sealing keys", Need::Node)?;
        let cluster_key = self.cluster_key()?;
        let mut keys = self.seal_rows(sealkeys::keys).await?;
        if keys.is_empty() {
            // The cluster's first: made when the first node asks, so no
            // installer or operator has to. Audited as the change it is.
            let r = self.new_sealing_key(&who).await;
            keys = Self::audited(&who, "RotateSealingKey", "sealing key 1 (the first)", r)?;
        }
        let mut out = Vec::with_capacity(keys.len());
        for k in keys {
            let Some(key) = cluster_key.open(&sealkeys::context(k.seq, k.id), &k.sealed) else {
                // Sealed with another cluster key (a member that made its
                // own): a node given some keys and not others would refuse
                // what its peers accept, so none are served.
                eprintln!(
                    "hyperstor-meta: sealing key {} doesn't open with this member's cluster key",
                    k.id
                );
                return Err(with_reason(
                    ConnectError::failed_precondition(format!(
                        "sealing key {} doesn't open with this member's cluster key",
                        k.id
                    )),
                    "no_cluster_key",
                ));
            };
            out.push(pb::SealingKeySecret {
                id: u32::from(k.id),
                seq: k.seq,
                key,
                ..Default::default()
            });
        }
        Ok(pb::GetSealingKeysResponse {
            keys: out,
            ..Default::default()
        }
        .into())
    }

    async fn renew_certificate(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::RenewCertificateRequest>,
    ) -> ServiceResult<pb::RenewCertificateResponse> {
        let caller = self.authorize_as(&ctx, "RenewCertificate", "own", Need::Identity)?;
        let (signing, root) = self.signing()?;
        let leaf = ctx.peer_certs().and_then(|c| c.first()).ok_or_else(|| {
            with_reason(
                ConnectError::unauthenticated("renewal needs the certificate being renewed"),
                "unauthenticated",
            )
        })?;
        let who = hyperstor_pki::identity_of(leaf)
            .ok_or_else(|| ConnectError::unauthenticated("no identity in the certificate"))?;
        let (ips, names) = hyperstor_pki::names_of_der(leaf).map_err(ConnectError::internal)?;
        let r = hyperstor_pki::sign_request(
            &signing.ca,
            req.csr,
            &who,
            &ips,
            &names,
            hyperstor_pki::LEAF_DAYS,
        );
        audit(
            &caller,
            "RenewCertificate",
            "own",
            &match &r {
                Ok(_) => "ok".to_string(),
                Err(e) => format!("failed: {e}"),
            },
        );
        let certificate = r.map_err(|e| invalid(e, "bad_request"))?;
        self.record_issued(&certificate, &caller).await;
        Ok(pb::RenewCertificateResponse {
            certificate,
            root: root.to_string(),
            ..Default::default()
        }
        .into())
    }

    async fn issue_host_certificate(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::IssueHostCertificateRequest>,
    ) -> ServiceResult<pb::IssueHostCertificateResponse> {
        let name = req.name.to_string();
        let target = format!("host {name}");
        let caller = self.authorize_as(&ctx, "IssueHostCertificate", &target, Need::Identity)?;
        let (signing, root) = self.signing()?;
        let deny = |e: ConnectError| {
            refused(&caller, "IssueHostCertificate", &target, &e);
            e
        };
        // D386: a storage node's certificate, and no other, asks for the
        // host it runs on. It may already name any host to its peers
        // (D377), so this gives it nothing it lacks.
        let node = ctx
            .peer_certs()
            .and_then(|c| c.first())
            .and_then(|leaf| hyperstor_pki::identity_of(leaf))
            .filter(|i| i.role == hyperstor_pki::Role::Node)
            .and_then(|i| i.id.parse::<u32>().ok().map(|n| (n, i.cluster)));
        let Some((node, cluster)) = node else {
            return Err(deny(with_reason(
                ConnectError::permission_denied(
                    "only a storage node's certificate asks for its host's: a VM host joins with a host token",
                ),
                "permission_denied",
            )));
        };
        if !crate::realms::valid_host(&name) {
            return Err(deny(invalid(
                format!("host name {name:?}: 1 to 64 letters, digits, '.', '-' and '_'"),
                "invalid_argument",
            )));
        }
        // The name the node reports (D348), where it has: one name per
        // host, whoever asks.
        let (map, ..) = self.published().await?;
        if let Some(reported) = map.host_names.get(&node)
            && *reported != name
        {
            return Err(deny(with_reason(
                ConnectError::failed_precondition(format!(
                    "node {node} runs on host {reported}, not {name}"
                )),
                "wrong_host",
            )));
        }
        let who = hyperstor_pki::Identity {
            cluster,
            role: hyperstor_pki::Role::Host,
            id: name.clone(),
        };
        let r = hyperstor_pki::sign_request(
            &signing.ca,
            req.csr,
            &who,
            &[],
            &[],
            hyperstor_pki::LEAF_DAYS,
        );
        audit(
            &caller,
            "IssueHostCertificate",
            &target,
            &match &r {
                Ok(_) => format!("ok, for node {node}'s host"),
                Err(e) => format!("failed: {e}"),
            },
        );
        let certificate = r.map_err(|e| invalid(e, "bad_request"))?;
        self.record_issued(&certificate, &caller).await;
        Ok(pb::IssueHostCertificateResponse {
            certificate,
            root: root.to_string(),
            ..Default::default()
        }
        .into())
    }

    async fn list_certificates(
        &self,
        ctx: RequestContext,
        _req: ServiceRequest<'_, pb::ListCertificatesRequest>,
    ) -> ServiceResult<pb::ListCertificatesResponse> {
        self.authorize(&ctx, "ListCertificates", "certificates", false)?;
        let (signing, _) = self.signing()?;
        let certs = signing.certs.clone();
        let (issued, revoked) = tokio::task::spawn_blocking(move || certs.list())
            .await
            .map_err(|e| ConnectError::internal(e.to_string()))?
            .map_err(|e| ConnectError::internal(format!("{e:?}")))?;
        let now = now_unix();
        let live: Vec<&crate::certs::Revoked> =
            revoked.iter().filter(|r| r.until_unix > now).collect();
        Ok(pb::ListCertificatesResponse {
            certificates: issued
                .iter()
                .filter(|i| i.not_after_unix > now)
                .map(|i| pb::Certificate {
                    serial: i.serial.clone(),
                    identity: i.identity.clone(),
                    not_after_unix: i.not_after_unix,
                    issued_unix: i.issued_unix,
                    issued_by: i.by.clone(),
                    revoked: live.iter().any(|r| r.serial == i.serial),
                    ..Default::default()
                })
                .collect(),
            revoked: live.iter().map(|r| revoked_pb(r)).collect(),
            ..Default::default()
        }
        .into())
    }

    async fn revoke_certificate(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::RevokeCertificateRequest>,
    ) -> ServiceResult<pb::RevokeCertificateResponse> {
        let target = format!("certificate {}", req.serial);
        let who = self.authorize(&ctx, "RevokeCertificate", &target, true)?;
        let (signing, _) = self.signing()?;
        let (certs, serial, by, now) = (
            signing.certs.clone(),
            req.serial.to_string(),
            who.clone(),
            now_unix(),
        );
        let r = tokio::task::spawn_blocking(move || certs.revoke(&serial, &by, now))
            .await
            .map_err(|e| ConnectError::internal(e.to_string()))?;
        let r = match r {
            Ok(r) => Ok(r),
            Err(e) => Err(self.token_error(e).await),
        };
        // Into the cluster map, for the data path (D384): answered once
        // storage nodes hold it. The revocation stands whatever this
        // gives; the map service follows the list every second.
        let on = match &r {
            Ok(_) => self.sync_revoked().await,
            Err(_) => String::new(),
        };
        audit(
            &who,
            "RevokeCertificate",
            &target,
            &match &r {
                Ok(x) => format!("ok, refused until {}, on the data path: {on}", x.until_unix),
                Err(e) => format!("failed: {}", e.message.as_deref().unwrap_or("")),
            },
        );
        Ok(pb::RevokeCertificateResponse {
            revoked: buffa::MessageField::some(revoked_pb(&r?)),
            data_path: on,
            ..Default::default()
        }
        .into())
    }

    async fn revoke_host(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::RevokeHostRequest>,
    ) -> ServiceResult<pb::RevokeHostResponse> {
        let host = req.host.to_string();
        let target = format!("host {host}");
        let (who, reach) = self.authorize_reach(&ctx, "RevokeHost", &target, Need::Write)?;
        if !crate::realms::valid_host(&host) {
            return Err(invalid(
                format!("{host:?}: a host's name is 1-64 of letters, digits, '.', '-' and '_'"),
                "invalid_argument",
            ));
        }
        let tokens = self.tokens(|t| t.list()).await?;
        let joined_with = |t: &Record| t.role == "host" && t.name == host && t.used;
        // A client bound to realms reaches only a host it joined, and only
        // while it may make host tokens (D597, D382). A retry after the
        // tokens were marked is answered as the first call.
        if let Some(realms) = reach {
            let client = Identity::parse(&who).filter(|i| i.is_mgmt_client());
            let granted = client
                .as_ref()
                .is_some_and(|i| self.client_may_token(&i.id, "host"));
            let its_own = tokens.iter().any(|t| joined_with(t) && t.created_by == who);
            if !(granted && its_own) {
                let e = with_reason(
                    ConnectError::permission_denied(if granted {
                        format!(
                            "{who} acts only in realms {}, and {host} didn't join with a token it made",
                            realms.join(", ")
                        )
                    } else {
                        format!(
                            "RevokeHost reaches the cluster as a whole, and {who} acts only in realms {}: a management client revokes the hosts it joined once an administrator lets it make host tokens (hsctl realm client-tokens)",
                            realms.join(", ")
                        )
                    }),
                    "outside_realm",
                );
                refused(&who, "RevokeHost", &target, &e);
                return Err(e);
            }
        }
        let (signing, _) = self.signing()?;
        let uri = Identity {
            cluster: self.cluster.clone().unwrap_or_default(),
            role: Role::Host,
            id: host.clone(),
        }
        .uri();
        let (certs, by, now) = (signing.certs.clone(), who.clone(), now_unix());
        let r = tokio::task::spawn_blocking(move || certs.revoke_identity(&uri, &by, now))
            .await
            .map_err(|e| ConnectError::internal(e.to_string()))?;
        let r = match r {
            Ok(r) => r,
            Err(e) => {
                let e = self.token_error(e).await;
                audit(
                    &who,
                    "RevokeHost",
                    &target,
                    &format!("failed: {}", e.message.as_deref().unwrap_or("")),
                );
                return Err(e);
            }
        };
        // Its tokens, so whoever made them sees the host is gone (D598).
        let ids: Vec<String> = tokens
            .iter()
            .filter(|t| joined_with(t) && !t.revoked)
            .map(|t| t.id.clone())
            .collect();
        let marked = ids.clone();
        self.tokens(move |t| {
            for id in &marked {
                t.revoke(id, now)?;
            }
            Ok(())
        })
        .await?;
        let on = self.sync_revoked().await;
        audit(
            &who,
            "RevokeHost",
            &target,
            &format!(
                "ok, refused until {}, on the data path: {on}; tokens revoked: {}",
                r.until_unix,
                if ids.is_empty() {
                    "none".into()
                } else {
                    ids.join(",")
                }
            ),
        );
        Ok(pb::RevokeHostResponse {
            revoked: buffa::MessageField::some(revoked_pb(&r)),
            data_path: on,
            tokens: ids,
            ..Default::default()
        }
        .into())
    }
}

fn revoked_pb(r: &crate::certs::Revoked) -> pb::RevokedSerial {
    pb::RevokedSerial {
        serial: r.serial.clone(),
        until_unix: r.until_unix,
        revoked_unix: r.revoked_unix,
        revoked_by: r.by.clone(),
        ..Default::default()
    }
}

fn members_pb(m: &crate::replica::Members) -> Vec<pb::Member> {
    // The leader's view of each member's log (D281).
    let matched = |id| m.raft.matched.as_ref()?.get(&id).copied().flatten();
    let one = |x: &crate::replica::Member, voter: bool| pb::Member {
        id: x.id,
        raft_address: x.raft.to_string(),
        map_address: x.map.to_string(),
        voter,
        leader: m.leader == Some(x.id),
        matched: matched(x.id),
        behind: matched(x.id).map(|i| m.raft.last_log.unwrap_or(0).saturating_sub(i)),
        heard_ms: m.raft.heard_ms.get(&x.id).copied(),
        ..Default::default()
    };
    m.voters
        .iter()
        .map(|x| one(x, true))
        .chain(m.learners.iter().map(|x| one(x, false)))
        .collect()
}

impl Api {
    pub(super) fn member_ops(
        &self,
    ) -> Result<&tokio::sync::mpsc::UnboundedSender<crate::replica::MemberOp>, ConnectError> {
        self.signing()?.0.members.as_ref().ok_or_else(|| {
            with_reason(
                ConnectError::failed_precondition(
                    "this map service runs no Raft group (no --data)",
                ),
                "no_store",
            )
        })
    }

    async fn member_change(
        &self,
        op: impl FnOnce(
            hyperstor_reactor::chan::OneSender<Result<crate::replica::Members, String>>,
        ) -> crate::replica::MemberOp,
    ) -> Result<crate::replica::Members, ConnectError> {
        let (reply, rx) = oneshot();
        self.member_ops()?
            .send(op(reply))
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        rx.recv()
            .await
            .ok_or_else(|| ConnectError::unavailable("map service stopped"))?
            .map_err(|e| {
                if e.contains("isn't the leader") {
                    with_reason(ConnectError::unavailable(e), "not_leader")
                } else if e.starts_with("no member") {
                    with_reason(ConnectError::not_found(e), "not_found")
                } else {
                    with_reason(ConnectError::failed_precondition(e), "member_change")
                }
            })
    }
}

impl Api {
    /// mgmt's rows, off the API's thread (a write waits for Raft).
    async fn rows<T: Send + 'static>(
        &self,
        f: impl FnOnce(&crate::mgmt_store::MgmtStore) -> Result<T, TokenError> + Send + 'static,
    ) -> Result<T, ConnectError> {
        let (signing, _) = self.signing()?;
        let Some(s) = signing.mgmt.clone() else {
            return Err(with_reason(
                ConnectError::failed_precondition("this map service keeps no store (no --data)"),
                "no_store",
            ));
        };
        match tokio::task::spawn_blocking(move || f(&s)).await {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(TokenError::Refused {
                reason: "already_exists",
                why,
            })) => Err(with_reason(
                ConnectError::already_exists(why),
                "already_exists",
            )),
            Ok(Err(e)) => Err(self.token_error(e).await),
            Err(e) => Err(ConnectError::internal(e.to_string())),
        }
    }
}

// Not audited row by row: mgmt audits the people's actions it serves.
#[allow(refining_impl_trait)]
impl MgmtStoreService for Api {
    async fn get_row(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::GetRowRequest>,
    ) -> ServiceResult<pb::GetRowResponse> {
        self.authorize_as(&ctx, "GetRow", "mgmt", Need::Mgmt)?;
        let key = req.key.to_string();
        let v = self.rows(move |s| s.get(&key)).await?;
        Ok(pb::GetRowResponse {
            found: v.is_some(),
            value: v.unwrap_or_default(),
            ..Default::default()
        }
        .into())
    }

    async fn put_row(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::PutRowRequest>,
    ) -> ServiceResult<pb::PutRowResponse> {
        self.authorize_as(&ctx, "PutRow", "mgmt", Need::Mgmt)?;
        let (key, value, if_absent) = (req.key.to_string(), req.value.to_vec(), req.if_absent);
        self.rows(move |s| s.put(&key, &value, if_absent)).await?;
        Ok(pb::PutRowResponse::default().into())
    }

    async fn delete_row(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::DeleteRowRequest>,
    ) -> ServiceResult<pb::DeleteRowResponse> {
        self.authorize_as(&ctx, "DeleteRow", "mgmt", Need::Mgmt)?;
        let key = req.key.to_string();
        let found = self.rows(move |s| s.delete(&key)).await?;
        Ok(pb::DeleteRowResponse {
            found,
            ..Default::default()
        }
        .into())
    }

    async fn list_rows(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ListRowsRequest>,
    ) -> ServiceResult<pb::ListRowsResponse> {
        self.authorize_as(&ctx, "ListRows", "mgmt", Need::Mgmt)?;
        let (prefix, after, limit) = (req.prefix.to_string(), req.after.to_string(), req.limit);
        let rows = self
            .rows(move |s| s.list(&prefix, &after, limit as usize))
            .await?;
        Ok(pb::ListRowsResponse {
            rows: rows
                .into_iter()
                .map(|(key, value)| pb::Row {
                    key,
                    value,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
        .into())
    }

    async fn issue_claim_code(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::IssueClaimCodeRequest>,
    ) -> ServiceResult<pb::IssueClaimCodeResponse> {
        const TARGET: &str = "the first security administrator's claim";
        let who = self.authorize_as(&ctx, "IssueClaimCode", TARGET, Need::Admin)?;
        let minutes = match req.valid_minutes {
            0 => 60,
            m @ 1..=60 => m,
            _ => {
                let e = invalid("a claim code is valid 1 to 60 minutes", "invalid_argument");
                refused(&who, "IssueClaimCode", TARGET, &e);
                return Err(e);
            }
        };
        let code = claim_code();
        let hash = hyperstor_pki::sha256_hex(code.as_bytes());
        let expires = now_unix() + u64::from(minutes) * 60;
        // The audit says a code was issued, and by whom; never the code.
        let issued = self
            .rows(move |s| s.issue_claim(&hash, expires))
            .await
            .inspect_err(|e| refused(&who, "IssueClaimCode", TARGET, e))?;
        if !issued {
            let e = with_reason(
                ConnectError::failed_precondition(
                    "a security administrator exists: ask them for roles",
                ),
                "already_claimed",
            );
            refused(&who, "IssueClaimCode", TARGET, &e);
            return Err(e);
        }
        audit(
            &who,
            "IssueClaimCode",
            TARGET,
            &format!("ok, valid {minutes} min"),
        );
        Ok(pb::IssueClaimCodeResponse {
            code,
            expires_unix: expires,
            ..Default::default()
        }
        .into())
    }
}

/// A claim code: 24 characters of letters and digits (about 143 random
/// bits), as easy to type as mgmt's own.
fn claim_code() -> String {
    const ALPHABET: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let mut out = String::with_capacity(24);
    while out.len() < 24 {
        // 248 = 4 × 62: bytes above it are dropped, so each character is
        // equally likely.
        for b in random_bytes(32) {
            if b < 248 && out.len() < 24 {
                out.push(ALPHABET[usize::from(b % 62)] as char);
            }
        }
    }
    out
}

#[allow(refining_impl_trait)]
impl MemberService for Api {
    async fn list_members(
        &self,
        ctx: RequestContext,
        _req: ServiceRequest<'_, pb::ListMembersRequest>,
    ) -> ServiceResult<pb::ListMembersResponse> {
        self.authorize(&ctx, "ListMembers", "members", false)?;
        let (reply, rx) = oneshot();
        self.member_ops()?
            .send(crate::replica::MemberOp::List(reply))
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let m = rx
            .recv()
            .await
            .ok_or_else(|| ConnectError::unavailable("map service stopped"))?;
        let mut members = members_pb(&m);
        for x in &mut members {
            if let Some(a) = self.admin.runner.member_api(x.map_address.clone()).await {
                x.api_address = a;
            }
        }
        Ok(pb::ListMembersResponse {
            members,
            me: m.me,
            term: m.raft.term,
            last_log_index: m.raft.last_log,
            applied: m.raft.applied,
            quorum_ack_ms: m.raft.quorum_ack_ms,
            ..Default::default()
        }
        .into())
    }

    async fn add_member(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::AddMemberRequest>,
    ) -> ServiceResult<pb::AddMemberResponse> {
        let target = format!("member {} at {}", req.id, req.raft_address);
        let who = self.authorize(&ctx, "AddMember", &target, true)?;
        let parse = |a: &str, what: &str| {
            a.parse::<SocketAddr>()
                .map_err(|_| invalid(format!("{what} {a}: not an address"), "invalid_argument"))
        };
        if req.id == 0 {
            return Err(invalid("member numbers start at 1", "invalid_argument"));
        }
        let member = crate::replica::Member {
            id: req.id,
            raft: parse(req.raft_address, "raft_address")?,
            map: parse(req.map_address, "map_address")?,
        };
        let catch_up = match req.catch_up_secs {
            0 => crate::replica::CATCH_UP,
            n => std::time::Duration::from_secs(n.into()),
        };
        let r = self
            .member_change(|reply| crate::replica::MemberOp::Add {
                member,
                catch_up,
                reply,
            })
            .await;
        audit(
            &who,
            "AddMember",
            &target,
            &match &r {
                Ok(m) => format!("ok, {} voters", m.voters.len()),
                Err(e) => format!("failed: {}", e.message.as_deref().unwrap_or("")),
            },
        );
        Ok(pb::AddMemberResponse {
            members: members_pb(&r?),
            ..Default::default()
        }
        .into())
    }

    async fn remove_member(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::RemoveMemberRequest>,
    ) -> ServiceResult<pb::RemoveMemberResponse> {
        let target = format!(
            "member {}{}",
            req.id,
            if req.force { " (forced)" } else { "" }
        );
        let who = self.authorize(&ctx, "RemoveMember", &target, true)?;
        let (id, force) = (req.id, req.force);
        let r = self
            .member_change(|reply| crate::replica::MemberOp::Remove { id, force, reply })
            .await;
        audit(
            &who,
            "RemoveMember",
            &target,
            &match &r {
                Ok(m) => format!("ok, {} voters", m.voters.len()),
                Err(e) => format!("failed: {}", e.message.as_deref().unwrap_or("")),
            },
        );
        Ok(pb::RemoveMemberResponse {
            members: members_pb(&r?),
            ..Default::default()
        }
        .into())
    }
}

#[allow(refining_impl_trait)]
impl MapService for Api {
    async fn get_map_backup(
        &self,
        ctx: RequestContext,
        _req: ServiceRequest<'_, pb::GetMapBackupRequest>,
    ) -> ServiceResult<pb::GetMapBackupResponse> {
        let who = self.authorize(&ctx, "GetMapBackup", "map", true)?;
        let (signing, _) = self.signing()?;
        let Some(db) = signing.store.clone() else {
            return Err(with_reason(
                ConnectError::failed_precondition("this map service keeps no store (no --data)"),
                "no_store",
            ));
        };
        let b = tokio::task::spawn_blocking(move || crate::backup::Backup::take(&db))
            .await
            .map_err(|e| ConnectError::internal(e.to_string()))?
            .map_err(|e| with_reason(ConnectError::unavailable(e), "not_formed"))?;
        audit(
            &who,
            "GetMapBackup",
            "map",
            &format!("ok, map epoch {}", b.epoch),
        );
        Ok(pb::GetMapBackupResponse {
            backup: b.encode(),
            cluster_id: b.cluster_id.to_string(),
            epoch: b.epoch,
            ..Default::default()
        }
        .into())
    }
}

#[allow(refining_impl_trait)]
impl NodeService for Api {
    async fn drain_node(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::DrainNodeRequest>,
    ) -> ServiceResult<pb::DrainNodeResponse> {
        let (node, dry_run) = (req.node, req.dry_run);
        let target = format!("node {node}");
        // A dry run only reads.
        let who = self.authorize(&ctx, "DrainNode", &target, !dry_run)?;
        let devices: Vec<u32> = {
            let (map, ..) = self.published().await?;
            map.devices
                .values()
                .filter(|d| d.node == node)
                .map(|d| d.id)
                .collect()
        };
        let moves = self
            .ask(|reply| Admin::Drain {
                node,
                dry_run,
                reply,
            })
            .await?
            .map_err(|e| meta_error(e, ConnectError::not_found, "not_found"));
        if !dry_run {
            audit(
                &who,
                "DrainNode",
                &target,
                &match &moves {
                    Ok(m) => format!("ok, {} PG(s) move", m.len()),
                    Err(e) => format!("failed: {}", e.message.as_deref().unwrap_or("")),
                },
            );
        }
        let moves = moves?;
        let pb_moves = moves
            .iter()
            .map(|m| pb::PgMove {
                pool: m.pool,
                pg: m.pg,
                before: m.before.clone(),
                after: m.after.clone(),
                ..Default::default()
            })
            .collect();
        if dry_run {
            return Ok(pb::DrainNodeResponse {
                moves: pb_moves,
                ..Default::default()
            }
            .into());
        }
        let pgs = moves.iter().map(|m| (m.pool, m.pg)).collect();
        let op = self
            .admin
            .runner
            .create(
                crate::operations::Work::Drain { node, devices, pgs },
                target,
                moves.len() as u32,
                format!("{} PG(s) to move off node {node}", moves.len()),
                who,
                None,
            )
            .await;
        let snapshot = match op {
            Ok((o, _)) => super::ops::op_pb(&o),
            Err(e) => return Err(self.token_error(e).await),
        };
        Ok(pb::DrainNodeResponse {
            operation: buffa::MessageField::some(snapshot),
            moves: pb_moves,
            ..Default::default()
        }
        .into())
    }
}

#[allow(refining_impl_trait)]
impl OperationService for Api {
    async fn get_operation(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::GetOperationRequest>,
    ) -> ServiceResult<pb::Operation> {
        let target = format!("operation {}", req.id);
        let (who, reach) = self.authorize_in(&ctx, "GetOperation", &target, false)?;
        let scope = self.scope(reach).await?;
        let op = self.op(req.id).await?;
        // In realms, their tenants' and one's own (D283); another's answers
        // as one that doesn't exist.
        if !scope.op(&op, &who) {
            let e = with_reason(
                ConnectError::not_found(format!("no operation {}", req.id)),
                "not_found",
            );
            super::refused(&who, "GetOperation", &target, &e);
            return Err(e);
        }
        let names = self.realm_names(&scope).await;
        Ok(super::ops::op_pb_in(&op, &names).into())
    }

    async fn list_operations(
        &self,
        ctx: RequestContext,
        _req: ServiceRequest<'_, pb::ListOperationsRequest>,
    ) -> ServiceResult<pb::ListOperationsResponse> {
        let (who, reach) = self.authorize_in(&ctx, "ListOperations", "operations", false)?;
        let scope = self.scope(reach).await?;
        let all = match self.admin.runner.store(|s| s.list()).await {
            Ok(v) => v,
            Err(e) => return Err(self.token_error(e).await),
        };
        let names = self.realm_names(&scope).await;
        Ok(pb::ListOperationsResponse {
            operations: all
                .iter()
                .filter(|o| scope.op(o, &who))
                .map(|o| super::ops::op_pb_in(o, &names))
                .collect(),
            ..Default::default()
        }
        .into())
    }

    async fn watch_operation(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::WatchOperationRequest>,
    ) -> ServiceResult<connectrpc::ServiceStream<pb::WatchOperationResponse>> {
        let target = format!("operation {}", req.id);
        let (who, reach) = self.authorize_in(&ctx, "WatchOperation", &target, false)?;
        let scope = self.scope(reach).await?;
        let first = self.op(req.id).await?;
        if !scope.op(&first, &who) {
            let e = with_reason(
                ConnectError::not_found(format!("no operation {}", req.id)),
                "not_found",
            );
            super::refused(&who, "WatchOperation", &target, &e);
            return Err(e);
        }
        let runner = self.admin.runner.clone();
        let names = Arc::new(self.realm_names(&scope).await);
        // The operation now, then each change (polled every 250 ms), and
        // again every 2 s so a client's per-message timeout never fires;
        // the stream ends after a finished state.
        struct Watch {
            next: Option<crate::operations::Op>,
            last: Option<crate::operations::Op>,
            sent: std::time::Instant,
        }
        let start = Watch {
            next: Some(first),
            last: None,
            sent: std::time::Instant::now(),
        };
        let stream = futures_util::stream::unfold(start, move |mut w| {
            let runner = runner.clone();
            let names = names.clone();
            async move {
                loop {
                    if let Some(o) = w.next.take() {
                        w.sent = std::time::Instant::now();
                        let msg = pb::WatchOperationResponse {
                            operation: buffa::MessageField::some(super::ops::op_pb_in(&o, &names)),
                            ..Default::default()
                        };
                        w.last = Some(o);
                        return Some((Ok(msg), w));
                    }
                    let last = w.last.as_ref()?;
                    if !last.running() {
                        return None;
                    }
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    let id = last.meta.id.clone();
                    match runner.store(move |s| s.get(&id)).await {
                        Ok(Some(o)) => {
                            if Some(&o) != w.last.as_ref()
                                || w.sent.elapsed() >= Duration::from_secs(2)
                            {
                                w.next = Some(o);
                            }
                        }
                        Ok(None) => return None,
                        Err(e) => {
                            w.last = None;
                            return Some((Err(ConnectError::unavailable(format!("{e:?}"))), w));
                        }
                    }
                }
            }
        });
        Ok((Box::pin(stream) as connectrpc::ServiceStream<pb::WatchOperationResponse>).into())
    }

    async fn cancel_operation(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::CancelOperationRequest>,
    ) -> ServiceResult<pb::Operation> {
        use crate::operations::Work;
        let target = format!("operation {}", req.id);
        let who = self.authorize(&ctx, "CancelOperation", &target, true)?;
        let op = self.op(req.id).await?;
        // A drain, a removal, a copy, a move, a scrub or a dedup undo
        // stops part way: a flatten, a purge, a pool's delete or a
        // project's move runs to its end (D121).
        if !matches!(
            op.spec.work,
            Work::Drain { .. }
                | Work::RemoveDevice { .. }
                | Work::Copy { .. }
                | Work::Move { .. }
                | Work::Scrub { .. }
                | Work::DedupUndo { .. }
                | Work::DedupSweep { .. }
                | Work::DedupFree { .. }
        ) {
            return Err(with_reason(
                ConnectError::failed_precondition(format!(
                    "a {} can't be cancelled",
                    op.spec.work.kind()
                )),
                "not_cancellable",
            ));
        }
        let finished = |id: &str| {
            with_reason(
                ConnectError::failed_precondition(format!("operation {id} has finished")),
                "finished",
            )
        };
        if !op.running() {
            return Err(finished(&op.meta.id));
        }
        // Asked through its spec (I474): its runner
        // undoes what it can (a drain's or removal's devices back in, a
        // copy's new volume deleted, a scrub's PGs not yet begun dropped)
        // and ends it, here or after a change of leader.
        let (id, by) = (op.meta.id.clone(), who.clone());
        match self.admin.runner.store(move |s| s.cancel(&id, &by)).await {
            Ok(Some(o)) if o.running() => {}
            Ok(Some(_)) => return Err(finished(&op.meta.id)),
            Ok(None) => {
                return Err(with_reason(
                    ConnectError::not_found("no such operation"),
                    "not_found",
                ));
            }
            Err(e) => return Err(self.token_error(e).await),
        }
        audit(&who, "CancelOperation", &target, "ok, asked");
        // Answered once the runner has ended it, as before I474, or as it
        // is after a while: still running, the cancel asked.
        let until = std::time::Instant::now() + CANCEL_WAIT;
        loop {
            let id = op.meta.id.clone();
            let now = match self.admin.runner.store(move |s| s.get(&id)).await {
                Ok(Some(o)) => o,
                Ok(None) => {
                    return Err(with_reason(
                        ConnectError::not_found("no such operation"),
                        "not_found",
                    ));
                }
                Err(e) => return Err(self.token_error(e).await),
            };
            if !now.running() || std::time::Instant::now() >= until {
                return Ok(super::ops::op_pb(&now).into());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_refusal_names_the_leader_it_hints() {
        assert_eq!(
            super::leader_named(
                "this map service member isn't the leader; the leader is 127.0.0.1:9849"
            ),
            Some("127.0.0.1:9849".into())
        );
        assert_eq!(
            super::leader_named("this map service member isn't the leader"),
            None
        );
        assert_eq!(super::leader_named("the leader is nowhere"), None);
    }

    #[test]
    fn tokens_parse_only_in_their_form() {
        let pin = "a".repeat(64);
        let secret = "0123456789abcdef".repeat(4);
        let t = format!("hsj1-{pin}-{secret}");
        assert_eq!(
            super::parse_token(&t),
            Some((pin.as_str(), secret.as_str()))
        );
        assert_eq!(
            super::parse_token(&format!(" {t}\n")),
            Some((pin.as_str(), secret.as_str())),
            "read from a file"
        );
        for (i, bad) in [
            format!("hsj2-{pin}-{secret}"),
            format!("hsj1-{pin}{secret}"),
            format!("hsj1-{}-{secret}", &pin[1..]),
            format!("hsj1-{pin}-{}g", &secret[1..]),
            String::new(),
        ]
        .iter()
        .enumerate()
        {
            // Named by position: tokens are never printed, even in tests.
            assert_eq!(super::parse_token(bad), None, "case {i}");
        }
    }
}
