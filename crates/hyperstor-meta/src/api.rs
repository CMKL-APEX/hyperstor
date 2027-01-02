//! The cluster API, `hyperstor.v1.ClusterService` (spec/19-administration.md
//! §23.5, 04-decisions.md D51), served with connectrpc on its own thread so
//! the control path never runs on the map service's reactor (D58).
//!
//! The map service's state is `Rc` on its reactor; every call is a
//! request on a cross-thread channel to [`Meta::admin`](crate::Meta::admin)
//! with a one-shot reply. Reads answer from the published map, writes
//! change the working map, which the publisher fences and publishes.
//!
//! With TLS (`hyperstor-meta --api-tls DIR`), every client presents a
//! certificate chaining to the cluster's root (D53), and its identity
//! decides what it may do (D56, §16): reads for any identity of this
//! cluster except bare-metal hosts, changes for `admin` and `mgmt` only.
//! Without TLS, every request is allowed: for loopback and tests only.
//!
//! A local Unix socket (`--api-socket PATH`) serves the same API for
//! break-glass use (§23.6, D55): the kernel names the caller as it
//! connected (`SO_PEERCRED`, `SO_PEERGROUPS`; I373), and root, the service's own user and members of the
//! `hyperstor-admin` group may do everything, with no certificate.
//!
//! Every change and every refused request is audited (§23.9.4): one JSON
//! line on standard error, which systemd keeps in the journal, with the
//! time, the caller, the operation, its target and the result. Each
//! caller may make 200 calls per second, in bursts of up to 1000
//! (§23.3); more are refused with `resource_exhausted`.

use crate::health::{self, Health};
use crate::{Admin, ClusterMap, NO_DEVICE, PoolKind};
use connectrpc::{ConnectError, RequestContext, ServiceRequest, ServiceResult};
use hyperstor_api::proto::hyperstor::v1 as pb;
use hyperstor_api::{ClusterService, ClusterServiceExt};
use hyperstor_placement::Domain;
use hyperstor_reactor::chan::{Sender, oneshot};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;

mod admin;
mod audit;
mod datasets;
mod metrics;
mod ops;
mod perf;
mod realms;
mod s3;
mod space;
mod tenants;
mod trash;
mod trust;
pub use admin::{Signing, parse_token};

struct Api {
    tx: Sender<Admin>,
    map_address: String,
    /// The cluster id certificates must name; `None` without TLS.
    cluster: Option<String>,
    /// Per caller: tokens left and when they were last topped up.
    buckets: Buckets,
    /// Joins, renewals, tokens and operations (`admin`).
    admin: admin::State,
    /// Directories' peer assertions seen while they could be replayed
    /// (glidex D63): this member's, as the leader answers them.
    replays: glidex_trust::Replays,
}

/// What a call needs of its caller.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Need {
    /// Any identity of this cluster but a bare-metal host, a scraper or
    /// an orchestrator.
    Read,
    /// What an orchestrator reads (ports and its claims), or anyone who
    /// may read (26-networks.md §29.9, D205).
    Ports,
    /// Claiming ports: an orchestrator, `admin` or `mgmt` (D205).
    Claim,
    /// `GET /metrics` (D234): a scraper, or any identity that may read.
    Metrics,
    /// `admin` or `mgmt`.
    Write,
    /// Any identity of this cluster.
    Identity,
    /// No certificate: the join, which a token authorizes.
    Anyone,
    /// The management service's own identity (`mgmt`) only: its rows.
    Mgmt,
    /// S3 gateways (`s3`, D233) only: S3's secrets.
    S3,
    /// Map service members (`meta`) only: the cluster key (D162).
    Member,
    /// The administrator's certificate (`admin`) only: a claim code for
    /// the first security administrator (§23.7), which no mgmt identity
    /// or person may make for themselves.
    Admin,
    /// Storage nodes (`node`), and metadata servers (`fsmeta`, D476),
    /// only: the sealing keys nodes check sealed statements with and
    /// metadata servers seal capabilities with (D133, D363).
    Node,
}

pub use hyperstor_api::{REASON_DOMAIN, reason_of, with_reason};

/// A map service error as the API reports it: a member that doesn't lead
/// is `unavailable` (ask the leader), anything else `kind`.
fn meta_error(e: String, kind: fn(String) -> ConnectError, reason: &str) -> ConnectError {
    if e.starts_with("this map service member isn't the leader") {
        with_reason(ConnectError::unavailable(e), "not_leader")
    } else if e.starts_with(crate::NOT_PUBLISHED) {
        with_reason(ConnectError::unavailable(e), "not_published")
    } else {
        with_reason(kind(e), reason)
    }
}

/// Why a member that doesn't lead refuses to start an operation.
const OPS_BY_LEADER: &str = "operations are started by the leader";

/// Calls of the cluster as a whole that a management client bound to
/// realms may still make (I397): reads its driver needs.
const CLIENT_CLUSTER_READS: [&str; 1] = ["GetStatus"];

/// Calls per second per caller, and the burst allowed (§23.3).
const RATE: f64 = 200.0;
const BURST: f64 = 1000.0;

/// One audit record (§23.9.4), as a JSON line: now, as
/// [`crate::audit_log::line_at`] writes it.
pub fn audit_line(principal: &str, op: &str, target: &str, result: &str) -> String {
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as u64);
    crate::audit_log::line_at(t, principal, op, target, result)
}

/// The caller on the local socket, from the kernel: the credentials the
/// connecting process had when it connected (`SO_PEERCRED`,
/// `SO_PEERGROUPS`), kept by the socket. Nothing is looked up by process
/// id, which another process may have by the time it is read (I373).
#[derive(Clone, Debug)]
pub struct LocalPeer {
    pub uid: u32,
    pub gid: u32,
    /// Supplementary groups; empty when the kernel can't say, so only
    /// root and the service's user are let in then.
    pub groups: Arc<[u32]>,
}

impl LocalPeer {
    /// The peer of a connected Unix socket; none if the kernel won't say
    /// who it is.
    pub fn of(stream: &tokio::net::UnixStream) -> Option<LocalPeer> {
        use std::os::fd::AsRawFd;
        let cred = stream.peer_cred().ok()?;
        Some(LocalPeer {
            uid: cred.uid(),
            gid: cred.gid(),
            groups: peer_groups(stream.as_raw_fd()).unwrap_or_default().into(),
        })
    }
}

/// Whether a local caller may administer: root, this service's own user,
/// or a member of `admin_gid` (its primary or a supplementary group, as
/// it connected).
pub fn local_allowed(peer: &LocalPeer, own_uid: u32, admin_gid: Option<u32>) -> bool {
    peer.uid == 0
        || peer.uid == own_uid
        || admin_gid.is_some_and(|g| peer.gid == g || peer.groups.contains(&g))
}

/// `SO_PEERGROUPS` (Linux 4.13): 59 where `asm-generic/socket.h` is used.
#[cfg(any(
    target_arch = "x86_64",
    target_arch = "x86",
    target_arch = "aarch64",
    target_arch = "arm",
    target_arch = "riscv64",
    target_arch = "loongarch64"
))]
const SO_PEERGROUPS: Option<libc::c_int> = Some(59);
#[cfg(not(any(
    target_arch = "x86_64",
    target_arch = "x86",
    target_arch = "aarch64",
    target_arch = "arm",
    target_arch = "riscv64",
    target_arch = "loongarch64"
)))]
const SO_PEERGROUPS: Option<libc::c_int> = None;

/// The supplementary groups the peer of Unix socket `fd` had when it
/// connected (`SO_PEERGROUPS`): taken from the socket, not the process.
fn peer_groups(fd: std::os::fd::RawFd) -> std::io::Result<Vec<u32>> {
    let Some(opt) = SO_PEERGROUPS else {
        return Err(std::io::ErrorKind::Unsupported.into());
    };
    // NGROUPS_MAX is 65536; start small and grow to what the kernel says.
    let mut groups: Vec<libc::gid_t> = vec![0; 64];
    loop {
        let mut len = (groups.len() * std::mem::size_of::<libc::gid_t>()) as libc::socklen_t;
        // SAFETY: getsockopt writes at most `len` bytes into `groups`,
        // which has that many, and sets `len` to what it wrote or needs.
        let r = unsafe {
            libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                opt,
                groups.as_mut_ptr().cast(),
                &mut len,
            )
        };
        let n = len as usize / std::mem::size_of::<libc::gid_t>();
        if r == 0 {
            groups.truncate(n);
            return Ok(groups);
        }
        let e = std::io::Error::last_os_error();
        if e.raw_os_error() == Some(libc::ERANGE) && n > groups.len() && n <= 65536 {
            groups.resize(n, 0);
            continue;
        }
        return Err(e);
    }
}

fn admin_gid() -> Option<u32> {
    let name = std::ffi::CString::new("hyperstor-admin").ok()?;
    // SAFETY: getgrnam reads a static NUL-terminated name and returns a
    // pointer into static storage, or null; it's read at once.
    let g = unsafe { libc::getgrnam(name.as_ptr()) };
    // SAFETY: a non-null result points to a valid group entry.
    (!g.is_null()).then(|| unsafe { (*g).gr_gid })
}

type Buckets = std::sync::Mutex<std::collections::HashMap<String, (f64, std::time::Instant)>>;

/// Takes one call from `principal`'s token bucket at `now`; false when it
/// is empty. A runaway script can't starve the other callers.
fn take(buckets: &Buckets, principal: &str, now: std::time::Instant) -> bool {
    let mut b = buckets.lock().unwrap_or_else(|e| e.into_inner());
    let (tokens, last) = b.entry(principal.to_string()).or_insert((BURST, now));
    *tokens = (*tokens + now.saturating_duration_since(*last).as_secs_f64() * RATE).min(BURST);
    *last = now;
    if *tokens < 1.0 {
        return false;
    }
    *tokens -= 1.0;
    true
}

/// Records a call: on standard error, and in `.meta`'s audit log (D112).
fn audit(principal: &str, op: &str, target: &str, result: &str) {
    crate::audit_log::record(principal, op, target, result);
}

/// Records a refused call: on standard error, and in `.meta` summarised
/// when it repeats (D147).
fn refused(principal: &str, op: &str, target: &str, e: &ConnectError) {
    crate::audit_log::refused(
        principal,
        op,
        target,
        e.code.as_str(),
        e.message.as_deref().unwrap_or(""),
    );
}

/// The fields of `SetScrubSettings` and `WeakenScrubSettings`, which
/// have the same request.
struct ScrubAsk<'a> {
    pool: u32,
    hours: Option<u32>,
    deep_every: Option<u32>,
    hole_repair: Option<&'a str>,
    deep_rate_mib: Option<u32>,
    reason: &'a str,
}

impl Api {
    /// Each PG's last scrubs (D227), from the map service.
    async fn scrub_records(&self) -> Result<crate::scrubs::Records, ConnectError> {
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::ScrubRecords(reply))
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        rx.recv()
            .await
            .ok_or_else(|| ConnectError::unavailable("map service stopped"))
    }

    /// `SetScrubSettings`, or with `weaken`, `WeakenScrubSettings`
    /// (28-scrub.md §31.3; D224, D226).
    async fn scrub_settings(
        &self,
        ctx: RequestContext,
        req: ScrubAsk<'_>,
        weaken: bool,
    ) -> Result<(u64, crate::ScrubSettings), ConnectError> {
        let rpc = if weaken {
            "WeakenScrubSettings"
        } else {
            "SetScrubSettings"
        };
        let mut target = format!("pool {} scrub", req.pool);
        for (n, v) in [
            ("hours", req.hours),
            ("deep_every", req.deep_every),
            ("deep_rate_mib", req.deep_rate_mib),
        ] {
            if let Some(v) = v {
                target.push_str(&format!(" {n}={v}"));
            }
        }
        if let Some(h) = req.hole_repair {
            target.push_str(&format!(" hole_repair={h}"));
        }
        let reason = req.reason.trim();
        if !reason.is_empty() {
            target.push_str(&format!(" reason={reason:?}"));
        }
        let who = self.authorize(&ctx, rpc, &target, true)?;
        let bad = |m: String| with_reason(ConnectError::invalid_argument(m), "invalid_argument");
        let small = |name: &str, v: Option<u32>, max: u32| -> Result<Option<u32>, ConnectError> {
            match v {
                Some(v) if v > max => Err(bad(format!("{name} {v} is out of range"))),
                v => Ok(v),
            }
        };
        let hole_repair = match req.hole_repair {
            None => None,
            Some("repair") => Some(true),
            Some("report") => Some(false),
            Some(h) => return Err(bad(format!("hole_repair is repair or report, not {h:?}"))),
        };
        let change = crate::ScrubChange {
            hours: small("hours", req.hours, u16::MAX.into())?.map(|v| v as u16),
            deep_every: small("deep_every", req.deep_every, u8::MAX.into())?.map(|v| v as u8),
            hole_repair,
            deep_rate_mib: small("deep_rate_mib", req.deep_rate_mib, u16::MAX.into())?
                .map(|v| v as u16),
        };
        if change.hours.is_none()
            && change.deep_every.is_none()
            && change.hole_repair.is_none()
            && change.deep_rate_mib.is_none()
        {
            return Err(bad(
                "nothing to change: give hours, deep_every, hole_repair or deep_rate_mib".into(),
            ));
        }
        if weaken && reason.is_empty() {
            return Err(bad("a reason is required to weaken scrub (D226)".into()));
        }
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::SetScrub {
                pool: req.pool,
                change,
                weaken,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        let show = |s: &crate::ScrubSettings| {
            format!(
                "{} h, deep every {}, holes {}, {} MiB/s",
                s.hours,
                s.deep_every,
                if s.hole_repair {
                    "repaired"
                } else {
                    "reported"
                },
                s.deep_rate_mib
            )
        };
        audit(
            &who,
            rpc,
            &target,
            &match &r {
                Some(Ok((epoch, was, now))) => {
                    format!("ok, from {} to {}, map epoch {epoch}", show(was), show(now))
                }
                Some(Err(crate::ScrubRefused::Weakens(w))) => {
                    format!("refused: weakens scrub ({})", w.join(", "))
                }
                Some(Err(crate::ScrubRefused::Invalid(e))) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok((map_epoch, _, now))) => Ok((map_epoch, now)),
            Some(Err(crate::ScrubRefused::Weakens(w))) => Err(with_reason(
                ConnectError::failed_precondition(format!(
                    "this weakens scrub ({}): use WeakenScrubSettings with a reason",
                    w.join(", ")
                )),
                "weakens_scrub",
            )),
            Some(Err(crate::ScrubRefused::Invalid(e))) => Err(meta_error(
                e,
                ConnectError::invalid_argument,
                "invalid_argument",
            )),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }
    /// Checks the caller: with TLS, a certificate of this cluster whose
    /// role allows `op` (any but `host` to read; `admin` or `mgmt` to
    /// change); then the caller's rate. Returns who the caller is, for
    /// the audit; a refusal is audited here.
    fn authorize(
        &self,
        ctx: &RequestContext,
        op: &str,
        target: &str,
        write: bool,
    ) -> Result<String, ConnectError> {
        self.authorize_as(
            ctx,
            op,
            target,
            if write { Need::Write } else { Need::Read },
        )
    }

    /// [`Api::authorize_as`] for a call that a person holding a role only
    /// in some realms may make (D262): also returns those realms, `None`
    /// for the cluster as a whole. The caller shows and changes only what
    /// is in them.
    pub(super) fn authorize_in(
        &self,
        ctx: &RequestContext,
        op: &str,
        target: &str,
        write: bool,
    ) -> Result<(String, Option<Vec<String>>), ConnectError> {
        self.authorize_reach(
            ctx,
            op,
            target,
            if write { Need::Write } else { Need::Read },
        )
    }

    /// Refuses a call limited to realms: only [`Api::authorize_in`]'s
    /// callers know what is in a realm (D262).
    pub(super) fn authorize_as(
        &self,
        ctx: &RequestContext,
        op: &str,
        target: &str,
        need: Need,
    ) -> Result<String, ConnectError> {
        let (who, reach) = self.authorize_reach(ctx, op, target, need)?;
        // A management client bound to realms still reads the cluster's
        // status, for its pools' space (glidex's `capacity`, I397).
        if reach.is_some()
            && CLIENT_CLUSTER_READS.contains(&op)
            && hyperstor_pki::Identity::parse(&who).is_some_and(|i| i.is_mgmt_client())
        {
            return Ok(who);
        }
        if let Some(realms) = reach {
            let e = with_reason(
                ConnectError::permission_denied(format!(
                    "{op} reaches the cluster as a whole, and {who} acts only in realms {}",
                    realms.join(", ")
                )),
                "outside_realm",
            );
            refused(&who, op, target, &e);
            return Err(e);
        }
        Ok(who)
    }

    fn authorize_reach(
        &self,
        ctx: &RequestContext,
        op: &str,
        target: &str,
        need: Need,
    ) -> Result<(String, Option<Vec<String>>), ConnectError> {
        let refuse = |who: &str, e: ConnectError| {
            refused(who, op, target, &e);
            e
        };
        let local = ctx.extensions().get::<LocalPeer>().cloned();
        let mut reach = None;
        let principal = match (&self.cluster, local) {
            (_, Some(p)) => {
                let who = format!("local:uid={}", p.uid);
                // SAFETY: getuid has no preconditions.
                let own = unsafe { libc::getuid() };
                if !local_allowed(&p, own, admin_gid()) {
                    return Err(refuse(
                        &who,
                        with_reason(
                            ConnectError::permission_denied(format!(
                                "uid {} is not root, the service's user, or in hyperstor-admin",
                                p.uid
                            )),
                            "permission_denied",
                        ),
                    ));
                }
                who
            }
            (None, None) => format!(
                "anonymous@{}",
                ctx.peer_addr().map_or("?".into(), |a| a.to_string())
            ),
            (Some(cluster), None) => {
                let peer = ctx.peer_addr().map_or("?".into(), |a| a.to_string());
                let leaf = ctx
                    .peer_certs()
                    .and_then(|c| c.first())
                    .and_then(|leaf| hyperstor_pki::identity_of(leaf));
                let who = match leaf {
                    // A join is authorized by its token, not a certificate,
                    // and rated by address alone: a new connection is a
                    // new port.
                    _ if need == Need::Anyone => {
                        let ip = ctx.peer_addr().map_or("?".into(), |a| a.ip().to_string());
                        return Ok((self.take_rate(op, target, format!("join@{ip}"))?, None));
                    }
                    Some(who) => who,
                    None => {
                        return Err(refuse(
                            &format!("unknown@{peer}"),
                            with_reason(
                                ConnectError::unauthenticated(
                                    "a hyperstor client certificate is required",
                                ),
                                "unauthenticated",
                            ),
                        ));
                    }
                };
                if &who.cluster != cluster {
                    return Err(refuse(
                        &who.uri(),
                        with_reason(
                            ConnectError::permission_denied(format!(
                                "{} is not of cluster {cluster}",
                                who.uri()
                            )),
                            "wrong_cluster",
                        ),
                    ));
                }
                // A revoked certificate (D56) gets nothing, not even renewal.
                let leaf = ctx.peer_certs().and_then(|c| c.first());
                if let Some(leaf) = leaf
                    && self.admin.is_revoked(leaf)
                {
                    let serial = hyperstor_pki::serial_of(leaf).unwrap_or_default();
                    return Err(refuse(
                        &who.uri(),
                        with_reason(
                            ConnectError::permission_denied(format!(
                                "certificate {serial} of {} is revoked",
                                who.uri()
                            )),
                            "revoked",
                        ),
                    ));
                }
                let allowed = match need {
                    Need::Write => who.role.may_administer(),
                    Need::Read => !matches!(
                        who.role,
                        hyperstor_pki::Role::Host
                            | hyperstor_pki::Role::Metrics
                            | hyperstor_pki::Role::Orchestrator
                    ),
                    Need::Ports => !matches!(
                        who.role,
                        hyperstor_pki::Role::Host | hyperstor_pki::Role::Metrics
                    ),
                    Need::Claim => {
                        who.role.may_administer() || who.role == hyperstor_pki::Role::Orchestrator
                    }
                    Need::Metrics => !matches!(
                        who.role,
                        hyperstor_pki::Role::Host | hyperstor_pki::Role::Orchestrator
                    ),
                    // hyperstor-mgmt's own identity, not any `mgmt` one: a
                    // management client (glidex's driver, a script, D122)
                    // reads no person's rows (I396).
                    Need::Mgmt => who.is_mgmt_service(),
                    Need::S3 => who.role == hyperstor_pki::Role::S3,
                    Need::Member => who.role == hyperstor_pki::Role::Meta,
                    Need::Admin => who.role == hyperstor_pki::Role::Admin,
                    // A member already holds the cluster key that seals them, and
                    // its storage node has no certificate of its own (D370).
                    // A metadata server seals capabilities with them (D476).
                    Need::Node => matches!(
                        who.role,
                        hyperstor_pki::Role::Node
                            | hyperstor_pki::Role::Meta
                            | hyperstor_pki::Role::Fsmeta
                    ),
                    Need::Identity | Need::Anyone => true,
                };
                if !allowed {
                    return Err(refuse(
                        &who.uri(),
                        with_reason(
                            ConnectError::permission_denied(format!(
                                "{} may not {}",
                                who.uri(),
                                match need {
                                    Need::Write => "change the cluster",
                                    Need::S3 => "read S3's keys",
                                    Need::Member => "read the cluster key",
                                    Need::Admin => "issue a claim code",
                                    Need::Node => "read the sealing keys",
                                    _ => "read the cluster's status",
                                }
                            )),
                            "permission_denied",
                        ),
                    ));
                }
                // mgmt names the person a call is for, and the realms
                // it is limited to (D262); no one else may.
                let realms = ctx.header(hyperstor_api::REALMS_HEADER);
                match ctx.header(hyperstor_api::ON_BEHALF_HEADER) {
                    // A management client bound to realms acts only in
                    // them (D311, I397), as a person holding roles there.
                    None if realms.is_none() => {
                        if who.is_mgmt_client() {
                            reach = self.client_reach(&who.id);
                        }
                        who.uri()
                    }
                    None => {
                        return Err(refuse(
                            &who.uri(),
                            with_reason(
                                ConnectError::permission_denied(format!(
                                    "{} may not limit a call to realms on its own",
                                    who.uri()
                                )),
                                "permission_denied",
                            ),
                        ));
                    }
                    Some(v) => match v.to_str() {
                        Ok(p) if who.is_mgmt_service() && hyperstor_api::valid_person(p) => {
                            let p = format!("{} for {p}", who.uri());
                            if let Some(r) = realms {
                                match r.to_str().ok().and_then(hyperstor_api::parse_reach) {
                                    Some(r) => {
                                        reach = Some(r.iter().map(|w| w.to_string()).collect())
                                    }
                                    None => {
                                        return Err(refuse(
                                            &p,
                                            with_reason(
                                                ConnectError::invalid_argument(
                                                    "realms, tenant:NAME and project:TENANT/NAME, comma-separated, are what a call is limited to",
                                                ),
                                                "invalid_argument",
                                            ),
                                        ));
                                    }
                                }
                            }
                            p
                        }
                        _ => {
                            return Err(refuse(
                                &who.uri(),
                                with_reason(
                                    ConnectError::permission_denied(format!(
                                        "{} may not act on someone's behalf",
                                        who.uri()
                                    )),
                                    "permission_denied",
                                ),
                            ));
                        }
                    },
                }
            }
        };
        Ok((self.take_rate(op, target, principal)?, reach))
    }

    /// Takes a call from `principal`'s rate (§23.3); a refusal is audited.
    fn take_rate(&self, op: &str, target: &str, principal: String) -> Result<String, ConnectError> {
        if !take(&self.buckets, &principal, std::time::Instant::now()) {
            let e = with_reason(
                ConnectError::resource_exhausted(format!(
                    "more than {RATE} calls per second from {principal}"
                )),
                "rate_limited",
            );
            refused(&principal, op, target, &e);
            return Err(e);
        }
        Ok(principal)
    }

    async fn published(
        &self,
    ) -> Result<
        (
            ClusterMap,
            std::collections::BTreeMap<u32, std::time::Duration>,
            crate::Inconsistent,
            crate::Flapping,
        ),
        ConnectError,
    > {
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::Published(reply))
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        rx.recv()
            .await
            .ok_or_else(|| ConnectError::unavailable("map service stopped"))
    }
}

fn health_pb(h: Health) -> pb::Health {
    match h {
        Health::Ok => pb::Health::HEALTH_OK,
        Health::Warn => pb::Health::HEALTH_WARN,
        Health::Error => pb::Health::HEALTH_ERROR,
    }
}

fn kind(k: PoolKind) -> String {
    match k {
        PoolKind::Replicated => "replicated".into(),
        PoolKind::Ec { k, m } => format!("ec{k}+{m}"),
        PoolKind::Cache => "cache".into(),
    }
}

fn domain(d: Domain) -> String {
    match d {
        Domain::Device => "device",
        Domain::Host => "host",
        Domain::Rack => "rack",
    }
    .into()
}

/// Adds the PGs devices report they can't serve (I276): fenced for a map
/// epoch not yet published, or whose primary can't peer with its members.
/// Either refuses the PG's writes, so it is an error, as a PG below
/// `min` is.
/// Refuses a hold an operator may not set or release (D517): only those
/// named `op/…`; hsfs's snapshots hold `fs/…`.
fn operators_hold(name: &str) -> Result<(), ConnectError> {
    if name.starts_with(crate::safe_point::OPERATOR) {
        return Ok(());
    }
    Err(with_reason(
        ConnectError::invalid_argument(format!(
            "hold {name:?}: an operator's holds are named {}…; others belong to their clients (hsfs's snapshots hold fs/…)",
            crate::safe_point::OPERATOR
        )),
        "invalid_argument",
    ))
}

/// Health's warning for holds older than a day (D518): they keep every
/// transactional table's old versions.
pub fn old_holds(s: &mut pb::GetStatusResponse, old: &[(String, u64)]) {
    if old.is_empty() {
        return;
    }
    let mut names: Vec<String> = old.iter().take(8).map(|(n, _)| n.clone()).collect();
    if old.len() > 8 {
        names.push(format!("and {} more", old.len() - 8));
    }
    s.reasons.push(pb::Reason {
        level: pb::Health::HEALTH_WARN.into(),
        text: format!(
            "{} key-value hold(s) older than a day keep old versions of every transactional table: {} (hsctl kv holds)",
            old.len(),
            names.join(", ")
        ),
        ..Default::default()
    });
    if health_of(s) < Health::Warn {
        s.health = pb::Health::HEALTH_WARN.into();
    }
}

/// Health's warning for drives that aren't answering (#369): a controller
/// not `live`, or readings that stopped coming. The device may still be in
/// (its I/O can stall without failing), so it is said apart from devices
/// down or out.
pub fn drives(s: &mut pb::GetStatusResponse, drives: &[(u32, String)]) {
    for (d, note) in drives {
        s.reasons.push(pb::Reason {
            level: pb::Health::HEALTH_WARN.into(),
            text: format!("device {d}'s drive isn't answering ({note})"),
            ..Default::default()
        });
        if health_of(s) < Health::Warn {
            s.health = pb::Health::HEALTH_WARN.into();
        }
    }
}

/// Devices reporting reads over the read timeout (D543): a warning, which
/// says whether their failure is held because most devices are slow too
/// (the storage underneath), or comes once one stays slow alone.
pub fn slow(s: &mut pb::GetStatusResponse, slow: &[(u32, bool)]) {
    let ids = |held: bool| -> Vec<String> {
        slow.iter()
            .filter(|(_, h)| *h == held)
            .map(|(d, _)| d.to_string())
            .collect()
    };
    let (held, alone) = (ids(true), ids(false));
    let mut add = |text: String| {
        s.reasons.push(pb::Reason {
            level: pb::Health::HEALTH_WARN.into(),
            text,
            ..Default::default()
        });
        if health_of(s) < Health::Warn {
            s.health = pb::Health::HEALTH_WARN.into();
        }
    };
    if !held.is_empty() {
        add(format!(
            "{} device(s) slow together, reads over {} ms: the storage under them is slow; none is failed while most are: {}",
            held.len(),
            crate::slow::READ_TIMEOUT_MS,
            held.join(", ")
        ));
    }
    if !alone.is_empty() {
        add(format!(
            "{} device(s) slow, reads over {} ms: failed if still slow after {} s: {}",
            alone.len(),
            crate::slow::READ_TIMEOUT_MS,
            crate::slow::SLOW_GRACE.as_secs(),
            alone.join(", ")
        ));
    }
}

pub fn stuck(s: &mut pb::GetStatusResponse, stuck: &crate::Stuck) {
    let list = |which: &[&(u32, u32, u32, u64)]| {
        let mut l: Vec<String> = which
            .iter()
            .take(8)
            .map(|(d, p, g, _)| format!("{p}.{g} on device {d}"))
            .collect();
        if which.len() > 8 {
            l.push(format!("and {} more", which.len() - 8));
        }
        l.join(", ")
    };
    let fenced: Vec<_> = stuck.iter().filter(|s| s.3 > 0).collect();
    let unpeered: Vec<_> = stuck.iter().filter(|s| s.3 == 0).collect();
    let mut add = |text: String| {
        s.health = pb::Health::HEALTH_ERROR.into();
        s.reasons.push(pb::Reason {
            level: pb::Health::HEALTH_ERROR.into(),
            text,
            ..Default::default()
        });
    };
    if !fenced.is_empty() {
        let epoch = fenced.iter().map(|s| s.3).max().unwrap_or(0);
        add(format!(
            "{} PG(s) fenced for map epoch {epoch}, not published yet: their writes wait for it: {}",
            fenced.len(),
            list(&fenced)
        ));
    }
    if !unpeered.is_empty() {
        add(format!(
            "{} PG(s) whose primary has failed to peer with its members for over 5 s: their writes wait for it: {}",
            unpeered.len(),
            list(&unpeered)
        ));
    }
}

/// Adds that the leader hasn't committed a map change for `d`: the map
/// shown may be out of date, and failures aren't acted on.
pub fn stalled(s: &mut pb::GetStatusResponse, d: std::time::Duration) {
    s.health = pb::Health::HEALTH_ERROR.into();
    s.reasons.insert(
        0,
        pb::Reason {
            level: pb::Health::HEALTH_ERROR.into(),
            text: format!(
                "the map service hasn't committed a map change for {} s: no majority of members answers? Failures can't be acted on until it does",
                d.as_secs()
            ),
            ..Default::default()
        },
    );
}

/// The status as this member can tell it: `leads` is `Err(why)` on a
/// follower, which hears no heartbeats and gets no scrub results (they go
/// to the leader). A follower asks the leader for those first (I197);
/// only when it can't does it answer from the map alone, which the leader
/// published, without warning about what only the leader knows, and say
/// so in a note; one that knows no leader warns, since nothing can change
/// the map (and `hsctl status --wait` waits for an election).
pub fn status_for(
    map: &ClusterMap,
    heard: &std::collections::BTreeMap<u32, std::time::Duration>,
    inconsistent: &crate::Inconsistent,
    flapping: &crate::Flapping,
    map_address: &str,
    leads: Result<(), String>,
) -> pb::GetStatusResponse {
    match leads {
        Ok(()) => status(map, Some(heard), inconsistent, flapping, map_address),
        Err(why) => {
            let mut s = status(
                map,
                None,
                &Default::default(),
                &Default::default(),
                map_address,
            );
            if why == crate::NO_LEADER {
                s.health = pb::Health::HEALTH_WARN.into();
                s.reasons.push(pb::Reason {
                    level: pb::Health::HEALTH_WARN.into(),
                    text: format!("{why}: the map can't change until one is elected"),
                    ..Default::default()
                });
                return s;
            }
            s.reasons.push(pb::Reason {
                level: pb::Health::HEALTH_OK.into(),
                text: format!(
                    "{why}: nodes' heartbeats and scrub results are only the leader's; ask it for those"
                ),
                ..Default::default()
            });
            s
        }
    }
}

/// Each pool's dedup accounting (D555, 34-dedup.md §37.10.5): bytes
/// referenced and bytes in content objects, as its last sweep measured.
pub fn dedup_accounting(
    s: &mut pb::GetStatusResponse,
    sweeps: &BTreeMap<u32, crate::sweeps::Sweep>,
) {
    for p in &mut s.pools {
        if let Some(sw) = sweeps.get(&p.id)
            && let Some((r, c)) = sw.measured
        {
            p.dedup_referenced_bytes = Some(r);
            p.dedup_content_bytes = Some(c);
            p.dedup_sweep = Some(sw.complete);
        }
    }
}

/// What dedup's passes still have to read in each pool with dedup on
/// (D589), from what the devices leading its PGs reported lately: the
/// bytes and rates summed; the time left that of the device that takes
/// longest, as each reads its own PGs; the start the earliest. A pool with
/// such a device not heard from (or of an older build) is left without.
pub fn dedup_backlog(
    s: &mut pb::GetStatusResponse,
    map: &ClusterMap,
    backlogs: &[(u32, hyperstor_proto::PoolBacklog)],
    now_unix: u64,
) {
    for p in &mut s.pools {
        if map.pools.get(&p.id).is_none_or(|i| i.dedup.is_none()) {
            continue;
        }
        let leading: std::collections::BTreeSet<u32> = map
            .pgs
            .iter()
            .filter(|((pool, _), _)| *pool == p.id)
            .filter_map(|(_, info)| info.primary())
            .collect();
        let (mut bytes, mut rate, mut left, mut since) = (0u64, 0u64, 0u64, 0u32);
        let all = leading.iter().all(|d| {
            let Some((_, b)) = backlogs.iter().find(|(x, b)| x == d && b.pool == p.id) else {
                return false;
            };
            if b.bytes > 0 {
                bytes += b.bytes;
                rate += b.rate;
                left = left.max(b.bytes.div_ceil(b.rate.max(1)));
                since = since.max(b.since_secs);
            }
            true
        });
        if !all || leading.is_empty() {
            continue;
        }
        p.dedup_backlog_bytes = Some(bytes);
        if bytes > 0 {
            p.dedup_backlog_rate = Some(rate);
            p.dedup_backlog_secs = Some(left);
            p.dedup_backlog_since = Some(now_unix.saturating_sub(u64::from(since)));
        }
    }
}

/// Each pool's usable total and free bytes (D156), from what its devices
/// reported: the devices placement may use for it, grouped by its failure
/// domain, as much as it can hold with one shard of each PG per domain
/// (D159). A pool with a device not heard from is left without. Each
/// device gets its own report, raw.
pub fn pool_space(s: &mut pb::GetStatusResponse, map: &ClusterMap, space: &crate::DeviceSpace) {
    for d in s.nodes.iter_mut().flat_map(|n| n.devices.iter_mut()) {
        if let Some(&(total, free)) = space.get(&d.id) {
            (d.total_bytes, d.free_bytes) = (Some(total), Some(free));
        }
    }
    for p in &mut s.pools {
        if let Some((total, free)) = map.pools.get(&p.id).and_then(|i| pool_bytes(map, i, space)) {
            (p.total_bytes, p.free_bytes) = (Some(total), Some(free));
        }
    }
}

/// Pool `info`'s usable and free bytes (D159), from its devices' latest
/// reports: none while one of them hasn't reported.
pub fn pool_bytes(
    map: &ClusterMap,
    info: &hyperstor_map::PoolInfo,
    space: &crate::DeviceSpace,
) -> Option<(u64, u64)> {
    // As placement chooses them (hyperstor-placement's `Topology`),
    // grouped by the pool's failure domain.
    let mut domains: BTreeMap<u32, (u128, u128)> = BTreeMap::new();
    for d in pool_devices(map, info) {
        let &(total, free) = space.get(&d.id)?;
        let domain = match info.domain {
            Domain::Device => d.id,
            Domain::Host => d.node,
            Domain::Rack => map.nodes.get(&d.node).map_or(0, |n| n.rack),
        };
        let e = domains.entry(domain).or_default();
        (e.0, e.1) = (e.0 + total as u128, e.1 + free as u128);
    }
    if domains.is_empty() {
        return None;
    }
    // Each PG puts one of its shards (a copy, or an EC shard of 1/k of
    // the data) in each of `n` domains.
    let (n, k) = match info.kind {
        PoolKind::Ec { k, m } => (k as usize + m as usize, k as u128),
        PoolKind::Replicated | PoolKind::Cache => ((info.size as usize).max(1), 1),
    };
    let (total, free): (Vec<u128>, Vec<u128>) = domains.into_values().unzip();
    Some((
        (per_shard(total, n) * k).min(u64::MAX as u128) as u64,
        (per_shard(free, n) * k).min(u64::MAX as u128) as u64,
    ))
}

/// The devices placement may use for pool `info` (hyperstor-placement's
/// `Topology`): in, with a weight, of its devices, and for `.meta` no
/// hard disk.
pub fn pool_devices<'a>(
    map: &'a ClusterMap,
    info: &'a hyperstor_map::PoolInfo,
) -> impl Iterator<Item = &'a hyperstor_map::DeviceInfo> + 'a {
    map.devices.values().filter(move |d| {
        d.up_in
            && d.weight > 0.0
            && info.uses(d)
            && !(info.id == hyperstor_map::META_POOL
                && map.kinds.get(&d.id) == Some(&hyperstor_map::DeviceKind::Hdd))
    })
}

/// Each device's and pool's fullness (04-decisions.md D27, D182), from the
/// devices' reports, with a health reason for each device past a
/// threshold: a warning past `nearfull` and `backfillfull`, an error past
/// `full`.
pub fn fullness(s: &mut pb::GetStatusResponse, map: &ClusterMap, space: &crate::DeviceSpace) {
    use crate::fullness::{self, Level};
    let devices = fullness::devices(map, space);
    for d in s.nodes.iter_mut().flat_map(|n| n.devices.iter_mut()) {
        if let Some((l, _)) = devices.get(&d.id) {
            d.fullness = l.name().to_string();
        }
    }
    for p in &mut s.pools {
        if let Some((l, d)) = fullness::pool(map, p.id, &devices) {
            p.fullness = l.pool_name().to_string();
            p.fullest_device = d;
        }
    }
    let r = &map.full_ratios;
    let pct = |t: u16| t as f64 / 10.0;
    for (d, (l, used)) in &devices {
        let (level, text) = match l {
            Level::Ok => continue,
            Level::Nearfull => (
                Health::Warn,
                format!(
                    "device {d} nearfull: {used:.1}% used, past {:.1}%",
                    pct(r.nearfull)
                ),
            ),
            Level::Backfillfull => (
                Health::Warn,
                format!(
                    "device {d} backfillfull: {used:.1}% used, past {:.1}%; it takes no backfill",
                    pct(r.backfillfull)
                ),
            ),
            Level::Full => (
                Health::Error,
                format!(
                    "device {d} full: {used:.1}% used, past {:.1}%; it refuses new data",
                    pct(r.full)
                ),
            ),
        };
        s.reasons.push(pb::Reason {
            level: health_pb(level).into(),
            text,
            ..Default::default()
        });
        if level == Health::Error || s.health == pb::Health::HEALTH_OK {
            s.health = health_pb(level).into();
        }
    }
}

/// How much of a pool's data fits in domains holding `bytes` each when every
/// PG puts one shard in each of `n` distinct domains (04-decisions.md D159):
/// the largest `y` with `sum(min(b, y)) >= n * y`. A domain larger than
/// that can't fill, as it holds at most one shard of each PG; the largest
/// are capped in turn. Fewer domains than `n` hold one shard each, as
/// placement places them.
fn per_shard(mut bytes: Vec<u128>, n: usize) -> u128 {
    bytes.sort_unstable_by(|a, b| b.cmp(a));
    let n = n.min(bytes.len());
    if n == 0 {
        return 0;
    }
    let mut rest: u128 = bytes.iter().sum();
    let mut capped = 0;
    loop {
        let y = rest / (n - capped) as u128;
        if capped + 1 < n && bytes[capped] > y {
            rest -= bytes[capped];
            capped += 1;
        } else {
            return y;
        }
    }
}

/// The status of `map`, as the API answers it. `heard` is how long ago
/// each node was last heard from, when the map service knows (I43): a
/// node it hasn't heard from since it started is reported, since the map
/// counts it up for the liveness timeout's grace.
pub fn status(
    map: &ClusterMap,
    heard: Option<&std::collections::BTreeMap<u32, std::time::Duration>>,
    inconsistent: &crate::Inconsistent,
    flapping: &crate::Flapping,
    map_address: &str,
) -> pb::GetStatusResponse {
    let mut r = health::report(map);
    // Nodes going down and up again (D149): each down holds the node down
    // longer, and someone should find out why it keeps going.
    for (n, k) in flapping {
        r.reasons.push((
            Health::Warn,
            format!(
                "node {n} flapping ({k} transitions in {} min)",
                crate::FLAP_WINDOW.as_secs() / 60
            ),
        ));
        r.health = r.health.max(Health::Warn);
    }
    // Scrub found copies that differ with no majority to decide
    // (09-replication.md §8.5): someone must look.
    if !inconsistent.is_empty() {
        let objects: u32 = inconsistent.values().sum();
        let pgs: Vec<String> = inconsistent
            .keys()
            .map(|(p, g)| format!("{p}.{g}"))
            .collect();
        r.reasons.push((
            Health::Warn,
            format!(
                "{} PG(s) inconsistent, {objects} object(s) scrub couldn't repair: {}",
                pgs.len(),
                pgs.join(", ")
            ),
        ));
        r.health = r.health.max(Health::Warn);
    }
    if let Some(h) = heard {
        let silent: Vec<String> = map
            .nodes
            .values()
            .filter(|n| n.up && !h.contains_key(&n.id))
            .map(|n| n.id.to_string())
            .collect();
        if !silent.is_empty() {
            r.reasons.push((
                Health::Warn,
                format!(
                    "{} node(s) not heard from since the map service started: {}",
                    silent.len(),
                    silent.join(", ")
                ),
            ));
            r.health = r.health.max(Health::Warn);
        }
    }
    pb::GetStatusResponse {
        cluster_id: map.cluster_id.to_string(),
        epoch: map.epoch,
        health: health_pb(r.health).into(),
        reasons: r
            .reasons
            .iter()
            .map(|(h, text)| pb::Reason {
                level: health_pb(*h).into(),
                text: text.clone(),
                ..Default::default()
            })
            .collect(),
        nodes: map
            .nodes
            .values()
            .map(|n| pb::Node {
                id: n.id,
                rack: n.rack,
                up: n.up,
                host: map.host_names.get(&n.id).cloned().unwrap_or_default(),
                last_heard_ms: heard
                    .and_then(|h| h.get(&n.id))
                    .map(|d| d.as_millis() as u64),
                devices: map
                    .devices
                    .values()
                    .filter(|d| d.node == n.id)
                    .map(|d| pb::Device {
                        id: d.id,
                        addr: d.addr.to_string(),
                        up_in: d.up_in,
                        weight: d.weight,
                        class: d.class.clone(),
                        weight_fixed: map.fixed_weights.contains(&d.id),
                        kind: map.kinds.get(&d.id).map_or("", |k| k.name()).into(),
                        class_fixed: map.fixed_classes.contains(&d.id),
                        upgrade_asked: map.upgrades.contains(&d.id),
                        tree_asked: map.tree_upgrades.contains(&d.id),
                        endpoints: map
                            .endpoints
                            .get(&d.id)
                            .into_iter()
                            .flatten()
                            .map(|(n, a)| pb::Endpoint {
                                network: n.clone(),
                                address: a.to_string(),
                                down: map.endpoints_down.contains(a),
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .collect(),
        pools: map
            .pools
            .values()
            .zip(&r.pools)
            .map(|(p, s)| pb::Pool {
                id: p.id,
                name: p.name.clone(),
                kind: kind(p.kind),
                size: p.size.into(),
                min_size: p.min_size.into(),
                pg_count: p.pg_count,
                chunk_size: p.chunk_size,
                domain: domain(p.domain),
                classes: p.classes.clone(),
                mixed_kinds: crate::mixes_disks_and_flash(map, p),
                added_devices: p.added.iter().copied().collect(),
                removed_devices: p.removed.iter().copied().collect(),
                placement_count: p.placement,
                splitting: p.split.is_some(),
                split_done: p.split.as_ref().map_or(0, |s| s.done.len() as u32),
                autoscale: p.autoscale,
                cache_grace: p.cache_grace,
                capabilities: p.capabilities,
                dedup_cold_after: p.dedup.map(|d| d.cold_after),
                dedup_every_hours: p.dedup.map(|d| u32::from(d.every_hours)),
                dedup_rate_mib: p
                    .dedup
                    .map(|d| d.rate_mib)
                    .or(p.dedup_off_rate)
                    .map(u32::from),
                scrub: scrub_pb(&p.scrub).into(),
                pgs: pb::PgCounts {
                    clean: s.clean,
                    degraded: s.degraded,
                    backfilling: s.backfilling,
                    inactive: s.inactive,
                    ..Default::default()
                }
                .into(),
                ..Default::default()
            })
            .collect(),
        map_address: map_address.to_string(),
        full_ratios: full_ratios(&map.full_ratios).into(),
        data_tls: map.data_tls.as_str().into(),
        networks: map
            .networks
            .iter()
            .map(|(name, n)| pb::Network {
                name: name.clone(),
                kind: n.kind.name().into(),
                trusted: n.trusted,
                matches: n.matches.clone(),
                transports: Some(n.transports.names().into()),
                service_level: Some(u32::from(n.service_level)),
                dscp: Some(u32::from(n.dscp)),
                pfc_priority: Some(u32::from(n.priority)),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

/// Fullness ratios as the API gives them: percentages (D27, D182).
fn scrub_pb(s: &crate::ScrubSettings) -> pb::ScrubSettings {
    pb::ScrubSettings {
        hours: s.hours.into(),
        deep_every: s.deep_every.into(),
        hole_repair: if s.hole_repair { "repair" } else { "report" }.into(),
        deep_rate_mib: s.deep_rate_mib.into(),
        weakened: s.weakened(),
        ..Default::default()
    }
}

/// Health's scrub checks (28-scrub.md §31.5, D228), added to a status.
pub fn scrub_health(
    s: &mut pb::GetStatusResponse,
    map: &ClusterMap,
    records: &crate::scrubs::Records,
    now: u64,
) {
    for c in crate::scrubs::health(map, records, now) {
        let level = c.level;
        let l = match level {
            Health::Error => pb::Health::HEALTH_ERROR,
            Health::Warn => pb::Health::HEALTH_WARN,
            Health::Ok => pb::Health::HEALTH_OK,
        };
        s.reasons.push(pb::Reason {
            level: l.into(),
            text: c.text,
            pool: Some(c.pool),
            pgs: c.pgs,
            ..Default::default()
        });
        if level > health_of(s) {
            s.health = l.into();
        }
    }
}

/// A status's health as [`Health`].
fn health_of(s: &pb::GetStatusResponse) -> Health {
    match s.health.as_known() {
        Some(pb::Health::HEALTH_ERROR) => Health::Error,
        Some(pb::Health::HEALTH_WARN) => Health::Warn,
        _ => Health::Ok,
    }
}

fn scrub_report_pb(s: &crate::scrubs::Summary) -> pb::PgScrubReport {
    pb::PgScrubReport {
        at: s.at,
        took_ms: s.took_ms,
        compared: s.compared,
        inconsistent: s.inconsistent,
        repaired: s.repaired,
        unresolved: s.unresolved,
        damaged: s.damaged,
        holes: s.holes,
        holes_repaired: s.holes_repaired,
        holes_skipped: s.holes_skipped.clone(),
        ..Default::default()
    }
}

/// One row of `ListPgObjects`: the object, its volume chunk if it is one,
/// and each member's copy.
fn pg_object_pb(
    o: &crate::ComparedObject,
    members: &[(u32, Result<crate::MemberHolds, String>)],
    chunk_size: u64,
    volumes: &std::collections::BTreeMap<u128, Vec<pb::ChunkVolume>>,
) -> pb::PgObject {
    use crate::CopyState as C;
    let name = &o.key.name;
    let chunk = (o.key.ns == hyperstor_client::NS_VOL && name.len() >= 24).then(|| {
        let lineage = u128::from_be_bytes(name[..16].try_into().unwrap_or_default());
        let chunk = u64::from_be_bytes(name[16..24].try_into().unwrap_or_default());
        pb::VolumeChunk {
            lineage: format!("{lineage:032x}"),
            chunk,
            offset: chunk.saturating_mul(chunk_size),
            volumes: volumes.get(&lineage).cloned().unwrap_or_default(),
            ..Default::default()
        }
    });
    pb::PgObject {
        namespace: u32::from(o.key.ns),
        name: name.iter().map(|b| format!("{b:02x}")).collect(),
        version: o.key.version,
        chunk: chunk.map_or_else(buffa::MessageField::none, buffa::MessageField::some),
        copies: o
            .copies
            .iter()
            .zip(members)
            .map(|((state, blocks), (device, _))| pb::ObjectCopy {
                device: *device,
                state: match state {
                    C::Unknown => pb::CopyState::COPY_STATE_UNSPECIFIED,
                    C::Missing => pb::CopyState::COPY_STATE_MISSING,
                    C::Damaged => pb::CopyState::COPY_STATE_DAMAGED,
                    C::Present(_) => pb::CopyState::COPY_STATE_PRESENT,
                }
                .into(),
                digest: match state {
                    C::Present(d) => format!("{d:016x}"),
                    _ => String::new(),
                },
                blocks: *blocks,
                ..Default::default()
            })
            .collect(),
        differ: o.differ,
        ..Default::default()
    }
}

/// A PG's record as `ListPgScrubs` answers it.
pub fn pg_scrubs_pb(
    pool: &crate::PoolInfo,
    pg: u32,
    r: &crate::scrubs::PgScrubs,
    now: u64,
) -> pb::PgScrubs {
    pb::PgScrubs {
        pg,
        since: r.since,
        light: r.light.as_ref().map(scrub_report_pb).into(),
        deep: r.deep.as_ref().map(scrub_report_pb).into(),
        overdue: match r.overdue(pool, now) {
            Some(crate::scrubs::Overdue::Light) => "light",
            Some(crate::scrubs::Overdue::Deep) => "deep",
            None => "",
        }
        .into(),
        skipped: r.skipped.into(),
        finding: r
            .finding
            .as_ref()
            .map(|(deep, s)| pb::PgScrubReport {
                deep: *deep,
                ..scrub_report_pb(s)
            })
            .into(),
        ..Default::default()
    }
}

/// One pool's scrub as `GetScrubStatus` answers it (28-scrub.md §31.8).
pub fn pool_scrub(
    map: &ClusterMap,
    pool: &crate::PoolInfo,
    records: &crate::scrubs::Records,
    now: u64,
) -> pb::PoolScrub {
    let week = now.saturating_sub(7 * 86_400);
    let mut out = pb::PoolScrub {
        pool: pool.id,
        name: pool.name.clone(),
        settings: scrub_pb(&pool.scrub).into(),
        ..Default::default()
    };
    let mut t = pb::ScrubTotals::default();
    for (&(_, g), _) in map.pgs.range((pool.id, 0)..=(pool.id, u32::MAX)) {
        out.pg_count += 1;
        let Some(r) = records.get(&(pool.id, g)) else {
            continue;
        };
        let age = |at: u64| now.saturating_sub(at.max(r.since));
        out.oldest_light_secs = out.oldest_light_secs.max(age(r.light_at()));
        out.oldest_deep_secs = out.oldest_deep_secs.max(age(r.deep_at()));
        if r.overdue(pool, now).is_some() {
            out.overdue += 1;
            if out.overdue_pgs.len() < 10 {
                out.overdue_pgs.push(format!("{}.{g}", pool.id));
            }
        }
        out.unchecked += r.unchecked() as u32;
        out.damaged += r.damaged() as u32;
        out.inconsistent += r.last().is_some_and(|s| s.unresolved > 0) as u32;
        for s in [&r.light, &r.deep].into_iter().flatten() {
            if s.at < week {
                continue;
            }
            t.scrubs += 1;
            t.compared += s.compared as u64;
            t.inconsistent += s.inconsistent as u64;
            t.repaired += s.repaired as u64;
            t.unresolved += s.unresolved as u64;
            t.damaged += s.damaged as u64;
            t.holes += s.holes as u64;
            t.holes_repaired += s.holes_repaired as u64;
            t.holes_skipped += !s.holes_skipped.is_empty() as u32;
        }
    }
    out.week = t.into();
    out
}

fn full_ratios(r: &crate::FullRatios) -> pb::FullRatios {
    let pct = |t: u16| t as f64 / 10.0;
    pb::FullRatios {
        nearfull: pct(r.nearfull),
        backfillfull: pct(r.backfillfull),
        full: pct(r.full),
        ..Default::default()
    }
}

/// A percentage as the map keeps it, in thousandths; `None` if it isn't
/// one, so out-of-range values are left to [`crate::FullRatios::check`].
fn thousandths(pct: f64) -> Option<u16> {
    (pct.is_finite() && (0.0..=100.0).contains(&pct)).then(|| (pct * 10.0).round() as u16)
}

/// `pool`'s PG states, a byte each (D154); none while `map` is still at
/// `since`, since they change only with the map.
fn pg_grid(map: &ClusterMap, pool: u32, since: u64) -> Result<pb::GetPgGridResponse, ConnectError> {
    let Some(p) = map.pools.get(&pool) else {
        return Err(ConnectError::not_found(format!("no pool {pool}")));
    };
    let unchanged = since == map.epoch;
    Ok(pb::GetPgGridResponse {
        epoch: map.epoch,
        unchanged,
        states: if unchanged {
            Vec::new()
        } else {
            crate::health::pg_states(map, p).map(|s| s as u8).collect()
        },
        ..Default::default()
    })
}

/// Each PG's usage level (D155) and the fullest PG's bytes: 0 for a PG
/// not reported yet, else 1 + 254 x bytes / max, rounded: a share of the
/// fullest PG.
fn usage_levels(bytes: &[Option<u64>]) -> (Vec<u8>, u64) {
    let max = bytes.iter().flatten().copied().max().unwrap_or(0);
    let levels = bytes
        .iter()
        .map(|b| match b {
            None => 0,
            Some(_) if max == 0 => 1,
            Some(b) => 1 + (254.0 * *b as f64 / max as f64).round() as u8,
        })
        .collect();
    (levels, max)
}

// The generated trait returns `impl Encodable<_>`; the concrete message is fine.
#[allow(refining_impl_trait)]
impl ClusterService for Api {
    async fn get_status(
        &self,
        ctx: RequestContext,
        _req: ServiceRequest<'_, pb::GetStatusRequest>,
    ) -> ServiceResult<pb::GetStatusResponse> {
        self.authorize(&ctx, "GetStatus", "cluster", false)?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::Leads(reply))
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let leads = rx
            .recv()
            .await
            .ok_or_else(|| ConnectError::unavailable("map service stopped"))?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::Uncommitted(reply))
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let uncommitted = rx.recv().await.flatten();
        let (map, ..) = self.published().await?;
        // What only the leader knows, asked of it by a follower (I197).
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::LeaderView(reply))
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let mut s = match rx.recv().await.flatten() {
            Some(v) => {
                let mut s = status(
                    &map,
                    Some(&v.heard),
                    &v.inconsistent,
                    &v.flapping,
                    &self.map_address,
                );
                pool_space(&mut s, &map, &v.space);
                fullness(&mut s, &map, &v.space);
                stuck(&mut s, &v.stuck);
                drives(&mut s, &v.drives);
                slow(&mut s, &v.slow);
                dedup_backlog(&mut s, &map, &v.backlogs, crate::unix_now());
                // Devices' shard formats (D274), a follower's too (#497).
                for d in s.nodes.iter_mut().flat_map(|n| n.devices.iter_mut()) {
                    d.format = v.formats.get(&d.id).map(|&f| f as u32);
                }
                s
            }
            // No leader, or it didn't answer: the map alone.
            None => status_for(
                &map,
                &Default::default(),
                &Default::default(),
                &Default::default(),
                &self.map_address,
                leads,
            ),
        };
        let records = self.scrub_records().await?;
        scrub_health(&mut s, &map, &records, crate::unix_now());
        // Dedup's accounting, from the last sweep that measured (D555).
        let (reply, rx) = oneshot();
        if self.tx.send(Admin::DedupSweeps(reply)).is_ok()
            && let Some(sweeps) = rx.recv().await
        {
            dedup_accounting(&mut s, &sweeps);
        }
        // The leader's holds; a follower's status goes without (D518).
        let (reply, rx) = oneshot();
        if self.tx.send(Admin::ListKvHolds { reply }).is_ok()
            && let Some(Ok(k)) = rx.recv().await
        {
            let now = crate::oracle::now_us();
            old_holds(&mut s, &crate::safe_point::old_holds(&k.holds, now));
        }
        if let Some(d) = uncommitted {
            stalled(&mut s, d);
        }
        Ok(s.into())
    }

    async fn start_scrub(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::StartScrubRequest>,
    ) -> ServiceResult<pb::StartScrubResponse> {
        let pgs: Vec<u32> = req.pgs.iter().copied().collect();
        let mut target = format!("pool {} scrub", req.pool);
        if req.deep {
            target.push_str(" deep");
        }
        if !pgs.is_empty() {
            let names: Vec<String> = pgs.iter().map(|g| format!("{}.{g}", req.pool)).collect();
            target.push_str(&format!(" PGs {}", names.join(",")));
        }
        let who = self.authorize(&ctx, "StartScrub", &target, true)?;
        let refuse = |e: ConnectError| {
            audit(
                &who,
                "StartScrub",
                &target,
                &format!("failed: {}", e.message.as_deref().unwrap_or("")),
            );
            Err(e)
        };
        let (map, ..) = self.published().await?;
        let Some(pool) = map.pools.get(&req.pool) else {
            return refuse(ConnectError::not_found(format!("no pool {}", req.pool)));
        };
        if pool.kind == crate::PoolKind::Cache {
            return refuse(with_reason(
                ConnectError::invalid_argument(format!(
                    "pool {} is a cache pool: it isn't scrubbed",
                    req.pool
                )),
                "invalid_argument",
            ));
        }
        if let Some(g) = pgs.iter().find(|g| !map.pgs.contains_key(&(req.pool, **g))) {
            return refuse(with_reason(
                ConnectError::invalid_argument(format!("pool {} has no PG {g}", req.pool)),
                "invalid_argument",
            ));
        }
        let total = if pgs.is_empty() {
            map.pgs.range((req.pool, 0)..=(req.pool, u32::MAX)).count()
        } else {
            pgs.len()
        } as u32;
        let since = crate::unix_now();
        let op = self
            .admin
            .runner
            .create(
                crate::operations::Work::Scrub {
                    pool: req.pool,
                    pgs,
                    deep: req.deep,
                    since,
                },
                target.clone(),
                total,
                format!(
                    "{total} PG(s) to scrub{}",
                    if req.deep { " deep" } else { "" }
                ),
                who.clone(),
                None,
            )
            .await;
        audit(
            &who,
            "StartScrub",
            &target,
            &match &op {
                Ok((o, true)) => format!("ok, {total} PG(s), operation {} started", o.meta.id),
                Ok((o, false)) => format!("ok, operation {} already running", o.meta.id),
                Err(e) => format!("failed: {e:?}"),
            },
        );
        match op {
            Ok((o, _)) => Ok(pb::StartScrubResponse {
                operation: buffa::MessageField::some(ops::op_pb(&o)),
                ..Default::default()
            }
            .into()),
            Err(e) => Err(self.store_error(e, OPS_BY_LEADER).await),
        }
    }

    async fn undo_dedup(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::UndoDedupRequest>,
    ) -> ServiceResult<pb::UndoDedupResponse> {
        let mut target = format!("pool {} dedup undo", req.pool);
        if let Some(r) = req.rate_mib {
            target.push_str(&format!(" rate={r}MiB/s"));
        }
        let who = self.authorize(&ctx, "UndoDedup", &target, true)?;
        let refuse = |e: ConnectError| {
            audit(
                &who,
                "UndoDedup",
                &target,
                &format!("failed: {}", e.message.as_deref().unwrap_or("")),
            );
            Err(e)
        };
        let (map, ..) = self.published().await?;
        let Some(pool) = map.pools.get(&req.pool) else {
            return refuse(ConnectError::not_found(format!("no pool {}", req.pool)));
        };
        if pool.id == hyperstor_map::META_POOL {
            return refuse(with_reason(
                ConnectError::invalid_argument(".meta has no dedup".to_string()),
                "invalid_argument",
            ));
        }
        if pool.dedup.is_some() {
            return refuse(with_reason(
                ConnectError::failed_precondition(format!(
                    "pool {} has dedup on: turn it off first (hsctl pool set --pool {} --dedup off)",
                    req.pool, req.pool
                )),
                "dedup_on",
            ));
        }
        // As a pool's dedup rate (D566).
        let rate_mib = match req.rate_mib {
            None => None,
            Some(r @ 1..=1024) => Some(r as u16),
            Some(r) => {
                return refuse(with_reason(
                    ConnectError::invalid_argument(format!(
                        "an undo rate of {r} MiB/s is outside 1-1024"
                    )),
                    "invalid_argument",
                ));
            }
        };
        let total = map.pgs.range((req.pool, 0)..=(req.pool, u32::MAX)).count() as u32;
        let op = self
            .admin
            .runner
            .create(
                crate::operations::Work::DedupUndo {
                    pool: req.pool,
                    rate_mib,
                },
                target.clone(),
                total,
                format!("{total} PG(s) to undo"),
                who.clone(),
                None,
            )
            .await;
        audit(
            &who,
            "UndoDedup",
            &target,
            &match &op {
                Ok((o, true)) => format!("ok, {total} PG(s), operation {} started", o.meta.id),
                Ok((o, false)) => format!("ok, operation {} already running", o.meta.id),
                Err(e) => format!("failed: {e:?}"),
            },
        );
        match op {
            Ok((o, _)) => Ok(pb::UndoDedupResponse {
                operation: buffa::MessageField::some(ops::op_pb(&o)),
                ..Default::default()
            }
            .into()),
            Err(e) => Err(self.store_error(e, OPS_BY_LEADER).await),
        }
    }

    async fn start_dedup_sweep(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::StartDedupSweepRequest>,
    ) -> ServiceResult<pb::StartDedupSweepResponse> {
        let target = format!("pool {} dedup sweep", req.pool);
        let who = self.authorize(&ctx, "StartDedupSweep", &target, true)?;
        let refuse = |e: ConnectError| {
            audit(
                &who,
                "StartDedupSweep",
                &target,
                &format!("failed: {}", e.message.as_deref().unwrap_or("")),
            );
            Err(e)
        };
        let (map, ..) = self.published().await?;
        if !map.pools.contains_key(&req.pool) {
            return refuse(ConnectError::not_found(format!("no pool {}", req.pool)));
        }
        if req.pool == hyperstor_map::META_POOL {
            return refuse(with_reason(
                ConnectError::invalid_argument(".meta has no dedup".to_string()),
                "invalid_argument",
            ));
        }
        let (reply, rx) = oneshot();
        // Unsent, the reply is dropped and nothing comes.
        let _ = self.tx.send(Admin::DedupSweepNow {
            pool: req.pool,
            reply,
        });
        let r = rx
            .recv()
            .await
            .unwrap_or_else(|| Err("map service stopped".into()));
        match r {
            Ok((sweep, started)) => {
                // Its operation (D586): this one, or the running sweep's.
                let op = self
                    .admin
                    .runner
                    .create(
                        crate::operations::Work::DedupSweep {
                            pool: req.pool,
                            sweep,
                        },
                        ops::sweep_target(req.pool),
                        map.pools[&req.pool].pg_count,
                        format!("sweep {sweep} started on request"),
                        who.clone(),
                        None,
                    )
                    .await;
                let op = match op {
                    Ok((o, _)) => Some(o),
                    // The sweep runs: its operation comes at the leader's
                    // next upkeep, and the answer goes without it.
                    Err(_) => None,
                };
                audit(
                    &who,
                    "StartDedupSweep",
                    &target,
                    &match (&op, started) {
                        (Some(o), true) => {
                            format!("ok, sweep {sweep} started, operation {}", o.meta.id)
                        }
                        (Some(o), false) => {
                            format!("ok, sweep {sweep} already running, operation {}", o.meta.id)
                        }
                        (None, true) => format!("ok, sweep {sweep} started"),
                        (None, false) => format!("ok, sweep {sweep} already running"),
                    },
                );
                Ok(pb::StartDedupSweepResponse {
                    sweep,
                    started,
                    operation: op
                        .map(|o| buffa::MessageField::some(ops::op_pb(&o)))
                        .unwrap_or_default(),
                    ..Default::default()
                }
                .into())
            }
            Err(e) if e.starts_with(crate::sweeps::NOTHING_TO_SWEEP) => refuse(with_reason(
                ConnectError::failed_precondition(format!("pool {}: {e}", req.pool)),
                "nothing_to_sweep",
            )),
            Err(e) => refuse(meta_error(e, ConnectError::unavailable, "unavailable")),
        }
    }

    async fn get_scrub_status(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::GetScrubStatusRequest>,
    ) -> ServiceResult<pb::GetScrubStatusResponse> {
        let target = req.pool.map_or("cluster".into(), |p| format!("pool {p}"));
        self.authorize(&ctx, "GetScrubStatus", &target, false)?;
        let (map, ..) = self.published().await?;
        if let Some(p) = req.pool
            && !map.pools.contains_key(&p)
        {
            return Err(ConnectError::not_found(format!("no pool {p}")));
        }
        let records = self.scrub_records().await?;
        let now = crate::unix_now();
        Ok(pb::GetScrubStatusResponse {
            pools: map
                .pools
                .values()
                .filter(|p| req.pool.is_none_or(|id| id == p.id))
                .filter(|p| p.kind != crate::PoolKind::Cache)
                .map(|p| pool_scrub(&map, p, &records, now))
                .collect(),
            ..Default::default()
        }
        .into())
    }

    async fn list_pg_scrubs(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ListPgScrubsRequest>,
    ) -> ServiceResult<pb::ListPgScrubsResponse> {
        self.authorize(&ctx, "ListPgScrubs", &format!("pool {}", req.pool), false)?;
        let (map, ..) = self.published().await?;
        let Some(pool) = map.pools.get(&req.pool) else {
            return Err(ConnectError::not_found(format!("no pool {}", req.pool)));
        };
        let records = self.scrub_records().await?;
        let now = crate::unix_now();
        let pgs = map
            .pgs
            .range((req.pool, 0)..=(req.pool, u32::MAX))
            .map(|(&(_, g), _)| {
                let r = records
                    .get(&(req.pool, g))
                    .cloned()
                    .unwrap_or_else(|| crate::scrubs::PgScrubs::new(now));
                pg_scrubs_pb(pool, g, &r, now)
            })
            .filter(|p| !req.overdue || !p.overdue.is_empty())
            .collect();
        Ok(pb::ListPgScrubsResponse {
            pgs,
            ..Default::default()
        }
        .into())
    }

    async fn list_pg_objects(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ListPgObjectsRequest>,
    ) -> ServiceResult<pb::ListPgObjectsResponse> {
        let (pool, pg, deep, differing) = (req.pool, req.pg, req.deep, req.differing);
        let target = format!("PG {pool}.{pg}{}", if deep { " deep" } else { "" });
        // It changes nothing, but object names are data (S3 keys, file
        // names): admin or mgmt only, and audited (#535).
        let who = self.authorize_as(&ctx, "ListPgObjects", &target, Need::Write)?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::PgObjects {
                pool,
                pg,
                deep,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "ListPgObjects",
            &target,
            &match &r {
                Some(Ok(c)) => format!("ok, map epoch {}", c.epoch),
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        let copies = match r {
            Some(Ok(c)) => c,
            Some(Err(e)) if e.starts_with("no ") => {
                return Err(meta_error(e, ConnectError::not_found, "not_found"));
            }
            Some(Err(e)) => return Err(ConnectError::invalid_argument(e)),
            None => return Err(ConnectError::unavailable("map service stopped")),
        };
        let (map, ..) = self.published().await?;
        let chunk_size = map.pools.get(&pool).map_or(0, |p| u64::from(p.chunk_size));
        let compared = crate::compare_copies(&copies.members);
        // The volumes of each lineage in the pool, for volume chunks.
        let mut volumes: std::collections::BTreeMap<u128, Vec<pb::ChunkVolume>> =
            std::collections::BTreeMap::new();
        if compared
            .iter()
            .any(|o| o.key.ns == hyperstor_client::NS_VOL)
        {
            let (reply, rx) = oneshot();
            self.tx
                .send(Admin::ListVolumes {
                    pool,
                    trash: false,
                    reply,
                })
                .map_err(|_| ConnectError::unavailable("map service stopped"))?;
            if let Some(Ok(vols)) = rx.recv().await {
                for v in vols {
                    volumes.entry(v.lineage).or_default().push(pb::ChunkVolume {
                        id: format!("{:032x}", v.id),
                        name: v.name.clone(),
                        ..Default::default()
                    });
                }
            }
        }
        let objects = compared.len() as u32;
        let differ = compared.iter().filter(|o| o.differ).count() as u32;
        let matched: Vec<&crate::ComparedObject> =
            compared.iter().filter(|o| !differing || o.differ).collect();
        let limit = match req.limit {
            0 => 1000,
            n => n.min(10_000),
        } as usize;
        let rows = matched
            .iter()
            .skip(req.offset as usize)
            .take(limit)
            .map(|o| pg_object_pb(o, &copies.members, chunk_size, &volumes))
            .collect();
        Ok(pb::ListPgObjectsResponse {
            map_epoch: copies.epoch,
            devices: copies.members.iter().map(|(d, _)| *d).collect(),
            errors: copies
                .members
                .iter()
                .filter_map(|(d, m)| {
                    m.as_ref().err().map(|e| pb::PgMemberError {
                        device: *d,
                        message: e.clone(),
                        ..Default::default()
                    })
                })
                .collect(),
            objects,
            differing: differ,
            matched: matched.len() as u32,
            rows,
            ..Default::default()
        }
        .into())
    }

    async fn list_pgs(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ListPgsRequest>,
    ) -> ServiceResult<pb::ListPgsResponse> {
        self.authorize(&ctx, "ListPgs", &format!("pool {}", req.pool), false)?;
        let pool = req.pool;
        let (map, ..) = self.published().await?;
        if !map.pools.contains_key(&pool) {
            return Err(ConnectError::not_found(format!("no pool {pool}")));
        }
        let range = match req.pg {
            Some(pg) => (pool, pg)..=(pool, pg),
            None => (pool, 0)..=(pool, u32::MAX),
        };
        let pgs: Vec<_> = map
            .pgs
            .range(range)
            .map(|((pool, pg), info)| pb::Pg {
                pool: *pool,
                pg: *pg,
                epoch: info.epoch,
                acting: info.acting.clone(),
                up: info.up.clone(),
                ..Default::default()
            })
            .collect();
        if let (Some(pg), true) = (req.pg, pgs.is_empty()) {
            return Err(ConnectError::not_found(format!("no PG {pool}.{pg}")));
        }
        debug_assert_ne!(NO_DEVICE, 0);
        Ok(pb::ListPgsResponse {
            pgs,
            ..Default::default()
        }
        .into())
    }

    async fn get_pg_grid(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::GetPgGridRequest>,
    ) -> ServiceResult<pb::GetPgGridResponse> {
        self.authorize(&ctx, "GetPgGrid", &format!("pool {}", req.pool), false)?;
        let (map, ..) = self.published().await?;
        let mut r = pg_grid(&map, req.pool, req.since_epoch)?;
        if let Some(since) = req.since_usage {
            let (reply, rx) = oneshot();
            self.tx
                .send(Admin::PgUsage {
                    pool: req.pool,
                    since,
                    reply,
                })
                .map_err(|_| ConnectError::unavailable("map service stopped"))?;
            let (version, bytes) = rx
                .recv()
                .await
                .ok_or_else(|| ConnectError::unavailable("map service stopped"))?
                .map_err(|e| meta_error(e, ConnectError::not_found, "not_found"))?;
            r.usage_version = version;
            match bytes {
                None => r.usage_unchanged = true,
                Some(b) => (r.usage, r.max_bytes) = usage_levels(&b),
            }
        }
        Ok(r.into())
    }

    async fn get_pg_heat(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::GetPgHeatRequest>,
    ) -> ServiceResult<pb::GetPgHeatResponse> {
        self.authorize(&ctx, "GetPgHeat", &format!("pool {}", req.pool), false)?;
        let (p, map) = self.perf_view().await?;
        let mut r = perf::pg_heat(&p, &map, req.pool)?;
        if let Some(pg) = req.pg {
            let top = perf::pg_top(&p, req.pool, pg);
            let names = self.volumes_of(top.iter().map(|t| t.0).collect()).await;
            r.top = top
                .into_iter()
                .map(|(k, ops, bytes)| perf::volume_heat(k, ops, bytes, &names))
                .collect();
        }
        Ok(r.into())
    }

    async fn list_device_perf(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ListDevicePerfRequest>,
    ) -> ServiceResult<pb::ListDevicePerfResponse> {
        let target = req
            .device
            .map_or("all devices".into(), |d| format!("device {d}"));
        self.authorize(&ctx, "ListDevicePerf", &target, false)?;
        let (p, map) = self.perf_view().await?;
        Ok(perf::device_perf(&p, &map, req.device).into())
    }

    async fn list_top_volumes(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ListTopVolumesRequest>,
    ) -> ServiceResult<pb::ListTopVolumesResponse> {
        self.authorize(&ctx, "ListTopVolumes", "volumes", false)?;
        let (p, _) = self.perf_view().await?;
        let top = p.top_volumes(perf::top_limit(req.limit));
        let names = self
            .volumes_of(top.iter().map(|t| (t.0, t.1)).collect())
            .await;
        Ok(pb::ListTopVolumesResponse {
            volumes: top
                .into_iter()
                .map(|(l, b, ops, bytes)| perf::volume_heat((l, b), ops, bytes, &names))
                .collect(),
            ..Default::default()
        }
        .into())
    }

    async fn list_findings(
        &self,
        ctx: RequestContext,
        _req: ServiceRequest<'_, pb::ListFindingsRequest>,
    ) -> ServiceResult<pb::ListFindingsResponse> {
        self.authorize(&ctx, "ListFindings", "cluster", false)?;
        let f = self.advise().await?;
        Ok(pb::ListFindingsResponse {
            findings: f.iter().map(perf::finding_pb).collect(),
            ..Default::default()
        }
        .into())
    }

    async fn set_device_in(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::SetDeviceInRequest>,
    ) -> ServiceResult<pb::SetDeviceInResponse> {
        let target = format!("device {} up_in={}", req.device, req.up_in);
        let who = self.authorize(&ctx, "SetDeviceIn", &target, true)?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::SetDeviceIn {
                device: req.device,
                up_in: req.up_in,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "SetDeviceIn",
            &target,
            &match &r {
                Some(Ok(epoch)) => format!("ok, map epoch {epoch}"),
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok(map_epoch)) => Ok(pb::SetDeviceInResponse {
                map_epoch,
                ..Default::default()
            }
            .into()),
            Some(Err(e)) => Err(meta_error(e, ConnectError::not_found, "not_found")),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn list_kv_holds(
        &self,
        ctx: RequestContext,
        _req: ServiceRequest<'_, pb::ListKvHoldsRequest>,
    ) -> ServiceResult<pb::ListKvHoldsResponse> {
        self.authorize(&ctx, "ListKvHolds", "kv holds", false)?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::ListKvHolds { reply })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        match rx.recv().await {
            Some(Ok(k)) => Ok(pb::ListKvHoldsResponse {
                safe_point: k.safe_point,
                holds: k
                    .holds
                    .into_iter()
                    .map(|(name, ts)| pb::KvHold {
                        name,
                        ts,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }
            .into()),
            Some(Err(e)) => Err(meta_error(e, ConnectError::unavailable, "unavailable")),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn set_kv_hold(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::SetKvHoldRequest>,
    ) -> ServiceResult<pb::SetKvHoldResponse> {
        let (name, ts) = (req.name.to_string(), req.ts);
        let target = format!("{name}={ts}");
        let who = self.authorize(&ctx, "SetKvHold", &target, true)?;
        operators_hold(&name)?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::SetKvHold { name, ts, reply })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "SetKvHold",
            &target,
            &match &r {
                Some(Ok(sp)) => format!("ok, safe point {sp}"),
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok(safe_point)) => Ok(pb::SetKvHoldResponse {
                safe_point,
                ..Default::default()
            }
            .into()),
            Some(Err(crate::safe_point::Refused::Store(e))) => {
                Err(meta_error(e, ConnectError::unavailable, "unavailable"))
            }
            Some(Err(e @ crate::safe_point::Refused::Below { .. })) => Err(with_reason(
                ConnectError::failed_precondition(e.to_string()),
                "below_safe_point",
            )),
            Some(Err(e)) => Err(with_reason(
                ConnectError::invalid_argument(e.to_string()),
                "invalid_argument",
            )),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn release_kv_hold(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ReleaseKvHoldRequest>,
    ) -> ServiceResult<pb::ReleaseKvHoldResponse> {
        let name = req.name.to_string();
        let who = self.authorize(&ctx, "ReleaseKvHold", &name, true)?;
        operators_hold(&name)?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::ReleaseKvHold {
                name: name.clone(),
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "ReleaseKvHold",
            &name,
            &match &r {
                Some(Ok(true)) => "ok".into(),
                Some(Ok(false)) => "ok, no such hold".into(),
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok(released)) => Ok(pb::ReleaseKvHoldResponse {
                released,
                ..Default::default()
            }
            .into()),
            Some(Err(e)) => Err(meta_error(e, ConnectError::unavailable, "unavailable")),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn set_full_ratios(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::SetFullRatiosRequest>,
    ) -> ServiceResult<pb::SetFullRatiosResponse> {
        let given = [
            ("nearfull", req.nearfull),
            ("backfillfull", req.backfillfull),
            ("full", req.full),
        ];
        let target = given
            .iter()
            .filter_map(|(n, v)| v.map(|v| format!("{n}={v}")))
            .collect::<Vec<_>>()
            .join(" ");
        let who = self.authorize(&ctx, "SetFullRatios", &target, true)?;
        let mut t = [None; 3];
        for (i, (name, v)) in given.iter().enumerate() {
            if let Some(v) = v {
                t[i] = Some(thousandths(*v).ok_or_else(|| {
                    ConnectError::invalid_argument(format!(
                        "{name} is a percentage between 50 and 99, not {v}"
                    ))
                })?);
            }
        }
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::SetFullRatios {
                nearfull: t[0],
                backfillfull: t[1],
                full: t[2],
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "SetFullRatios",
            &target,
            &match &r {
                Some(Ok((epoch, now))) => format!("ok, {now}, map epoch {epoch}"),
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok((map_epoch, now))) => Ok(pb::SetFullRatiosResponse {
                map_epoch,
                ratios: full_ratios(&now).into(),
                ..Default::default()
            }
            .into()),
            Some(Err(e)) => Err(meta_error(
                e,
                ConnectError::invalid_argument,
                "invalid_argument",
            )),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn set_scrub_settings(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::SetScrubSettingsRequest>,
    ) -> ServiceResult<pb::SetScrubSettingsResponse> {
        let ask = ScrubAsk {
            pool: req.pool,
            hours: req.hours,
            deep_every: req.deep_every,
            hole_repair: req.hole_repair,
            deep_rate_mib: req.deep_rate_mib,
            reason: req.reason,
        };
        let (map_epoch, now) = self.scrub_settings(ctx, ask, false).await?;
        Ok(pb::SetScrubSettingsResponse {
            map_epoch,
            settings: scrub_pb(&now).into(),
            ..Default::default()
        }
        .into())
    }

    async fn weaken_scrub_settings(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::WeakenScrubSettingsRequest>,
    ) -> ServiceResult<pb::WeakenScrubSettingsResponse> {
        let ask = ScrubAsk {
            pool: req.pool,
            hours: req.hours,
            deep_every: req.deep_every,
            hole_repair: req.hole_repair,
            deep_rate_mib: req.deep_rate_mib,
            reason: req.reason,
        };
        let (map_epoch, now) = self.scrub_settings(ctx, ask, true).await?;
        Ok(pb::WeakenScrubSettingsResponse {
            map_epoch,
            settings: scrub_pb(&now).into(),
            ..Default::default()
        }
        .into())
    }

    async fn set_device_weight(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::SetDeviceWeightRequest>,
    ) -> ServiceResult<pb::SetDeviceWeightResponse> {
        let target = match req.weight {
            Some(w) => format!("device {} weight={w}", req.device),
            None => format!("device {} weight=auto", req.device),
        };
        let who = self.authorize(&ctx, "SetDeviceWeight", &target, true)?;
        if let Some(w) = req.weight.filter(|w| !w.is_finite() || *w < 0.0) {
            return Err(ConnectError::invalid_argument(format!(
                "a weight is a number of 0 or more, not {w}"
            )));
        }
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::SetDeviceWeight {
                device: req.device,
                weight: req.weight,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "SetDeviceWeight",
            &target,
            &match &r {
                Some(Ok((epoch, w))) => format!("ok, weight {w}, map epoch {epoch}"),
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok((map_epoch, weight))) => Ok(pb::SetDeviceWeightResponse {
                map_epoch,
                weight,
                ..Default::default()
            }
            .into()),
            Some(Err(e)) => Err(meta_error(e, ConnectError::not_found, "not_found")),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn set_endpoints(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::SetEndpointsRequest>,
    ) -> ServiceResult<pb::SetEndpointsResponse> {
        let device = req.device;
        let given: Vec<(String, String)> = req
            .endpoints
            .iter()
            .map(|e| (e.network.to_string(), e.address.to_string()))
            .collect();
        let target = format!(
            "device {device} endpoints [{}]",
            given
                .iter()
                .map(|(n, a)| format!("{n} {a}"))
                .collect::<Vec<_>>()
                .join(", ")
        );
        let who = self.authorize_as(&ctx, "SetEndpoints", &target, Need::Identity)?;
        // D215: admin and mgmt any device's; a node's certificate only its
        // own devices' (`node * 1000` to `node * 1000 + 999`), so a host
        // can't redirect another's traffic. The local socket is root's.
        if self.cluster.is_some() && ctx.extensions().get::<LocalPeer>().is_none() {
            let id = ctx
                .peer_certs()
                .and_then(|c| c.first())
                .and_then(|leaf| hyperstor_pki::identity_of(leaf));
            let allowed = match &id {
                Some(i) if i.role.may_administer() => true,
                Some(i) if i.role == hyperstor_pki::Role::Node => {
                    i.id.parse::<u32>().ok() == Some(device / 1000)
                }
                _ => false,
            };
            if !allowed {
                let e = with_reason(
                    ConnectError::permission_denied(format!(
                        "{who} may set only its own node's devices' endpoints"
                    )),
                    "permission_denied",
                );
                refused(&who, "SetEndpoints", &target, &e);
                return Err(e);
            }
        }
        let endpoints = given
            .iter()
            .map(|(n, a)| {
                a.parse::<SocketAddr>()
                    .map(|a| (n.clone(), a))
                    .map_err(|_| admin::invalid(format!("{a}: not IP:PORT"), "invalid_argument"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::SetEndpoints {
                device,
                endpoints,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "SetEndpoints",
            &target,
            &match &r {
                Some(Ok(epoch)) => format!("ok, map epoch {epoch}"),
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok(map_epoch)) => Ok(pb::SetEndpointsResponse {
                map_epoch,
                ..Default::default()
            }
            .into()),
            Some(Err(e)) if e.starts_with("no device") => {
                Err(meta_error(e, ConnectError::not_found, "not_found"))
            }
            Some(Err(e)) => Err(meta_error(
                e,
                ConnectError::invalid_argument,
                "invalid_argument",
            )),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn set_network(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::SetNetworkRequest>,
    ) -> ServiceResult<pb::SetNetworkResponse> {
        let net = req.network.as_option();
        let name = net.map(|n| n.name.to_string()).unwrap_or_default();
        let target = match net {
            Some(n) if !req.remove => format!(
                "network {name} {}{}{}{}{}{} {}",
                n.kind,
                if n.trusted { " trusted" } else { "" },
                n.transports
                    .filter(|t| !t.is_empty())
                    .map(|t| format!(" transports {t}"))
                    .unwrap_or_default(),
                n.service_level
                    .map(|l| format!(" service-level {l}"))
                    .unwrap_or_default(),
                n.dscp.map(|d| format!(" dscp {d}")).unwrap_or_default(),
                n.pfc_priority
                    .map(|p| format!(" pfc-priority {p}"))
                    .unwrap_or_default(),
                n.matches
            ),
            _ => format!("network {name} remove"),
        };
        let who = self.authorize(&ctx, "SetNetwork", &target, true)?;
        let invalid =
            |e: String| with_reason(ConnectError::invalid_argument(e), "invalid_argument");
        // Names as classes' (D178): what the cluster file and --networks
        // take, with no spaces or commas.
        if !crate::valid_class(&name) {
            return Err(invalid(format!(
                "a network's name is 1 to 32 lowercase letters, digits and dashes, not {name:?}"
            )));
        }
        // What isn't named of how its sessions go stays as it is: the
        // map service fills it in from the network it has.
        let (def, carriage) = match net {
            Some(n) if !req.remove => (
                Some(
                    hyperstor_map::NetworkDef::parse(n.kind, n.trusted, n.matches)
                        .map_err(invalid)?,
                ),
                crate::Carriage {
                    transports: n.transports.filter(|t| !t.is_empty()).map(str::to_string),
                    service_level: n.service_level,
                    dscp: n.dscp,
                    priority: n.pfc_priority,
                },
            ),
            _ => (None, crate::Carriage::default()),
        };
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::SetNetwork {
                name,
                def,
                carriage,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "SetNetwork",
            &target,
            &match &r {
                Some(Ok(epoch)) => format!("ok, map epoch {epoch}"),
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok(map_epoch)) => Ok(pb::SetNetworkResponse {
                map_epoch,
                ..Default::default()
            }
            .into()),
            Some(Err(e)) if e.starts_with("no network") => {
                Err(meta_error(e, ConnectError::not_found, "not_found"))
            }
            Some(Err(e)) if e.starts_with("devices ") => Err(meta_error(
                e,
                ConnectError::failed_precondition,
                "network_in_use",
            )),
            Some(Err(e)) if e.starts_with(crate::NOT_CARRIED) => Err(meta_error(
                e,
                ConnectError::failed_precondition,
                "nodes_not_ready",
            )),
            Some(Err(e)) => Err(meta_error(
                e,
                ConnectError::invalid_argument,
                "invalid_argument",
            )),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn list_ports(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ListPortsRequest>,
    ) -> ServiceResult<pb::ListPortsResponse> {
        let target = req.node.map_or("all nodes".into(), |n| format!("node {n}"));
        self.authorize_as(&ctx, "ListPorts", &target, Need::Ports)?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::Ports(reply))
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let (seen, map) = rx
            .recv()
            .await
            .ok_or_else(|| ConnectError::unavailable("map service stopped"))?
            .map_err(|e| meta_error(e, ConnectError::unavailable, "unavailable"))?;
        Ok(pb::ListPortsResponse {
            ports: ports_pb(&seen, &map, req.node),
            ..Default::default()
        }
        .into())
    }

    async fn get_data_tls(
        &self,
        ctx: RequestContext,
        _req: ServiceRequest<'_, pb::GetDataTlsRequest>,
    ) -> ServiceResult<pb::GetDataTlsResponse> {
        self.authorize(&ctx, "GetDataTls", "data path TLS", false)?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::Unauthenticated(reply))
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        // Only the leader holds the reports; any member has the mode.
        let peers = rx
            .recv()
            .await
            .ok_or_else(|| ConnectError::unavailable("map service stopped"))?
            .ok();
        let (map, ..) = self.published().await?;
        Ok(pb::GetDataTlsResponse {
            data_tls: map.data_tls.as_str().into(),
            encrypt: map.data_tls_encrypt,
            unauthenticated_known: peers.is_some(),
            unauthenticated: peers
                .unwrap_or_default()
                .into_iter()
                .map(|p| pb::UnauthenticatedPeer {
                    addr: p.addr,
                    connections: p.connections,
                    nodes: p.nodes,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
        .into())
    }

    async fn set_data_tls(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::SetDataTlsRequest>,
    ) -> ServiceResult<pb::SetDataTlsResponse> {
        let target = match req.encrypt {
            Some(e) => format!("data path TLS mode={} encrypt={e}", req.mode),
            None => format!("data path TLS mode={}", req.mode),
        };
        let who = self.authorize(&ctx, "SetDataTls", &target, true)?;
        let mode = hyperstor_map::DataTls::parse(req.mode).ok_or_else(|| {
            admin::invalid(
                format!("{}: the mode is off, allow or require", req.mode),
                "invalid_argument",
            )
        })?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::SetDataTls {
                mode,
                encrypt: req.encrypt,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "SetDataTls",
            &target,
            &match &r {
                Some(Ok((epoch, was, was_encrypt))) => format!(
                    "ok, was {}{}, map epoch {epoch}",
                    was.as_str(),
                    if *was_encrypt { " encrypt" } else { "" }
                ),
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok((map_epoch, was, was_encrypt))) => Ok(pb::SetDataTlsResponse {
                map_epoch,
                was: was.as_str().into(),
                was_encrypt,
                ..Default::default()
            }
            .into()),
            Some(Err(e)) => Err(meta_error(
                e,
                ConnectError::failed_precondition,
                "nodes_not_ready",
            )),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn set_lending(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::SetLendingRequest>,
    ) -> ServiceResult<pb::SetLendingResponse> {
        let port = match (req.node, req.name.is_empty()) {
            (None, true) => None,
            (Some(n), false) => Some(format!("{n}/{}", req.name)),
            _ => {
                return Err(admin::invalid(
                    "give a port's node and name, or neither for the cluster",
                    "invalid_argument",
                ));
            }
        };
        let lending = req.lending.map(str::to_string);
        let target = format!(
            "{} lending={}",
            port.as_deref()
                .map_or("cluster".into(), |p| format!("port {p}")),
            lending.as_deref().unwrap_or("default")
        );
        let who = self.authorize(&ctx, "SetLending", &target, true)?;
        let lending = match lending.as_deref() {
            None => None,
            Some(l) => Some(hyperstor_map::Lending::from_name(l).ok_or_else(|| {
                admin::invalid(
                    format!("{l}: lending is off, idle or always"),
                    "invalid_argument",
                )
            })?),
        };
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::SetLending {
                port,
                lending,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(&who, "SetLending", &target, &outcome(&r));
        match r {
            Some(Ok(map_epoch)) => Ok(pb::SetLendingResponse {
                map_epoch,
                ..Default::default()
            }
            .into()),
            Some(Err(e)) => Err(port_error(e)),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn claim_port(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ClaimPortRequest>,
    ) -> ServiceResult<pb::ClaimPortResponse> {
        let port = format!("{}/{}", req.node, req.name);
        let target = format!(
            "port {port} holder={:?} {}",
            req.holder,
            if req.exclusive { "exclusive" } else { "shared" }
        );
        let who = self.authorize_as(&ctx, "ClaimPort", &target, Need::Claim)?;
        let holder = holder_of(&ctx, req.holder);
        let ttl = claim_ttl(req.ttl_secs)?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::ClaimPort {
                port: port.clone(),
                holder: holder.clone(),
                exclusive: Some(req.exclusive),
                ttl,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "ClaimPort",
            &target,
            &outcome(&r.clone().map(|r| r.map(|c| c.2))),
        );
        match r {
            Some(Ok((expires_ms, exclusive, map_epoch))) => Ok(pb::ClaimPortResponse {
                claim: claim_pb(req.node, req.name, &holder, exclusive, expires_ms).into(),
                map_epoch,
                ..Default::default()
            }
            .into()),
            Some(Err(e)) => Err(port_error(e)),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn renew_claim(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::RenewClaimRequest>,
    ) -> ServiceResult<pb::RenewClaimResponse> {
        let port = format!("{}/{}", req.node, req.name);
        let target = format!("port {port} holder={:?}", req.holder);
        self.authorize_as(&ctx, "RenewClaim", &target, Need::Claim)?;
        let holder = holder_of(&ctx, req.holder);
        let ttl = claim_ttl(req.ttl_secs)?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::ClaimPort {
                port,
                holder: holder.clone(),
                exclusive: None,
                ttl,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        match rx.recv().await {
            Some(Ok((expires_ms, exclusive, _))) => Ok(pb::RenewClaimResponse {
                claim: claim_pb(req.node, req.name, &holder, exclusive, expires_ms).into(),
                ..Default::default()
            }
            .into()),
            Some(Err(e)) => Err(port_error(e)),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn release_claim(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ReleaseClaimRequest>,
    ) -> ServiceResult<pb::ReleaseClaimResponse> {
        let port = format!("{}/{}", req.node, req.name);
        let target = format!(
            "port {port} holder={:?}{}",
            req.holder,
            if req.any { " any" } else { "" }
        );
        // Whoever holds it: only those who may administer.
        let who = if req.any {
            self.authorize(&ctx, "ReleaseClaim", &target, true)?
        } else {
            self.authorize_as(&ctx, "ReleaseClaim", &target, Need::Claim)?
        };
        let holder = holder_of(&ctx, req.holder);
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::ReleaseClaim {
                port,
                holder,
                any: req.any,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(&who, "ReleaseClaim", &target, &outcome(&r));
        match r {
            Some(Ok(map_epoch)) => Ok(pb::ReleaseClaimResponse {
                map_epoch,
                ..Default::default()
            }
            .into()),
            Some(Err(e)) => Err(port_error(e)),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn list_claims(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ListClaimsRequest>,
    ) -> ServiceResult<pb::ListClaimsResponse> {
        self.authorize_as(&ctx, "ListClaims", "claims", Need::Ports)?;
        // An orchestrator sees its own claims only.
        let holder = req.holder.map(|h| holder_of(&ctx, h));
        let mine = orchestrator_of(&ctx).map(|id| format!("{id}: "));
        let (map, ..) = self.published().await?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        let split = |id: &str| -> Option<(u32, String)> {
            let (n, d) = id.split_once('/')?;
            Some((n.parse().ok()?, d.to_string()))
        };
        let claims = map
            .claims
            .iter()
            .filter(|(_, c)| c.expires_ms > now)
            .filter(|(_, c)| holder.as_ref().is_none_or(|h| &c.holder == h))
            .filter(|(_, c)| {
                mine.as_ref()
                    .is_none_or(|m| c.holder.starts_with(m.as_str()))
            })
            .filter_map(|(id, c)| {
                let (n, d) = split(id)?;
                Some(claim_pb(n, &d, &c.holder, c.exclusive, c.expires_ms))
            })
            .collect();
        Ok(pb::ListClaimsResponse {
            claims,
            lending: map.lending.unwrap_or_default().name().into(),
            port_lending: map
                .port_lending
                .iter()
                .filter_map(|(id, l)| {
                    let (node, name) = split(id)?;
                    Some(pb::PortLending {
                        node,
                        name,
                        lending: l.name().into(),
                        ..Default::default()
                    })
                })
                .collect(),
            ..Default::default()
        }
        .into())
    }

    async fn set_port_role(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::SetPortRoleRequest>,
    ) -> ServiceResult<pb::SetPortRoleResponse> {
        let port = format!("{}/{}", req.node, req.name);
        let role = req.role.map(str::to_string);
        let target = format!("port {port} role={}", role.as_deref().unwrap_or("default"));
        let who = self.authorize(&ctx, "SetPortRole", &target, true)?;
        let role = match role.as_deref() {
            None => None,
            Some(r) => Some(hyperstor_map::PortRole::from_name(r).ok_or_else(|| {
                admin::invalid(
                    format!(
                        "{r}: a port's role is host, uplink, storage, compute, converged or vm"
                    ),
                    "invalid_argument",
                )
            })?),
        };
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::SetPortRole { port, role, reply })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "SetPortRole",
            &target,
            &match &r {
                Some(Ok(epoch)) => format!("ok, map epoch {epoch}"),
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok(map_epoch)) => Ok(pb::SetPortRoleResponse {
                map_epoch,
                ..Default::default()
            }
            .into()),
            Some(Err(e)) if e.starts_with("no node") => {
                Err(meta_error(e, ConnectError::not_found, "not_found"))
            }
            Some(Err(e)) => Err(meta_error(
                e,
                ConnectError::invalid_argument,
                "invalid_argument",
            )),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn set_device_class(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::SetDeviceClassRequest>,
    ) -> ServiceResult<pb::SetDeviceClassResponse> {
        let class = req.class.map(str::to_string);
        let target = format!(
            "device {} class={}",
            req.device,
            class.as_deref().unwrap_or("auto")
        );
        let who = self.authorize(&ctx, "SetDeviceClass", &target, true)?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::SetDeviceClass {
                device: req.device,
                class,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "SetDeviceClass",
            &target,
            &match &r {
                Some(Ok((epoch, c))) => format!("ok, class {c}, map epoch {epoch}"),
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok((map_epoch, class))) => Ok(pb::SetDeviceClassResponse {
                map_epoch,
                class,
                ..Default::default()
            }
            .into()),
            Some(Err(e)) if e.starts_with("no device") => {
                Err(meta_error(e, ConnectError::not_found, "not_found"))
            }
            Some(Err(e)) if e.starts_with("a class is") => Err(meta_error(
                e,
                ConnectError::invalid_argument,
                "invalid_argument",
            )),
            Some(Err(e)) => Err(meta_error(
                e,
                ConnectError::failed_precondition,
                "class_conflict",
            )),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn upgrade_devices(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::UpgradeDevicesRequest>,
    ) -> ServiceResult<pb::UpgradeDevicesResponse> {
        let devices: Vec<u32> = req.devices.iter().copied().collect();
        let tree = match req.index {
            "" | "runs" => false,
            "tree" => true,
            other => {
                return Err(meta_error(
                    format!("unknown index {other:?}: runs or tree"),
                    ConnectError::invalid_argument,
                    "invalid_argument",
                ));
            }
        };
        let target = match (req.all, tree) {
            (true, false) => "every device".to_string(),
            (true, true) => "every device, to the on-device index".to_string(),
            (false, false) => format!("devices {devices:?}"),
            (false, true) => format!("devices {devices:?}, to the on-device index"),
        };
        let who = self.authorize(&ctx, "UpgradeDevices", &target, true)?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::UpgradeDevices {
                devices,
                all: req.all,
                tree,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "UpgradeDevices",
            &target,
            &match &r {
                Some(Ok((epoch, asked, done))) => {
                    format!("ok, asked {asked:?}, already {done:?}, map epoch {epoch}")
                }
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok((map_epoch, asked, done))) => Ok(pb::UpgradeDevicesResponse {
                map_epoch,
                asked,
                done,
                ..Default::default()
            }
            .into()),
            Some(Err(e)) if e.starts_with("no device") => {
                Err(meta_error(e, ConnectError::not_found, "not_found"))
            }
            Some(Err(e)) if e == "no devices" => Err(meta_error(
                e,
                ConnectError::invalid_argument,
                "invalid_argument",
            )),
            Some(Err(e)) => Err(meta_error(
                e,
                ConnectError::failed_precondition,
                "format_unknown",
            )),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn create_pool(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::CreatePoolRequest>,
    ) -> ServiceResult<pb::CreatePoolResponse> {
        use hyperstor_map::PoolKind;
        use hyperstor_placement::Domain;
        let classes: Vec<String> = req.classes.iter().map(|c| c.to_string()).collect();
        let target = format!(
            "pool {} {} copies={} classes={}{}",
            req.name,
            req.kind,
            req.size,
            classes.join(","),
            if req.force { " force" } else { "" }
        );
        let who = self.authorize(&ctx, "CreatePool", &target, true)?;
        let bad = |m: String| with_reason(ConnectError::invalid_argument(m), "invalid_argument");
        let kind = match req.kind {
            "replicated" => PoolKind::Replicated,
            "cache" => PoolKind::Cache,
            k => return Err(bad(format!("a pool is replicated or cache, not {k:?}"))),
        };
        let domain = match req.domain.unwrap_or("host") {
            "device" => Domain::Device,
            "host" => Domain::Host,
            "rack" => Domain::Rack,
            d => return Err(bad(format!("a domain is device, host or rack, not {d:?}"))),
        };
        if let Some(c) = classes.iter().find(|c| !crate::valid_class(c)) {
            return Err(bad(format!(
                "a class is 1 to 32 lowercase letters, digits and dashes, not {c:?}"
            )));
        }
        let size = u8::try_from(req.size).map_err(|_| bad(format!("{} copies", req.size)))?;
        let min_size = match req.min_size {
            Some(m) => u8::try_from(m).map_err(|_| bad(format!("min {m}")))?,
            None if kind == PoolKind::Cache => 1,
            None => size.div_ceil(2).max(1),
        };
        let new = crate::NewPool {
            name: req.name.to_string(),
            kind,
            size,
            min_size,
            pg_count: req.pg_count,
            chunk_size: req.chunk_size.unwrap_or(4 << 20),
            domain,
            classes,
            force: req.force,
            autoscale: req.autoscale.unwrap_or(true),
            cache_grace: req.cache_grace,
        };
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::CreatePool { new, reply })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "CreatePool",
            &target,
            &match &r {
                Some(Ok((id, pgs, epoch, mixed))) => format!(
                    "ok, pool {id}, {pgs} PGs, map epoch {epoch}{}",
                    if *mixed {
                        ", forced: mixes hard disks and flash"
                    } else {
                        ""
                    }
                ),
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok((pool, pg_count, map_epoch, mixed_kinds))) => Ok(pb::CreatePoolResponse {
                pool,
                pg_count,
                map_epoch,
                mixed_kinds,
                ..Default::default()
            }
            .into()),
            Some(Err(e))
                if e.starts_with("the devices")
                    || e.starts_with("classes")
                    || e.starts_with("a pool is already") =>
            {
                Err(meta_error(
                    e,
                    ConnectError::failed_precondition,
                    "pool_conflict",
                ))
            }
            Some(Err(e)) => Err(meta_error(
                e,
                ConnectError::invalid_argument,
                "invalid_argument",
            )),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn set_pool(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::SetPoolRequest>,
    ) -> ServiceResult<pb::SetPoolResponse> {
        let classes: Vec<String> = req.classes.iter().map(|c| c.to_string()).collect();
        let force = req.force;
        let mut target = format!("pool {}", req.pool);
        if req.every_device {
            target.push_str(" classes=any");
        } else if !classes.is_empty() {
            target.push_str(&format!(" classes={}", classes.join(",")));
        }
        if let Some(n) = req.name {
            target.push_str(&format!(" name={n}"));
        }
        if let Some(d) = req.domain {
            target.push_str(&format!(" domain={d}"));
        }
        if let Some(n) = req.pg_count {
            target.push_str(&format!(" pgs={n}"));
        }
        if let Some(a) = req.autoscale {
            target.push_str(&format!(" autoscale={}", if a { "on" } else { "off" }));
        }
        if let Some(c) = req.capabilities {
            target.push_str(&format!(" capabilities={}", if c { "on" } else { "off" }));
        }
        match req.dedup {
            Some(true) => {
                target.push_str(" dedup=on");
                if let Some(c) = req.dedup_cold_after {
                    target.push_str(&format!(" cold-after={c}"));
                }
                if let Some(h) = req.dedup_every_hours {
                    target.push_str(&format!(" every={h}h"));
                }
                if let Some(r) = req.dedup_rate_mib {
                    target.push_str(&format!(" rate={r}MiB/s"));
                }
            }
            Some(false) => {
                target.push_str(" dedup=off");
                if let Some(r) = req.dedup_rate_mib {
                    target.push_str(&format!(" rate={r}MiB/s"));
                }
            }
            None => {}
        }
        if force {
            target.push_str(" force");
        }
        let who = self.authorize(&ctx, "SetPool", &target, true)?;
        let bad = |m: String| with_reason(ConnectError::invalid_argument(m), "invalid_argument");
        if req.every_device && !classes.is_empty() {
            return Err(bad("every_device takes no classes".into()));
        }
        if let Some(c) = classes.iter().find(|c| !crate::valid_class(c)) {
            return Err(bad(format!(
                "a class is 1 to 32 lowercase letters, digits and dashes, not {c:?}"
            )));
        }
        if let Some(n) = req.name {
            crate::check_pool_name(n).map_err(bad)?;
        }
        // A rate goes with dedup off too: its sweeps' (D570).
        let paced = req.dedup_cold_after.is_some() || req.dedup_every_hours.is_some();
        if paced && req.dedup != Some(true) {
            return Err(bad(
                "dedup_cold_after and dedup_every_hours go with dedup on".into(),
            ));
        }
        if req.dedup_rate_mib.is_some() && req.dedup.is_none() {
            return Err(bad("dedup_rate_mib goes with dedup on or off".into()));
        }
        let narrow = |v: Option<u32>, what: &str| -> Result<Option<u16>, ConnectError> {
            v.map(|v| u16::try_from(v).map_err(|_| bad(format!("{what} {v} is too large"))))
                .transpose()
        };
        let dedup = match req.dedup {
            None => None,
            Some(false) => Some(crate::DedupChange::Off {
                rate_mib: narrow(req.dedup_rate_mib, "dedup_rate_mib")?,
            }),
            Some(true) => Some(crate::DedupChange::On {
                cold_after: req.dedup_cold_after,
                every_hours: narrow(req.dedup_every_hours, "dedup_every_hours")?,
                rate_mib: narrow(req.dedup_rate_mib, "dedup_rate_mib")?,
            }),
        };
        let domain = match req.domain {
            None => None,
            Some("device") => Some(Domain::Device),
            Some("host") => Some(Domain::Host),
            Some("rack") => Some(Domain::Rack),
            Some(d) => return Err(bad(format!("a domain is device, host or rack, not {d:?}"))),
        };
        let change = crate::PoolChange {
            classes: (req.every_device || !classes.is_empty()).then_some(classes),
            name: req.name.map(str::to_string),
            domain,
            pg_count: req.pg_count,
            autoscale: req.autoscale,
            cache_grace: req.cache_grace,
            capabilities: req.capabilities,
            dedup,
        };
        if change.classes.is_none()
            && change.name.is_none()
            && change.domain.is_none()
            && change.pg_count.is_none()
            && change.autoscale.is_none()
            && change.cache_grace.is_none()
            && change.capabilities.is_none()
            && change.dedup.is_none()
        {
            return Err(bad(
                "nothing to change: give classes, a name, a domain, a PG count, autoscale, a cache grace, capabilities or dedup"
                    .into(),
            ));
        }
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::SetPool {
                pool: req.pool,
                change,
                force,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "SetPool",
            &target,
            &match &r {
                Some(Ok((epoch, mixed))) => format!(
                    "ok, map epoch {epoch}{}",
                    if *mixed {
                        ", forced: mixes hard disks and flash"
                    } else {
                        ""
                    }
                ),
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok((map_epoch, mixed_kinds))) => Ok(pb::SetPoolResponse {
                map_epoch,
                mixed_kinds,
                ..Default::default()
            }
            .into()),
            Some(Err(e)) if e.starts_with("no pool") => {
                Err(meta_error(e, ConnectError::not_found, "not_found"))
            }
            Some(Err(e)) => Err(meta_error(
                e,
                ConnectError::failed_precondition,
                "pool_conflict",
            )),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn set_pool_copies(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::SetPoolCopiesRequest>,
    ) -> ServiceResult<pb::SetPoolCopiesResponse> {
        let (pool, dry_run) = (req.pool, req.dry_run);
        let target = format!("pool {pool} size={} min={}", req.size, req.min);
        // A dry run only reads.
        let who = self.authorize(&ctx, "SetPoolCopies", &target, !dry_run)?;
        let copies = |n: u32, what: &str| {
            u8::try_from(n).ok().filter(|n| *n > 0).ok_or_else(|| {
                with_reason(
                    ConnectError::invalid_argument(format!("{what} {n}: 1 to 255")),
                    "invalid_argument",
                )
            })
        };
        let (size, min) = (copies(req.size, "size")?, copies(req.min, "min")?);
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::SetPoolCopies {
                pool,
                size,
                min,
                dry_run,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        if !dry_run {
            audit(
                &who,
                "SetPoolCopies",
                &target,
                &match &r {
                    Some(Ok(c)) => {
                        format!("ok, {} PG(s) change, map epoch {}", c.moves.len(), c.epoch)
                    }
                    Some(Err(e)) => format!("failed: {e}"),
                    None => "failed: map service stopped".into(),
                },
            );
        }
        let c = match r {
            Some(Ok(c)) => c,
            Some(Err(e)) if e.starts_with("no pool") => {
                return Err(meta_error(e, ConnectError::not_found, "not_found"));
            }
            Some(Err(e)) if e.starts_with("min ") => {
                return Err(meta_error(
                    e,
                    ConnectError::invalid_argument,
                    "invalid_argument",
                ));
            }
            Some(Err(e)) => {
                return Err(meta_error(
                    e,
                    ConnectError::failed_precondition,
                    "pool_conflict",
                ));
            }
            None => return Err(ConnectError::unavailable("map service stopped")),
        };
        Ok(pb::SetPoolCopiesResponse {
            moves: c
                .moves
                .iter()
                .map(|m| pb::PgMove {
                    pool: m.pool,
                    pg: m.pg,
                    before: m.before.clone(),
                    after: m.after.clone(),
                    ..Default::default()
                })
                .collect(),
            fill: c
                .space
                .iter()
                .map(|&(device, used_bytes, total_bytes)| pb::DeviceFill {
                    device,
                    used_bytes,
                    total_bytes,
                    ..Default::default()
                })
                .collect(),
            map_epoch: c.epoch,
            ..Default::default()
        }
        .into())
    }

    async fn delete_pool(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::DeletePoolRequest>,
    ) -> ServiceResult<pb::DeletePoolResponse> {
        let pool = req.pool;
        let dry_run = req.dry_run;
        let force = req.force && !dry_run;
        let target = format!(
            "pool {pool}{}",
            if dry_run {
                " dry-run"
            } else if force {
                " force"
            } else {
                ""
            }
        );
        let who = self.authorize(&ctx, "DeletePool", &target, !dry_run)?;
        let (map, ..) = self.published().await?;
        if !map.pools.contains_key(&pool) {
            return Err(with_reason(
                ConnectError::not_found(format!("no pool {pool}")),
                "not_found",
            ));
        }
        if pool == hyperstor_map::META_POOL {
            return Err(with_reason(
                ConnectError::failed_precondition(
                    ".meta holds every volume's header; it can't be deleted",
                ),
                "pool_conflict",
            ));
        }
        // What the pool holds, the trash with it (D176): volumes, and so
        // their snapshots.
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::ListVolumes {
                pool,
                trash: true,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let held = volume_result(rx.recv().await)?;
        let volumes: Vec<pb::Volume> = held.iter().map(volume_pb).collect();
        if dry_run {
            return Ok(pb::DeletePoolResponse {
                volumes,
                ..Default::default()
            }
            .into());
        }
        // Forced (D176): an operation deletes what it holds, then the pool.
        if force && !held.is_empty() {
            let op = self
                .start_op(
                    &who,
                    "DeletePool",
                    crate::operations::Work::DeletePool { pool },
                    target,
                    format!("{} volume(s) left", held.len()),
                    None,
                )
                .await?;
            return Ok(pb::DeletePoolResponse {
                volumes,
                operation: op.into(),
                ..Default::default()
            }
            .into());
        }
        let r = if held.is_empty() {
            let (reply, rx) = oneshot();
            self.tx
                .send(Admin::DeletePool { pool, reply })
                .map_err(|_| ConnectError::unavailable("map service stopped"))?;
            rx.recv().await
        } else {
            Some(Err(format!(
                "pool {pool} holds {} volume(s), with their snapshots and the trash; delete and purge them first, or --force (--dry-run lists them)",
                held.len()
            )))
        };
        audit(
            &who,
            "DeletePool",
            &target,
            &match &r {
                Some(Ok(epoch)) => format!("ok, map epoch {epoch}"),
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok(map_epoch)) => Ok(pb::DeletePoolResponse {
                map_epoch,
                ..Default::default()
            }
            .into()),
            Some(Err(e)) if e.starts_with("no pool") => {
                Err(meta_error(e, ConnectError::not_found, "not_found"))
            }
            Some(Err(e)) => Err(meta_error(
                e,
                ConnectError::failed_precondition,
                "pool_conflict",
            )),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn promote_pgs(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::PromotePgsRequest>,
    ) -> ServiceResult<pb::PromotePgsResponse> {
        let (pool, dry_run, device) = (req.pool, req.dry_run, req.device);
        let pgs: Vec<u32> = req.pgs.to_vec();
        let target = format!(
            "pool {pool} PGs {}{}",
            if pgs.is_empty() {
                "whose copies are lost".to_string()
            } else {
                format!("{pgs:?}")
            },
            device.map_or(String::new(), |d| format!(" to device {d}"))
        );
        // A dry run only reads.
        let who = self.authorize(&ctx, "PromotePgs", &target, !dry_run)?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::PromotePgs {
                pool,
                pgs,
                device,
                dry_run,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        if !dry_run {
            audit(
                &who,
                "PromotePgs",
                &target,
                &match &r {
                    Some(Ok((epoch, p))) => {
                        let done: Vec<String> = p
                            .iter()
                            .filter_map(|x| {
                                x.device.as_ref().ok().map(|d| format!("{}->{d}", x.pg))
                            })
                            .collect();
                        format!(
                            "ok, {} of {} promoted [{}], map epoch {epoch}",
                            done.len(),
                            p.len(),
                            done.join(" ")
                        )
                    }
                    Some(Err(e)) => format!("failed: {e}"),
                    None => "failed: map service stopped".into(),
                },
            );
        }
        let (map_epoch, promoted) = match r {
            Some(Ok(r)) => r,
            Some(Err(e)) if e.starts_with("no pool") => {
                return Err(meta_error(e, ConnectError::not_found, "not_found"));
            }
            Some(Err(e)) => {
                return Err(meta_error(
                    e,
                    ConnectError::failed_precondition,
                    "pg_conflict",
                ));
            }
            None => return Err(ConnectError::unavailable("map service stopped")),
        };
        Ok(pb::PromotePgsResponse {
            map_epoch,
            pgs: promoted
                .into_iter()
                .map(|p| pb::PgPromotion {
                    pg: p.pg,
                    candidates: p
                        .candidates
                        .iter()
                        .map(|&(device, objects)| pb::PromotionCandidate {
                            device,
                            objects: objects.map(|n| n as u64),
                            ..Default::default()
                        })
                        .collect(),
                    differ: p.differ as u64,
                    device: p.device.as_ref().ok().copied(),
                    refused: p.device.err().unwrap_or_default(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
        .into())
    }

    async fn remove_device(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::RemoveDeviceRequest>,
    ) -> ServiceResult<pb::RemoveDeviceResponse> {
        let (device, dry_run, force) = (req.device, req.dry_run, req.force);
        let target = format!("device {device}{}", if force { " force" } else { "" });
        // A dry run only reads.
        let who = self.authorize(&ctx, "RemoveDevice", &target, !dry_run)?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::RemoveDevice {
                device,
                force,
                dry_run,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        if !dry_run && let Some(Err(e)) = &r {
            audit(&who, "RemoveDevice", &target, &format!("failed: {e}"));
        }
        let removal = match r {
            Some(Ok(r)) => r,
            Some(Err(e)) if e.starts_with("no device") => {
                return Err(meta_error(e, ConnectError::not_found, "not_found"));
            }
            Some(Err(e)) => {
                return Err(meta_error(
                    e,
                    ConnectError::failed_precondition,
                    "device_conflict",
                ));
            }
            None => return Err(ConnectError::unavailable("map service stopped")),
        };
        let mut out = pb::RemoveDeviceResponse {
            moves: removal
                .moves
                .iter()
                .map(|m| pb::PgMove {
                    pool: m.pool,
                    pg: m.pg,
                    before: m.before.clone(),
                    after: m.after.clone(),
                    ..Default::default()
                })
                .collect(),
            short_pools: removal
                .short
                .iter()
                .map(|&(pool, copies, size)| pb::ShortPool {
                    pool,
                    copies,
                    size: size as u32,
                    ..Default::default()
                })
                .collect(),
            fill: removal
                .space
                .iter()
                .map(|&(device, used_bytes, total_bytes)| pb::DeviceFill {
                    device,
                    used_bytes,
                    total_bytes,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        if dry_run {
            return Ok(out.into());
        }
        // The device is out: an operation follows its PGs off it, then
        // removes it from the map (D186).
        let n = removal.moves.len();
        let op = self
            .admin
            .runner
            .create(
                crate::operations::Work::RemoveDevice {
                    device,
                    pgs: removal.moves.iter().map(|m| (m.pool, m.pg)).collect(),
                },
                target.clone(),
                n as u32,
                format!("{n} PG(s) to move off device {device}"),
                who.clone(),
                None,
            )
            .await;
        audit(
            &who,
            "RemoveDevice",
            &target,
            &match &op {
                Ok((o, true)) => format!(
                    "ok, {n} PG(s) move, {} pool(s) short, operation {} started",
                    removal.short.len(),
                    o.meta.id
                ),
                Ok((o, false)) => format!("ok, operation {} already running", o.meta.id),
                Err(e) => format!("failed: {e:?}"),
            },
        );
        match op {
            Ok((o, _)) => out.operation = buffa::MessageField::some(ops::op_pb(&o)),
            Err(e) => return Err(self.store_error(e, OPS_BY_LEADER).await),
        }
        Ok(out.into())
    }

    async fn set_pool_device(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::SetPoolDeviceRequest>,
    ) -> ServiceResult<pb::SetPoolDeviceResponse> {
        let target = format!(
            "pool {} {} device {}{}",
            req.pool,
            if req.member { "add" } else { "remove" },
            req.device,
            if req.force { " force" } else { "" }
        );
        let who = self.authorize(&ctx, "SetPoolDevice", &target, true)?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::SetPoolDevice {
                pool: req.pool,
                device: req.device,
                member: req.member,
                force: req.force,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "SetPoolDevice",
            &target,
            &match &r {
                Some(Ok((epoch, mixed))) => format!(
                    "ok, map epoch {epoch}{}",
                    if *mixed {
                        ", forced: mixes hard disks and flash"
                    } else {
                        ""
                    }
                ),
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok((map_epoch, mixed_kinds))) => Ok(pb::SetPoolDeviceResponse {
                map_epoch,
                mixed_kinds,
                ..Default::default()
            }
            .into()),
            Some(Err(e)) if e.starts_with("no pool") || e.starts_with("no device") => {
                Err(meta_error(e, ConnectError::not_found, "not_found"))
            }
            Some(Err(e)) => Err(meta_error(
                e,
                ConnectError::failed_precondition,
                "pool_conflict",
            )),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn add_device(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::AddDeviceRequest>,
    ) -> ServiceResult<pb::AddDeviceResponse> {
        let class = req.class.map(str::to_string);
        let target = format!(
            "node {} address {}{}",
            req.node,
            req.address,
            class
                .as_ref()
                .map_or(String::new(), |c| format!(" class {c}"))
        );
        let who = self.authorize_as(&ctx, "AddDevice", &target, Need::Identity)?;
        // D280: admin and mgmt to any node; a node's certificate only to
        // its own node, at an IP it already serves on and with no class,
        // so a storage-only host adds its own disks (D167) and nothing
        // else. The local socket is root's.
        let mut node_cert = false;
        if self.cluster.is_some() && ctx.extensions().get::<LocalPeer>().is_none() {
            let id = ctx
                .peer_certs()
                .and_then(|c| c.first())
                .and_then(|leaf| hyperstor_pki::identity_of(leaf));
            let allowed = match &id {
                Some(i) if i.role.may_administer() => true,
                Some(i) if i.role == hyperstor_pki::Role::Node => {
                    node_cert = true;
                    i.id.parse::<u32>().ok() == Some(req.node) && class.is_none()
                }
                _ => false,
            };
            if !allowed {
                let e = with_reason(
                    ConnectError::permission_denied(format!(
                        "{who} may add devices only to its own node, without a class"
                    )),
                    "permission_denied",
                );
                refused(&who, "AddDevice", &target, &e);
                return Err(e);
            }
        }
        let addr = req
            .address
            .parse::<SocketAddr>()
            .ok()
            .filter(|a| !a.ip().is_unspecified() && a.port() != 0)
            .ok_or_else(|| {
                with_reason(
                    ConnectError::invalid_argument(format!(
                        "{}: not an address a node can listen on",
                        req.address
                    )),
                    "invalid_argument",
                )
            })?;
        if let Some(c) = class.as_deref().filter(|c| !crate::valid_class(c)) {
            return Err(with_reason(
                ConnectError::invalid_argument(format!(
                    "a class is 1 to 32 lowercase letters, digits and dashes, not {c:?}"
                )),
                "invalid_argument",
            ));
        }
        if node_cert {
            let (map, ..) = self.published().await?;
            let mut ips = map
                .devices
                .values()
                .filter(|d| d.node == req.node)
                .map(|d| d.addr.ip());
            if !ips.any(|ip| ip == addr.ip()) {
                let e = with_reason(
                    ConnectError::permission_denied(format!(
                        "{who} may add devices only at an IP node {} already serves on, not {}",
                        req.node,
                        addr.ip()
                    )),
                    "permission_denied",
                );
                refused(&who, "AddDevice", &target, &e);
                return Err(e);
            }
        }
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::AddDevice {
                node: req.node,
                addr,
                class,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "AddDevice",
            &target,
            &match &r {
                Some(Ok((device, epoch))) => format!("ok, device {device}, map epoch {epoch}"),
                Some(Err(e)) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        match r {
            Some(Ok((device, map_epoch))) => Ok(pb::AddDeviceResponse {
                device,
                map_epoch,
                ..Default::default()
            }
            .into()),
            Some(Err(e)) if e.starts_with("no node") => {
                Err(meta_error(e, ConnectError::not_found, "not_found"))
            }
            Some(Err(e)) => Err(meta_error(
                e,
                ConnectError::failed_precondition,
                "device_conflict",
            )),
            None => Err(ConnectError::unavailable("map service stopped")),
        }
    }

    async fn list_volumes(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ListVolumesRequest>,
    ) -> ServiceResult<pb::ListVolumesResponse> {
        let (_, reach) =
            self.authorize_in(&ctx, "ListVolumes", &format!("pool {}", req.pool), false)?;
        let scope = self.scope(reach).await?;
        // Each row names its pool.
        let vols = self.volumes_in_pool(req.pool).await?;
        let names = self.realm_names(&scope).await;
        let tenancy = self.tenancy_names(&scope).await;
        // The space each uses, from the leader (D335); another member
        // leaves it unknown.
        let view = self.space().await.ok();
        let known = view.is_some();
        let space: std::collections::HashMap<u128, (u64, u64)> = view
            .iter()
            .flat_map(|v| &v.volumes)
            .map(|s| (s.id, (s.head_bytes, s.snapshot_bytes)))
            .collect();
        Ok(pb::ListVolumesResponse {
            volumes: vols
                .iter()
                .filter(|v| scope.container(v.tenant, v.project))
                .map(|v| {
                    let tenant = tenancy.tenant_of(v.tenant, v.project);
                    let project = tenancy.project_of(tenant, v.project);
                    let (head_bytes, snapshot_bytes) =
                        space.get(&v.id).copied().unwrap_or_default();
                    pb::Volume {
                        realm: names.realm_name(tenant),
                        tenant,
                        project,
                        project_name: tenancy.project_label(project),
                        head_bytes,
                        snapshot_bytes,
                        space_known: known,
                        ..volume_pb(v)
                    }
                })
                .collect(),
            ..Default::default()
        }
        .into())
    }

    async fn get_space(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::GetSpaceRequest>,
    ) -> ServiceResult<pb::GetSpaceResponse> {
        let (_, reach) =
            self.authorize_in(&ctx, "GetSpace", &format!("pool {}", req.pool), false)?;
        let scope = self.scope(reach).await?;
        let view = self.space().await?;
        let (map, ..) = self.published().await?;
        if req.pool != 0 && !map.pools.contains_key(&req.pool) {
            return Err(with_reason(
                ConnectError::not_found(format!("no pool {}", req.pool)),
                "not_found",
            ));
        }
        let tenancy = self.tenancy_names(&scope).await;
        Ok(space::rows(
            &view,
            &tenancy,
            &map,
            req.pool,
            |tenant, project, _| scope.container(tenant, project),
            scope.whole(),
            !req.skip_volumes,
        )
        .into())
    }

    async fn create_volume(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::CreateVolumeRequest>,
    ) -> ServiceResult<pb::CreateVolumeResponse> {
        let mut target = format!("pool {} size {} name {:?}", req.pool, req.size, req.name);
        if req.tenant != 0 {
            target.push_str(&format!(" tenant {}", req.tenant));
        }
        if req.project != 0 {
            target.push_str(&format!(" project {}", req.project));
        }
        if !req.directory_project.is_empty() {
            target.push_str(&format!(" directory project {:?}", req.directory_project));
        }
        let (who, reach) = self.authorize_in(&ctx, "CreateVolume", &target, true)?;
        let scope = self.scope(reach).await?;
        // A project names its tenant (D300).
        let tenancy = self.tenancy().await?;
        let named = directory_project(
            &tenancy,
            &scope,
            req.project,
            req.directory_project,
            &who,
            "CreateVolume",
            &target,
        )?;
        let (tenant, project) =
            match project_owner(&tenancy, req.tenant, named, &who, "CreateVolume", &target) {
                Ok(o) => o,
                Err(e) => return Err(e),
            };
        // A management client bound to "default" among its realms puts what
        // names no project there on purpose (glidex's image volumes, I397).
        let client_default = scope.realm(0)
            && hyperstor_pki::Identity::parse(&who).is_some_and(|i| i.is_mgmt_client());
        if tenant == 0 && project == 0 && !client_default {
            scope.named(
                &who,
                "CreateVolume",
                &target,
                "the volume's tenant or project",
                "tenant_required",
            )?;
        }
        if !scope.container(tenant, project) {
            return Err(scope.outside(
                &who,
                "CreateVolume",
                &target,
                &if req.project != 0 {
                    format!("project {}", tenancy.project_label(project))
                } else {
                    format!("tenant {tenant}")
                },
            ));
        }
        let id = if req.id.is_empty() {
            None
        } else {
            Some(parse_volume_id(req.id)?)
        };
        // Naming no pool: its project's or tenant's `pool` property (D360).
        let pool = match req.pool {
            hyperstor_map::META_POOL => match self.default_pool(tenant, project).await? {
                Some(p) => p,
                None => {
                    return Err(with_reason(
                        ConnectError::invalid_argument(
                            "name a pool, or set the pool property of the volume's project \
                             or tenant",
                        ),
                        "no_pool",
                    ));
                }
            },
            p => p,
        };
        // Only in a pool the tenant's realm may use (D249, D258).
        let realms = self.realms().await?;
        let realm = realms.realm_of(tenant);
        if !realms.may_use(realm, pool) {
            let why = format!(
                "realm {} of tenant {} may not use pool {}",
                realms.name(realm),
                tenant,
                pool
            );
            audit(&who, "CreateVolume", &target, &format!("failed: {why}"));
            return Err(with_reason(
                ConnectError::failed_precondition(why),
                "pool_not_in_realm",
            ));
        }
        // A dataset's name is unique in its project: claimed for the
        // volume's id before it is made, freed if it isn't (D360, D424).
        let id =
            id.unwrap_or_else(|| u128::from_be_bytes(admin::random_bytes(16).try_into().unwrap()));
        let owner = hyperstor_s3::names::Owner::Volume(id);
        self.claim_name(
            tenant,
            project,
            req.name,
            owner,
            &who,
            "CreateVolume",
            &target,
        )
        .await?;
        let r = match self.full_pools().await.remove(&pool) {
            Some(why) => Some(Err((crate::VolumeFault::Full, why))),
            None => {
                let (reply, rx) = oneshot();
                self.tx
                    .send(Admin::CreateVolume {
                        pool,
                        size: req.size,
                        name: req.name.to_string(),
                        id: Some(id),
                        tenant,
                        project,
                        reply,
                    })
                    .map_err(|_| ConnectError::unavailable("map service stopped"))?;
                rx.recv().await
            }
        };
        audit(
            &who,
            "CreateVolume",
            &target,
            &match &r {
                Some(Ok(v)) => format!("ok, volume {:032x}", v.id),
                Some(Err((_, e))) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        if !matches!(r, Some(Ok(_))) {
            self.release_name(tenant, project, req.name, owner).await;
        }
        let v = volume_result(r)?;
        Ok(pb::CreateVolumeResponse {
            volume: buffa::MessageField::some(volume_pb(&v)),
            ..Default::default()
        }
        .into())
    }

    async fn expand_volume(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ExpandVolumeRequest>,
    ) -> ServiceResult<pb::ExpandVolumeResponse> {
        let target = format!("volume {} size {}", req.id, req.size);
        let (who, reach) = self.authorize_in(&ctx, "ExpandVolume", &target, true)?;
        let id = parse_volume_id(req.id)?;
        let scope = self.scope(reach).await?;
        self.volume_in(&scope, id, &who, "ExpandVolume", &target)
            .await?;
        self.not_readonly(&self.volume_any(id).await?, &who, "ExpandVolume", &target)
            .await?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::ExpandVolume {
                id,
                size: req.size,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "ExpandVolume",
            &target,
            &match &r {
                Some(Ok(v)) => format!("ok, {} bytes", v.size),
                Some(Err((_, e))) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        let v = volume_result(r)?;
        Ok(pb::ExpandVolumeResponse {
            volume: buffa::MessageField::some(volume_pb(&v)),
            ..Default::default()
        }
        .into())
    }

    async fn delete_volume(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::DeleteVolumeRequest>,
    ) -> ServiceResult<pb::DeleteVolumeResponse> {
        let target = if req.force {
            format!("volume {} (forced)", req.id)
        } else {
            format!("volume {}", req.id)
        };
        let (who, reach) = self.authorize_in(&ctx, "DeleteVolume", &target, true)?;
        let id = parse_volume_id(req.id)?;
        let scope = self.scope(reach).await?;
        self.volume_in(&scope, id, &who, "DeleteVolume", &target)
            .await?;
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::DeleteVolume {
                id,
                force: req.force,
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        let r = rx.recv().await;
        audit(
            &who,
            "DeleteVolume",
            &target,
            &match &r {
                Some(Ok(_)) => "ok, to the trash".into(),
                Some(Err((_, e))) => format!("failed: {e}"),
                None => "failed: map service stopped".into(),
            },
        );
        let v = volume_result(r)?;
        // In the trash, its name is free in its project (D387, D424).
        let owner = hyperstor_s3::names::Owner::Volume(v.id);
        self.release_name(v.tenant, v.project, &v.name, owner).await;
        Ok(pb::DeleteVolumeResponse {
            purge_unix: self.purge_at(v.pool, v.trashed_unix),
            ..Default::default()
        }
        .into())
    }

    async fn list_snapshots(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::ListSnapshotsRequest>,
    ) -> ServiceResult<pb::ListSnapshotsResponse> {
        // Every volume's, as ListVolumes lists the volumes: those in the
        // trash aren't (D54).
        if req.id.is_empty() {
            let (_, reach) = self.authorize_in(&ctx, "ListSnapshots", "every volume", false)?;
            let scope = self.scope(reach).await?;
            let vols = self.volumes_in_pool(hyperstor_map::META_POOL).await?;
            return Ok(pb::ListSnapshotsResponse {
                snapshots: vols
                    .iter()
                    .filter(|v| v.state == crate::VolumeState::Active)
                    .filter(|v| scope.container(v.tenant, v.project))
                    .flat_map(|v| v.snapshots.iter().map(|s| (v.id, s)))
                    .filter(|(_, s)| s.trashed_unix == 0)
                    .map(|(id, s)| snapshot_pb(id, s))
                    .collect(),
                ..Default::default()
            }
            .into());
        }
        let id = parse_volume_id(req.id)?;
        let op = crate::SnapOp::List { id };
        match self
            .snap(
                &ctx,
                "ListSnapshots",
                format!("volume {id:032x}"),
                false,
                op,
            )
            .await?
        {
            crate::SnapDone::Snapshots(v) => Ok(pb::ListSnapshotsResponse {
                snapshots: v.iter().map(|s| snapshot_pb(id, s)).collect(),
                ..Default::default()
            }
            .into()),
            d => Err(unexpected_done(d)),
        }
    }

    async fn create_snapshot(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::CreateSnapshotRequest>,
    ) -> ServiceResult<pb::CreateSnapshotResponse> {
        let id = parse_volume_id(req.id)?;
        if req.once && req.name.is_empty() {
            return Err(with_reason(
                ConnectError::invalid_argument("once needs a name"),
                "invalid_argument",
            ));
        }
        let op = crate::SnapOp::Create {
            id,
            name: req.name.to_string(),
            once: req.once,
        };
        match self
            .snap(
                &ctx,
                "CreateSnapshot",
                format!("volume {id:032x}"),
                true,
                op,
            )
            .await?
        {
            crate::SnapDone::Snapshot(s) => Ok(pb::CreateSnapshotResponse {
                snapshot: Some(snapshot_pb(id, &s)).into(),
                ..Default::default()
            }
            .into()),
            d => Err(unexpected_done(d)),
        }
    }

    async fn delete_snapshot(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::DeleteSnapshotRequest>,
    ) -> ServiceResult<pb::DeleteSnapshotResponse> {
        let id = parse_volume_id(req.id)?;
        let epoch = req.epoch;
        let target = format!("volume {id:032x} snapshot {epoch}");
        let op = crate::SnapOp::Delete { id, epoch };
        let done = self.snap(&ctx, "DeleteSnapshot", target, true, op).await?;
        Ok(pb::DeleteSnapshotResponse {
            purge_unix: self.purge_of(&done),
            ..Default::default()
        }
        .into())
    }

    async fn clone_volume(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::CloneVolumeRequest>,
    ) -> ServiceResult<pb::CloneVolumeResponse> {
        let id = parse_volume_id(req.id)?;
        let new_id = if req.new_id.is_empty() {
            None
        } else {
            Some(parse_volume_id(req.new_id)?)
        };
        let mut target = format!("volume {id:032x} snapshot {}", req.epoch);
        if !req.directory_project.is_empty() {
            target.push_str(&format!(
                " into directory project {:?}",
                req.directory_project
            ));
        }
        // Into another project, maybe another tenant's (D300).
        // Resolved to its tenant once the caller is known (snap).
        let owner = if req.project == 0 {
            None
        } else {
            target.push_str(&format!(" into project {}", req.project));
            Some((0, req.project))
        };
        let op = crate::SnapOp::Clone {
            id,
            epoch: req.epoch,
            name: req.name.to_string(),
            new_id,
            owner,
        };
        let dproj = (!req.directory_project.is_empty())
            .then(|| (req.project, req.directory_project.to_string()));
        match self
            .snap_with(&ctx, "CloneVolume", target, true, op, dproj)
            .await?
        {
            crate::SnapDone::Volume(v) => Ok(pb::CloneVolumeResponse {
                volume: Some(volume_pb(&v)).into(),
                ..Default::default()
            }
            .into()),
            d => Err(unexpected_done(d)),
        }
    }

    async fn rollback_volume(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::RollbackVolumeRequest>,
    ) -> ServiceResult<pb::RollbackVolumeResponse> {
        let id = parse_volume_id(req.id)?;
        let target = format!("volume {id:032x} to snapshot {}", req.epoch);
        let op = crate::SnapOp::Rollback {
            id,
            epoch: req.epoch,
        };
        match self.snap(&ctx, "RollbackVolume", target, true, op).await? {
            crate::SnapDone::Volume(v) => Ok(pb::RollbackVolumeResponse {
                volume: Some(volume_pb(&v)).into(),
                ..Default::default()
            }
            .into()),
            d => Err(unexpected_done(d)),
        }
    }

    async fn flatten_volume(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::FlattenVolumeRequest>,
    ) -> ServiceResult<pb::FlattenVolumeResponse> {
        let id = parse_volume_id(req.id)?;
        let target = format!("volume {id:032x}");
        let (who, reach) = self.authorize_in(&ctx, "FlattenVolume", &target, true)?;
        let scope = self.scope(reach).await?;
        self.volume_in(&scope, id, &who, "FlattenVolume", &target)
            .await?;
        // Checked now, run as an operation (D121): it copies every chunk.
        let v = self.volume_any(id).await?;
        if v.state == crate::VolumeState::Trashed {
            return Err(with_reason(
                ConnectError::not_found(format!("no volume {id:032x}")),
                "not_found",
            ));
        }
        self.not_readonly(&v, &who, "FlattenVolume", &target)
            .await?;
        let op = self
            .start_op(
                &who,
                "FlattenVolume",
                crate::operations::Work::Flatten { volume: id },
                target,
                format!("copying what {} reads through its parents", v.name),
                Some(v.tenant),
            )
            .await?;
        Ok(pb::FlattenVolumeResponse {
            volume: Some(volume_pb(&v)).into(),
            operation: buffa::MessageField::some(op),
            ..Default::default()
        }
        .into())
    }

    async fn copy_volume(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::CopyVolumeRequest>,
    ) -> ServiceResult<pb::CopyVolumeResponse> {
        use crate::VolumeFault as F;
        let id = parse_volume_id(req.id)?;
        let new_id = if req.new_id.is_empty() {
            parse_volume_id(&admin::random_hex(16))?
        } else {
            parse_volume_id(req.new_id)?
        };
        let epoch = (req.epoch != 0).then_some(req.epoch);
        let target = match epoch {
            Some(e) => format!("volume {id:032x} snapshot {e} to pool {}", req.pool),
            None => format!("volume {id:032x} to pool {}", req.pool),
        };
        let (who, reach) = self.authorize_in(&ctx, "CopyVolume", &target, true)?;
        let scope = self.scope(reach).await?;
        self.volume_in(&scope, id, &who, "CopyVolume", &target)
            .await?;
        // Checked now, run as an operation (D214): it copies every block.
        let v = self.active_volume(id).await?;
        self.copy_target(req.pool).await?;
        self.pool_for(&v, req.pool, &who, "CopyVolume", &target)
            .await?;
        let refuse = |f, e: String| volume_result::<()>(Some(Err((f, e))));
        match epoch {
            Some(e) => {
                if !v
                    .snapshots
                    .iter()
                    .any(|s| s.epoch == e && !s.deleting && s.trashed_unix == 0)
                {
                    refuse(F::NotFound, format!("no snapshot at epoch {e}"))?;
                }
            }
            None if v.holder.is_some() => refuse(
                F::Attached,
                format!(
                    "volume {id:032x} is attached: copy one of its snapshots (--epoch), \
                     or detach it"
                ),
            )?,
            None => {}
        }
        if self.volume_any(new_id).await.is_ok() {
            refuse(F::Exists, format!("volume {new_id:032x} exists"))?;
        }
        // The copy is a dataset of the volume's project: its name is
        // unique there, so one named by none is `NAME-copy` (D360, I459).
        let owner = hyperstor_s3::names::Owner::Volume(new_id);
        let name = if req.name.is_empty() {
            self.free_name(v.tenant, v.project, &v.name, "copy", owner)
                .await?
        } else {
            self.claim_name(
                v.tenant,
                v.project,
                req.name,
                owner,
                &who,
                "CopyVolume",
                &target,
            )
            .await?;
            req.name.to_string()
        };
        let claimed = name.clone();
        let op = self
            .start_op(
                &who,
                "CopyVolume",
                crate::operations::Work::Copy {
                    volume: id,
                    epoch,
                    pool: req.pool,
                    new_id,
                    name,
                },
                target,
                format!("copying {} to pool {}", v.name, req.pool),
                Some(v.tenant),
            )
            .await;
        let op = match op {
            Ok(op) => op,
            Err(e) => {
                self.release_name(v.tenant, v.project, &claimed, owner)
                    .await;
                return Err(e);
            }
        };
        Ok(pb::CopyVolumeResponse {
            volume: Some(volume_pb(&v)).into(),
            new_id: format!("{new_id:032x}"),
            operation: buffa::MessageField::some(op),
            ..Default::default()
        }
        .into())
    }

    async fn move_volume(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::MoveVolumeRequest>,
    ) -> ServiceResult<pb::MoveVolumeResponse> {
        use crate::VolumeFault as F;
        let id = parse_volume_id(req.id)?;
        let target = format!("volume {id:032x} to pool {}", req.pool);
        let (who, reach) = self.authorize_in(&ctx, "MoveVolume", &target, true)?;
        let scope = self.scope(reach).await?;
        self.volume_in(&scope, id, &who, "MoveVolume", &target)
            .await?;
        let v = self.active_volume(id).await?;
        self.copy_target(req.pool).await?;
        self.pool_for(&v, req.pool, &who, "MoveVolume", &target)
            .await?;
        let refuse = |f, e: String| volume_result::<()>(Some(Err((f, e))));
        if v.pool == req.pool {
            refuse(
                F::Invalid,
                format!("volume {id:032x} is in pool {} already", v.pool),
            )?;
        }
        if v.holder.is_some() {
            refuse(
                F::Attached,
                format!("volume {id:032x} is attached: detach it first"),
            )?;
        }
        if !v.snapshots.is_empty() {
            refuse(
                F::InUse,
                format!(
                    "volume {id:032x} has snapshots (in the trash too): delete and purge \
                     them first, or copy it instead"
                ),
            )?;
        }
        let op = self
            .start_op(
                &who,
                "MoveVolume",
                crate::operations::Work::Move {
                    volume: id,
                    pool: req.pool,
                },
                target,
                format!("moving {} to pool {}", v.name, req.pool),
                Some(v.tenant),
            )
            .await?;
        Ok(pb::MoveVolumeResponse {
            volume: Some(volume_pb(&v)).into(),
            operation: buffa::MessageField::some(op),
            ..Default::default()
        }
        .into())
    }

    async fn create_group_snapshot(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::CreateGroupSnapshotRequest>,
    ) -> ServiceResult<pb::CreateGroupSnapshotResponse> {
        let ids = req
            .ids
            .iter()
            .map(|i| parse_volume_id(i))
            .collect::<Result<Vec<u128>, _>>()?;
        if ids.is_empty() {
            return Err(with_reason(
                ConnectError::invalid_argument("a group needs at least one volume"),
                "invalid_argument",
            ));
        }
        let target = format!("{} volume(s)", ids.len());
        let op = crate::SnapOp::Group {
            ids,
            name: req.name.to_string(),
        };
        match self
            .snap(&ctx, "CreateGroupSnapshot", target, true, op)
            .await?
        {
            crate::SnapDone::Group(g, members) => Ok(pb::CreateGroupSnapshotResponse {
                group: format!("{g:032x}"),
                members: members
                    .iter()
                    .map(|(id, s)| pb::GroupMember {
                        id: format!("{id:032x}"),
                        snapshot: Some(snapshot_pb(*id, s)).into(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }
            .into()),
            d => Err(unexpected_done(d)),
        }
    }

    async fn delete_group_snapshot(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, pb::DeleteGroupSnapshotRequest>,
    ) -> ServiceResult<pb::DeleteGroupSnapshotResponse> {
        let group = parse_volume_id(req.group)?;
        let op = crate::SnapOp::DeleteGroup { group };
        let done = self
            .snap(
                &ctx,
                "DeleteGroupSnapshot",
                format!("group {group:032x}"),
                true,
                op,
            )
            .await?;
        Ok(pb::DeleteGroupSnapshotResponse {
            purge_unix: self.purge_of(&done),
            ..Default::default()
        }
        .into())
    }
}

fn snapshot_pb(volume: u128, s: &crate::Snapshot) -> pb::Snapshot {
    pb::Snapshot {
        volume: format!("{volume:032x}"),
        taken_unix: s.taken_unix,
        epoch: s.epoch,
        name: s.name.clone(),
        group: if s.group == 0 {
            String::new()
        } else {
            format!("{:032x}", s.group)
        },
        state: if s.deleting { "deleting" } else { "active" }.into(),
        ..Default::default()
    }
}

impl Api {
    /// The volumes of `pool` that aren't in the trash; of pool 0 (`.meta`,
    /// which holds none): every pool's, so a tenant's people, and glidex's
    /// server on their behalf, need not know the pools (D314, I401).
    async fn volumes_in_pool(&self, pool: u32) -> Result<Vec<crate::Volume>, ConnectError> {
        let pools: Vec<u32> = if pool == hyperstor_map::META_POOL {
            let (map, ..) = self.published().await?;
            map.pools
                .keys()
                .copied()
                .filter(|&p| p != hyperstor_map::META_POOL)
                .collect()
        } else {
            vec![pool]
        };
        let mut vols = Vec::new();
        for pool in pools {
            let (reply, rx) = oneshot();
            self.tx
                .send(Admin::ListVolumes {
                    pool,
                    trash: false,
                    reply,
                })
                .map_err(|_| ConnectError::unavailable("map service stopped"))?;
            vols.extend(volume_result(rx.recv().await)?);
        }
        Ok(vols)
    }

    /// The pools now full (D27), each with why, from the leader's view of
    /// the devices' space; none when the leader can't be asked, so a lost
    /// leader doesn't stop creations.
    async fn full_pools(&self) -> BTreeMap<u32, String> {
        full_pools(&self.tx).await
    }

    /// Why a new snapshot or clone of volumes `ids` is refused: one is in
    /// a full pool (D27).
    async fn full_for(&self, ids: &[u128]) -> Option<String> {
        let full = self.full_pools().await;
        if full.is_empty() {
            return None;
        }
        for id in ids {
            if let Ok(v) = self.volume_any(*id).await
                && let Some(why) = full.get(&v.pool)
            {
                return Some(why.clone());
            }
        }
        None
    }

    /// A snapshot operation (10-volumes.md §10.3, §10.4): authorized, run on
    /// the map service's reactor as a client of `.meta`, and audited if
    /// it changes anything.
    /// Volume `id`, refused unless active (not in the trash, not being
    /// deleted).
    async fn active_volume(&self, id: u128) -> Result<crate::Volume, ConnectError> {
        match self.volume_any(id).await? {
            v if v.state == crate::VolumeState::Active => Ok(v),
            _ => Err(with_reason(
                ConnectError::not_found(format!("no volume {id:032x}")),
                "not_found",
            )),
        }
    }

    /// Refuses pool `pool` as the target of a copy or move: unknown,
    /// `.meta`, or past `full` (D27).
    async fn copy_target(&self, pool: u32) -> Result<(), ConnectError> {
        use crate::VolumeFault as F;
        let (map, ..) = self.published().await?;
        if pool == hyperstor_map::META_POOL || !map.pools.contains_key(&pool) {
            return volume_result(Some(Err((F::NotFound, format!("no pool {pool}")))));
        }
        if let Some(why) = self.full_pools().await.remove(&pool) {
            return volume_result(Some(Err((F::Full, why))));
        }
        Ok(())
    }

    /// Volume `id`'s header, whatever its state.
    async fn volume_any(&self, id: u128) -> Result<crate::Volume, ConnectError> {
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::Snapshots {
                op: crate::SnapOp::Get { id },
                reply,
            })
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        match volume_result(rx.recv().await)? {
            crate::SnapDone::Volume(v) => Ok(v),
            d => Err(unexpected_done(d)),
        }
    }

    /// A long operation started for `who` (D120): on the leader only,
    /// audited as `rpc`'s start; its end is audited too.
    async fn start_op(
        &self,
        who: &str,
        rpc: &str,
        work: crate::operations::Work,
        target: String,
        message: String,
        tenant: Option<u32>,
    ) -> Result<pb::Operation, ConnectError> {
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::Leads(reply))
            .map_err(|_| ConnectError::unavailable("map service stopped"))?;
        if let Some(Err(e)) = rx.recv().await {
            return Err(meta_error(e, ConnectError::unavailable, "not_leader"));
        }
        let r = self
            .admin
            .runner
            .create(work, target.clone(), 1, message, who.to_string(), tenant)
            .await;
        audit(
            who,
            rpc,
            &target,
            &match &r {
                Ok((o, true)) => format!("ok, operation {} started", o.meta.id),
                Ok((o, false)) => format!("ok, operation {} already running", o.meta.id),
                Err(e) => format!("failed: {e:?}"),
            },
        );
        match r {
            Ok((o, _)) => Ok(ops::op_pb(&o)),
            Err(e) => Err(self.store_error(e, OPS_BY_LEADER).await),
        }
    }

    async fn snap(
        &self,
        ctx: &RequestContext,
        rpc: &str,
        target: String,
        write: bool,
        op: crate::SnapOp,
    ) -> Result<crate::SnapDone, ConnectError> {
        self.snap_with(ctx, rpc, target, write, op, None).await
    }

    /// [`Api::snap`], a clone naming its project by a glidex directory's id
    /// (`dproj`: the `project` also given, and that id, D311).
    async fn snap_with(
        &self,
        ctx: &RequestContext,
        rpc: &str,
        target: String,
        write: bool,
        op: crate::SnapOp,
        dproj: Option<(u32, String)>,
    ) -> Result<crate::SnapDone, ConnectError> {
        let (who, reach) = self.authorize_in(ctx, rpc, &target, write)?;
        let scope = self.scope(reach).await?;
        let mut op = op;
        if let (Some((given, glidex)), crate::SnapOp::Clone { owner, .. }) = (dproj, &mut op) {
            let tenancy = self.tenancy().await?;
            let p = directory_project(&tenancy, &scope, given, &glidex, &who, rpc, &target)?;
            *owner = Some((0, p));
        }
        if let crate::SnapOp::Clone {
            owner: Some(owner), ..
        } = &mut op
        {
            let tenancy = self.tenancy().await?;
            *owner = project_owner(&tenancy, 0, owner.1, &who, rpc, &target)?;
        }
        match &op {
            crate::SnapOp::Group { ids, .. } => {
                for id in ids {
                    self.volume_in(&scope, *id, &who, rpc, &target).await?;
                }
            }
            crate::SnapOp::DeleteGroup { group } => {
                self.group_in(&scope, *group, &who, rpc, &target).await?
            }
            crate::SnapOp::Clone {
                id,
                owner: Some((tenant, project)),
                ..
            } => {
                self.volume_in(&scope, *id, &who, rpc, &target).await?;
                // The clone's own project must be reached too, and its
                // tenant's realm may use the parent's pool, where the clone
                // stays (D249).
                let tenancy = self.tenancy().await?;
                if !scope.container(*tenant, *project) {
                    return Err(scope.outside(
                        &who,
                        rpc,
                        &target,
                        &format!("project {}", tenancy.project_label(*project)),
                    ));
                }
                let v = self.volume_any(*id).await?;
                let realms = self.realms().await?;
                let realm = realms.realm_of(*tenant);
                if !realms.may_use(realm, v.pool) {
                    let why = format!(
                        "realm {} of tenant {tenant} may not use pool {}",
                        realms.name(realm),
                        v.pool
                    );
                    audit(&who, rpc, &target, &format!("failed: {why}"));
                    return Err(with_reason(
                        ConnectError::failed_precondition(why),
                        "pool_not_in_realm",
                    ));
                }
            }
            crate::SnapOp::List { id }
            | crate::SnapOp::Get { id }
            | crate::SnapOp::Create { id, .. }
            | crate::SnapOp::Delete { id, .. }
            | crate::SnapOp::Clone { id, .. }
            | crate::SnapOp::Rollback { id, .. }
            | crate::SnapOp::Flatten { id }
            | crate::SnapOp::Copy { id, .. }
            | crate::SnapOp::Move { id, .. } => {
                self.volume_in(&scope, *id, &who, rpc, &target).await?
            }
        }
        // Rolling back a read-only volume changes what it reads (D420).
        if let crate::SnapOp::Rollback { id, .. } = &op {
            self.not_readonly(&self.volume_any(*id).await?, &who, rpc, &target)
                .await?;
        }
        // A clone is a dataset of its project: its name is unique there,
        // claimed for the clone's id before it is made and freed if it
        // isn't (D360, D424).
        let mut claimed = None;
        if let crate::SnapOp::Clone {
            id,
            name,
            owner,
            new_id,
            ..
        } = &mut op
        {
            let (tenant, project) = match owner {
                Some(o) => *o,
                None => {
                    let v = self.volume_any(*id).await?;
                    (v.tenant, v.project)
                }
            };
            let clone = *new_id.get_or_insert_with(|| {
                u128::from_be_bytes(admin::random_bytes(16).try_into().unwrap())
            });
            let held = hyperstor_s3::names::Owner::Volume(clone);
            self.claim_name(tenant, project, name, held, &who, rpc, &target)
                .await?;
            claimed = Some((tenant, project, name.clone(), held));
        }
        // Snapshots and clones make more to keep: none in a full pool.
        let full = match &op {
            crate::SnapOp::Create { id, .. } | crate::SnapOp::Clone { id, .. } => {
                self.full_for(&[*id]).await
            }
            crate::SnapOp::Group { ids, .. } => self.full_for(ids).await,
            _ => None,
        };
        let r = match full {
            Some(why) => Some(Err((crate::VolumeFault::Full, why))),
            None => {
                let (reply, rx) = oneshot();
                self.tx
                    .send(Admin::Snapshots { op, reply })
                    .map_err(|_| ConnectError::unavailable("map service stopped"))?;
                rx.recv().await
            }
        };
        if write {
            audit(
                &who,
                rpc,
                &target,
                &match &r {
                    Some(Ok(_)) => "ok".into(),
                    Some(Err((_, e))) => format!("failed: {e}"),
                    None => "failed: map service stopped".into(),
                },
            );
        }
        if let Some((tenant, project, name, owner)) = claimed
            && !matches!(r, Some(Ok(_)))
        {
            self.release_name(tenant, project, &name, owner).await;
        }
        volume_result(r)
    }
}

impl Api {
    /// When the last of what a delete trashed is purged.
    fn purge_of(&self, d: &crate::SnapDone) -> u64 {
        match d {
            crate::SnapDone::Trashed(v) => v
                .iter()
                .map(|(pool, _, s)| self.purge_at(*pool, s.trashed_unix))
                .max()
                .unwrap_or(0),
            _ => 0,
        }
    }
}

fn unexpected_done(d: crate::SnapDone) -> ConnectError {
    ConnectError::internal(format!("unexpected result {d:?}"))
}

fn parse_volume_id(s: &str) -> Result<u128, ConnectError> {
    if s.len() > 32 {
        return Err(ConnectError::invalid_argument(format!(
            "{s}: not a volume id"
        )));
    }
    u128::from_str_radix(s, 16)
        .map_err(|_| ConnectError::invalid_argument(format!("{s}: not a volume id")))
}

/// The (tenant, project) a creation naming `tenant` and `project` lands
/// in (D300): a project names its tenant, and naming both they must
/// agree; a moving project takes nothing new (D303). With no project, the
/// tenant's default project, when it has a record; else none (0).
/// The project a call names: `project`, or the one linked to glidex
/// directory project `glidex` among those `scope` reaches (D311, I397);
/// both named is refused. A directory's project ids are its own, so two
/// directories' may be the same: an unbound caller reaching both is
/// asked for hyperstor's id instead (`ambiguous_project`).
fn directory_project(
    tenancy: &crate::tenancy::Tenancy,
    scope: &realms::Scope,
    project: u32,
    glidex: &str,
    who: &str,
    op: &str,
    target: &str,
) -> Result<u32, ConnectError> {
    if glidex.is_empty() {
        return Ok(project);
    }
    let fail = |e: ConnectError| {
        refused(who, op, target, &e);
        e
    };
    if project != 0 {
        return Err(fail(with_reason(
            ConnectError::invalid_argument("name a project or a directory's project, not both"),
            "invalid_argument",
        )));
    }
    let found: Vec<u32> = tenancy
        .projects
        .iter()
        .filter(|p| p.glidex_id == glidex && scope.container(p.tenant, p.id))
        .map(|p| p.id)
        .collect();
    match found[..] {
        [one] => Ok(one),
        [] => Err(fail(with_reason(
            ConnectError::not_found(format!(
                "no project linked to directory project {glidex:?} that this call reaches"
            )),
            "not_found",
        ))),
        _ => Err(fail(with_reason(
            ConnectError::invalid_argument(format!(
                "directory project {glidex:?} is linked in several directories: name hyperstor's project id"
            )),
            "ambiguous_project",
        ))),
    }
}

fn project_owner(
    tenancy: &crate::tenancy::Tenancy,
    tenant: u32,
    project: u32,
    who: &str,
    op: &str,
    target: &str,
) -> Result<(u32, u32), ConnectError> {
    let fail = |e: ConnectError| {
        refused(who, op, target, &e);
        e
    };
    if project == 0 {
        return Ok((tenant, tenancy.project_of(tenant, 0)));
    }
    let Some(p) = tenancy.project(project) else {
        return Err(fail(with_reason(
            ConnectError::not_found(format!("no project {project}")),
            "not_found",
        )));
    };
    if tenant != 0 && tenant != p.tenant {
        return Err(fail(with_reason(
            ConnectError::invalid_argument(format!(
                "project {} is tenant {}'s, not tenant {tenant}'s",
                tenancy.project_label(project),
                p.tenant
            )),
            "invalid_argument",
        )));
    }
    if p.state == crate::tenancy::ProjectState::Moving {
        return Err(fail(with_reason(
            ConnectError::failed_precondition(format!(
                "project {} is moving to another tenant: try again once it has",
                tenancy.project_label(project)
            )),
            "project_moving",
        )));
    }
    Ok((p.tenant, p.id))
}

fn volume_pb(v: &crate::Volume) -> pb::Volume {
    pb::Volume {
        id: format!("{:032x}", v.id),
        pool: v.pool,
        size: v.size,
        name: v.name.clone(),
        state: match v.state {
            crate::VolumeState::Active => "active",
            crate::VolumeState::Deleting => "deleting",
            crate::VolumeState::Trashed => "trashed",
        }
        .into(),
        version: v.version,
        attached_by: v.holder.map(|h| format!("{h:016x}")).unwrap_or_default(),
        tenant: v.tenant,
        project: v.project,
        ..Default::default()
    }
}

fn volume_result<T>(r: Option<Result<T, (crate::VolumeFault, String)>>) -> Result<T, ConnectError> {
    use crate::VolumeFault as F;
    match r {
        Some(Ok(v)) => Ok(v),
        Some(Err((F::NotFound, e))) => Err(with_reason(ConnectError::not_found(e), "not_found")),
        Some(Err((F::Exists, e))) => Err(with_reason(
            ConnectError::already_exists(e),
            "already_exists",
        )),
        Some(Err((F::Invalid, e))) => Err(with_reason(
            ConnectError::invalid_argument(e),
            "invalid_argument",
        )),
        Some(Err((F::Attached, e))) => Err(with_reason(
            ConnectError::failed_precondition(e),
            "attached",
        )),
        Some(Err((F::InUse, e))) => {
            Err(with_reason(ConnectError::failed_precondition(e), "in_use"))
        }
        Some(Err((F::Unavailable, e))) => {
            Err(with_reason(ConnectError::unavailable(e), "unavailable"))
        }
        Some(Err((F::Full, e))) => Err(with_reason(
            ConnectError::resource_exhausted(e),
            "pool_full",
        )),
        None => Err(ConnectError::unavailable("map service stopped")),
    }
}

/// TLS for the API: the server's chain and key, the root clients must
/// chain to, and the cluster id their certificates must name.
pub struct Tls {
    pub config: connectrpc::rustls::ServerConfig,
    pub cluster: String,
    /// The root's certificate, PEM: what joining hosts are given.
    pub root: String,
}

/// Reads `DIR/api.crt` (chain), `DIR/api.key` and `DIR/root.crt`. Clients
/// may connect without a certificate, for the join; every other call
/// needs one.
pub fn tls_from_dir(dir: &std::path::Path, cluster: u128) -> Result<Tls, String> {
    let read = |f: &str| {
        std::fs::read_to_string(dir.join(f)).map_err(|e| format!("{}: {e}", dir.join(f).display()))
    };
    let root = read("root.crt")?;
    Ok(Tls {
        config: hyperstor_pki::api_server_config(&read("api.crt")?, &read("api.key")?, &root)?,
        cluster: cluster.to_string(),
        root,
    })
}

/// Serves the cluster API on `listener`, and on each of `more` too (D455),
/// from a new thread with its own single-threaded tokio runtime, over TLS when `tls` is given, and on
/// the local socket `unix` if given. `map_address` is reported to clients
/// as where the map service listens. With `signing`, this member signs
/// joins and renewals (§23.4.2). Long operations are kept in `store`
/// (D120), else in memory; the leader runs the trash's purger (D54) every
/// `trash_scan`.
#[allow(clippy::too_many_arguments)]
pub fn spawn(
    listener: std::net::TcpListener,
    more: Vec<std::net::TcpListener>,
    unix: Option<std::os::unix::net::UnixListener>,
    tx: Sender<Admin>,
    map_address: SocketAddr,
    tls: Option<Tls>,
    signing: Option<Signing>,
    store: Option<Arc<crate::store::Db>>,
    trash_scan: std::time::Duration,
) -> std::thread::JoinHandle<()> {
    std::thread::Builder::new()
        .name("hyperstor-api".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("tokio runtime");
            rt.block_on(async move {
                listener.set_nonblocking(true).expect("nonblocking");
                let listener = tokio::net::TcpListener::from_std(listener).expect("listener");
                let api_address = listener
                    .local_addr()
                    .map(|a| a.to_string())
                    .unwrap_or_default();
                let (config, cluster, root) = match tls {
                    Some(t) => (Some(Arc::new(t.config)), Some(t.cluster), Some(t.root)),
                    None => (None, None, None),
                };
                let settings = store
                    .clone()
                    .map(|db| Arc::new(crate::settings::Settings::new(db)));
                let store_for_ops = store.clone();
                // The API others reach this member at: on every address,
                // the map's host.
                let advertised = listener.local_addr().ok().map(|mut a| {
                    if a.ip().is_unspecified() {
                        a.set_ip(map_address.ip());
                    }
                    (map_address.to_string(), a.to_string())
                });
                let runner = ops::Runner::new(
                    tx.clone(),
                    Arc::new(match store {
                        Some(db) => crate::operations::Ops::replicated(db),
                        None => crate::operations::Ops::in_memory(),
                    }),
                    settings,
                    advertised,
                    store_for_ops,
                );
                tokio::spawn(runner.clone().upkeep(trash_scan));
                let api = Arc::new(Api {
                    tx,
                    map_address: map_address.to_string(),
                    cluster,
                    buckets: Default::default(),
                    admin: admin::State::new(signing, root, api_address, runner),
                    replays: Default::default(),
                });
                let router = ClusterServiceExt::register(api.clone(), connectrpc::Router::new());
                let router = hyperstor_api::TrashServiceExt::register(api.clone(), router);
                let router = hyperstor_api::AuditServiceExt::register(api.clone(), router);
                let router = s3::register(api.clone(), router);
                let router = realms::register(api.clone(), router);
                let router = tenants::register(api.clone(), router);
                let router = datasets::register(api.clone(), router);
                tokio::spawn(api.clone().readonly_upkeep());
                tokio::spawn(api.clone().quota_upkeep());
                tokio::spawn(api.clone().names_upkeep());
                let router = trust::register(api.clone(), router);
                let router = admin::register(api.clone(), router);
                let service = connectrpc::ConnectRpcService::new(router);
                if let Some(u) = unix {
                    u.set_nonblocking(true).expect("nonblocking");
                    let u = tokio::net::UnixListener::from_std(u).expect("unix listener");
                    tokio::spawn(serve_local(u, service.clone()));
                }
                // The same API on each further address (D455): another
                // network's clients reach it there.
                for l in more {
                    l.set_nonblocking(true).expect("nonblocking");
                    let l = tokio::net::TcpListener::from_std(l).expect("listener");
                    tokio::spawn(metrics::serve(
                        l,
                        config.clone(),
                        service.clone(),
                        api.clone(),
                    ));
                }
                // The RPCs and `GET /metrics` (D234) on the one port.
                metrics::serve(listener, config, service, api).await
            })
        })
        .expect("spawn the API thread")
}

/// The pools now full (D27), from the published map and the leader's
/// view of device space; none when either is missing.
async fn full_pools(tx: &Sender<Admin>) -> BTreeMap<u32, String> {
    let (reply, rx) = oneshot();
    if tx.send(Admin::Published(reply)).is_err() {
        return BTreeMap::new();
    }
    let Some((map, ..)) = rx.recv().await else {
        return BTreeMap::new();
    };
    let (reply, rx) = oneshot();
    if tx.send(Admin::LeaderView(reply)).is_err() {
        return BTreeMap::new();
    }
    match rx.recv().await.flatten() {
        Some(v) => crate::fullness::full_pools(&map, &v.space),
        None => BTreeMap::new(),
    }
}

/// The local socket: each connection served over HTTP/1 or h2c, every
/// request tagged with the caller's credentials from the kernel.
async fn serve_local(listener: tokio::net::UnixListener, service: connectrpc::ConnectRpcService) {
    use tower::Service;
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        let Some(peer) = LocalPeer::of(&stream) else {
            continue;
        };
        let service = service.clone();
        tokio::spawn(async move {
            let svc =
                hyper::service::service_fn(move |mut req: http::Request<hyper::body::Incoming>| {
                    req.extensions_mut().insert(peer.clone());
                    let mut s = service.clone();
                    async move { s.call(req).await }
                });
            let _ =
                hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new())
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), svc)
                    .await;
        });
    }
}

/// An orchestrator's certificate name, if the caller is one (D205).
fn orchestrator_of(ctx: &RequestContext) -> Option<String> {
    let id = ctx
        .peer_certs()
        .and_then(|c| c.first())
        .and_then(|leaf| hyperstor_pki::identity_of(leaf))?;
    (id.role == hyperstor_pki::Role::Orchestrator).then_some(id.id)
}

/// The holder a claim is kept under: an orchestrator's own name before
/// the one it gives, so no orchestrator renews or ends another's claim;
/// as given for `admin` and `mgmt`.
fn holder_of(ctx: &RequestContext, holder: &str) -> String {
    match orchestrator_of(ctx) {
        Some(id) => format!("{id}: {holder}"),
        None => holder.to_string(),
    }
}

/// A claim's time to live: 10 s to an hour.
fn claim_ttl(secs: u32) -> Result<std::time::Duration, ConnectError> {
    if !(10..=3600).contains(&secs) {
        return Err(admin::invalid(
            format!("ttl_secs {secs}: a claim lives 10 to 3600 s"),
            "invalid_argument",
        ));
    }
    Ok(std::time::Duration::from_secs(u64::from(secs)))
}

fn claim_pb(
    node: u32,
    name: &str,
    holder: &str,
    exclusive: bool,
    expires_ms: u64,
) -> pb::PortClaim {
    pb::PortClaim {
        node,
        name: name.into(),
        holder: holder.into(),
        exclusive,
        expires_ms,
        ..Default::default()
    }
}

/// An audit outcome for a map change answered with its epoch.
fn outcome(r: &Option<Result<u64, String>>) -> String {
    match r {
        Some(Ok(epoch)) => format!("ok, map epoch {epoch}"),
        Some(Err(e)) => format!("failed: {e}"),
        None => "failed: map service stopped".into(),
    }
}

/// A port call's error as the API gives it.
fn port_error(e: String) -> ConnectError {
    if e.starts_with("no node") || e.contains("has no claim") {
        meta_error(e, ConnectError::not_found, "not_found")
    } else if e.contains("is claimed by") {
        meta_error(e, ConnectError::failed_precondition, "claimed")
    } else {
        meta_error(e, ConnectError::invalid_argument, "invalid_argument")
    }
}

/// The ports for `ListPorts`: every one its node reported recently, and
/// those the map has that it didn't (D237), in order, `node` only if given.
fn ports_pb(
    seen: &BTreeMap<String, crate::fabric::Seen>,
    map: &ClusterMap,
    node: Option<u32>,
) -> Vec<pb::Port> {
    let mut ids: Vec<&String> = seen.keys().chain(map.ports.keys()).collect();
    ids.sort_by_key(|id| {
        let (n, d) = id.split_once('/').unwrap_or(("", id));
        (n.parse::<u32>().unwrap_or(u32::MAX), d.to_string())
    });
    ids.dedup();
    ids.into_iter()
        .filter_map(|id| {
            let (n, name) = id.split_once('/')?;
            let n: u32 = n.parse().ok()?;
            if node.is_some_and(|x| x != n) {
                return None;
            }
            let s = seen.get(id);
            let p = map.ports.get(id);
            let (tx, rx) = s.and_then(|s| s.rates).unwrap_or((0.0, 0.0));
            Some(pb::Port {
                node: n,
                name: name.into(),
                role: map.port_role(id).name().into(),
                role_set: p.is_some_and(|p| p.role.is_some()),
                reported: s.is_some(),
                up: s.is_some_and(|s| s.sample.up),
                speed_mbps: s.map_or(0, |s| s.sample.speed_mbps),
                addresses: s
                    .map(|s| s.sample.addrs.clone())
                    .or_else(|| p.map(|p| p.addrs.clone()))
                    .unwrap_or_default()
                    .iter()
                    .map(|a| a.to_string())
                    .collect(),
                tx_bytes_per_sec: tx as u64,
                rx_bytes_per_sec: rx as u64,
                other_bytes_per_sec: s.and_then(|s| s.other).unwrap_or(0.0) as u64,
                lent: p.is_some_and(|p| p.lent),
                revoking_until_ms: p.and_then(|p| p.revoking).unwrap_or(0),
                weight_mbs: p.map_or(0, |p| p.weight_mbs),
                ..Default::default()
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    /// A byte per PG in PG order, sent again only when the map's epoch
    /// moves (D154), and in agreement with the counts.
    #[test]
    fn usage_levels_are_a_share_of_the_fullest() {
        // The pilot's spread (19 to 82 MiB) uses most of the range.
        let (l, max) = super::usage_levels(&[
            None,
            Some(0),
            Some(82 << 20),
            Some(41 << 20),
            Some(19 << 20),
        ]);
        assert_eq!(max, 82 << 20);
        assert_eq!(l, [0, 1, 255, 128, 60]);
        // Nothing written anywhere: every reported PG at the lowest level.
        assert_eq!(super::usage_levels(&[Some(0), None]).0, [1, 0]);
    }

    #[test]
    fn pg_grid_follows_the_epoch() {
        let mut m = crate::parse_cluster(
            "cluster 5\nnode 0 rack 0 127.0.0.1:9100\nnode 1 rack 0 127.0.0.1:9101\n\
             pool 1 vol replicated size 2 min 2 pgs 4 domain host\n",
        )
        .unwrap();
        let g = super::pg_grid(&m, 1, 0).unwrap();
        assert!(!g.unchanged);
        assert_eq!((g.epoch, g.states), (m.epoch, vec![1; 4]));
        let g = super::pg_grid(&m, 1, m.epoch).unwrap();
        assert!(g.unchanged && g.states.is_empty());
        let pg = m.pgs.get_mut(&(1, 2)).unwrap();
        pg.acting.truncate(1);
        m.epoch += 1;
        let g = super::pg_grid(&m, 1, m.epoch - 1).unwrap();
        assert_eq!(g.states, [1, 1, 4, 1]);
        let s = super::status(
            &m,
            None,
            &Default::default(),
            &Default::default(),
            "127.0.0.1:8849",
        );
        let pool = s.pools.iter().find(|p| p.id == 1).unwrap();
        assert_eq!((pool.pgs.clean, pool.pgs.inactive), (3, 1));
        assert!(super::pg_grid(&m, 7, 0).is_err());
    }

    /// Pools' usable space from their devices' reports (D156): divided by
    /// redundancy, only the devices placement may use, and none until
    /// each of those has reported.
    #[test]
    fn pool_space_from_device_reports() {
        let mut m = crate::parse_cluster(
            "cluster 5\nnode 0 rack 0 127.0.0.1:9100\nnode 1 rack 0 127.0.0.1:9101\n\
             node 2 rack 0 127.0.0.1:9102\n\
             pool 1 vol replicated size 2 min 1 pgs 4 domain host\n\
             pool 2 wide ec2+1 pgs 4 domain host\n\
             pool 3 slow replicated size 2 min 1 pgs 4 domain host class hdd\n",
        )
        .unwrap();
        let devices: Vec<u32> = m.devices.keys().copied().collect();
        assert_eq!(devices.len(), 3);
        let status = |m: &crate::ClusterMap, space: &crate::DeviceSpace| {
            let mut s = super::status(
                m,
                None,
                &Default::default(),
                &Default::default(),
                "127.0.0.1:8849",
            );
            super::pool_space(&mut s, m, space);
            s
        };
        let pool = |s: &super::pb::GetStatusResponse, id: u32| {
            let p = s.pools.iter().find(|p| p.id == id).unwrap();
            (p.total_bytes, p.free_bytes)
        };
        let mut space: crate::DeviceSpace = devices.iter().map(|d| (*d, (1200, 600))).collect();
        let s = status(&m, &space);
        assert_eq!(pool(&s, 1), (Some(1800), Some(900)));
        assert_eq!(pool(&s, 2), (Some(2400), Some(1200)));
        // No hdd devices: nothing to report.
        assert_eq!(pool(&s, 3), (None, None));
        // Each device with its own report, raw.
        let device = |s: &super::pb::GetStatusResponse, id: u32| {
            let d = s
                .nodes
                .iter()
                .flat_map(|n| &n.devices)
                .find(|d| d.id == id)
                .unwrap();
            (d.total_bytes, d.free_bytes)
        };
        assert_eq!(device(&s, devices[2]), (Some(1200), Some(600)));
        // A device not heard from leaves its pools without.
        space.remove(&devices[2]);
        let s = status(&m, &space);
        assert_eq!(pool(&s, 1), (None, None));
        assert_eq!(device(&s, devices[2]), (None, None));
        assert_eq!(device(&s, devices[0]), (Some(1200), Some(600)));
        // Out of placement, it no longer counts.
        m.devices.get_mut(&devices[2]).unwrap().up_in = false;
        assert_eq!(pool(&status(&m, &space), 1), (Some(1200), Some(600)));
    }

    /// D589: a pool's dedup backlog is the sum of what the devices that
    /// lead its PGs said, with the slowest device's time and the earliest
    /// start; absent while one of them hasn't said, or dedup is off.
    #[test]
    fn a_pools_dedup_backlog_sums_its_leading_devices() {
        use hyperstor_proto::PoolBacklog;
        let mut m = crate::parse_cluster(
            "cluster 5\nnode 0 rack 0 127.0.0.1:9100\nnode 1 rack 1 127.0.0.1:9101\n\
             node 2 rack 1 127.0.0.1:9102\n\
             pool 1 vol replicated size 3 min 2 pgs 64 domain host\n",
        )
        .unwrap();
        let of = |m: &crate::ClusterMap, b: &[(u32, PoolBacklog)]| {
            let none = Default::default();
            let mut s = super::status(m, None, &none, &Default::default(), "");
            super::dedup_backlog(&mut s, m, b, 10_000);
            let p = s.pools.iter().find(|p| p.id == 1).unwrap();
            (
                p.dedup_backlog_bytes,
                p.dedup_backlog_rate,
                p.dedup_backlog_secs,
                p.dedup_backlog_since,
            )
        };
        let b = |bytes, rate, since_secs| PoolBacklog {
            pool: 1,
            bytes,
            rate,
            since_secs,
        };
        let d: Vec<u32> = m.devices.keys().copied().collect();
        let all = [
            (d[0], b(1000, 10, 50)),
            (d[1], b(900, 3, 700)),
            (d[2], b(0, 99, 0)),
        ];
        let none = (None, None, None, None);
        assert_eq!(of(&m, &all), none, "dedup is off");
        m.pools.get_mut(&1).unwrap().dedup = Some(crate::DedupSettings {
            cold_after: 60,
            every_hours: 24,
            rate_mib: 64,
        });
        assert_eq!(
            of(&m, &all),
            (Some(1900), Some(13), Some(300), Some(9300)),
            "the one that is done counts for nothing"
        );
        assert_eq!(of(&m, &all[..2]), none, "one leads PGs and hasn't said");
        let done = d.iter().map(|d| (*d, b(0, 5, 0))).collect::<Vec<_>>();
        assert_eq!(of(&m, &done), (Some(0), None, None, None));
    }

    /// D159: no failure domain counts for more than one shard of each PG,
    /// so the smallest of as many hosts as copies bounds the pool.
    #[test]
    fn pool_space_under_the_domain_rule() {
        use super::per_shard;
        assert_eq!(per_shard(vec![10, 10, 10], 3), 10);
        assert_eq!(per_shard(vec![10, 10, 1], 3), 1);
        assert_eq!(per_shard(vec![10, 10, 1], 2), 10);
        assert_eq!(per_shard(vec![30, 10, 10, 10], 3), 15);
        assert_eq!(per_shard(vec![12, 10, 10, 10], 3), 14);
        // Fewer domains than shards: one shard in each.
        assert_eq!(per_shard(vec![10, 4], 3), 4);
        assert_eq!(per_shard(vec![], 3), 0);
        // Two devices on host 0, one each on hosts 1 and 2; 3 copies by
        // host: host 0's two devices hold one copy, so hosts 1 and 2
        // bound the pool. By device, all four count.
        let m = crate::parse_cluster(
            "cluster 5\nnode 0 rack 0 127.0.0.1:9100 127.0.0.1:9103\n\
             node 1 rack 1 127.0.0.1:9101\nnode 2 rack 1 127.0.0.1:9102\n\
             pool 1 vol replicated size 3 min 2 pgs 8 domain host\n\
             pool 2 any replicated size 3 min 2 pgs 8 domain device\n\
             pool 3 wide ec2+1 pgs 8 domain host\n\
             pool 4 racks replicated size 2 min 1 pgs 8 domain rack\n",
        )
        .unwrap();
        let space: crate::DeviceSpace = m.devices.keys().map(|d| (*d, (1000, 400))).collect();
        let mut s = super::status(
            &m,
            None,
            &Default::default(),
            &Default::default(),
            "127.0.0.1:8849",
        );
        super::pool_space(&mut s, &m, &space);
        let pool = |id: u32| {
            let p = s.pools.iter().find(|p| p.id == id).unwrap();
            (p.total_bytes, p.free_bytes)
        };
        assert_eq!(pool(1), (Some(1000), Some(400)));
        assert_eq!(pool(2), (Some(1333), Some(533)));
        assert_eq!(pool(3), (Some(2000), Some(800)));
        // Rack 0 holds 2000, rack 1 2000: two copies, 2000.
        assert_eq!(pool(4), (Some(2000), Some(800)));
    }

    /// D27, D182: each device's fullness, each pool's (its fullest
    /// device's), a health reason per device past a threshold, and the
    /// full pools a creation is refused in.
    #[test]
    fn fullness_of_devices_and_pools() {
        let m = crate::parse_cluster(
            "cluster 5\nnode 0 rack 0 127.0.0.1:9100\nnode 1 rack 0 127.0.0.1:9101\n\
             node 2 rack 0 127.0.0.1:9102\n\
             pool 1 vol replicated size 2 min 1 pgs 8 domain host\n",
        )
        .unwrap();
        let status = |space: &crate::DeviceSpace| {
            let mut s = super::status(
                &m,
                None,
                &Default::default(),
                &Default::default(),
                "127.0.0.1:8849",
            );
            super::fullness(&mut s, &m, space);
            s
        };
        let mut space: crate::DeviceSpace = m.devices.keys().map(|d| (*d, (1000, 900))).collect();
        let s = status(&space);
        assert_eq!(s.health, super::pb::Health::HEALTH_OK);
        let pool = |s: &super::pb::GetStatusResponse| {
            let p = s.pools.iter().find(|p| p.id == 1).unwrap();
            (p.fullness.clone(), p.fullest_device)
        };
        assert_eq!(pool(&s), ("ok".into(), None));
        let ids: Vec<u32> = m.devices.keys().copied().collect();
        space.insert(ids[1], (1000, 120));
        let s = status(&space);
        assert_eq!(s.health, super::pb::Health::HEALTH_WARN);
        assert_eq!(pool(&s), ("nearfull".into(), Some(ids[1])));
        assert!(s.reasons.iter().any(|r| {
            r.text
                .starts_with(&format!("device {} nearfull: 88.0% used", ids[1]))
        }));
        space.insert(ids[1], (1000, 95));
        space.insert(ids[2], (1000, 30));
        let s = status(&space);
        assert_eq!(s.health, super::pb::Health::HEALTH_ERROR);
        assert_eq!(pool(&s), ("full".into(), Some(ids[2])));
        let dev = |id: u32| {
            s.nodes
                .iter()
                .flat_map(|n| n.devices.iter())
                .find(|d| d.id == id)
                .unwrap()
                .fullness
                .clone()
        };
        assert_eq!(
            (dev(ids[0]), dev(ids[1]), dev(ids[2])),
            ("ok".into(), "backfillfull".into(), "full".into())
        );
        let full = crate::fullness::full_pools(&m, &space);
        assert!(
            full[&1].starts_with(&format!("pool 1 is full: device {} is 97.0% used", ids[2])),
            "{full:?}"
        );
        assert!(full.contains_key(&0), ".meta shares the devices: {full:?}");
        // A device not heard from: the pool's fullness isn't known.
        space.remove(&ids[0]);
        assert_eq!(pool(&status(&space)), (String::new(), None));
    }

    /// D518: holds older than a day are one warning, naming them.
    #[test]
    fn holds_older_than_a_day_are_a_warning() {
        let mut s = super::pb::GetStatusResponse {
            health: super::pb::Health::HEALTH_OK.into(),
            ..Default::default()
        };
        super::old_holds(&mut s, &[]);
        assert_eq!(s.health, super::pb::Health::HEALTH_OK);
        assert!(s.reasons.is_empty());
        super::old_holds(&mut s, &[("fs/1/3".into(), 1), ("op/x".into(), 2)]);
        assert_eq!(s.health, super::pb::Health::HEALTH_WARN);
        assert_eq!(
            s.reasons[0].text,
            "2 key-value hold(s) older than a day keep old versions of every transactional table: fs/1/3, op/x (hsctl kv holds)"
        );
        s.health = super::pb::Health::HEALTH_ERROR.into();
        super::old_holds(&mut s, &[("op/x".into(), 2)]);
        assert_eq!(s.health, super::pb::Health::HEALTH_ERROR, "never lowered");
    }

    /// D227, D228: a pool's scrub from its PGs' records, and health's
    /// scrub checks in the status.
    /// A drive that isn't answering is a warning, named by device, and
    /// doesn't lower an error (#369).
    #[test]
    fn a_drive_not_answering_is_a_warning() {
        let mut s = super::pb::GetStatusResponse {
            health: super::pb::Health::HEALTH_OK.into(),
            ..Default::default()
        };
        super::drives(&mut s, &[]);
        assert_eq!(s.health, super::pb::Health::HEALTH_OK);
        assert!(s.reasons.is_empty());
        super::drives(&mut s, &[(2, "controller resetting: not read".into())]);
        assert_eq!(s.health, super::pb::Health::HEALTH_WARN);
        assert_eq!(
            s.reasons[0].text,
            "device 2's drive isn't answering (controller resetting: not read)"
        );
        assert_eq!(s.reasons[0].level, super::pb::Health::HEALTH_WARN);
        s.health = super::pb::Health::HEALTH_ERROR.into();
        super::drives(&mut s, &[(3, "x: not read".into())]);
        assert_eq!(s.health, super::pb::Health::HEALTH_ERROR);
        assert_eq!(s.reasons.len(), 2);
    }

    #[test]
    fn scrub_status_and_health_from_the_records() {
        use crate::scrubs::{PgScrubs, Records, Summary};
        let m = crate::parse_cluster(
            "cluster 5\nnode 0 rack 0 127.0.0.1:9100\nnode 1 rack 0 127.0.0.1:9101\n\
             pool 1 vol replicated size 2 min 1 pgs 4 domain host\n",
        )
        .unwrap();
        let day = 86_400;
        let now = 100 * day;
        let mut records = Records::new();
        for g in 0..4 {
            let mut r = PgScrubs::new(now - 30 * day);
            r.note(
                Summary {
                    at: now - 3600,
                    compared: 10,
                    ..Default::default()
                },
                false,
            );
            r.note(
                Summary {
                    at: now - 3 * day,
                    compared: 10,
                    holes_repaired: 1,
                    ..Default::default()
                },
                true,
            );
            records.insert((1, g), r);
        }
        // PG 2: no light scrub in 3 days. PG 3: damaged, no good copy.
        records.get_mut(&(1, 2)).unwrap().light = None;
        records.get_mut(&(1, 3)).unwrap().note(
            Summary {
                at: now - 60,
                damaged: 2,
                unresolved: 2,
                ..Default::default()
            },
            false,
        );
        let pool = &m.pools[&1];
        let p = super::pool_scrub(&m, pool, &records, now);
        assert_eq!(p.pg_count, 4);
        assert_eq!(p.oldest_light_secs, 3 * day);
        assert_eq!(p.oldest_deep_secs, 3 * day);
        assert_eq!(
            (p.overdue, p.overdue_pgs.clone()),
            (1, vec!["1.2".to_string()])
        );
        assert_eq!((p.damaged, p.inconsistent, p.unchecked), (1, 1, 0));
        let w = p.week.as_option().unwrap();
        assert_eq!((w.scrubs, w.compared, w.holes_repaired), (7, 60, 4));
        let pg = super::pg_scrubs_pb(pool, 2, &records[&(1, 2)], now);
        assert_eq!(pg.overdue, "light");
        assert!(pg.light.as_option().is_none() && pg.deep.as_option().is_some());

        let mut s = super::status(
            &m,
            None,
            &Default::default(),
            &Default::default(),
            "127.0.0.1:8849",
        );
        super::scrub_health(&mut s, &m, &records, now);
        assert_eq!(s.health, super::pb::Health::HEALTH_ERROR);
        let texts: Vec<&str> = s.reasons.iter().map(|r| r.text.as_str()).collect();
        assert!(
            texts.contains(&"pool vol: 1 PG(s) damaged, with no good copy to repair from: 1.3")
                && texts.contains(&"pool vol: scrub overdue on 1 PG(s): 1.2"),
            "{texts:?}"
        );
        // Each names its pool and PGs, for the UI's links.
        let overdue = s
            .reasons
            .iter()
            .find(|r| r.text.contains("overdue"))
            .unwrap();
        assert_eq!((overdue.pool, overdue.pgs.as_slice()), (Some(1), &[2][..]));
    }

    #[test]
    fn status_carries_health_and_pools() {
        let m = crate::parse_cluster(
            "cluster 5\nnode 0 rack 0 127.0.0.1:9100\nnode 1 rack 0 127.0.0.1:9101\n\
             pool 1 vol replicated size 2 min 1 pgs 4 domain host\n",
        )
        .unwrap();
        let s = super::status(
            &m,
            None,
            &Default::default(),
            &Default::default(),
            "127.0.0.1:8849",
        );
        assert_eq!(s.cluster_id, "5");
        assert_eq!(s.health, super::pb::Health::HEALTH_OK);
        assert_eq!(s.nodes.len(), 2);
        let pool = s.pools.iter().find(|p| p.id == 1).unwrap();
        assert_eq!(pool.pgs.clean, 4);
        assert_eq!(pool.kind, "replicated");
        assert_eq!(s.map_address, "127.0.0.1:8849");
        // Node 1 not heard from since start: warn, though the map says up.
        let heard = [(0, std::time::Duration::from_millis(40))].into();
        let s = super::status(
            &m,
            Some(&heard),
            &Default::default(),
            &Default::default(),
            "127.0.0.1:8849",
        );
        assert_eq!(s.health, super::pb::Health::HEALTH_WARN);
        assert!(
            s.reasons[0]
                .text
                .contains("not heard from since the map service started: 1")
        );
        assert_eq!(s.nodes[0].last_heard_ms, Some(40));
        assert_eq!(s.nodes[1].last_heard_ms, None);
        // Host names, once nodes report them (D348).
        assert_eq!(s.nodes[0].host, "");
        let mut named = m.clone();
        named.host_names.insert(s.nodes[1].id, "storage-b".into());
        let n = super::status(
            &named,
            Some(&heard),
            &Default::default(),
            &Default::default(),
            "127.0.0.1:8849",
        );
        assert_eq!(
            (n.nodes[0].host.as_str(), n.nodes[1].host.as_str()),
            ("", "storage-b")
        );
        // A follower hears no heartbeats: no warning for that, a note
        // naming the leader, and no time heard.
        let empty = Default::default();
        let s = super::status_for(
            &m,
            &empty,
            &Default::default(),
            &Default::default(),
            "127.0.0.1:8849",
            Err("this map service member isn't the leader; the leader is 127.0.0.1:9849".into()),
        );
        assert_eq!(s.health, super::pb::Health::HEALTH_OK);
        assert_eq!(s.reasons.len(), 1);
        assert!(s.reasons[0].text.contains("the leader is 127.0.0.1:9849"));
        assert_eq!(s.nodes[0].last_heard_ms, None);
        // One that knows no leader warns: nothing can change the map.
        let s = super::status_for(
            &m,
            &empty,
            &Default::default(),
            &Default::default(),
            "127.0.0.1:8849",
            Err(crate::NO_LEADER.into()),
        );
        assert_eq!(s.health, super::pb::Health::HEALTH_WARN);
        assert!(s.reasons[0].text.contains("until one is elected"));
        // A leader that can't commit says so first, as an error.
        let mut st = super::status_for(
            &m,
            &heard,
            &Default::default(),
            &Default::default(),
            "x",
            Ok(()),
        );
        super::stalled(&mut st, std::time::Duration::from_secs(90));
        assert_eq!(st.health, super::pb::Health::HEALTH_ERROR);
        assert!(st.reasons[0].text.contains("for 90 s"));
        // The leader warns as before.
        let s = super::status_for(
            &m,
            &heard,
            &Default::default(),
            &Default::default(),
            "127.0.0.1:8849",
            Ok(()),
        );
        assert_eq!(s.health, super::pb::Health::HEALTH_WARN);
        // Scrub left objects unresolved: warn, naming the PGs.
        let inc = [((1, 2), 3)].into();
        let s = super::status(&m, None, &inc, &Default::default(), "127.0.0.1:8849");
        assert_eq!(s.health, super::pb::Health::HEALTH_WARN);
        assert!(
            s.reasons[0]
                .text
                .contains("1 PG(s) inconsistent, 3 object(s)")
        );
        assert!(s.reasons[0].text.contains("1.2"));
    }

    #[test]
    fn each_caller_gets_its_own_burst_then_the_rate() {
        let b = super::Buckets::default();
        let t = std::time::Instant::now();
        assert!((0..1000).all(|_| super::take(&b, "a", t)));
        assert!(!super::take(&b, "a", t), "burst used up");
        assert!(super::take(&b, "b", t), "another caller isn't affected");
        // 200 calls per second come back: 10 ms gives two.
        let later = t + std::time::Duration::from_millis(10);
        assert!(super::take(&b, "a", later));
        assert!(super::take(&b, "a", later));
        assert!(!super::take(&b, "a", later));
    }

    #[test]
    fn local_callers_allowed() {
        use super::{LocalPeer, local_allowed};
        let p = |uid, gid, groups: &[u32]| LocalPeer {
            uid,
            gid,
            groups: groups.into(),
        };
        assert!(local_allowed(&p(0, 0, &[]), 999, None), "root");
        assert!(
            local_allowed(&p(999, 999, &[]), 999, None),
            "the service's user"
        );
        assert!(
            local_allowed(&p(1000, 1000, &[27, 1001]), 999, Some(1001)),
            "hyperstor-admin"
        );
        assert!(
            local_allowed(&p(1000, 1001, &[]), 999, Some(1001)),
            "hyperstor-admin as the primary group"
        );
        assert!(!local_allowed(&p(1000, 1000, &[27]), 999, Some(1001)));
        assert!(!local_allowed(&p(1000, 1000, &[27]), 999, None));
        // Groups the kernel couldn't give: only root and the service.
        assert!(!local_allowed(&p(1000, 1000, &[]), 999, Some(1001)));
    }

    /// I373: a local caller's groups are those it connected with, kept
    /// by the socket, and don't depend on its process id: here the
    /// caller has exited and been reaped (its id free for another
    /// process) before it is looked at, and its groups are still known.
    #[test]
    fn a_local_callers_groups_are_from_the_socket_not_its_pid() {
        let dir = std::env::temp_dir().join(format!("hs-peer-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("api.sock");
        let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
        // The address, made before fork: the child only calls the kernel.
        // SAFETY: sockaddr_un is plain data; all zeros is valid.
        let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        let bytes = std::os::unix::ffi::OsStrExt::as_bytes(path.as_os_str());
        assert!(bytes.len() < addr.sun_path.len());
        for (d, s) in addr.sun_path.iter_mut().zip(bytes) {
            *d = *s as libc::c_char;
        }
        // SAFETY: the child only calls async-signal-safe functions
        // (socket, connect, _exit) on data made before the fork.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0);
        if pid == 0 {
            // SAFETY: as above; the child exits without unwinding.
            unsafe {
                let fd = libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0);
                let r = libc::connect(
                    fd,
                    (&addr as *const libc::sockaddr_un).cast(),
                    std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t,
                );
                libc::_exit(if r == 0 { 0 } else { 1 });
            }
        }
        let (stream, _) = listener.accept().unwrap();
        let mut status = 0;
        // SAFETY: waits for our own child, into a local.
        assert_eq!(unsafe { libc::waitpid(pid, &mut status, 0) }, pid);
        assert!(libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0);
        assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()
            .unwrap();
        let peer = rt.block_on(async {
            stream.set_nonblocking(true).unwrap();
            let s = tokio::net::UnixStream::from_std(stream).unwrap();
            super::LocalPeer::of(&s).unwrap()
        });
        // SAFETY: getuid, getgid and getgroups (into a buffer of the size
        // given) have no other preconditions.
        let (uid, gid, mut mine) = unsafe {
            let mut g = vec![0 as libc::gid_t; 65536];
            let n = libc::getgroups(g.len() as libc::c_int, g.as_mut_ptr());
            assert!(n >= 0);
            g.truncate(n as usize);
            (libc::getuid(), libc::getgid(), g)
        };
        let mut got = peer.groups.to_vec();
        mine.sort_unstable();
        got.sort_unstable();
        assert_eq!((peer.uid, peer.gid, got), (uid, gid, mine));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn audit_lines_are_json_with_escapes() {
        let l = super::audit_line("hyperstor://7/admin/a\"b", "SetDeviceIn", "device 2", "ok");
        assert!(l.starts_with("{\"audit\":1,\"time\":"), "{l}");
        assert!(
            l.contains("\"principal\":\"hyperstor://7/admin/a\\\"b\""),
            "{l}"
        );
        assert!(
            l.ends_with("\"op\":\"SetDeviceIn\",\"target\":\"device 2\",\"result\":\"ok\"}"),
            "{l}"
        );
    }
}
