//! The control socket (04-decisions.md D117): how glidex, on this node,
//! attaches a volume and gets the socket its hypervisor connects to.
//!
//! One JSON object per line, as glidex's netd and stord take theirs:
//!
//! ```text
//! {"id": 1, "op": "hello"}
//! {"id": 2, "op": "attach", "args": {"volume": "<32 hex digits>", "serial": "…", "take": "attach"|"take_over"|"preempt", "poll": false}}
//! {"id": 3, "op": "detach", "args": {"volume": "…", "force": false}}
//! {"id": 4, "op": "list"}
//! {"id": 5, "op": "delegate", "args": {"volume": "…"}}
//! {"id": 6, "op": "attach", "args": {"volume": "…", "delegate": "<16 hex digits>", "holder": "…"}}
//! {"id": 7, "op": "promote", "args": {"volume": "…"}}
//! {"id": 8, "op": "undelegate", "args": {"volume": "…", "delegate": "…"}}
//! {"id": 9, "op": "attach", "args": {"volume": "…", "for": {"uid": 994, "gid": 984}}}
//! {"id": 10, "op": "fs_attach", "args": {"filesystem": "<32 hex digits>", "name": "vm1-data", "readonly": false, "for": {…}}}
//! {"id": 10, "op": "fs_attach", "args": {"filesystem": "…", "name": "…", "ids": {"owner": "alice", "groups": [{"guest": 5000, "stored": 500}]}}}
//! {"id": 11, "op": "fs_detach", "args": {"name": "vm1-data", "force": false}}
//! ```
//!
//! A filesystem is attached as a mount of its own for one VM (virtio-fs,
//! H2e; D487): `fs_attach` names it, and its socket is
//! `<dir>/fs-<name>.sock`, its virtio-fs tag the name. Two VMs that mount
//! one filesystem are two attaches under two names. `list` gives them in
//! `filesystems`.
//!
//! `ids` says whose the VM's uids and gids are (D590; 29-hsfs.md §32.13):
//! an owner's (`hsctl fs-owner`), for a VM a user owns, mapped into their
//! ranges with the groups shared with it, or `"passthrough"`, as they are,
//! for a VM the tenant controls. Left out, they pass as they are too, but
//! a filesystem with `idmap=required` refuses it. A service without the
//! feature `fs_ids` ignores `ids`: check `hello` before naming an owner.
//!
//! A volume's socket is for the user who attached it (D355): its group is
//! theirs, and only they, root and the service connect. Root attaching
//! for another user names them with `for` (`ctl attach --for USER`).
//!
//! A live migration (D350–D352; 11-frontends.md §11.4): glidex asks the
//! source for a `delegate` of the disk's lease, attaches it on the target
//! with that `delegate` (a standby that writes nothing, its socket ready
//! for the receiving hypervisor), and at the switch `promote`s it there,
//! which makes it the lease's holder. A cancelled migration detaches the
//! target and has the source `undelegate` it, which fences it.
//!
//! `hello` answers `{"protocol": N, "features": […], "identity": "…"}`:
//! the identity is the URI in the certificate the service shows storage
//! nodes (`--identity`), or null without one.
//!
//! Each gets `{"id": N, "ok": {…}}` or `{"id": N, "error": {"code": "…",
//! "message": "…"}}`. Codes: `invalid`, `denied`, `held` (another client
//! holds the lease: preempt, or wait), `not_found`, `not_attached`, `busy`
//! (a hypervisor is connected to the disk: stop it, or detach with
//! `force`, D256), `unavailable` (the cluster can't be reached),
//! `internal`.

use hyperstor_client::ClientError;
use hyperstor_fsmeta::client::Ids;
use hyperstor_fsmeta::idmap::SharedGroup;
use serde_json::json;
use std::path::{Path, PathBuf};

pub use serde_json::Value;

/// The protocol's version, which `hello` returns: 2 refuses a detach
/// while a hypervisor is connected (D256); 3 adds `delegate`,
/// `undelegate`, `promote` and `attach` as a delegate, for live
/// migration (D352); 4 gives each socket to the user who attached it and
/// adds `for` to `attach` (D355); 5 adds `fs_attach` and `fs_detach`, and
/// `filesystems` to `list` (H2e, D487); 6 adds `ids` to `fs_attach` and
/// `list` (D590).
pub const PROTOCOL: u64 = 6;

/// What `hello` lists besides the version: `live_migration`, dirty-page
/// logging (#397) and delegate handover (D350–D352); `standby_hold`, a
/// standby delegate holds the guest's writes until its promotion instead
/// of failing them (D381), so that glidex can refuse a target too old to;
/// `virtio_fs`, filesystems attached to VMs (H2e); `fs_ids`, whose a
/// VM's ids are (D590), which a service without it ignores.
pub const FEATURES: &[&str] = &["live_migration", "standby_hold", "virtio_fs", "fs_ids"];

/// How to take a volume's lease (06-metadata.md §9; D79 for glidex's use of
/// `preempt`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Take {
    /// Refused while another client holds it.
    Attach,
    /// From a holder that has died or is cut off: waits out its lease.
    TakeOver,
    /// From a holder that may still live: blocklists it first.
    Preempt,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Request {
    Hello,
    Attach {
        volume: u128,
        serial: String,
        take: Take,
        /// Who asks, recorded with the lease as `vhost:<holder>` (D153):
        /// glidex names its node.
        holder: String,
        /// Poll its rings while busy (D293): for latency-critical VMs.
        poll: bool,
        /// As this delegate of the holder's lease, given by the source's
        /// `delegate` (D350): a live migration's target, writing nothing
        /// until promoted. `take` doesn't apply.
        delegate: Option<u64>,
        /// The user (uid, gid) root attaches it for (D355); None: the one
        /// asking.
        user: Option<(u32, u32)>,
    },
    /// Adds a delegate to the lease of a volume attached here, for a
    /// migration's target (D350): answers its identity.
    Delegate {
        volume: u128,
    },
    /// Removes and fences delegate `delegate` of a volume attached here: a
    /// cancelled migration's target.
    Undelegate {
        volume: u128,
        delegate: u64,
    },
    /// Makes the delegate attached here the volume's holder (D351): a
    /// migration's switch.
    Promote {
        volume: u128,
    },
    Detach {
        volume: u128,
        /// Detach even while a hypervisor is connected (D256).
        force: bool,
    },
    List,
    /// Mounts `filesystem` for one VM as `name` (D487): its socket and
    /// virtio-fs tag.
    FsAttach {
        filesystem: u128,
        name: String,
        readonly: bool,
        /// Whose its VM's uids and gids are (D590).
        ids: Ids,
        /// As for `Attach` (D355).
        user: Option<(u32, u32)>,
    },
    FsDetach {
        name: String,
        /// Detach even while a hypervisor is connected (D256).
        force: bool,
    },
}

/// `ids` as a request and the state file give them (D590).
pub fn ids(v: Option<&Value>) -> Result<Ids, String> {
    let v = match v {
        None | Some(Value::Null) => return Ok(Ids::Unsaid),
        Some(Value::String(s)) if s == "passthrough" => return Ok(Ids::Passthrough),
        Some(v) => v,
    };
    let bad = || format!("ids {v}: \"passthrough\", or an \"owner\" and its shared \"groups\"");
    let o = v.as_object().ok_or_else(bad)?;
    // A word misspelt mustn't mount with less than was asked.
    if o.keys().any(|k| k != "owner" && k != "groups") {
        return Err(bad());
    }
    let owner = o.get("owner").and_then(Value::as_str).ok_or_else(bad)?;
    if owner.is_empty() {
        return Err(bad());
    }
    let mut groups = Vec::new();
    match o.get("groups") {
        None | Some(Value::Null) => {}
        Some(Value::Array(a)) => {
            for g in a {
                let id = |what: &str| {
                    g.get(what)
                        .and_then(Value::as_u64)
                        .and_then(|n| u32::try_from(n).ok())
                        .ok_or_else(|| format!("ids: group {g}: a \"guest\" and a \"stored\" gid"))
                };
                groups.push(SharedGroup {
                    guest: id("guest")?,
                    stored: id("stored")?,
                });
            }
        }
        Some(_) => return Err(bad()),
    }
    Ok(Ids::Owner {
        owner: owner.to_string(),
        groups,
    })
}

/// [`ids`]' own form.
pub fn ids_json(i: &Ids) -> Value {
    match i {
        Ids::Unsaid => Value::Null,
        Ids::Passthrough => json!("passthrough"),
        Ids::Owner { owner, groups } => json!({
            "owner": owner,
            "groups": groups.iter().map(|g| json!({
                "guest": g.guest,
                "stored": g.stored,
            })).collect::<Vec<_>>(),
        }),
    }
}

/// The longest name of a filesystem's mount: its virtio-fs tag.
pub const FS_NAME_MAX: usize = crate::vfs::TAG_MAX;

/// Whether `name` may name a filesystem's mount: 1 to [`FS_NAME_MAX`]
/// letters, digits, `.`, `_` and `-`, not starting with `.`: it is a
/// file's name and a guest's mount tag.
pub fn fs_name_ok(name: &str) -> bool {
    (1..=FS_NAME_MAX).contains(&name.len())
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// The longest serial a disk may have (the virtio-blk id).
pub const SERIAL_MAX: usize = 20;
/// The longest `holder` of an `attach`: `vhost:` and it make a lease label
/// of at most `hyperstor_proto::LABEL_MAX` bytes.
pub const HOLDER_MAX: usize = 58;

/// Parses one request line: its id and the request.
pub fn parse(line: &[u8]) -> Result<(u64, Request), String> {
    let v: Value = serde_json::from_slice(line).map_err(|e| format!("not JSON: {e}"))?;
    let id = v.get("id").and_then(Value::as_u64).unwrap_or(0);
    let op = v.get("op").and_then(Value::as_str).ok_or("no \"op\"")?;
    let args = v.get("args").cloned().unwrap_or(json!({}));
    let volume = || -> Result<u128, String> {
        let s = args
            .get("volume")
            .and_then(Value::as_str)
            .ok_or("no \"volume\"")?;
        if s.is_empty() || s.len() > 32 {
            return Err(format!("volume {s:?}: up to 32 hexadecimal digits"));
        }
        u128::from_str_radix(s, 16)
            .map_err(|_| format!("volume {s:?}: up to 32 hexadecimal digits"))
    };
    let delegate = |required: bool| -> Result<Option<u64>, String> {
        match args.get("delegate") {
            None | Some(Value::Null) if !required => Ok(None),
            None | Some(Value::Null) => Err("no \"delegate\"".into()),
            Some(Value::String(s)) if !s.is_empty() && s.len() <= 16 => u64::from_str_radix(s, 16)
                .ok()
                .filter(|d| *d != 0)
                .map(Some)
                .ok_or_else(|| format!("delegate {s:?}: up to 16 hexadecimal digits, not 0")),
            Some(d) => Err(format!("delegate {d}: up to 16 hexadecimal digits")),
        }
    };
    let force = || match args.get("force") {
        None | Some(Value::Null) => Ok(false),
        Some(Value::Bool(b)) => Ok(*b),
        Some(f) => Err(format!("force {f}: true or false")),
    };
    let fs_name = || -> Result<String, String> {
        let n = args
            .get("name")
            .and_then(Value::as_str)
            .ok_or("no \"name\"")?;
        if !fs_name_ok(n) {
            return Err(format!(
                "name {n:?}: 1 to {FS_NAME_MAX} letters, digits, '.', '_' or '-', not starting with '.'"
            ));
        }
        Ok(n.to_string())
    };
    let user = || -> Result<Option<(u32, u32)>, String> {
        let id = |v: &Value, what: &str| {
            v.get(what)
                .and_then(Value::as_u64)
                .and_then(|n| u32::try_from(n).ok())
                .ok_or_else(|| format!("for: no \"{what}\" (a number)"))
        };
        match args.get("for") {
            None | Some(Value::Null) => Ok(None),
            Some(f) => Ok(Some((id(f, "uid")?, id(f, "gid")?))),
        }
    };
    let req = match op {
        "hello" => Request::Hello,
        "fs_attach" => {
            let s = args
                .get("filesystem")
                .and_then(Value::as_str)
                .ok_or("no \"filesystem\"")?;
            let filesystem = (s.len() == 32)
                .then(|| u128::from_str_radix(s, 16).ok())
                .flatten()
                .ok_or_else(|| format!("filesystem {s:?}: 32 hexadecimal digits"))?;
            let readonly = match args.get("readonly") {
                None | Some(Value::Null) => false,
                Some(Value::Bool(b)) => *b,
                Some(r) => return Err(format!("readonly {r}: true or false")),
            };
            Request::FsAttach {
                filesystem,
                name: fs_name()?,
                readonly,
                ids: ids(args.get("ids"))?,
                user: user()?,
            }
        }
        "fs_detach" => Request::FsDetach {
            name: fs_name()?,
            force: force()?,
        },
        "delegate" => Request::Delegate { volume: volume()? },
        "undelegate" => Request::Undelegate {
            volume: volume()?,
            delegate: delegate(true)?.unwrap_or_default(),
        },
        "promote" => Request::Promote { volume: volume()? },
        "list" => Request::List,
        "detach" => Request::Detach {
            volume: volume()?,
            force: force()?,
        },
        "attach" => {
            let serial = args
                .get("serial")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            if serial.len() > SERIAL_MAX || !serial.bytes().all(|b| b.is_ascii_graphic()) {
                return Err(format!(
                    "serial {serial:?}: up to {SERIAL_MAX} printable ASCII characters"
                ));
            }
            let take = match args.get("take").and_then(Value::as_str).unwrap_or("attach") {
                "attach" => Take::Attach,
                "take_over" => Take::TakeOver,
                "preempt" => Take::Preempt,
                t => return Err(format!("take {t:?}: attach, take_over or preempt")),
            };
            let holder = args
                .get("holder")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            if holder.len() > HOLDER_MAX || !holder.bytes().all(|b| b.is_ascii_graphic()) {
                return Err(format!(
                    "holder {holder:?}: up to {HOLDER_MAX} printable ASCII characters"
                ));
            }
            let poll = match args.get("poll") {
                None => false,
                Some(Value::Bool(b)) => *b,
                Some(p) => return Err(format!("poll {p}: true or false")),
            };
            let user = user()?;
            Request::Attach {
                volume: volume()?,
                serial,
                take,
                holder,
                poll,
                delegate: delegate(false)?,
                user,
            }
        }
        o => {
            return Err(format!(
                "op {o:?}: hello, attach, detach, list, delegate, undelegate, promote, fs_attach or fs_detach"
            ));
        }
    };
    Ok((id, req))
}

pub struct Reply(Value);

impl Reply {
    pub fn ok(id: u64, v: Value) -> Self {
        Reply(json!({"id": id, "ok": v}))
    }

    pub fn error(id: u64, code: &str, message: &str) -> Self {
        Reply(json!({"id": id, "error": {"code": code, "message": message}}))
    }

    /// An error naming who holds the volume (`held`, D153): the label its
    /// holder took the lease with.
    pub fn held(id: u64, message: &str, holder: &str) -> Self {
        Reply(json!({
            "id": id,
            "error": {"code": "held", "message": message, "holder": holder},
        }))
    }

    pub fn line(&self) -> String {
        self.0.to_string()
    }
}

/// `hello`'s answer. `identity` is who this service's certificate says
/// it is on the storage network (D373), null when it runs without one:
/// glidex warns about such a node before the cluster requires
/// authenticated connections (glidex #665). Only the name: the
/// certificate is public and its key never leaves the service.
pub fn hello(identity: Option<&str>) -> Value {
    json!({"protocol": PROTOCOL, "features": FEATURES, "identity": identity})
}

/// A delegate's identity, as `delegate` answers it.
pub fn delegated(delegate: u64) -> Value {
    json!({"delegate": format!("{delegate:016x}")})
}

/// What `promote` answers: the identities fenced in the background (the
/// source's lease and its other delegates).
pub fn promoted(fenced: &[u64]) -> Value {
    let fenced: Vec<String> = fenced.iter().map(|f| format!("{f:016x}")).collect();
    json!({"fencing": fenced})
}

pub fn attached(socket: &Path, size: u64) -> Value {
    json!({"socket": socket.display().to_string(), "size": size})
}

/// What `fs_attach` answers: the socket, and the tag the guest mounts.
pub fn fs_attached(socket: &Path, name: &str) -> Value {
    json!({"socket": socket.display().to_string(), "tag": name})
}

/// A filesystem's mount, as `list` gives it.
pub struct ListedFs {
    pub name: String,
    pub filesystem: u128,
    pub socket: PathBuf,
    pub readonly: bool,
    /// Whose its ids are (D590).
    pub ids: Ids,
    pub connected: bool,
    /// The reactor that serves it.
    pub reactor: usize,
    /// Opens of files and directories it holds now; None while it is
    /// being mounted again after a restart (D488).
    pub opens: Option<usize>,
    /// Its children on its device (D551): each one's id, its name below
    /// it, and whether it is served.
    pub children: Vec<(u128, String, bool)>,
}

fn listed_fs(f: ListedFs) -> Value {
    json!({
        "name": f.name,
        "filesystem": format!("{:032x}", f.filesystem),
        "socket": f.socket.display().to_string(),
        "readonly": f.readonly,
        "ids": ids_json(&f.ids),
        "connected": f.connected,
        "reactor": f.reactor,
        "opens": f.opens,
        "mounting": f.opens.is_none(),
        "children": f.children.iter().map(|(id, path, served)| json!({
            "filesystem": format!("{id:032x}"),
            "path": path,
            "served": served,
        })).collect::<Vec<_>>(),
    })
}

pub fn detached() -> Value {
    json!({})
}

/// An attached volume, as `list` gives it.
pub struct Listed {
    pub volume: u128,
    pub socket: PathBuf,
    pub size: u64,
    pub connected: bool,
    /// Its lease was taken by a take-over or preemption elsewhere (D150):
    /// its I/O fails until it is detached or attached again.
    pub lost: bool,
    /// The reactor that serves it (D291), and that reactor's NUMA node.
    pub reactor: usize,
    pub node: Option<u32>,
    /// Its rings are polled while busy (D293).
    pub poll: bool,
    /// Attached as a delegate waiting to be promoted, a live migration's
    /// target (D350): glidex's clean-up of stale holds leaves it.
    pub delegate: bool,
    /// Still being taken back after a restart (I507): its socket listens,
    /// and it is served once the cluster can.
    pub taking_back: bool,
    /// Its guest's requests held now, and what they wait on (#419).
    pub held: Option<Held>,
    /// The I/O errors its guest was answered since it was attached (#805).
    pub errors: crate::errors::Errors,
}

/// A disk's requests held now (D183, D354; #419).
#[derive(Debug, Clone, PartialEq)]
pub struct Held {
    /// How many.
    pub requests: u32,
    /// `space` or `outage`.
    pub kind: &'static str,
    /// Since the first was held, in seconds.
    pub secs: u64,
    /// The error the latest try met.
    pub cause: String,
}

pub fn list(disks: Vec<Listed>, filesystems: Vec<ListedFs>) -> Value {
    let disks: Vec<Value> = disks
        .into_iter()
        .map(|d| {
            json!({
                "volume": format!("{:032x}", d.volume),
                "socket": d.socket.display().to_string(),
                "size": d.size,
                "connected": d.connected,
                "lost": d.lost,
                "reactor": d.reactor,
                "node": d.node,
                "poll": d.poll,
                "role": if d.delegate { "delegate" } else { "holder" },
                "taking_back": d.taking_back,
                // Requests held now, and why (#419): 0 and nulls when none.
                "held": d.held.as_ref().map_or(0, |h| h.requests),
                "held_for": d.held.as_ref().map(|h| h.kind),
                "held_secs": d.held.as_ref().map(|h| h.secs),
                "held_cause": d.held.as_ref().map(|h| h.cause.clone()),
                // Answered to the guest since the volume was attached here
                // (#805): in all, by operation and cause, and the last.
                "io_errors": d.errors.total(),
                "io_errors_by": io_errors_by(&d.errors),
                "last_io_error": d.errors.last.as_ref().map(|(_, what)| what.clone()),
                "last_io_error_at": d.errors.last.as_ref().map(|(at, _)| *at),
            })
        })
        .collect();
    let filesystems: Vec<Value> = filesystems.into_iter().map(listed_fs).collect();
    json!({ "disks": disks, "filesystems": filesystems })
}

/// `{"read": {"checksum": 2}, ...}`.
fn io_errors_by(e: &crate::errors::Errors) -> Value {
    let mut by = serde_json::Map::new();
    for ((op, cause), n) in &e.by {
        by.entry(*op).or_insert_with(|| json!({}))[*cause] = json!(n);
    }
    Value::Object(by)
}

/// The code a failed attach answers with.
pub fn error_code(e: &ClientError) -> &'static str {
    match e {
        ClientError::LeaseHeld { .. } => "held",
        ClientError::NoVolume(_) => "not_found",
        // An older storage node (D352), or a delegate the holder no
        // longer lists.
        ClientError::Server {
            code: hyperstor_proto::Code::Invalid,
            ..
        }
        | ClientError::OldPeer { .. }
        | ClientError::BadVolume(_) => "invalid",
        ClientError::Rpc(_) | ClientError::NoPrimary(..) | ClientError::Exhausted(..) => {
            "unavailable"
        }
        _ => "internal",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_parse_and_bad_ones_say_why() {
        let (id, r) = parse(br#"{"id": 7, "op": "attach", "args": {"volume": "ab", "serial": "disk-1", "take": "preempt", "poll": true}}"#).unwrap();
        assert_eq!(id, 7);
        assert_eq!(
            r,
            Request::Attach {
                volume: 0xab,
                serial: "disk-1".into(),
                take: Take::Preempt,
                holder: String::new(),
                poll: true,
                delegate: None,
                user: None,
            }
        );
        let (_, r) = parse(br#"{"op": "attach", "args": {"volume": "1"}}"#).unwrap();
        assert_eq!(
            r,
            Request::Attach {
                volume: 1,
                serial: String::new(),
                take: Take::Attach,
                holder: String::new(),
                poll: false,
                delegate: None,
                user: None,
            }
        );
        // Root, for another user (D355).
        let (_, r) =
            parse(br#"{"op": "attach", "args": {"volume": "1", "for": {"uid": 994, "gid": 984}}}"#)
                .unwrap();
        assert!(matches!(
            r,
            Request::Attach {
                user: Some((994, 984)),
                ..
            }
        ));
        assert!(
            parse(br#"{"op": "attach", "args": {"volume": "1", "for": {"uid": 994}}}"#)
                .unwrap_err()
                .contains("gid")
        );
        assert!(
            parse(br#"{"op": "attach", "args": {"volume": "1", "for": {"uid": -1, "gid": 0}}}"#)
                .is_err()
        );
        assert_eq!(parse(br#"{"op": "list"}"#).unwrap().1, Request::List);
        // A live migration's ops (D350-D352).
        let (_, r) = parse(
            br#"{"op": "attach", "args": {"volume": "1", "delegate": "00ab", "holder": "n2"}}"#,
        )
        .unwrap();
        assert!(matches!(
            r,
            Request::Attach {
                delegate: Some(0xab),
                ..
            }
        ));
        assert_eq!(
            parse(br#"{"op": "delegate", "args": {"volume": "2"}}"#)
                .unwrap()
                .1,
            Request::Delegate { volume: 2 }
        );
        assert_eq!(
            parse(br#"{"op": "promote", "args": {"volume": "2"}}"#)
                .unwrap()
                .1,
            Request::Promote { volume: 2 }
        );
        assert_eq!(
            parse(br#"{"op": "undelegate", "args": {"volume": "2", "delegate": "ff"}}"#)
                .unwrap()
                .1,
            Request::Undelegate {
                volume: 2,
                delegate: 0xff
            }
        );
        let h = hello(None).to_string();
        assert!(
            h.contains(r#""protocol":6"#)
                && h.contains("fs_ids")
                && h.contains("virtio_fs")
                && h.contains("live_migration")
                && h.contains("standby_hold"),
            "{h}"
        );
        // The field is always there, so that a client tells "none" from
        // a service too old to say.
        assert_eq!(hello(None)["identity"], Value::Null);
        assert_eq!(
            hello(Some("hyperstor://c/host/vm-1"))["identity"],
            "hyperstor://c/host/vm-1"
        );
        assert_eq!(
            parse(br#"{"op": "detach", "args": {"volume": "ff"}}"#)
                .unwrap()
                .1,
            Request::Detach {
                volume: 0xff,
                force: false
            }
        );
        assert_eq!(
            parse(br#"{"op": "detach", "args": {"volume": "ff", "force": true}}"#)
                .unwrap()
                .1,
            Request::Detach {
                volume: 0xff,
                force: true
            }
        );
        for bad in [
            &b"not json"[..],
            br#"{"op": "format"}"#,
            br#"{"op": "attach", "args": {}}"#,
            br#"{"op": "attach", "args": {"volume": "xyz"}}"#,
            br#"{"op": "attach", "args": {"volume": "1", "take": "steal"}}"#,
            br#"{"op": "attach", "args": {"volume": "1", "poll": "yes"}}"#,
            br#"{"op": "attach", "args": {"volume": "1", "serial": "this serial is far too long"}}"#,
            br#"{"op": "detach", "args": {"volume": "1", "force": "yes"}}"#,
            br#"{"op": "undelegate", "args": {"volume": "1"}}"#,
            br#"{"op": "attach", "args": {"volume": "1", "delegate": "0"}}"#,
            br#"{"op": "attach", "args": {"volume": "1", "delegate": "not hex"}}"#,
            br#"{"op": "attach", "args": {"volume": "1", "delegate": 5}}"#,
        ] {
            assert!(parse(bad).is_err(), "{}", String::from_utf8_lossy(bad));
        }
        // Filesystems (H2e, D487).
        let fs = "0123456789abcdef0123456789abcdef";
        let (_, r) = parse(
            format!(r#"{{"op": "fs_attach", "args": {{"filesystem": "{fs}", "name": "vm1_data-2.x", "readonly": true, "for": {{"uid": 994, "gid": 984}}}}}}"#)
                .as_bytes(),
        )
        .unwrap();
        assert_eq!(
            r,
            Request::FsAttach {
                filesystem: 0x0123456789abcdef0123456789abcdef,
                name: "vm1_data-2.x".into(),
                readonly: true,
                ids: Ids::Unsaid,
                user: Some((994, 984)),
            }
        );
        // Whose its ids are (D590).
        let group = |guest, stored| SharedGroup { guest, stored };
        for (given, want) in [
            ("null", Ids::Unsaid),
            (r#""passthrough""#, Ids::Passthrough),
            (
                r#"{"owner": "alice"}"#,
                Ids::Owner {
                    owner: "alice".into(),
                    groups: vec![],
                },
            ),
            (
                r#"{"owner": "alice", "groups": [{"guest": 5000, "stored": 500}, {"guest": 1, "stored": 2}]}"#,
                Ids::Owner {
                    owner: "alice".into(),
                    groups: vec![group(5000, 500), group(1, 2)],
                },
            ),
        ] {
            let line = format!(
                r#"{{"op": "fs_attach", "args": {{"filesystem": "{fs}", "name": "a", "ids": {given}}}}}"#
            );
            match parse(line.as_bytes()).unwrap().1 {
                Request::FsAttach { ids: got, .. } => {
                    assert_eq!(got, want);
                    assert_eq!(ids(Some(&ids_json(&got))).unwrap(), want);
                }
                r => panic!("{r:?}"),
            }
        }
        for bad in [
            r#""alice""#,
            "true",
            "{}",
            r#"{"owner": ""}"#,
            r#"{"groups": []}"#,
            r#"{"owner": "alice", "group": []}"#,
            r#"{"owner": "alice", "groups": [500]}"#,
            r#"{"owner": "alice", "groups": [{"guest": -1, "stored": 2}]}"#,
        ] {
            let line = format!(
                r#"{{"op": "fs_attach", "args": {{"filesystem": "{fs}", "name": "a", "ids": {bad}}}}}"#
            );
            assert!(parse(line.as_bytes()).is_err(), "{bad}");
        }
        assert_eq!(
            parse(br#"{"op": "fs_detach", "args": {"name": "a", "force": true}}"#)
                .unwrap()
                .1,
            Request::FsDetach {
                name: "a".into(),
                force: true
            }
        );
        let long = "n".repeat(FS_NAME_MAX + 1);
        for bad in [
            r#"{"op": "fs_attach", "args": {"name": "a"}}"#.to_string(),
            r#"{"op": "fs_attach", "args": {"filesystem": "12", "name": "a"}}"#.to_string(),
            format!(r#"{{"op": "fs_attach", "args": {{"filesystem": "{fs}"}}}}"#),
            format!(r#"{{"op": "fs_attach", "args": {{"filesystem": "{fs}", "name": "../x"}}}}"#),
            format!(
                r#"{{"op": "fs_attach", "args": {{"filesystem": "{fs}", "name": ".hidden"}}}}"#
            ),
            format!(r#"{{"op": "fs_attach", "args": {{"filesystem": "{fs}", "name": "{long}"}}}}"#),
            format!(
                r#"{{"op": "fs_attach", "args": {{"filesystem": "{fs}", "name": "a", "readonly": 1}}}}"#
            ),
            r#"{"op": "fs_detach", "args": {}}"#.to_string(),
            r#"{"op": "fs_detach", "args": {"name": "a b"}}"#.to_string(),
        ] {
            assert!(parse(bad.as_bytes()).is_err(), "{bad}");
        }
        let e = Reply::error(3, "held", "x").line();
        assert!(e.contains(r#""code":"held""#), "{e}");
    }
}
