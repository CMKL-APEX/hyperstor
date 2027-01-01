//! The node plugin's own `host` identity (31-csi.md §34.6, D402): joined
//! once with the token the controller left in the node's Secret for this
//! Node (by its uid), kept in
//! `--identity` (`host.crt`, `host.key`, `root.crt`), and renewed with
//! itself past two thirds of its life, as every host's is (D56).

use crate::identities::{Kube, TOKEN_KEY, UID_KEY, secret_name};
use hyperstor_api::proto::hyperstor::v1 as pb;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/// How often the plugin looks for its Secret while it has no identity.
pub const WAIT: Duration = Duration::from_secs(5);
/// How often it checks whether its certificate is due for renewal.
pub const RENEW_EVERY: Duration = Duration::from_secs(3600);

/// Whether `dir` holds a `host` identity.
pub fn has_identity(dir: &Path) -> bool {
    hyperstor_pki::identity_files(dir, &["host".to_string()]).is_ok()
}

fn write(dir: &Path, name: &str, content: &str, mode: u32) -> Result<(), String> {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let tmp = dir.join(format!(".{name}.new"));
    let path = dir.join(name);
    let _ = std::fs::remove_file(&tmp);
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(&tmp)
        .map_err(|e| format!("{}: {e}", tmp.display()))?;
    f.write_all(content.as_bytes())
        .and_then(|()| f.sync_all())
        .map_err(|e| format!("{}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, &path).map_err(|e| format!("{}: {e}", path.display()))
}

fn client_config(api: &str, timeout: Duration) -> Result<connectrpc::client::ClientConfig, String> {
    let uri = format!("https://{api}")
        .parse()
        .map_err(|_| format!("{api}: not an address"))?;
    Ok(connectrpc::client::ClientConfig::new(uri).with_default_timeout(timeout))
}

fn reason(e: connectrpc::ConnectError) -> String {
    match hyperstor_api::reason_of(&e) {
        Some(r) => format!("{} ({r})", e.message.as_deref().unwrap_or("refused")),
        None => e.message.clone().unwrap_or_else(|| format!("{:?}", e.code)),
    }
}

/// Joins with `token` through the first of `api` that takes it, and
/// writes the identity to `dir`. The certificate must be a `host` one
/// for `node`.
pub async fn join(dir: &Path, node: &str, api: &[String], token: &str) -> Result<(), String> {
    let (pin, _) = hyperstor_pki::parse_join_token(token)
        .ok_or("the Secret's token isn't a hyperstor join token (hsj1-…)")?;
    let tls = Arc::new(hyperstor_pki::pinned_client_config(pin)?);
    let (key, csr) = hyperstor_pki::new_request()?;
    let mut errors = Vec::new();
    for a in api {
        let r = hyperstor_api::TokenServiceClient::new(
            connectrpc::client::HttpClient::with_tls(tls.clone()),
            client_config(a, Duration::from_secs(30))?,
        )
        .join(pb::JoinRequest {
            token: token.trim().to_string(),
            csr: csr.clone(),
            ..Default::default()
        })
        .await;
        let r = match r {
            Ok(r) => r.into_owned(),
            Err(e) => {
                errors.push(format!("{a}: {}", reason(e)));
                continue;
            }
        };
        match hyperstor_pki::identity_in(&r.certificate) {
            Some(i) if i.role == hyperstor_pki::Role::Host && i.id == node => {}
            i => {
                return Err(format!(
                    "the token made a certificate for {:?}, not for host {node}",
                    i.map(|i| i.uri())
                ));
            }
        }
        std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        write(dir, "root.crt", &r.root, 0o644)?;
        write(dir, "host.key", &key, 0o600)?;
        write(dir, "host.crt", &r.certificate, 0o644)?;
        return Ok(());
    }
    Err(errors.join("; "))
}

/// Waits for the node's Secret and joins with its token, unless `dir`
/// has an identity already. Says what it waits for once, and each
/// failure that changes.
pub async fn ensure(dir: &Path, node: &str, api: &[String], k: &impl Kube) -> Result<(), String> {
    let mut said = String::new();
    let mut say = |m: String| {
        if m != said {
            eprintln!("hyperstor-csi: {m}");
            said = m;
        }
    };
    let name = secret_name(node);
    while !has_identity(dir) {
        // Only a token made for this Node: one made for an earlier Node of
        // the same name is another machine's, and the controller revokes
        // what joined with it.
        let token = match (k.node_uid(node).await, k.secret(&name).await) {
            (Ok(Some(uid)), Ok(Some(d))) if d.get(UID_KEY) == Some(&uid) => {
                d.get(TOKEN_KEY).cloned()
            }
            (Ok(_), Ok(_)) => None,
            (Err(e), _) | (_, Err(e)) => {
                say(e);
                tokio::time::sleep(WAIT).await;
                continue;
            }
        };
        let Some(token) = token else {
            say(format!(
                "no identity in {} yet: waiting for the controller's token for node {node}",
                dir.display()
            ));
            tokio::time::sleep(WAIT).await;
            continue;
        };
        match join(dir, node, api, &token).await {
            Ok(()) => eprintln!("hyperstor-csi: joined as host {node}"),
            Err(e) => {
                say(format!("joining as host {node}: {e}"));
                tokio::time::sleep(WAIT).await;
            }
        }
    }
    Ok(())
}

/// Renews the certificate in `dir` with itself once due (D56), through
/// the first of `api` that answers. Whether it did.
pub async fn renew(dir: &Path, api: &[String]) -> Result<bool, String> {
    let read = |f: &str| {
        std::fs::read_to_string(dir.join(f)).map_err(|e| format!("{}: {e}", dir.join(f).display()))
    };
    let cert = read("host.crt")?;
    if !hyperstor_pki::due_for_renewal(&cert, hyperstor_pki::LEAF_DAYS) {
        return Ok(false);
    }
    let tls = Arc::new(hyperstor_pki::client_config(
        &cert,
        &read("host.key")?,
        &read("root.crt")?,
    )?);
    let (key, csr) = hyperstor_pki::new_request()?;
    let mut errors = Vec::new();
    for a in api {
        let r = hyperstor_api::CaServiceClient::new(
            connectrpc::client::HttpClient::with_tls(tls.clone()),
            client_config(a, Duration::from_secs(30))?,
        )
        .renew_certificate(pb::RenewCertificateRequest {
            csr: csr.clone(),
            ..Default::default()
        })
        .await;
        match r {
            Ok(r) => {
                let r = r.into_owned();
                write(dir, "host.key", &key, 0o600)?;
                write(dir, "host.crt", &r.certificate, 0o644)?;
                return Ok(true);
            }
            Err(e) => errors.push(format!("{a}: {}", reason(e))),
        }
    }
    Err(errors.join("; "))
}

/// Renews the certificate when due, checking every [`RENEW_EVERY`], for
/// the life of the process; the process's identity follows the files
/// (`hyperstor_client::follow_process_identity`).
pub async fn keep_renewed(dir: std::path::PathBuf, api: Vec<String>) {
    loop {
        match renew(&dir, &api).await {
            Ok(true) => eprintln!("hyperstor-csi: renewed {}", dir.join("host.crt").display()),
            Ok(false) => {}
            Err(e) => eprintln!("hyperstor-csi: renewing its certificate: {e}"),
        }
        tokio::time::sleep(RENEW_EVERY).await;
    }
}
