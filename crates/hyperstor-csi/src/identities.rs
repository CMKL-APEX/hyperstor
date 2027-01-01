//! Node identities (31-csi.md §34.6; D402, D597, D598): the controller
//! gives each Kubernetes Node a single-use `host` token in a Secret named
//! for it, takes the token out once the node's plugin joined, and revokes
//! the host when the Node is gone. The node's plugin joins once with its
//! Secret's token and renews its certificate after.
//!
//! The controller keeps no state of its own: each pass reads the Nodes,
//! the Secrets it made and the tokens it made (D598), and does what they
//! call for, so a pass cut short or a controller restarted mid-way is
//! finished by the next one.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;

/// The Secret holding a node's token: `hyperstor-csi-host-<node>`.
pub const SECRET_PREFIX: &str = "hyperstor-csi-host-";
/// The Secret's key for the token, there until the node joined.
pub const TOKEN_KEY: &str = "token";
/// The Secret's key for the uid of the Node the token was made for: a
/// Node made again under the same name is another machine, whose host
/// joins anew.
pub const UID_KEY: &str = "node-uid";
/// A token with less left than this is replaced rather than handed to a
/// plugin that may take a while to join.
pub const TOKEN_MARGIN_SECS: u64 = 300;

pub fn secret_name(node: &str) -> String {
    format!("{SECRET_PREFIX}{node}")
}

/// What Kubernetes the controller and plugin need: the Nodes, and the
/// Secrets of one namespace.
pub trait Kube: Send + Sync {
    /// Each Node's name and uid.
    fn nodes(&self) -> impl Future<Output = Result<Vec<(String, String)>, String>> + Send;
    /// One Node's uid, `None` if there is no such Node.
    fn node_uid(&self, name: &str) -> impl Future<Output = Result<Option<String>, String>> + Send;
    /// The Secrets this driver made (by its label), with their data.
    fn secrets(
        &self,
    ) -> impl Future<Output = Result<BTreeMap<String, BTreeMap<String, String>>, String>> + Send;
    /// A Secret's data, `None` if there is none.
    fn secret(
        &self,
        name: &str,
    ) -> impl Future<Output = Result<Option<BTreeMap<String, String>>, String>> + Send;
    /// Makes or replaces a Secret, labelled as this driver's.
    fn put_secret(
        &self,
        name: &str,
        data: BTreeMap<String, String>,
    ) -> impl Future<Output = Result<(), String>> + Send;
    /// Deletes a Secret; one that is gone already is no error.
    fn delete_secret(&self, name: &str) -> impl Future<Output = Result<(), String>> + Send;
}

/// A `host` token the controller made, as `ListTokens` shows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostToken {
    pub id: String,
    pub name: String,
    pub used: bool,
    pub revoked: bool,
    pub expires_unix: u64,
}

/// What the cluster API does for the controller.
pub trait Hosts: Send + Sync {
    /// The `host` tokens the controller made (D598).
    fn tokens(&self) -> impl Future<Output = Result<Vec<HostToken>, String>> + Send;
    /// A new single-use `host` token for `name`, bound to the controller's
    /// realms at the join (D383).
    fn create(&self, name: &str) -> impl Future<Output = Result<String, String>> + Send;
    /// Revokes every certificate of host `name` and marks its tokens
    /// revoked (D597).
    fn revoke(&self, name: &str) -> impl Future<Output = Result<(), String>> + Send;
}

/// A token's id, as lists name it: the first 12 hex digits of its
/// secret's SHA-256.
pub fn token_id(token: &str) -> Option<String> {
    let (_, secret) = hyperstor_pki::parse_join_token(token)?;
    Some(hyperstor_pki::sha256_hex(secret.as_bytes())[..12].to_string())
}

/// Whether a Kubernetes Node's name can name a host (D261): 1-64 of
/// letters, digits, '.', '-' and '_', not starting with '-' or '.'.
/// Kubernetes allows names up to 253 characters.
pub fn valid_host(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && !name.starts_with(['-', '.'])
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'))
}

/// What a pass did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Pass {
    /// Nodes given a new token.
    pub tokens: Vec<String>,
    /// Nodes whose token left their Secret once they joined, or whose
    /// Secret went with their Node.
    pub deleted: Vec<String>,
    /// Hosts revoked as the Node they joined as is gone.
    pub revoked: Vec<String>,
    /// Nodes whose names can't name a host.
    pub skipped: Vec<String>,
}

/// One pass of the controller over every node, at `now` (Unix seconds).
/// Stops at the first error; the next pass takes up from there.
///
/// A node's Secret holds its token and its Node's uid until the node
/// joins, then the uid alone: the marker of which Node the host joined
/// as. A joined host whose marker names another uid belongs to a Node
/// gone since, and is revoked; one with no marker is taken as the
/// Node's, so a Secret deleted by hand never cuts a node off.
pub async fn reconcile(k: &impl Kube, h: &impl Hosts, now: u64) -> Result<Pass, String> {
    let nodes: BTreeMap<String, String> = k.nodes().await?.into_iter().collect();
    let tokens = h.tokens().await?;
    let secrets = k.secrets().await?;
    let joined = |n: &str| tokens.iter().any(|t| t.name == n && t.used && !t.revoked);
    let mut pass = Pass::default();
    for (n, uid) in &nodes {
        if !valid_host(n) {
            pass.skipped.push(n.clone());
            continue;
        }
        let s = secret_name(n);
        let data = secrets.get(&s);
        let marker = BTreeMap::from([(UID_KEY.to_string(), uid.clone())]);
        if joined(n) {
            match data.and_then(|d| d.get(UID_KEY)) {
                Some(u) if u != uid => {
                    // Joined as a Node gone since: a new token below.
                    h.revoke(n).await?;
                    pass.revoked.push(n.clone());
                }
                _ => {
                    if data != Some(&marker) {
                        k.put_secret(&s, marker).await?;
                        pass.deleted.push(n.clone());
                    }
                    continue;
                }
            }
        } else if let Some(d) = data
            && d.get(UID_KEY) == Some(uid)
            && d.get(TOKEN_KEY)
                .and_then(|t| token_id(t))
                .is_some_and(|id| {
                    tokens.iter().any(|t| {
                        t.id == id
                            && !t.used
                            && !t.revoked
                            && t.expires_unix > now + TOKEN_MARGIN_SECS
                    })
                })
        {
            // A token the plugin may still use.
            continue;
        }
        let token = h.create(n).await?;
        let mut d = marker;
        d.insert(TOKEN_KEY.to_string(), token);
        k.put_secret(&s, d).await?;
        pass.tokens.push(n.clone());
    }
    // Hosts that joined and whose Node is gone.
    let gone: BTreeSet<&str> = tokens
        .iter()
        .filter(|t| t.used && !t.revoked && !nodes.contains_key(&t.name))
        .map(|t| t.name.as_str())
        .collect();
    for n in gone {
        h.revoke(n).await?;
        pass.revoked.push(n.to_string());
    }
    for s in secrets.keys() {
        if let Some(n) = s.strip_prefix(SECRET_PREFIX)
            && !nodes.contains_key(n)
        {
            k.delete_secret(s).await?;
            pass.deleted.push(n.to_string());
        }
    }
    Ok(pass)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_names_follow_d261() {
        assert!(valid_host("worker-1.example"));
        assert!(valid_host("a_b"));
        assert!(!valid_host(""));
        assert!(!valid_host("-a"));
        assert!(!valid_host(".a"));
        assert!(!valid_host(&"a".repeat(65)));
        assert!(!valid_host("a/b"));
    }

    #[test]
    fn a_tokens_id_is_its_secrets_hash() {
        let secret = "ab".repeat(32);
        let t = format!("hsj1-{}-{secret}", "cd".repeat(32));
        assert_eq!(
            token_id(&t).unwrap(),
            hyperstor_pki::sha256_hex(secret.as_bytes())[..12]
        );
        assert_eq!(token_id("nope"), None);
    }
}
