//! The controller's node identities (31-csi.md §34.6; D402, D597, D598)
//! against a model of Kubernetes, the cluster API's tokens and
//! certificates, and each node's machine: Nodes come and go, and come
//! back under the same names as other machines; plugins join with the
//! token in their Secret, and some joins' answers are lost; tokens
//! expire; any call may fail before or after it takes effect.
//!
//! At every step the controller never revokes the certificate a present
//! Node's machine holds, and never hands a node another's token. Once
//! things are quiet (no faults, no Node changes, an operator revoking a
//! host whose join answer was lost) every Node's machine holds a live
//! certificate for its name, no certificate outlives its machine, and
//! each node's Secret holds only its Node's uid.

use hyperstor_csi::identities::{
    HostToken, Hosts, Kube, SECRET_PREFIX, TOKEN_KEY, UID_KEY, reconcile, secret_name, valid_host,
};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug)]
struct Token {
    id: String,
    name: String,
    token: String,
    used: bool,
    revoked: bool,
    expires: u64,
}

#[derive(Clone, Debug)]
struct Cert {
    host: String,
    /// The uid of the machine that holds it, if one does.
    machine: Option<String>,
    revoked: bool,
}

#[derive(Debug)]
struct Machine {
    uid: String,
    /// Its certificate, by index into `certs`.
    cert: Option<usize>,
    /// Its join's answer was lost: its token is used, it has no
    /// certificate, and an operator revokes the host to start again.
    lost: bool,
}

struct World {
    rng: StdRng,
    now: u64,
    next: u64,
    fault: f64,
    /// Node name → its machine (its uid is the Node's).
    nodes: BTreeMap<String, Machine>,
    secrets: BTreeMap<String, BTreeMap<String, String>>,
    tokens: Vec<Token>,
    certs: Vec<Cert>,
    log: Vec<String>,
}

impl World {
    fn fails(&mut self) -> bool {
        self.fault > 0.0 && self.rng.random_bool(self.fault)
    }

    /// Fails before the effect, or after it (the answer lost), or not.
    fn call<T>(&mut self, what: &str, f: impl FnOnce(&mut World) -> T) -> Result<T, String> {
        if self.fails() {
            self.log.push(format!("{what}: failed before"));
            return Err(format!("{what}: injected"));
        }
        let r = f(self);
        if self.fails() {
            self.log.push(format!("{what}: done, answer lost"));
            return Err(format!("{what}: injected after"));
        }
        self.log.push(what.to_string());
        Ok(r)
    }

    fn hex(&mut self) -> String {
        (0..32)
            .map(|_| format!("{:02x}", self.rng.random::<u8>()))
            .collect()
    }

    fn live_cert_of(&self, n: &str) -> Option<usize> {
        let m = self.nodes.get(n)?;
        m.cert.filter(|c| !self.certs[*c].revoked)
    }

    /// The plugin on node `n`'s machine, if it has no identity: joins with
    /// its Secret's token if the API would take it.
    fn plugin(&mut self, n: &str, lose: bool) {
        if self.nodes.get(n).is_none_or(|m| m.cert.is_some()) {
            return;
        }
        // The plugin takes only a token made for its own Node.
        let uid = self.nodes[n].uid.clone();
        let Some(token) = self
            .secrets
            .get(&secret_name(n))
            .filter(|d| d.get(UID_KEY) == Some(&uid))
            .and_then(|d| d.get(TOKEN_KEY))
            .cloned()
        else {
            return;
        };
        let now = self.now;
        let Some(t) = self
            .tokens
            .iter_mut()
            .find(|t| t.token == token && !t.used && !t.revoked && t.expires > now)
        else {
            return;
        };
        t.used = true;
        // The join's certificate is for the token's name (D383).
        let host = t.name.clone();
        assert_eq!(host, n, "node {n} was handed {host}'s token");
        self.certs.push(Cert {
            host,
            machine: (!lose).then_some(uid),
            revoked: false,
        });
        let c = self.certs.len() - 1;
        let m = self.nodes.get_mut(n).unwrap();
        if lose {
            m.lost = true;
        } else {
            m.cert = Some(c);
        }
        self.log.push(format!(
            "plugin {n} joined{}",
            if lose { ", answer lost" } else { "" }
        ));
    }

    /// `hsctl cert revoke --host` and the controller's RevokeHost alike.
    fn revoke_host(&mut self, n: &str) {
        for t in &mut self.tokens {
            if t.name == n && t.used {
                t.revoked = true;
            }
        }
        for c in &mut self.certs {
            if c.host == n {
                c.revoked = true;
            }
        }
    }
}

#[derive(Clone)]
struct Fake(Arc<Mutex<World>>);

impl Fake {
    fn w(&self) -> std::sync::MutexGuard<'_, World> {
        self.0.lock().unwrap()
    }
}

impl Kube for Fake {
    async fn nodes(&self) -> Result<Vec<(String, String)>, String> {
        self.w().call("nodes", |w| {
            w.nodes
                .iter()
                .map(|(n, m)| (n.clone(), m.uid.clone()))
                .collect()
        })
    }

    async fn secrets(&self) -> Result<BTreeMap<String, BTreeMap<String, String>>, String> {
        self.w().call("secrets", |w| w.secrets.clone())
    }

    async fn node_uid(&self, name: &str) -> Result<Option<String>, String> {
        self.w()
            .call("node", |w| w.nodes.get(name).map(|m| m.uid.clone()))
    }

    async fn secret(&self, name: &str) -> Result<Option<BTreeMap<String, String>>, String> {
        self.w().call("secret", |w| w.secrets.get(name).cloned())
    }

    async fn put_secret(&self, name: &str, data: BTreeMap<String, String>) -> Result<(), String> {
        let name = name.to_string();
        self.w().call(&format!("put {name}"), move |w| {
            let n = name.strip_prefix(SECRET_PREFIX).unwrap();
            if let Some(t) = data.get(TOKEN_KEY) {
                let made = w.tokens.iter().find(|x| &x.token == t).unwrap();
                assert_eq!(made.name, n, "Secret {name} given {}'s token", made.name);
            }
            assert!(data.contains_key(UID_KEY), "{name}: {data:?}");
            w.secrets.insert(name, data);
        })
    }

    async fn delete_secret(&self, name: &str) -> Result<(), String> {
        let name = name.to_string();
        self.w().call(&format!("delete {name}"), move |w| {
            w.secrets.remove(&name);
        })
    }
}

impl Hosts for Fake {
    async fn tokens(&self) -> Result<Vec<HostToken>, String> {
        self.w().call("tokens", |w| {
            w.tokens
                .iter()
                .map(|t| HostToken {
                    id: t.id.clone(),
                    name: t.name.clone(),
                    used: t.used,
                    revoked: t.revoked,
                    expires_unix: t.expires,
                })
                .collect()
        })
    }

    async fn create(&self, name: &str) -> Result<String, String> {
        let name = name.to_string();
        self.w().call(&format!("create {name}"), move |w| {
            let (pin, secret) = (w.hex(), w.hex());
            let token = format!("hsj1-{pin}-{secret}");
            let id = hyperstor_pki::sha256_hex(secret.as_bytes())[..12].to_string();
            let expires = w.now + 3600;
            w.tokens.push(Token {
                id,
                name,
                token: token.clone(),
                used: false,
                revoked: false,
                expires,
            });
            token
        })
    }

    async fn revoke(&self, name: &str) -> Result<(), String> {
        let name = name.to_string();
        self.w().call(&format!("revoke {name}"), move |w| {
            // Never the certificate a present Node's machine holds.
            if let Some(m) = w.nodes.get(&name) {
                assert!(
                    w.live_cert_of(&name).is_none(),
                    "revoked host {name}, whose machine {} holds a live certificate",
                    m.uid
                );
            }
            w.revoke_host(&name);
        })
    }
}

const NAMES: [&str; 5] = ["n1", "n2", "n3", "n4.example", "n5"];

fn run(seed: u64, fault: f64) {
    let long = "x".repeat(70);
    let w = World {
        rng: StdRng::seed_from_u64(seed),
        now: 1_000_000,
        next: 0,
        fault,
        nodes: BTreeMap::new(),
        secrets: BTreeMap::new(),
        tokens: Vec::new(),
        certs: Vec::new(),
        log: Vec::new(),
    };
    let f = Fake(Arc::new(Mutex::new(w)));
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let pass = |f: &Fake| {
        let now = f.w().now;
        let _ = rt.block_on(reconcile(f, f, now));
    };
    let dump = |w: &World| {
        format!(
            "seed {seed} fault {fault}\nnodes {:?}\nsecrets {:?}\ntokens {:?}\ncerts {:?}\nlog tail {:?}",
            w.nodes,
            w.secrets,
            w.tokens,
            w.certs,
            &w.log[w.log.len().saturating_sub(40)..]
        )
    };
    for _ in 0..300 {
        let step = f.w().rng.random_range(0..100);
        match step {
            // A Node made, under a name used before or not.
            0..10 => {
                let mut w = f.w();
                let i = w.rng.random_range(0..=NAMES.len());
                let n = if i == NAMES.len() {
                    long.clone()
                } else {
                    NAMES[i].to_string()
                };
                if !w.nodes.contains_key(&n) {
                    w.next += 1;
                    let uid = format!("uid-{}", w.next);
                    w.nodes.insert(
                        n,
                        Machine {
                            uid,
                            cert: None,
                            lost: false,
                        },
                    );
                }
            }
            // A Node gone, its machine with it.
            10..16 => {
                let mut w = f.w();
                let names: Vec<String> = w.nodes.keys().cloned().collect();
                if !names.is_empty() {
                    let n = names[w.rng.random_range(0..names.len())].clone();
                    if let Some(c) = w.nodes.remove(&n).unwrap().cert {
                        w.certs[c].machine = None;
                    }
                }
            }
            // A plugin tries.
            16..50 => {
                let mut w = f.w();
                let names: Vec<String> = w.nodes.keys().cloned().collect();
                if !names.is_empty() {
                    let n = names[w.rng.random_range(0..names.len())].clone();
                    let lose = w.fault > 0.0 && w.rng.random_bool(0.1);
                    w.plugin(&n, lose);
                }
            }
            // Time passes.
            50..60 => {
                let mut w = f.w();
                let d = w.rng.random_range(0..2000);
                w.now += d;
            }
            _ => pass(&f),
        }
    }
    // Quiet: no faults, no Node changes; an operator revokes a host whose
    // join answer was lost (its token used, its machine without it).
    f.w().fault = 0.0;
    for _ in 0..4 {
        pass(&f);
        let names: Vec<String> = f.w().nodes.keys().cloned().collect();
        for n in &names {
            f.w().plugin(n, false);
        }
        pass(&f);
        let mut w = f.w();
        let stuck: Vec<String> = names
            .iter()
            .filter(|n| w.nodes[*n].lost && w.nodes[*n].cert.is_none())
            .cloned()
            .collect();
        for n in stuck {
            w.log.push(format!("operator revokes {n}"));
            w.revoke_host(&n);
            w.nodes.get_mut(&n).unwrap().lost = false;
        }
    }
    pass(&f);
    pass(&f);
    let w = f.w();
    for (n, m) in &w.nodes {
        if !valid_host(n) {
            assert!(!w.secrets.contains_key(&secret_name(n)), "{}", dump(&w));
            assert!(!w.tokens.iter().any(|t| &t.name == n), "{}", dump(&w));
            continue;
        }
        assert!(
            w.live_cert_of(n).is_some(),
            "node {n} has no identity\n{}",
            dump(&w)
        );
        assert_eq!(
            w.secrets.get(&secret_name(n)),
            Some(&BTreeMap::from([(UID_KEY.to_string(), m.uid.clone())])),
            "node {n}'s Secret\n{}",
            dump(&w)
        );
    }
    for c in w.certs.iter().filter(|c| !c.revoked) {
        let held = c
            .machine
            .as_ref()
            .is_some_and(|uid| w.nodes.get(&c.host).is_some_and(|m| &m.uid == uid));
        assert!(
            held,
            "live certificate {c:?} outlives its machine\n{}",
            dump(&w)
        );
    }
    for s in w.secrets.keys() {
        let n = s.strip_prefix(SECRET_PREFIX).unwrap();
        assert!(
            w.nodes.contains_key(n),
            "Secret {s} outlives its Node\n{}",
            dump(&w)
        );
    }
}

#[test]
fn node_identities_follow_nodes_through_failures_and_restarts() {
    for seed in 0..200 {
        run(seed, 0.0);
        run(seed, 0.15);
    }
}
