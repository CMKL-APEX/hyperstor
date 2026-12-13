//! hsfs metadata servers on installed clusters (29-hsfs.md §32.4,
//! 04-decisions.md D476, D477):
//!
//! - `--fsmeta` on a map service host installs `hyperstor-fsmeta` with an
//!   `fsmeta` certificate signed there; the server fetches the sealing
//!   keys with it and is listed in the map.
//! - A host joins to run one alone with an `fsmeta` token, and no other.
//! - `--no-fsmeta` removes it.

use hyperstor_test::*;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

/// A metadata server started from an installed `fsmeta.env`, killed on
/// drop.
struct Server(Child, PathBuf);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Server {
    fn start(root: &Path, run: &Path, log: PathBuf) -> Server {
        std::fs::create_dir_all(run).unwrap();
        let child = Command::new(root.join("usr/local/bin/hyperstor-fsmeta"))
            .args(env_args(root, run, "fsmeta.env"))
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap();
        Server(child, log)
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.1).unwrap_or_default()
    }

    /// Waits for the sealing keys and a place in the map. Its first
    /// heartbeats may be refused while the map service asks the storage
    /// nodes which protocol they speak.
    fn serving(&self, what: &str) {
        wait_for(&format!("{what}'s sealing keys"), 30, || {
            self.log().contains("sealing keys [").then_some(())
        });
        wait_for(&format!("{what} in the map"), 30, || {
            self.log().contains("listed in the map").then_some(())
        });
    }
}

fn identity(root: &Path) -> hyperstor_pki::Identity {
    let cert = std::fs::read_to_string(root.join("etc/hyperstor/pki/fsmeta.crt")).unwrap();
    hyperstor_pki::identity_in(&cert).unwrap()
}

/// D476: a map service host's metadata server, and a host that joins to
/// run one alone; both seal with the cluster's keys and serve. A token of
/// another role makes none; `--no-fsmeta` takes the first away.
#[test]
fn metadata_servers_install_and_join() {
    let port = free_ports(2);
    let c = Cluster::all_in_one_with(
        "fsmeta",
        1,
        &["--fsmeta", "--fsmeta-port", &port.to_string()],
    );
    let who = identity(&c.root);
    assert_eq!(
        (who.role, who.cluster.as_str()),
        (hyperstor_pki::Role::Fsmeta, c.cluster_id.as_str())
    );
    assert!(who.id.starts_with("meta-"), "{}", who.id);
    let env = std::fs::read_to_string(c.root.join("etc/hyperstor/fsmeta.env")).unwrap();
    assert!(
        env.contains(&format!("--api {} ", c.api))
            && env.contains(&format!("--listen 0.0.0.0:{port} "))
            && env.contains(&format!("--advertise 127.0.0.1:{port}")),
        "{env}"
    );
    assert!(
        c.root
            .join("etc/systemd/system/hyperstor-fsmeta.service")
            .exists()
    );
    let first = Server::start(
        &c.root,
        &c.scratch.path("fs1-run"),
        c.scratch.path("fs1.log"),
    );
    first.serving("the member's server");

    // A host of its own, with an fsmeta token.
    let token = |role: &str, name: &str| {
        let r = c
            .ctl(&["token", "create", "--role", role, "--name", name])
            .ok();
        let f = c.scratch.path(&format!("{name}.token"));
        std::fs::write(&f, r.out.lines().next().unwrap()).unwrap();
        f
    };
    let join_args = |f: &Path| -> Vec<String> {
        [
            "--join",
            &c.api,
            "--token-file",
            f.to_str().unwrap(),
            "--role",
            "fsmeta",
            "--address",
            "127.0.0.1",
            "--fsmeta-port",
            &(port + 1).to_string(),
        ]
        .map(String::from)
        .to_vec()
    };
    let run = |root: &Path, a: &[String]| {
        let a: Vec<&str> = a.iter().map(String::as_str).collect();
        install_cmd(root, "install", &a)
    };
    // An s3 token doesn't make one.
    let other = c.scratch.path("other-root");
    link_binaries(&other);
    let r = run(&other, &join_args(&token("s3", "not-fsmeta"))).expect(1);
    assert!(r.has("isn't an fsmeta token"), "{}", r.out);
    // An fsmeta token does.
    let host = c.scratch.path("fs-root");
    link_binaries(&host);
    let r = run(&host, &join_args(&token("fsmeta", "fs-b"))).ok();
    assert!(r.has("as metadata server hyperstor://"), "{}", r.out);
    let who = identity(&host);
    assert_eq!(
        (who.role, who.id.as_str()),
        (hyperstor_pki::Role::Fsmeta, "fs-b")
    );
    let env = std::fs::read_to_string(host.join("etc/hyperstor/fsmeta.env")).unwrap();
    assert!(
        env.contains(&format!("--meta {} ", c.map))
            && env.contains(&format!("--advertise 127.0.0.1:{}", port + 1)),
        "{env}"
    );
    // No storage node or map service there; later runs need no token.
    assert!(!host.join("etc/hyperstor/meta.env").exists());
    assert!(!host.join("etc/hyperstor/node-0.env").exists());
    let r = run(&host, &[]).ok();
    assert!(r.has("Nothing to change"), "{}", r.out);
    let second = Server::start(&host, &c.scratch.path("fs2-run"), c.scratch.path("fs2.log"));
    second.serving("the joined server");

    // Taken away from the member's host.
    drop(first);
    install(&c.root, &["--no-fsmeta"]);
    assert!(!c.root.join("etc/hyperstor/fsmeta.env").exists());
    assert!(
        !c.root
            .join("etc/systemd/system/hyperstor-fsmeta.service")
            .exists()
    );
}
