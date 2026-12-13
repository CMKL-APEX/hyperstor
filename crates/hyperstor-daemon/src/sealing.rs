//! A storage node's identity for fetching the sealing keys
//! ([`hyperstor_api::sealing`]; 04-decisions.md D370, D378).

pub use hyperstor_api::sealing::{EVERY, RETRY, Sealing, Source, start};
use std::sync::Arc;

/// Node `node`'s identity for the cluster API, from `dir`: its own
/// `node-N.crt` on a map service member's host (D378); `node.crt` on a
/// host that joined as a storage host; else the member's `api.crt`, on a
/// member host installed before nodes had their own (D370).
pub fn identity(
    dir: &std::path::Path,
    node: u32,
) -> Result<Arc<hyperstor_pki::ClientConfig>, String> {
    let (chain, key, root) = hyperstor_pki::identity_files(dir, &identity_names(node))?;
    hyperstor_pki::client_config(&chain, &key, &root).map(Arc::new)
}

/// The certificates node `node` may hold, its own first (D378).
pub fn identity_names(node: u32) -> Vec<String> {
    vec![
        format!("node-{node}"),
        "node".to_string(),
        "api".to_string(),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_identity_is_the_nodes_or_the_members() {
        let dir = tempfile::tempdir().unwrap();
        let e = identity(dir.path(), 3).err().unwrap();
        assert!(e.contains("no node-3.key, node.key, api.key"), "{e}");
        // A key without its certificate says which file is missing.
        std::fs::write(dir.path().join("api.key"), "x").unwrap();
        let e = identity(dir.path(), 3).err().unwrap();
        assert!(e.contains("api.crt"), "{e}");
        std::fs::write(dir.path().join("node.key"), "x").unwrap();
        let e = identity(dir.path(), 3).err().unwrap();
        assert!(e.contains("node.crt"), "{e}");
        // The node's own before the host's, and not another node's.
        std::fs::write(dir.path().join("node-4.key"), "x").unwrap();
        let e = identity(dir.path(), 3).err().unwrap();
        assert!(e.contains("node.crt"), "{e}");
        std::fs::write(dir.path().join("node-3.key"), "x").unwrap();
        let e = identity(dir.path(), 3).err().unwrap();
        assert!(e.contains("node-3.crt"), "{e}");
    }
}
