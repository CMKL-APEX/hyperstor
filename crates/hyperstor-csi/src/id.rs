//! Volume ids derived from CSI names (31-csi.md §34.3, D397).
//!
//! Kubernetes retries `CreateVolume` with the same name after a lost
//! answer. The id is the first 128 bits of SHA-256 of the Kubernetes
//! cluster's id and the request's name, so a retry asks for the same id
//! and finds the volume it made; the cluster's id keeps two Kubernetes
//! clusters' `pvc-<uid>` names apart.

/// The volume id for CSI name `name` in Kubernetes cluster `cluster`: 32
/// lowercase hexadecimal digits, as the cluster API takes them.
pub fn volume_id(cluster: &str, name: &str) -> String {
    let mut h = aws_lc_rs::digest::Context::new(&aws_lc_rs::digest::SHA256);
    h.update(&(cluster.len() as u64).to_be_bytes());
    h.update(cluster.as_bytes());
    h.update(name.as_bytes());
    let d = h.finish();
    d.as_ref()[..16]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Whether `id` looks like a volume id: 32 hexadecimal digits.
pub fn is_volume_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_stable_and_kept_apart_by_cluster() {
        let a = volume_id("k8s-a", "pvc-1");
        assert_eq!(a, volume_id("k8s-a", "pvc-1"));
        assert!(is_volume_id(&a));
        assert_ne!(a, volume_id("k8s-b", "pvc-1"));
        assert_ne!(a, volume_id("k8s-a", "pvc-2"));
        // The cluster's length is hashed too: no shifting of bytes
        // between the two makes the same id.
        assert_ne!(volume_id("k8s-a", "bc"), volume_id("k8s-ab", "c"));
        assert!(!is_volume_id("pvc-1"));
        assert!(!is_volume_id(&a[1..]));
    }
}
