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

/// The CSI id of the snapshot of volume `volume` at `epoch` (§34.5).
pub fn snapshot_id(volume: &str, epoch: u64) -> String {
    format!("{volume}@{epoch}")
}

/// The volume and epoch of a snapshot's CSI id, if it is one: only as
/// [`snapshot_id`] writes it, so a snapshot has one id.
pub fn parse_snapshot_id(id: &str) -> Option<(&str, u64)> {
    let (v, e) = id.split_once('@')?;
    let epoch: u64 = e.parse().ok()?;
    (is_volume_id(v) && epoch.to_string() == e).then_some((v, epoch))
}

/// What the names of snapshots taken to clone a volume start with: those
/// are the driver's own, and no VolumeSnapshot's.
const CLONED: &str = "csi-clone-";

/// The name of the snapshot of a source volume that volume `clone`, of
/// Kubernetes cluster `cluster`, is cloned from.
pub fn clone_snapshot(cluster: &str, clone: &str) -> String {
    format!("{CLONED}{}-{clone}", cluster_tag(cluster))
}

/// The clone a snapshot of that name was taken for, if it was by this
/// Kubernetes cluster's driver: another's clones may be out of its reach.
pub fn cloned_for<'a>(cluster: &str, name: &'a str) -> Option<&'a str> {
    let id = name
        .strip_prefix(CLONED)?
        .strip_prefix(&cluster_tag(cluster))?
        .strip_prefix('-')?;
    is_volume_id(id).then_some(id)
}

/// Whether a snapshot's name is a clone's, by any cluster's driver.
pub fn is_clone_snapshot(name: &str) -> bool {
    name.strip_prefix(CLONED)
        .and_then(|r| r.split_once('-'))
        .is_some_and(|(tag, id)| tag.len() == 8 && is_volume_id(id))
}

fn cluster_tag(cluster: &str) -> String {
    volume_id(cluster, "")[..8].to_string()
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

    #[test]
    fn snapshot_ids_and_clone_snapshots_parse_back() {
        let v = volume_id("k8s-a", "pvc-1");
        assert_eq!(
            parse_snapshot_id(&snapshot_id(&v, 7)),
            Some((v.as_str(), 7))
        );
        for bad in [
            "",
            "x@1",
            &v,
            &format!("{v}@"),
            &format!("{v}@07"),
            &format!("{v}@+7"),
        ] {
            assert_eq!(parse_snapshot_id(bad), None, "{bad}");
        }
        let n = clone_snapshot("k8s-a", &v);
        assert_eq!(cloned_for("k8s-a", &n), Some(v.as_str()));
        assert_eq!(cloned_for("k8s-b", &n), None);
        assert!(is_clone_snapshot(&n));
        assert!(!is_clone_snapshot("snapshot-1") && !is_clone_snapshot("csi-clone-nightly"));
    }
}
