//! Devices whose reads keep taking over the read timeout (D543, #701).
//!
//! A storage node no longer fails such a device itself: it reports it
//! slow (`DeviceSlow`) every second while it lasts, and the leader, which
//! sees every device, decides. A device slow on its own for
//! [`SLOW_GRACE`] is failed and placed elsewhere, as before. While most of
//! its node's devices, or a large share of the cluster's, are slow too,
//! the storage underneath is slow (a shared datastore, a SAN, a degraded
//! RAID), not the device: failing them would only add backfill to an
//! overloaded system, so none is failed, and status warns instead. I/O
//! errors and commit timeouts (D166) still fail a device at once.

use crate::ClusterMap;

/// The storage nodes' read timeout, in ms (hyperstord's `READ_TIMEOUT`,
/// D190), for status: three reads in a row past it make a device report.
pub const READ_TIMEOUT_MS: u64 = 2000;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// How long a device must report slow reads before it is failed: long
/// enough for the others under a slowdown everywhere to report too, as
/// each reports only after its own three slow reads in a row.
pub const SLOW_GRACE: Duration = Duration::from_secs(10);

/// A device still counts as slow this long after its last report; it
/// reports every second while it is.
pub const SLOW_FRESH: Duration = Duration::from_secs(3);

/// The leader's record of slow devices: when each first and last
/// reported.
#[derive(Debug, Default)]
pub struct SlowDevices {
    reports: BTreeMap<u32, (Instant, Instant)>,
}

/// What [`SlowDevices::decide`] found.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Verdict {
    /// Slow alone past the grace: fail them.
    pub fail: Vec<u32>,
    /// Slow, with most others slow too: not failed while that lasts.
    pub held: Vec<u32>,
}

impl SlowDevices {
    /// `device` reported slow reads at `now`.
    pub fn report(&mut self, device: u32, now: Instant) {
        let e = self.reports.entry(device).or_insert((now, now));
        e.1 = now;
    }

    /// Whether `device` is reporting slow reads now.
    pub fn knows(&self, device: u32) -> bool {
        self.reports.contains_key(&device)
    }

    /// Forgets reports gone stale, and devices no longer in service.
    fn prune(&mut self, map: &ClusterMap, now: Instant) {
        self.reports
            .retain(|d, (_, last)| now.duration_since(*last) < SLOW_FRESH && in_service(map, *d));
    }

    /// The slow devices now, and which of them are held (most devices
    /// slow), for status.
    pub fn state(&mut self, map: &ClusterMap, now: Instant) -> Vec<(u32, bool)> {
        self.prune(map, now);
        let slow: Vec<u32> = self.reports.keys().copied().collect();
        slow.iter()
            .map(|&d| (d, widespread(map, &slow, d)))
            .collect()
    }

    /// The devices to fail now: slow past [`SLOW_GRACE`] and not under a
    /// slowdown most devices share. They are forgotten here; the caller
    /// fails them in the map.
    pub fn decide(&mut self, map: &ClusterMap, now: Instant) -> Verdict {
        self.prune(map, now);
        let slow: Vec<u32> = self.reports.keys().copied().collect();
        let mut v = Verdict::default();
        for &d in &slow {
            if widespread(map, &slow, d) {
                v.held.push(d);
            } else if now.duration_since(self.reports[&d].0) >= SLOW_GRACE {
                v.fail.push(d);
            }
        }
        for d in &v.fail {
            self.reports.remove(d);
        }
        v
    }
}

/// In the map, in placement, on a node that is up.
fn in_service(map: &ClusterMap, device: u32) -> bool {
    map.devices
        .get(&device)
        .is_some_and(|d| d.up_in && map.nodes.get(&d.node).is_some_and(|n| n.up))
}

/// Whether `device`'s slowness is shared: with `slow` the slow devices,
/// at least half of its node's devices in service are slow (and more than
/// one), or at least a third of the cluster's (and more than one).
fn widespread(map: &ClusterMap, slow: &[u32], device: u32) -> bool {
    let Some(node) = map.devices.get(&device).map(|d| d.node) else {
        return false;
    };
    let serving: Vec<u32> = map
        .devices
        .values()
        .filter(|d| in_service(map, d.id))
        .map(|d| d.id)
        .collect();
    let on_node: Vec<u32> = serving
        .iter()
        .copied()
        .filter(|d| map.devices[d].node == node)
        .collect();
    let slow_on_node = on_node.iter().filter(|d| slow.contains(d)).count();
    let slow_all = serving.iter().filter(|d| slow.contains(d)).count();
    (slow_on_node > 1 && 2 * slow_on_node >= on_node.len())
        || (slow_all > 1 && 3 * slow_all >= serving.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 4 nodes of 3 devices (ids node*1000 + i), all up and in.
    fn map() -> ClusterMap {
        let mut m = ClusterMap::default();
        for n in 0..4u32 {
            m.nodes.insert(
                n,
                hyperstor_map::NodeInfo {
                    id: n,
                    reactors: 3,
                    rack: n,
                    up: true,
                },
            );
            for i in 0..3u32 {
                let id = n * 1000 + i;
                m.devices.insert(
                    id,
                    hyperstor_map::DeviceInfo {
                        id,
                        node: n,
                        shard: i,
                        addr: "127.0.0.1:1".parse().unwrap(),
                        weight: 1.0,
                        class: "file".into(),
                        up_in: true,
                    },
                );
            }
        }
        m
    }

    /// A device slow alone is failed once the grace is over, not before;
    /// one that stops reporting is forgotten.
    #[test]
    fn a_device_slow_alone_is_failed_after_the_grace() {
        let m = map();
        let mut s = SlowDevices::default();
        let t = Instant::now();
        s.report(1001, t);
        assert_eq!(s.decide(&m, t), Verdict::default());
        for k in 1..=10 {
            s.report(1001, t + Duration::from_secs(k));
        }
        let v = s.decide(&m, t + Duration::from_secs(10));
        assert_eq!(v.fail, vec![1001]);
        assert!(s.state(&m, t + Duration::from_secs(10)).is_empty());
        // Reports that stop: forgotten, and the grace starts again.
        s.report(2, t);
        let later = t + SLOW_FRESH + Duration::from_secs(20);
        assert_eq!(s.decide(&m, later), Verdict::default());
        s.report(2, later);
        assert!(s.decide(&m, later).fail.is_empty(), "a new grace");
    }

    /// #701: five of twelve devices on three nodes slow at once are the
    /// storage underneath: none is failed while it lasts. Once the others
    /// recover, one still slow alone is failed after its grace.
    #[test]
    fn devices_slow_together_are_not_failed() {
        let m = map();
        let mut s = SlowDevices::default();
        let t = Instant::now();
        let slow = [0, 1, 1000, 2001, 3002];
        for k in 0..30 {
            for &d in &slow {
                s.report(d, t + Duration::from_secs(k));
            }
            let v = s.decide(&m, t + Duration::from_secs(k));
            assert!(v.fail.is_empty(), "at {k} s: {v:?}");
        }
        let now = t + Duration::from_secs(29);
        let st = s.state(&m, now);
        assert_eq!(st.len(), 5);
        assert!(st.iter().all(|&(_, held)| held), "{st:?}");
        // The rest recover; 3002 stays slow, alone now.
        let after = now + SLOW_FRESH;
        s.report(3002, after);
        assert_eq!(
            s.decide(&m, after).fail,
            vec![3002],
            "slow alone since long"
        );
    }

    /// Two of a node's three devices slow: that node's storage, held.
    /// Two devices of different nodes out of twelve: two broken devices,
    /// failed.
    #[test]
    fn a_slow_node_holds_and_two_slow_devices_apart_fail() {
        let m = map();
        let t = Instant::now();
        let end = t + SLOW_GRACE;
        let mut s = SlowDevices::default();
        for d in [2000, 2001] {
            s.report(d, t);
            s.report(d, end);
        }
        let v = s.decide(&m, end);
        assert!(v.fail.is_empty() && v.held == vec![2000, 2001], "{v:?}");
        let mut s = SlowDevices::default();
        for d in [1, 3001] {
            s.report(d, t);
            s.report(d, end);
        }
        assert_eq!(s.decide(&m, end).fail, vec![1, 3001]);
    }

    /// A device out of placement or on a node that is down no longer
    /// counts, for itself or for the others' shares.
    #[test]
    fn devices_out_of_service_are_forgotten() {
        let mut m = map();
        let t = Instant::now();
        let mut s = SlowDevices::default();
        s.report(1, t);
        m.devices.get_mut(&1).unwrap().up_in = false;
        assert!(s.state(&m, t).is_empty());
        s.report(2, t);
        m.nodes.get_mut(&0).unwrap().up = false;
        assert!(s.state(&m, t).is_empty());
    }
}
