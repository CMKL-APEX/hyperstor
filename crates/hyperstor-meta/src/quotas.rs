//! hsfs quotas (29-hsfs.md §32.12, D558, D561): which filesystems are over
//! a `quota` or `refquota`, and what `df` shows in each one's mounts, from
//! the leader's space view, worked out every 30 s.
//!
//! `refquota` limits a filesystem's `referenced`, its head alone; `quota`
//! limits its `used`, with its snapshots and every child (D560). A `quota`
//! on a filesystem also covers its children. Only values set on the
//! filesystem itself, or on an ancestor filesystem for `quota`, count: a
//! tenant's or project's `quota` is HS15's, a sum over its datasets,
//! which isn't kept yet.

use crate::datasets::{self, Entry, Id};
use crate::space::SpaceView;
use hyperstor_proto::space::FsRoom;
use std::collections::{BTreeSet, HashMap};

/// The filesystems over a limit, by id, and each filesystem's room: what
/// is left before the nearest of its `refquota`, each `quota` on it or an
/// ancestor, and its pool's free space (`pool_free`, where reported).
/// `limit(id, name)` is the size property `name` set on filesystem `id`
/// itself, if any.
pub fn limits(
    entries: &[Entry],
    view: &SpaceView,
    limit: impl Fn(u128, &str) -> Option<u64>,
    pool_free: &HashMap<u32, u64>,
) -> (BTreeSet<u128>, Vec<FsRoom>) {
    let own: HashMap<u128, (u64, u64)> = view
        .filesystems
        .iter()
        .map(|f| (f.id, (f.referenced, f.snapshots)))
        .collect();
    let bytes = |e: &Entry| match e.id {
        Id::Filesystem(id) => own.get(&id).map_or(0, |(r, s)| r + s),
        _ => 0,
    };
    // A filesystem's `used`: its own bytes and its children's (D560).
    let used = |e: &Entry| {
        bytes(e)
            + datasets::descendants(entries, e)
                .into_iter()
                .map(bytes)
                .sum::<u64>()
    };
    let mut over = BTreeSet::new();
    let mut rooms = Vec::new();
    for e in entries {
        let Id::Filesystem(id) = e.id else {
            continue;
        };
        let referenced = own.get(&id).map_or(0, |(r, _)| *r);
        let mut left: Option<u64> = None;
        let mut room = |l: u64| left = Some(left.map_or(l, |x| x.min(l)));
        if let Some(q) = limit(id, "refquota") {
            if referenced >= q {
                over.insert(id);
            }
            room(q.saturating_sub(referenced));
        }
        for a in std::iter::once(e).chain(datasets::ancestors(entries, e)) {
            let Id::Filesystem(aid) = a.id else {
                continue;
            };
            if let Some(q) = limit(aid, "quota") {
                let u = used(a);
                if u >= q {
                    over.insert(id);
                }
                room(q.saturating_sub(u));
            }
        }
        if let Some(&free) = pool_free.get(&e.pool) {
            room(free);
        }
        rooms.push(FsRoom {
            fs: id,
            referenced,
            avail: left,
        });
    }
    rooms.sort_by_key(|r| r.fs);
    (over, rooms)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::space::FsSpace;

    fn fs(id: u128, name: &str, referenced: u64, snapshots: u64) -> (Entry, FsSpace) {
        (
            Entry {
                id: Id::Filesystem(id),
                tenant: 1,
                project: 2,
                name: name.into(),
                pool: 3,
            },
            FsSpace {
                id,
                pool: 3,
                tenant: 1,
                project: 2,
                name: name.into(),
                referenced,
                snapshots,
                files: None,
            },
        )
    }

    /// `refquota` counts the head alone; `quota` snapshots and children
    /// too, and refuses in every child; the nearest limit, or the pool's
    /// free space, is what is left.
    #[test]
    fn limits_count_as_their_properties_say() {
        let (entries, filesystems): (Vec<_>, Vec<_>) = [
            fs(1, "home", 10, 5),
            fs(2, "home/a", 40, 0),
            fs(3, "home/b", 1, 0),
            fs(4, "web", 30, 70),
            fs(5, "logs", 0, 0),
        ]
        .into_iter()
        .unzip();
        let view = SpaceView {
            filesystems,
            complete: true,
            ..Default::default()
        };
        let set: HashMap<(u128, &str), u64> = [
            // home's used: 10 + 5 + 40 + 1 = 56.
            ((1, "quota"), 60),
            // web's referenced is 30, its used 100.
            ((4, "refquota"), 30),
            ((2, "refquota"), 100),
        ]
        .into();
        let limit = |id: u128, name: &str| set.get(&(id, name)).copied();
        let pool: HashMap<u32, u64> = [(3, 1000)].into();
        let (over, rooms) = limits(&entries, &view, limit, &pool);
        assert_eq!(over, [4].into());
        let room = |id| rooms.iter().find(|r| r.fs == id).unwrap();
        assert_eq!(room(1).avail, Some(4));
        // Its own refquota leaves 60, home's quota 4.
        assert_eq!(room(2).avail, Some(4));
        assert_eq!(room(2).referenced, 40);
        assert_eq!(room(3).avail, Some(4));
        assert_eq!(room(4).avail, Some(0));
        // No limit: the pool's free space, or nothing known.
        assert_eq!(room(5).avail, Some(1000));
        let (_, rooms) = limits(&entries, &view, |_, _| None, &HashMap::new());
        assert!(rooms.iter().all(|r| r.avail.is_none()));
        // A child grows past its ancestor's quota: every filesystem under
        // it is over, the ancestor too.
        let mut grown = view.clone();
        grown.filesystems[2].referenced = 5;
        let (over, _) = limits(&entries, &grown, limit, &pool);
        assert_eq!(over, [1, 2, 3, 4].into());
    }
}
