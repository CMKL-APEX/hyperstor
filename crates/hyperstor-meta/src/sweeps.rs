//! Dedup's sweeps (34-dedup.md §37.10.6; D494, D504): one per pool with
//! dedup on, for every domain whose content objects it holds. The leader
//! numbers them; each PG's primary scans its PG's reference runs and marks
//! the content objects they name with the running sweep, then reports the
//! PG. A sweep is complete when every PG of the pool has reported it under
//! the PG epoch and PG count the map has now; content PGs then free the
//! content objects marked neither by it nor by the one before.
//!
//! The leader keeps each pool's numbers as rows `dedup/sweep/…` of
//! `Table::Settings`, so a new leader goes on from them; reports are kept
//! in memory for one lead, so a new leader's sweep waits for every PG to
//! report again. Numbers that go back (a leader that read an older copy)
//! free less, never more: a content object's mark is only raised, and
//! freeing asks for one at most two below the last sweep complete.

use crate::ClusterMap;
use crate::store::{self, Db, Origin, Table};
use glidex_raftstore::store::{StoreError, definition};
use hyperstor_codec::{Dec, DecodeError, Enc};
use redb::ReadableTable as _;
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

/// How often a pool is swept, by default: daily (§37.10.6).
pub const EVERY: Duration = Duration::from_secs(24 * 3600);

/// A pool's sweeps: the one running and the last complete; `running` is
/// `complete` while none runs. Both start at 0, which no sweep is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Sweep {
    pub running: u64,
    pub complete: u64,
}

impl Sweep {
    /// Whether a sweep is running.
    pub fn runs(&self) -> bool {
        self.running > self.complete
    }
}

/// PGs' reports for the running sweep: (pool, PG) → (PG epoch, the pool's
/// PG count, sweep), each scanned whole under that epoch.
pub type Reports = HashMap<(u32, u32), (u64, u32, u64)>;

/// Notes the reports of `pool`'s PGs `pgs`, as (PG, PG epoch, PG count,
/// sweep): a later one replaces an earlier.
pub fn note(reports: &mut Reports, pool: u32, pgs: &[(u32, u64, u32, u64)]) {
    for &(pg, epoch, count, sweep) in pgs {
        reports.insert((pool, pg), (epoch, count, sweep));
    }
}

/// Whether every PG of `pool` in `map` reported `sweep` under the PG
/// epoch and PG count it has now. Never while the pool splits, whose
/// objects move between PGs (D187), nor for a pool without PGs.
pub fn all_reported(reports: &Reports, map: &ClusterMap, pool: u32, sweep: u64) -> bool {
    let Some(p) = map.pools.get(&pool) else {
        return false;
    };
    if p.split.is_some() || p.pg_count == 0 {
        return false;
    }
    (0..p.pg_count).all(|pg| {
        let Some(info) = map.pg(pool, pg) else {
            return false;
        };
        reports.get(&(pool, pg)) == Some(&(info.epoch, p.pg_count, sweep))
    })
}

/// What the leader does next for a pool, given its sweeps, whether every
/// PG reported the running one, and how long since the last ended (or
/// since this lead began): `Some` with the new numbers, or `None`.
pub fn step(s: Sweep, all_in: bool, since: Duration, every: Duration) -> Option<Sweep> {
    if s.runs() {
        return all_in.then_some(Sweep {
            running: s.running,
            complete: s.running,
        });
    }
    (since >= every).then_some(Sweep {
        running: s.running + 1,
        complete: s.complete,
    })
}

/// The highest mark a content object may carry and still be freed once
/// sweep `complete` is: neither it nor the one before marked it (D504).
/// None before two sweeps have completed.
pub fn free_at_most(complete: u64) -> Option<u64> {
    complete.checked_sub(2)
}

const PREFIX: &str = "dedup/sweep/";
/// Just past every row of [`PREFIX`] ('0' follows '/').
const END: &str = "dedup/sweep0";

fn key(pool: u32) -> String {
    format!("{PREFIX}{pool:08x}")
}

fn parse_key(k: &str) -> Option<u32> {
    let rest = k.strip_prefix(PREFIX)?;
    (rest.len() == 8).then_some(())?;
    u32::from_str_radix(rest, 16).ok()
}

pub fn encode(s: &Sweep) -> Vec<u8> {
    let mut e = Enc::new();
    e.u8(1).u64(s.running).u64(s.complete);
    e.into_vec()
}

pub fn decode(b: &[u8]) -> Result<Sweep, DecodeError> {
    let mut d = Dec::new(b);
    let format = d.u8()?;
    if format != 1 {
        return Err(DecodeError::Invalid {
            field: "dedup sweep record format",
            value: format as u64,
        });
    }
    Ok(Sweep {
        running: d.u64()?,
        complete: d.u64()?,
    })
}

/// Every pool's sweeps in this member's applied copy of the store.
pub fn load(db: &Db) -> Result<BTreeMap<u32, Sweep>, String> {
    let txn = db.begin_read().map_err(|e| e.to_string())?;
    let Ok(t) = txn.open_table(definition::<store::MapSchema>(Table::Settings)) else {
        return Ok(BTreeMap::new());
    };
    let mut out = BTreeMap::new();
    for row in t.range(PREFIX..END).map_err(|e| e.to_string())? {
        let (k, v) = row.map_err(|e| e.to_string())?;
        let Some(pool) = parse_key(k.value()) else {
            continue;
        };
        // A row this build can't read is left for one that can.
        if let Ok(s) = decode(v.value()) {
            out.insert(pool, s);
        }
    }
    Ok(out)
}

/// Writes a pool's sweeps. Only the leader; it waits for the group to
/// commit.
pub fn write(db: &Db, pool: u32, s: &Sweep) -> Result<(), String> {
    db.write(Origin::Leader, |tx| -> Result<(), StoreError> {
        let mut t = tx.open_table(definition::<store::MapSchema>(Table::Settings))?;
        t.insert(key(pool).as_str(), encode(s).as_slice())?;
        Ok(())
    })
    .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sweep_starts_after_its_interval_and_completes_when_all_report() {
        let every = Duration::from_secs(10);
        let idle = Sweep::default();
        assert_eq!(step(idle, false, Duration::from_secs(9), every), None);
        let s1 = step(idle, false, every, every).unwrap();
        assert_eq!(
            s1,
            Sweep {
                running: 1,
                complete: 0
            }
        );
        assert!(s1.runs());
        assert_eq!(step(s1, false, every * 9, every), None, "waits for reports");
        let done = step(s1, true, Duration::ZERO, every).unwrap();
        assert_eq!(
            done,
            Sweep {
                running: 1,
                complete: 1
            }
        );
        assert!(!done.runs());
        assert_eq!(free_at_most(1), None, "nothing freed before two sweeps");
        assert_eq!(free_at_most(2), Some(0), "unmarked objects count as 0");
        assert_eq!(free_at_most(7), Some(5));
        assert_eq!(decode(&encode(&s1)).unwrap(), s1);
        assert_eq!(parse_key(&key(0x1234)), Some(0x1234));
        assert_eq!(parse_key("dedup/sweep/zz"), None);
    }

    #[test]
    fn a_sweep_completes_only_with_every_pg_at_its_epoch_and_count() {
        let mut m = ClusterMap::new(7);
        for n in 0..4 {
            let addrs: Vec<std::net::SocketAddr> = (0..2)
                .map(|i| format!("127.0.0.1:{}", 7000 + n * 10 + i).parse().unwrap())
                .collect();
            m.add_node(n, &addrs, 0);
        }
        m.add_pool(crate::replicated_pool(1, "rbd", 3, 4));
        m.recompute();
        let at = |pg: u32| m.pg(1, pg).unwrap().epoch;
        let mut r = Reports::new();
        note(
            &mut r,
            1,
            &[(0, at(0), 4, 2), (1, at(1), 4, 2), (2, at(2), 4, 2)],
        );
        assert!(!all_reported(&r, &m, 1, 2), "PG 3 hasn't reported");
        note(&mut r, 1, &[(3, at(3), 4, 1)]);
        assert!(!all_reported(&r, &m, 1, 2), "PG 3 reported another sweep");
        note(&mut r, 1, &[(3, at(3) + 1, 4, 2)]);
        assert!(!all_reported(&r, &m, 1, 2), "under another PG epoch");
        note(&mut r, 1, &[(3, at(3), 8, 2)]);
        assert!(!all_reported(&r, &m, 1, 2), "under another PG count");
        note(&mut r, 1, &[(3, at(3), 4, 2)]);
        assert!(all_reported(&r, &m, 1, 2));
        assert!(!all_reported(&r, &m, 2, 2), "no such pool");
    }
}
