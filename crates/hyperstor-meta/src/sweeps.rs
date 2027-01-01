//! Dedup's sweeps (34-dedup.md §37.10.6; D494, D504): one per pool with
//! dedup on, or with dedup off while it still holds content objects
//! (D555), for every domain whose content objects it holds. The leader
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
//!
//! Each PG's report also counts its bytes (D555, §37.10.5): those its
//! reference runs name and those of its own content objects. When every
//! PG of a sweep counted, their sums are the pool's, kept with its
//! numbers until the next sweep measures again: `saved by dedup` is the
//! first less the second.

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
/// `measured`: bytes referenced and bytes in content objects, as the last
/// complete sweep that every PG counted for found them (D555).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Sweep {
    pub running: u64,
    pub complete: u64,
    pub measured: Option<(u64, u64)>,
}

impl Sweep {
    /// Whether a sweep is running.
    pub fn runs(&self) -> bool {
        self.running > self.complete
    }

    /// Whether the pool is swept with dedup off (D555): it was swept
    /// before, and its content objects weren't all gone when last
    /// measured (or it hasn't been measured), or a sweep is running.
    pub fn swept_off(&self) -> bool {
        self.runs() || (self.complete > 0 && self.measured.is_none_or(|(_, c)| c > 0))
    }

    /// Bytes saved by dedup at the last measure: referenced less held in
    /// content objects (§37.10.5); none if more is held than referenced.
    pub fn saved(&self) -> Option<u64> {
        self.measured.map(|(r, c)| r.saturating_sub(c))
    }
}

/// PGs' byte counts for a sweep: (pool, PG) → (sweep, bytes referenced,
/// bytes in content objects), as each PG's report gave them (D555).
pub type Counts = HashMap<(u32, u32), (u64, u64, u64)>;

/// Notes the counts of `pool`'s PGs `pgs`, in the order of `bytes`.
pub fn count(counts: &mut Counts, pool: u32, pgs: &[(u32, u64, u32, u64)], bytes: &[(u64, u64)]) {
    for (&(pg, _, _, sweep), &(r, c)) in pgs.iter().zip(bytes) {
        counts.insert((pool, pg), (sweep, r, c));
    }
}

/// The pool's bytes for `sweep`, summed over its PGs, if every PG of
/// `pool` in `map` counted for it (a PG reported by a node from before
/// D555 counted nothing).
pub fn measured(counts: &Counts, map: &ClusterMap, pool: u32, sweep: u64) -> Option<(u64, u64)> {
    let p = map.pools.get(&pool)?;
    let mut sum = (0u64, 0u64);
    for pg in 0..p.pg_count {
        let &(s, r, c) = counts.get(&(pool, pg))?;
        if s != sweep {
            return None;
        }
        sum = (sum.0.saturating_add(r), sum.1.saturating_add(c));
    }
    Some(sum)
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
            measured: s.measured,
        });
    }
    (since >= every).then_some(Sweep {
        running: s.running + 1,
        complete: s.complete,
        measured: s.measured,
    })
}

/// Why a sweep can't start now ([`start_now`]): a pool with dedup off
/// that isn't swept (D555).
pub const NOTHING_TO_SWEEP: &str = "nothing to sweep";

/// A sweep started at once rather than when its time comes (D571):
/// `Ok(Some)` with the new numbers; `Ok(None)` while one runs, which goes
/// on (it is the one asked for); refused for a pool with dedup off that
/// isn't swept ([`Sweep::swept_off`]), as its nodes don't ask.
pub fn start_now(s: Sweep, on: bool) -> Result<Option<Sweep>, String> {
    if s.runs() {
        return Ok(None);
    }
    if !on && !s.swept_off() {
        return Err(format!(
            "{NOTHING_TO_SWEEP}: dedup is off and the pool holds no content objects"
        ));
    }
    Ok(Some(Sweep {
        running: s.running + 1,
        ..s
    }))
}

/// `s` with its running sweep `sweep` abandoned (D587): none runs, and the
/// next takes the same number. So complete sweeps are numbered one after
/// another, and what [`free_at_most`] frees was still missed by two of
/// them (D504); a mark the abandoned one made only keeps its object a
/// sweep longer. `None` if `sweep` isn't the one running.
pub fn abandon(s: Sweep, sweep: u64) -> Option<Sweep> {
    (s.runs() && s.running == sweep).then_some(Sweep {
        running: s.complete,
        ..s
    })
}

/// The highest mark a content object may carry and still be freed once
/// sweep `complete` is: neither it nor the one before marked it (D504).
/// None before two sweeps have completed.
pub fn free_at_most(complete: u64) -> Option<u64> {
    complete.checked_sub(2)
}

/// How freeing after a pool's sweeps last ended (D588), kept so that a new
/// leader neither starts the operation again nor lets a cancelled one go
/// on: the complete sweep it was for, and whether it was cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FreeEnd {
    pub sweep: u64,
    pub cancelled: bool,
}

impl FreeEnd {
    /// Whether nodes free nothing more after sweep `complete`: its freeing
    /// was cancelled. A later sweep's isn't.
    pub fn holds(&self, complete: u64) -> bool {
        self.cancelled && self.sweep == complete
    }
}

/// PGs' last freeing: (pool, PG) → the complete sweep it was for (D588).
pub type Freed = HashMap<(u32, u32), u64>;

/// Notes the PGs of `pool` freed, each for a sweep: the latest is kept.
pub fn note_freed(freed: &mut Freed, pool: u32, pgs: &[(u32, u64)]) {
    for &(pg, sweep) in pgs {
        let e = freed.entry((pool, pg)).or_default();
        *e = sweep.max(*e);
    }
}

/// How many of the `pgs` PGs of `pool` freed for `sweep` or a later one,
/// which frees all that `sweep` would.
pub fn freed_for(freed: &Freed, pool: u32, pgs: u32, sweep: u64) -> u32 {
    (0..pgs)
        .filter(|pg| freed.get(&(pool, *pg)).is_some_and(|s| *s >= sweep))
        .count() as u32
}

/// The sweep a pool's next `dedup-free` operation is for (D588): the last
/// complete, unless its freeing ended, or it frees nothing (the first).
pub fn free_due(s: Sweep, on: bool, ended: FreeEnd) -> Option<u64> {
    ((on || s.swept_off()) && free_at_most(s.complete).is_some() && s.complete > ended.sweep)
        .then_some(s.complete)
}

const FREE_PREFIX: &str = "dedup/free/";
const FREE_END: &str = "dedup/free0";

/// How each pool's freeing last ended, in this member's copy of the store.
pub fn load_ends(db: &Db) -> Result<BTreeMap<u32, FreeEnd>, String> {
    let txn = db.begin_read().map_err(|e| e.to_string())?;
    let Ok(t) = txn.open_table(definition::<store::MapSchema>(Table::Settings)) else {
        return Ok(BTreeMap::new());
    };
    let mut out = BTreeMap::new();
    for row in t.range(FREE_PREFIX..FREE_END).map_err(|e| e.to_string())? {
        let (k, v) = row.map_err(|e| e.to_string())?;
        let pool = k
            .value()
            .strip_prefix(FREE_PREFIX)
            .and_then(|p| u32::from_str_radix(p, 16).ok());
        if let (Some(pool), Ok(e)) = (pool, decode_end(v.value())) {
            out.insert(pool, e);
        }
    }
    Ok(out)
}

fn encode_end(f: &FreeEnd) -> Vec<u8> {
    let mut e = Enc::new();
    e.u8(1).u64(f.sweep).bool(f.cancelled);
    e.into_vec()
}

fn decode_end(b: &[u8]) -> Result<FreeEnd, DecodeError> {
    let mut d = Dec::new(b);
    match d.u8()? {
        1 => Ok(FreeEnd {
            sweep: d.u64()?,
            cancelled: d.bool()?,
        }),
        v => Err(DecodeError::Invalid {
            field: "dedup free record format",
            value: v.into(),
        }),
    }
}

/// Writes how a pool's freeing ended. Only the leader; it waits for the
/// group to commit.
pub fn write_end(db: &Db, pool: u32, f: &FreeEnd) -> Result<(), String> {
    db.write(Origin::Leader, |tx| -> Result<(), StoreError> {
        let mut t = tx.open_table(definition::<store::MapSchema>(Table::Settings))?;
        t.insert(
            format!("{FREE_PREFIX}{pool:08x}").as_str(),
            encode_end(f).as_slice(),
        )?;
        Ok(())
    })
    .map_err(|e| e.to_string())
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

/// Format 1 until a sweep has been measured, which format 2 adds: a
/// member from before reads format 1 only, and skips a row of format 2
/// (it then numbers the pool's sweeps from 0, which frees less, never
/// more).
pub fn encode(s: &Sweep) -> Vec<u8> {
    let mut e = Enc::new();
    match s.measured {
        None => e.u8(1).u64(s.running).u64(s.complete),
        Some((r, c)) => e.u8(2).u64(s.running).u64(s.complete).u64(r).u64(c),
    };
    e.into_vec()
}

pub fn decode(b: &[u8]) -> Result<Sweep, DecodeError> {
    let mut d = Dec::new(b);
    let format = d.u8()?;
    if format != 1 && format != 2 {
        return Err(DecodeError::Invalid {
            field: "dedup sweep record format",
            value: format as u64,
        });
    }
    let (running, complete) = (d.u64()?, d.u64()?);
    let measured = if format == 2 {
        Some((d.u64()?, d.u64()?))
    } else {
        None
    };
    Ok(Sweep {
        running,
        complete,
        measured,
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
                complete: 0,
                measured: None,
            }
        );
        assert!(s1.runs());
        assert_eq!(step(s1, false, every * 9, every), None, "waits for reports");
        let done = step(s1, true, Duration::ZERO, every).unwrap();
        assert_eq!(
            done,
            Sweep {
                running: 1,
                complete: 1,
                measured: None,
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

    /// A pool's bytes are measured once every PG counted for the sweep;
    /// the record keeps them in format 2 (format 1 still read); a pool
    /// with dedup off is swept while content was left or unmeasured.
    #[test]
    fn a_sweep_is_measured_when_every_pg_counted_and_swept_off_while_content_is_left() {
        let mut m = ClusterMap::new(7);
        for n in 0..4 {
            let addrs: Vec<std::net::SocketAddr> = (0..2)
                .map(|i| format!("127.0.0.1:{}", 7100 + n * 10 + i).parse().unwrap())
                .collect();
            m.add_node(n, &addrs, 0);
        }
        m.add_pool(crate::replicated_pool(1, "rbd", 3, 2));
        m.recompute();
        let mut c = Counts::new();
        count(&mut c, 1, &[(0, 1, 2, 3)], &[(10 << 20, 4 << 20)]);
        assert_eq!(measured(&c, &m, 1, 3), None, "PG 1 hasn't counted");
        count(&mut c, 1, &[(1, 1, 2, 2)], &[(1, 1)]);
        assert_eq!(measured(&c, &m, 1, 3), None, "PG 1 counted another sweep");
        count(&mut c, 1, &[(1, 1, 2, 3)], &[(6 << 20, 0)]);
        assert_eq!(measured(&c, &m, 1, 3), Some((16 << 20, 4 << 20)));
        assert_eq!(measured(&c, &m, 2, 3), None, "no such pool");

        let s = Sweep {
            running: 3,
            complete: 3,
            measured: Some((16 << 20, 4 << 20)),
        };
        assert_eq!(s.saved(), Some(12 << 20));
        assert_eq!(decode(&encode(&s)).unwrap(), s);
        assert_eq!(encode(&s)[0], 2);
        let old = Sweep {
            running: 4,
            complete: 3,
            measured: None,
        };
        assert_eq!(encode(&old)[0], 1, "format 1 until measured");
        assert_eq!(decode(&encode(&old)).unwrap(), old);
        assert!(decode(&[3, 0]).is_err());

        assert!(!Sweep::default().swept_off(), "never swept");
        assert!(old.swept_off(), "a sweep runs");
        assert!(
            Sweep {
                running: 2,
                complete: 2,
                measured: None
            }
            .swept_off(),
            "not measured yet"
        );
        assert!(s.swept_off(), "content left");
        let empty = Sweep {
            measured: Some((0, 0)),
            ..s
        };
        assert!(!empty.swept_off(), "no content left");
        assert_eq!(empty.saved(), Some(0));
        let more_held = Sweep {
            measured: Some((1, 5)),
            ..s
        };
        assert_eq!(more_held.saved(), Some(0));
    }

    /// D587: an abandoned sweep doesn't complete, however many PGs report
    /// it; the next takes its number, so complete ones stay consecutive
    /// and freeing waits for two of them (D504).
    #[test]
    fn an_abandoned_sweep_never_completes_and_the_next_takes_its_number() {
        let every = Duration::from_secs(10);
        let s4 = Sweep {
            running: 4,
            complete: 3,
            measured: Some((8, 2)),
        };
        assert_eq!(abandon(s4, 3), None, "not the one running");
        let a = abandon(s4, 4).unwrap();
        assert!(!a.runs());
        assert_eq!((a.running, a.complete, a.measured), (3, 3, s4.measured));
        assert_eq!(abandon(a, 4), None, "once");
        assert_eq!(step(a, true, Duration::ZERO, every), None);
        assert_eq!(step(a, false, every, every), Some(s4), "at its time");
        assert_eq!(start_now(a, true), Ok(Some(s4)), "or now");
        assert_eq!(free_at_most(a.complete), free_at_most(s4.complete));
    }

    /// D588: freeing is due once per complete sweep from the second on,
    /// never after it ended; a cancel holds its own sweep's alone; a PG
    /// that freed for a later sweep freed for this one.
    #[test]
    fn freeing_is_due_once_a_sweep_and_a_cancel_holds_only_its_own() {
        let at = |n: u64| Sweep {
            running: n,
            complete: n,
            measured: Some((8, 2)),
        };
        let none = FreeEnd::default();
        assert_eq!(free_due(at(0), true, none), None);
        assert_eq!(free_due(at(1), true, none), None, "the first frees nothing");
        assert_eq!(free_due(at(2), true, none), Some(2));
        assert_eq!(free_due(at(2), false, none), Some(2), "off, content left");
        let empty = Sweep {
            measured: Some((0, 0)),
            ..at(2)
        };
        assert_eq!(free_due(empty, false, none), None, "off, nothing left");
        let cancelled = FreeEnd {
            sweep: 2,
            cancelled: true,
        };
        assert_eq!(free_due(at(2), true, cancelled), None);
        assert_eq!(free_due(at(3), true, cancelled), Some(3));
        assert!(cancelled.holds(2) && !cancelled.holds(3));
        let done = FreeEnd {
            cancelled: false,
            ..cancelled
        };
        assert!(!done.holds(2));
        for f in [done, cancelled] {
            assert_eq!(decode_end(&encode_end(&f)).unwrap(), f);
        }
        assert!(decode_end(&[2, 0]).is_err());

        let mut f = Freed::new();
        note_freed(&mut f, 1, &[(0, 3), (1, 2), (2, 1), (9, 3)]);
        assert_eq!(freed_for(&f, 1, 4, 2), 2);
        note_freed(&mut f, 1, &[(0, 1), (2, 2), (3, 2)]);
        assert_eq!(freed_for(&f, 1, 4, 2), 4, "an older report undoes nothing");
        assert_eq!(freed_for(&f, 1, 4, 3), 1);
        assert_eq!(freed_for(&f, 2, 4, 1), 0, "another pool");
    }

    #[test]
    fn a_sweep_started_now_waits_for_nothing_but_one_running() {
        let measured = Some((3 << 20, 1 << 20));
        // On, idle: the next sweep at once, the measure kept.
        let idle = Sweep {
            running: 4,
            complete: 4,
            measured,
        };
        assert_eq!(
            start_now(idle, true),
            Ok(Some(Sweep {
                running: 5,
                complete: 4,
                measured,
            }))
        );
        // Never swept, on: sweep 1.
        assert_eq!(
            start_now(Sweep::default(), true)
                .unwrap()
                .map(|s| s.running),
            Some(1)
        );
        // One running: that one, nothing new, on or off.
        let running = Sweep { running: 5, ..idle };
        assert_eq!(start_now(running, true), Ok(None));
        assert_eq!(start_now(running, false), Ok(None));
        // Off with content left: swept, so started.
        assert_eq!(start_now(idle, false).unwrap().map(|s| s.running), Some(5));
        // Off and not swept: never swept, or measured empty.
        for s in [
            Sweep::default(),
            Sweep {
                measured: Some((0, 0)),
                ..idle
            },
        ] {
            let e = start_now(s, false).unwrap_err();
            assert!(e.starts_with(NOTHING_TO_SWEEP), "{e}");
        }
    }
}
