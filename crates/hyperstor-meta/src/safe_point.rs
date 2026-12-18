//! The safe point of key–value transactions (32-kv-transactions.md §35.6;
//! D430, D512, D513): ten minutes ago, held back to the oldest hold, and
//! never moved back. Ranges' primaries ask the leader for it before each
//! collection sweep and collect only below it.
//!
//! The safe point and the holds live in the store, so a new leader starts
//! from them. Every change goes through one thread, in order: a hold is
//! refused below the safe point, and the safe point never passes a hold,
//! so neither can overtake the other. A new leader's first job writes a
//! barrier, which commits after every entry of the terms before, so its
//! copy then has the last safe point and holds any leader wrote.

use crate::settings::Settings;
use crate::store::Db;
use hyperstor_reactor::chan::OneSender;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

/// How far behind the clock the safe point stays (D430): longer than any
/// transaction lives (D432).
pub const BEHIND: Duration = Duration::from_secs(600);

/// How long a leader answers with the safe point it last computed: ranges'
/// primaries ask about once a minute each, the store is written at most
/// this often.
pub const FRESH: Duration = Duration::from_secs(5);

/// The longest hold name.
pub const MAX_NAME: usize = 128;

/// The prefix of operators' holds (D517): the cluster API sets and
/// releases only these, clients over the map protocol never these, so
/// neither moves or releases the other's (hsfs's are `fs/…`).
pub const OPERATOR: &str = "op/";

/// Holds older than this are a health warning (D518): one forgotten, or a
/// client's left behind, keeps every transactional table's old versions.
pub const OLD_HOLD: Duration = Duration::from_secs(24 * 3600);

/// The holds older than [`OLD_HOLD`] at `now` (µs), oldest first.
pub fn old_holds(holds: &BTreeMap<String, u64>, now: u64) -> Vec<(String, u64)> {
    let before = now.saturating_sub(OLD_HOLD.as_micros() as u64);
    let mut out: Vec<_> = holds
        .iter()
        .filter(|(_, ts)| **ts < before)
        .map(|(n, ts)| (n.clone(), *ts))
        .collect();
    out.sort_by_key(|(_, ts)| *ts);
    out
}

/// The safe point at `now` (µs), from the one recorded and the holds:
/// `behind` ago ([`BEHIND`] but in tests), no later than the oldest hold,
/// never earlier than `kept`.
pub fn advance(kept: u64, holds: &BTreeMap<String, u64>, now: u64, behind: Duration) -> u64 {
    let behind = now.saturating_sub(behind.as_micros() as u64);
    let held = holds.values().copied().min().unwrap_or(u64::MAX);
    kept.max(behind.min(held))
}

/// Sweeps' reports (D516): per PG, the pool's PG count when swept and the
/// lowest mark of its ranges.
pub type Reports = std::collections::HashMap<(u32, u32), (u32, u64)>;

/// Notes a report, `below` for each of `pgs` (pool, PG, PG count): a
/// mark only rises, unless the PG count changed.
pub fn note(reports: &mut Reports, below: u64, pgs: &[(u32, u32, u32)]) {
    for &(pool, pg, count) in pgs {
        let e = reports.entry((pool, pg)).or_insert((count, 0));
        *e = match e.0 == count {
            true => (count, e.1.max(below)),
            false => (count, below),
        };
    }
}

/// The collection point (D516): the lowest mark reported for any of
/// `pgs`, each (pool, PG, its pool's PG count now, or 0 while the pool
/// splits), and at most `ts`. A PG unreported, reported under another PG
/// count, or of a splitting pool counts as 0.
pub fn collection_point(
    reports: &Reports,
    pgs: impl IntoIterator<Item = (u32, u32, u32)>,
    ts: u64,
) -> u64 {
    let mut low = ts;
    for (pool, pg, count) in pgs {
        let mark = match reports.get(&(pool, pg)) {
            Some(&(c, m)) if c == count && count != 0 => m,
            _ => 0,
        };
        low = low.min(mark);
    }
    low
}

/// Why a hold isn't set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    /// Its timestamp is below the safe point: versions it needs may be
    /// gone already.
    Below { ts: u64, safe_point: u64 },
    /// An empty or overlong name, or one with a control character.
    Name(String),
    /// The store failed or no leader.
    Store(String),
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Refused::Below { ts, safe_point } => write!(
                f,
                "timestamp {ts} is below the safe point {safe_point}: its old versions may be collected"
            ),
            Refused::Name(n) => write!(
                f,
                "hold name {n:?} must be 1 to {MAX_NAME} printable characters"
            ),
            Refused::Store(e) => write!(f, "{e}"),
        }
    }
}

/// Whether `name` may name a hold.
pub fn valid_name(name: &str) -> Result<(), Refused> {
    if name.is_empty() || name.len() > MAX_NAME || name.chars().any(char::is_control) {
        return Err(Refused::Name(name.into()));
    }
    Ok(())
}

/// The safe point and the holds, as kept.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Kept {
    pub safe_point: u64,
    pub holds: BTreeMap<String, u64>,
}

impl Kept {
    /// Moves the safe point to `now`'s, `behind` it; the new one.
    pub fn advance(&mut self, now: u64, behind: Duration) -> u64 {
        self.safe_point = advance(self.safe_point, &self.holds, now, behind);
        self.safe_point
    }

    /// Sets hold `name` at `ts`, unless below the safe point as it would
    /// be at `now` (not yet recorded, maybe, but where it goes next): the
    /// safe point then.
    pub fn hold_at(
        &mut self,
        name: &str,
        ts: u64,
        now: u64,
        behind: Duration,
    ) -> Result<u64, Refused> {
        let floor = advance(self.safe_point, &self.holds, now, behind);
        let was = std::mem::replace(&mut self.safe_point, floor);
        let r = self.hold(name, ts);
        self.safe_point = was;
        r.map(|()| floor)
    }

    /// Sets hold `name` at `ts`, unless below the safe point.
    pub fn hold(&mut self, name: &str, ts: u64) -> Result<(), Refused> {
        valid_name(name)?;
        if ts < self.safe_point {
            return Err(Refused::Below {
                ts,
                safe_point: self.safe_point,
            });
        }
        self.holds.insert(name.into(), ts);
        Ok(())
    }
}

/// A change or a question, for the store's thread, in lead `term`.
pub(crate) enum Job {
    /// Moves the safe point to the clock's, so far behind; answers it.
    Advance(u64, Duration, OneSender<Result<u64, String>>),
    /// Sets a hold; answers the safe point.
    Hold(u64, String, u64, Duration, OneSender<Result<u64, Refused>>),
    /// Releases a hold; answers whether there was one.
    Release(u64, String, OneSender<Result<bool, String>>),
    /// The safe point and the holds.
    List(u64, OneSender<Result<Kept, String>>),
}

/// The thread that writes the safe point and holds: a write waits for the
/// group, so not on the reactor.
pub(crate) fn spawn_writer(db: Arc<Db>) -> std::sync::mpsc::Sender<Job> {
    let (tx, rx) = std::sync::mpsc::channel::<Job>();
    std::thread::Builder::new()
        .name("safe-point".into())
        .spawn(move || {
            let settings = Settings::new(db);
            // The term whose barrier is written.
            let mut fenced = None;
            let mut read = |term: u64| -> Result<Kept, String> {
                if fenced != Some(term) {
                    settings
                        .timestamps_barrier()
                        .map_err(|e| format!("{e:?}"))?;
                    fenced = Some(term);
                }
                Ok(Kept {
                    safe_point: settings.kv_safe_point().map_err(|e| format!("{e:?}"))?,
                    holds: settings.kv_holds().map_err(|e| format!("{e:?}"))?,
                })
            };
            for job in rx {
                match job {
                    Job::Advance(term, behind, reply) => {
                        let r = read(term).and_then(|mut k| {
                            let was = k.safe_point;
                            let now = k.advance(crate::oracle::now_us(), behind);
                            if now != was {
                                settings
                                    .set_kv_safe_point(now)
                                    .map_err(|e| format!("{e:?}"))?;
                            }
                            Ok(now)
                        });
                        let _ = reply.send(r);
                    }
                    Job::Hold(term, name, ts, behind, reply) => {
                        let r = read(term).map_err(Refused::Store).and_then(|mut k| {
                            let floor = k.hold_at(&name, ts, crate::oracle::now_us(), behind)?;
                            settings
                                .set_kv_hold(&name, ts)
                                .map_err(|e| Refused::Store(format!("{e:?}")))?;
                            Ok(floor)
                        });
                        let _ = reply.send(r);
                    }
                    Job::Release(term, name, reply) => {
                        let r = read(term).and_then(|_| {
                            settings
                                .release_kv_hold(&name)
                                .map_err(|e| format!("{e:?}"))
                        });
                        let _ = reply.send(r);
                    }
                    Job::List(term, reply) => {
                        let _ = reply.send(read(term));
                    }
                }
            }
        })
        .expect("safe point thread");
    tx
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN: u64 = 60_000_000;

    #[test]
    fn the_safe_point_trails_the_clock_stops_at_holds_and_never_goes_back() {
        let mut k = Kept::default();
        assert_eq!(
            k.advance(5 * MIN, BEHIND),
            0,
            "not before ten minutes have passed"
        );
        assert_eq!(k.advance(30 * MIN, BEHIND), 20 * MIN);
        // A hold below it is refused; one above holds it back.
        assert!(matches!(
            k.hold("old", 19 * MIN),
            Err(Refused::Below { safe_point, .. }) if safe_point == 20 * MIN
        ));
        k.hold("snap", 25 * MIN).unwrap();
        assert_eq!(k.advance(60 * MIN, BEHIND), 25 * MIN);
        k.hold("later", 40 * MIN).unwrap();
        assert_eq!(
            k.advance(60 * MIN, BEHIND),
            25 * MIN,
            "the oldest hold counts"
        );
        k.holds.remove("snap");
        assert_eq!(k.advance(60 * MIN, BEHIND), 40 * MIN);
        // A clock that steps back doesn't move it back.
        assert_eq!(k.advance(10 * MIN, BEHIND), 40 * MIN);
        k.holds.clear();
        assert_eq!(k.advance(100 * MIN, BEHIND), 90 * MIN);
    }

    #[test]
    fn removal_waits_for_every_pg_to_report_its_locks_resolved() {
        let pgs = |count| (0..4).map(move |g| (1, g, count));
        let mut r = Reports::new();
        assert_eq!(collection_point(&r, pgs(4), 100), 0, "none reported");
        note(&mut r, 50, &[(1, 0, 4), (1, 1, 4), (1, 2, 4)]);
        assert_eq!(collection_point(&r, pgs(4), 100), 0, "one PG missing");
        note(&mut r, 70, &[(1, 3, 4)]);
        assert_eq!(collection_point(&r, pgs(4), 100), 50);
        note(&mut r, 80, &[(1, 0, 4), (1, 1, 4), (1, 2, 4)]);
        assert_eq!(collection_point(&r, pgs(4), 100), 70);
        assert_eq!(
            collection_point(&r, pgs(4), 60),
            60,
            "never past the safe point"
        );
        // A report never lowers a PG's mark.
        note(&mut r, 10, &[(1, 3, 4)]);
        assert_eq!(collection_point(&r, pgs(4), 100), 70);
        // Split or splitting: unreported until swept again.
        assert_eq!(collection_point(&r, pgs(8), 100), 0);
        assert_eq!(collection_point(&r, pgs(0), 100), 0);
        note(&mut r, 90, &[(1, 0, 8), (1, 1, 8), (1, 2, 8), (1, 3, 8)]);
        assert_eq!(collection_point(&r, pgs(8), 100), 90);
    }

    #[test]
    fn holds_older_than_a_day_are_named_oldest_first() {
        let day = OLD_HOLD.as_micros() as u64;
        let now = 10 * day;
        let holds: BTreeMap<String, u64> = [
            ("op/fresh".to_string(), now - day / 2),
            ("fs/1/3".to_string(), now - 3 * day),
            ("op/old".to_string(), now - 2 * day),
        ]
        .into();
        assert_eq!(
            old_holds(&holds, now),
            [
                ("fs/1/3".to_string(), now - 3 * day),
                ("op/old".to_string(), now - 2 * day)
            ]
        );
        assert!(old_holds(&holds, day).is_empty());
    }

    #[test]
    fn hold_names_are_short_and_printable() {
        let mut k = Kept::default();
        assert!(k.hold("fs/7/snap-2026-12-17", 1).is_ok());
        // Below where the safe point goes now, though not yet recorded.
        let mut k = Kept::default();
        assert!(matches!(
            k.hold_at("late", 10 * MIN, 30 * MIN, BEHIND),
            Err(Refused::Below { safe_point, .. }) if safe_point == 20 * MIN
        ));
        assert_eq!(k.hold_at("ok", 20 * MIN, 30 * MIN, BEHIND), Ok(20 * MIN));
        assert_eq!(k.safe_point, 0, "only checked against, not recorded");
        assert_eq!(k.advance(60 * MIN, BEHIND), 20 * MIN);
        assert!(matches!(k.hold("", 1), Err(Refused::Name(_))));
        assert!(matches!(k.hold("a\nb", 1), Err(Refused::Name(_))));
        assert!(matches!(
            k.hold(&"x".repeat(MAX_NAME + 1), 1),
            Err(Refused::Name(_))
        ));
    }
}
