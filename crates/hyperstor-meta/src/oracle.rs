//! Transaction timestamps (D428; 32-kv-transactions.md §35.3): handed out
//! by the leader from memory, in increasing order, within a reservation
//! it wrote through Raft, so a new leader starts above anything handed
//! out before.
//!
//! A timestamp is microseconds since the Unix epoch, or one more than the
//! last handed out when the clock is behind it: the safe point (§35.6) is
//! "ten minutes ago" in the same units, and no clock is trusted for order.
//! A leader reserves [`RESERVE`] ahead of its clock and renews when less
//! than [`RENEW_BEFORE`] is left, so a busy cluster writes about once
//! every two seconds, and an idle one not at all.
//!
//! A new leader first writes a barrier, which commits only after every
//! entry of the terms before, so its copy of the store then has the last
//! reservation any leader made; it reads it and starts above it.

use crate::settings::Settings;
use crate::store::Db;
use hyperstor_reactor::chan::OneSender;
use std::cell::Cell;
use std::sync::Arc;
use std::time::Duration;

/// How far ahead of its clock a leader reserves.
pub const RESERVE: Duration = Duration::from_secs(3);
/// A reservation is renewed when less than this is left of it.
pub const RENEW_BEFORE: Duration = Duration::from_secs(1);
/// The most timestamps one request takes.
pub const MAX_COUNT: u32 = 1 << 16;

/// Microseconds since the Unix epoch.
pub fn now_us() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as u64)
}

fn us(d: Duration) -> u64 {
    d.as_micros() as u64
}

/// What the store's thread is asked.
pub(crate) enum Job {
    /// A new leader's barrier, then the last reservation, then a new one
    /// from it and the clock: answers (last, new).
    Start(OneSender<Result<(u64, u64), String>>),
    /// Reserve through this timestamp.
    Reserve(u64, OneSender<Result<(), String>>),
}

/// The thread that writes reservations: a write waits for the group, so
/// not on the reactor.
pub(crate) fn spawn_writer(db: Arc<Db>) -> std::sync::mpsc::Sender<Job> {
    let (tx, rx) = std::sync::mpsc::channel::<Job>();
    std::thread::Builder::new()
        .name("timestamps".into())
        .spawn(move || {
            let settings = Settings::new(db);
            for job in rx {
                match job {
                    Job::Start(reply) => {
                        let r = settings
                            .timestamps_barrier()
                            .and_then(|()| settings.timestamps_reserved())
                            .and_then(|last| {
                                let new = last.max(now_us()) + us(RESERVE);
                                settings.set_timestamps_reserved(new).map(|()| (last, new))
                            })
                            .map_err(|e| format!("{e:?}"));
                        let _ = reply.send(r);
                    }
                    Job::Reserve(through, reply) => {
                        let r = settings
                            .set_timestamps_reserved(through)
                            .map_err(|e| format!("{e:?}"));
                        let _ = reply.send(r);
                    }
                }
            }
        })
        .expect("timestamps thread");
    tx
}

/// The leader's timestamps.
#[derive(Default)]
pub struct Oracle {
    /// The next one handed out is at least this.
    next: Cell<u64>,
    /// Reserved below this: none at or above it is handed out.
    limit: Cell<u64>,
    /// The lead (`Meta::lead_gen`) the reservation was made in; 0: none.
    term: Cell<u64>,
    /// A reservation is being made.
    busy: Cell<bool>,
}

/// What [`Oracle::take`] says.
#[derive(Debug, PartialEq, Eq)]
pub enum Take {
    /// `count` timestamps from this one.
    Got(u64),
    /// Reserve first: a new lead.
    Start,
    /// Reserve through this, then ask again.
    Reserve(u64),
}

impl Oracle {
    /// `count` timestamps in lead `term` at `now` (microseconds), if the
    /// reservation holds them; with `renew`, whether to reserve further
    /// already.
    pub fn take(&self, term: u64, count: u32, now: u64) -> (Take, bool) {
        if self.term.get() != term {
            return (Take::Start, false);
        }
        let first = self.next.get().max(now);
        let end = first + u64::from(count);
        if end > self.limit.get() {
            return (Take::Reserve(end.max(now) + us(RESERVE)), false);
        }
        self.next.set(end);
        let renew = self.limit.get() - end < us(RENEW_BEFORE);
        (Take::Got(first), renew)
    }

    /// The reservation for a new lead `term`: `last` the one before,
    /// reserved through `limit`.
    pub fn started(&self, term: u64, last: u64, limit: u64) {
        self.term.set(term);
        self.next.set(self.next.get().max(last + 1));
        self.limit.set(limit);
    }

    /// Reserved through `limit` in lead `term`.
    pub fn reserved(&self, term: u64, limit: u64) {
        if self.term.get() == term {
            self.limit.set(self.limit.get().max(limit));
        }
    }

    /// Without a replicated store (a standalone map service): reserved
    /// in memory only, so a restart starts from the clock.
    pub fn unreplicated(&self, term: u64) {
        self.term.set(term);
        self.next.set(self.next.get().max(now_us()));
        self.limit.set(u64::MAX);
    }

    /// Takes the right to reserve; false if another task has it.
    pub fn begin(&self) -> bool {
        !self.busy.replace(true)
    }

    pub fn end(&self) {
        self.busy.set(false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_rise_within_a_reservation_and_past_the_last_lead() {
        let o = Oracle::default();
        let s = us(Duration::from_secs(1));
        // A new lead reserves first.
        assert_eq!(o.take(1, 1, 100 * s).0, Take::Start);
        // The last lead reserved through 103 s; the clock says 100 s.
        o.started(1, 103 * s, 106 * s);
        let (t, renew) = o.take(1, 4, 100 * s);
        assert_eq!(t, Take::Got(103 * s + 1));
        assert!(!renew);
        // The clock behind the last handed out: one more than it.
        assert_eq!(o.take(1, 1, 50 * s).0, Take::Got(103 * s + 5));
        // Under a second left: renew already.
        let (t, renew) = o.take(1, 1, 105 * s + 1);
        assert_eq!(t, Take::Got(105 * s + 1));
        assert!(renew);
        // Past the reservation: reserve first, three seconds past the end.
        assert_eq!(o.take(1, 2, 106 * s).0, Take::Reserve(109 * s + 2));
        o.reserved(1, 109 * s + 2);
        assert_eq!(o.take(1, 2, 106 * s).0, Take::Got(106 * s));
        // A reservation from a lead since lost changes nothing.
        o.reserved(0, u64::MAX);
        assert_eq!(o.take(2, 1, 106 * s).0, Take::Start);
        // Another lead: above the last reservation and what was handed out.
        o.started(2, 109 * s + 2, 112 * s);
        assert_eq!(o.take(2, 1, 0).0, Take::Got(109 * s + 3));
        assert!(o.begin() && !o.begin());
        o.end();
        assert!(o.begin());
    }
}
