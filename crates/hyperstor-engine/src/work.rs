//! What the engine did in this thread (#793): counters a node reads around
//! a time its reactor was held, to say what the time went on. They are the
//! thread's, not the shard's, so they can be read while a commit in flight
//! has the shard, as it does right after a commit held the reactor.

use std::cell::Cell;
use std::time::{Duration, Instant};

/// Work done in one thread so far, or between two looks ([`Work::since`]).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Work {
    /// Index pages asked for and found in the cache.
    pub lookups: u64,
    /// Index pages read elsewhere and taken into the cache (D462).
    pub taken: u64,
    /// Pages evicted from the cache.
    pub evicted: u64,
    /// Cached pages looked at to find those.
    pub passed: u64,
    /// Changed pages sealed and copied for checkpoints.
    pub staged: u64,
    /// Time starting checkpoints took, all of it in the caller's thread.
    pub staging: Duration,
}

/// The thread's counters, a cell each: counting one lookup then adds to
/// one number, where copying them all made a cached lookup twice as long.
pub(crate) struct Counters {
    pub(crate) lookups: Cell<u64>,
    pub(crate) taken: Cell<u64>,
    pub(crate) evicted: Cell<u64>,
    pub(crate) passed: Cell<u64>,
    pub(crate) staged: Cell<u64>,
    staging: Cell<Duration>,
}

thread_local! {
    static WORK: Counters = const {
        Counters {
            lookups: Cell::new(0),
            taken: Cell::new(0),
            evicted: Cell::new(0),
            passed: Cell::new(0),
            staged: Cell::new(0),
            staging: Cell::new(Duration::ZERO),
        }
    };
}

/// This thread's work so far.
pub fn so_far() -> Work {
    WORK.with(|w| Work {
        lookups: w.lookups.get(),
        taken: w.taken.get(),
        evicted: w.evicted.get(),
        passed: w.passed.get(),
        staged: w.staged.get(),
        staging: w.staging.get(),
    })
}

/// Adds `n` to one of this thread's counters.
#[inline]
pub(crate) fn add(which: impl FnOnce(&Counters) -> &Cell<u64>, n: u64) {
    WORK.with(|w| {
        let c = which(w);
        c.set(c.get() + n);
    });
}

/// Counts the time until it is dropped as starting a checkpoint.
pub(crate) struct Staging(Instant);

impl Staging {
    pub(crate) fn start() -> Staging {
        Staging(Instant::now())
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        WORK.with(|w| w.staging.set(w.staging.get() + self.0.elapsed()));
    }
}

impl Work {
    /// What was done since `before`, an earlier look in the same thread.
    pub fn since(&self, before: &Work) -> Work {
        Work {
            lookups: self.lookups - before.lookups,
            taken: self.taken - before.taken,
            evicted: self.evicted - before.evicted,
            passed: self.passed - before.passed,
            staged: self.staged - before.staged,
            staging: self.staging - before.staging,
        }
    }
}
