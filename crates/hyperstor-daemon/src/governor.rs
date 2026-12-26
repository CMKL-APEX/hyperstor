//! A device's background I/O governor (27-performance.md §30.9, D573–D575,
//! #746): one scale in (0, 1] by which dedup's passes, sweeps and undo, and
//! deep scrub, divide their rates, from the latency the device shows.
//!
//! A node can't see a host's write cap, a VM's `io.max` or other tenants
//! of a shared disk, only how long its own I/Os take. Each [`WINDOW`], the
//! governor takes the p90 latency of the device's small reads and small
//! commits ([`SMALL`] or less: what queueing shows in, and what clients
//! feel), compares each with [`MULT`] times its baseline, the lowest such
//! p90 of a window in the last hour (D574), or [`MIN_TARGET_US`] if that
//! is more, and moves the scale in
//! proportion (D575): by the square root of target over measured, at most
//! halved and at most [`STEP_UP`] up a window. A window with too few small
//! I/Os to tell counts as quiet. Configured rates stay the ceilings; the
//! governor only ever slows work down.
//!
//! Plain cells on the reactor's thread, as [`crate::heat::Heat`].

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::time::Duration;

/// I/Os at most this large count toward the signal: a large read or commit
/// takes longer because it moves more, not because the device is queued.
pub const SMALL: u64 = 128 << 10;
/// How often the scale moves.
pub const WINDOW: Duration = Duration::from_secs(1);
/// Small I/Os of a kind a window needs for its p90 to count.
pub const MIN_SAMPLES: usize = 16;
/// Latencies a window keeps per kind; the rest of a busy window is
/// sampled by what came first, enough for a p90.
const KEEP: usize = 4096;
/// The target: this many times the baseline, and never below
/// [`MIN_TARGET_US`]: an NVMe drive's quiet p90 is tens of microseconds,
/// four times which ordinary client load passes, and nothing waits long
/// enough at a couple of milliseconds to miss a lease or a ping.
pub const MULT: f64 = 4.0;
pub const MIN_TARGET_US: f64 = 2000.0;
/// Windows in a minute, and minutes in the baseline.
const PER_MINUTE: u64 = 60;
const MINUTES: usize = 60;
/// The lowest scale, and the most it moves in a window.
pub const MIN_SCALE: f64 = 1.0 / 64.0;
pub const STEP_DOWN: f64 = 0.5;
pub const STEP_UP: f64 = 1.1;

/// The kinds of I/O measured: [`hyperstor_proto::perf::Service`]'s.
const READ: usize = 0;
const COMMIT: usize = 1;

#[derive(Default)]
struct Kind {
    /// This window's small I/Os, in microseconds.
    window: Vec<u32>,
    /// The lowest window p90 this minute.
    minute: Option<u32>,
    /// The lowest window p90 of each of the minutes before, newest last.
    minutes: VecDeque<u32>,
    /// The last window's p90, and the baseline then, for the metrics.
    p90: u32,
    baseline: u32,
}

impl Kind {
    /// This window's p90 against the target, if it had enough I/Os;
    /// starts the next window.
    fn ratio(&mut self) -> Option<f64> {
        if self.window.len() < MIN_SAMPLES {
            self.window.clear();
            return None;
        }
        let i = (self.window.len() * 9).div_ceil(10) - 1;
        let p90 = *self.window.select_nth_unstable(i).1;
        self.window.clear();
        self.minute = Some(self.minute.map_or(p90, |m| m.min(p90)));
        let base = self
            .minutes
            .iter()
            .copied()
            .chain(self.minute)
            .min()
            .unwrap_or(p90)
            .max(1);
        self.p90 = p90;
        self.baseline = base;
        Some(f64::from(p90) / (MULT * f64::from(base)).max(MIN_TARGET_US))
    }

    fn next_minute(&mut self) {
        if let Some(m) = self.minute.take() {
            if self.minutes.len() == MINUTES {
                self.minutes.pop_front();
            }
            self.minutes.push_back(m);
        }
    }
}

/// Why the scale last moved down: which kind's latency was furthest over
/// its target.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Limit {
    None,
    Reads,
    Commits,
}

pub struct Governor {
    kinds: RefCell<[Kind; 2]>,
    scale: Cell<f64>,
    windows: Cell<u64>,
    /// Windows that lowered the scale.
    backoffs: Cell<u64>,
    limit: Cell<Limit>,
}

impl Default for Governor {
    fn default() -> Self {
        Governor {
            kinds: RefCell::default(),
            scale: Cell::new(1.0),
            windows: Cell::new(0),
            backoffs: Cell::new(0),
            limit: Cell::new(Limit::None),
        }
    }
}

impl Governor {
    /// An I/O of kind `op` ([`hyperstor_proto::perf::Service::READ`],
    /// [`hyperstor_proto::perf::Service::COMMIT`]) took `took`, moving
    /// `bytes`.
    pub fn note(&self, op: u8, took: Duration, bytes: u64) {
        if bytes > SMALL {
            return;
        }
        let i = if op == hyperstor_proto::perf::Service::COMMIT {
            COMMIT
        } else {
            READ
        };
        let mut k = self.kinds.borrow_mut();
        let w = &mut k[i].window;
        if w.len() < KEEP {
            w.push(took.as_micros().min(u128::from(u32::MAX)) as u32);
        }
    }

    /// Ends a window: moves the scale and returns it.
    pub fn tick(&self) -> f64 {
        let mut k = self.kinds.borrow_mut();
        let r = k[READ].ratio();
        let c = k[COMMIT].ratio();
        let n = self.windows.get() + 1;
        self.windows.set(n);
        if n.is_multiple_of(PER_MINUTE) {
            k.iter_mut().for_each(Kind::next_minute);
        }
        let (worst, limit) = match (r, c) {
            (Some(r), Some(c)) if c >= r => (Some(c), Limit::Commits),
            (Some(r), _) => (Some(r), Limit::Reads),
            (None, Some(c)) => (Some(c), Limit::Commits),
            (None, None) => (None, Limit::None),
        };
        let step = worst.map_or(STEP_UP, |w| (1.0 / w).sqrt().clamp(STEP_DOWN, STEP_UP));
        let scale = (self.scale.get() * step).clamp(MIN_SCALE, 1.0);
        if scale < self.scale.get() {
            self.backoffs.set(self.backoffs.get() + 1);
            self.limit.set(limit);
        } else if scale >= 1.0 {
            self.limit.set(Limit::None);
        }
        self.scale.set(scale);
        scale
    }

    #[cfg(test)]
    pub fn scale(&self) -> f64 {
        self.scale.get()
    }

    pub fn backoffs(&self) -> u64 {
        self.backoffs.get()
    }

    pub fn limit(&self) -> Limit {
        self.limit.get()
    }

    /// The last window's p90 and baseline of reads and of commits, in
    /// microseconds (0 before any window had enough I/Os).
    pub fn latencies(&self) -> [(u32, u32); 2] {
        let k = self.kinds.borrow();
        [
            (k[READ].p90, k[READ].baseline),
            (k[COMMIT].p90, k[COMMIT].baseline),
        ]
    }

    /// A pause of governed work made `pause` long at `rate_mib` MiB/s
    /// stretched by the scale, but never to less than 1 MiB/s (D566's
    /// floor): a rate already at 1 MiB/s or below isn't slowed further.
    pub fn stretch(&self, pause: Duration, rate_mib: f64) -> Duration {
        let floor = if rate_mib > 1.0 { 1.0 / rate_mib } else { 1.0 };
        pause.div_f64(self.scale.get().max(floor))
    }
}

impl crate::ShardState {
    /// Ends the governor's window every [`WINDOW`], and keeps its metrics.
    /// Logs when background work is slowed below half its rate, and when
    /// it is back at its full rate.
    pub(crate) async fn govern(self: std::rc::Rc<Self>) {
        use std::sync::atomic::Ordering::Relaxed;
        let mut slowed = false;
        self.metrics.background_scale_permille.store(1000, Relaxed);
        loop {
            hyperstor_reactor::time::sleep(WINDOW).await;
            let g = &self.governor;
            let scale = g.tick();
            let m = &self.metrics;
            m.background_scale_permille
                .store((scale * 1000.0).round() as u64, Relaxed);
            m.background_backoffs.store(g.backoffs(), Relaxed);
            let [(rp, rb), (cp, cb)] = g.latencies();
            for (a, v) in m.background_latency_us.iter().zip([rp, rb, cp, cb]) {
                a.store(u64::from(v), Relaxed);
            }
            let (what, p90, base) = match g.limit() {
                Limit::Reads => ("reads", rp, rb),
                _ => ("commits", cp, cb),
            };
            if !slowed && scale < 0.5 {
                slowed = true;
                eprintln!(
                    "hyperstord: device {}: background work slowed to {:.0}% of its rates: small {what} take {p90} µs (p90), the device's quietest {base} µs (D573)",
                    self.me,
                    scale * 100.0
                );
            } else if slowed && scale >= 1.0 {
                slowed = false;
                eprintln!(
                    "hyperstord: device {}: background work at its full rates again",
                    self.me
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperstor_proto::perf::Service;

    fn window(g: &Governor, op: u8, us: u64, n: usize) -> f64 {
        for _ in 0..n {
            g.note(op, Duration::from_micros(us), 4096);
        }
        g.tick()
    }

    /// D574, D575: latency at the device's own baseline lets work run at
    /// its full rate; latency over four times it slows work in proportion,
    /// at most halving a window, and the scale grows back slowly once the
    /// latency falls, a tenth a window at most.
    #[test]
    fn work_slows_in_proportion_to_latency_over_the_baseline_and_comes_back_slowly() {
        let g = Governor::default();
        assert_eq!(window(&g, Service::COMMIT, 1000, 100), 1.0);
        // Four times the baseline: at the target, the scale holds.
        assert_eq!(window(&g, Service::COMMIT, 4000, 100), 1.0);
        // Sixteen times: target over measured is a quarter, its root a half.
        let s = window(&g, Service::COMMIT, 16000, 100);
        assert!((s - 0.5).abs() < 1e-9, "{s}");
        assert_eq!(g.limit(), Limit::Commits);
        assert_eq!(g.backoffs(), 1);
        // A hundred times: still at most halved.
        let s = window(&g, Service::COMMIT, 100_000, 100);
        assert!((s - 0.25).abs() < 1e-9, "{s}");
        // Eight times: down by the root of a half.
        let s = window(&g, Service::COMMIT, 8000, 100);
        assert!((s - 0.25 * 0.5f64.sqrt()).abs() < 1e-9, "{s}");
        // Back at the baseline: up a tenth a window, not at once.
        let low = s;
        let s = window(&g, Service::COMMIT, 1000, 100);
        assert!((s - low * 1.1).abs() < 1e-9, "{s}");
        // A window with too few small I/Os counts as quiet.
        let s2 = window(&g, Service::COMMIT, 500_000, MIN_SAMPLES - 1);
        assert!((s2 - s * 1.1).abs() < 1e-9, "{s2}");
        for _ in 0..100 {
            window(&g, Service::COMMIT, 1000, 100);
        }
        assert_eq!(g.scale(), 1.0);
        assert_eq!(g.limit(), Limit::None);
    }

    /// D573: large I/Os don't count, the worse of reads and commits
    /// decides, and the scale stops at [`MIN_SCALE`].
    #[test]
    fn only_small_ios_count_and_the_worse_kind_decides() {
        let g = Governor::default();
        window(&g, Service::READ, 1000, 100);
        window(&g, Service::COMMIT, 1000, 100);
        for _ in 0..100 {
            g.note(Service::READ, Duration::from_millis(50), 4 << 20);
        }
        assert_eq!(g.tick(), 1.0, "a 4 MiB read is slow because it is large");
        for _ in 0..100 {
            g.note(Service::READ, Duration::from_micros(1000), 4096);
            g.note(Service::COMMIT, Duration::from_micros(16000), 4096);
        }
        let s = g.tick();
        assert!((s - 0.5).abs() < 1e-9, "{s}");
        assert_eq!(g.limit(), Limit::Commits);
        assert_eq!(g.latencies()[1], (16000, 1000));
        for _ in 0..20 {
            window(&g, Service::READ, 1_000_000, 100);
        }
        assert_eq!(g.scale(), MIN_SCALE);
        assert_eq!(g.limit(), Limit::Reads);
    }

    /// D574: the baseline is the lowest window p90 in the last hour, so a
    /// device slow for longer than that is taken as it now is.
    #[test]
    fn the_baseline_is_the_quietest_window_of_the_last_hour() {
        let g = Governor::default();
        window(&g, Service::COMMIT, 1000, 100);
        for _ in 0..(PER_MINUTE as usize * MINUTES) {
            window(&g, Service::COMMIT, 10000, 100);
        }
        assert_eq!(g.latencies()[1], (10000, 1000), "within the hour");
        for _ in 0..(PER_MINUTE as usize) {
            window(&g, Service::COMMIT, 10000, 100);
        }
        assert_eq!(g.latencies()[1], (10000, 10000), "an hour later");
        // Slowed all hour, it comes back now.
        for _ in 0..50 {
            window(&g, Service::COMMIT, 10000, 100);
        }
        assert_eq!(g.scale(), 1.0);
    }

    /// D574: below [`MIN_TARGET_US`] latency never slows work, however
    /// quiet the device's baseline.
    #[test]
    fn latency_under_two_milliseconds_never_slows_work() {
        let g = Governor::default();
        window(&g, Service::READ, 50, 100);
        assert_eq!(window(&g, Service::READ, 1900, 100), 1.0);
        let s = window(&g, Service::READ, 8000, 100);
        assert!((s - 0.5).abs() < 1e-9, "{s}");
    }

    /// D566's floor: a stretched pause never makes a rate below 1 MiB/s.
    #[test]
    fn a_stretched_pause_keeps_one_mib_a_second() {
        let g = Governor::default();
        let ms = Duration::from_millis;
        assert_eq!(g.stretch(ms(10), 64.0), ms(10));
        for _ in 0..20 {
            window(&g, Service::COMMIT, 1000, 100);
        }
        window(&g, Service::COMMIT, 1000, 100);
        window(&g, Service::COMMIT, 16000, 100);
        assert_eq!(g.stretch(ms(10), 64.0), ms(20));
        for _ in 0..20 {
            window(&g, Service::COMMIT, 1_000_000, 100);
        }
        // At 64 MiB/s, slowed at most to 1 MiB/s.
        assert_eq!(g.stretch(ms(10), 64.0), ms(640));
        // At 2 MiB/s, to 1 MiB/s; at 1 MiB/s, not at all.
        assert_eq!(g.stretch(ms(10), 2.0), ms(20));
        assert_eq!(g.stretch(ms(10), 1.0), ms(10));
    }
}
