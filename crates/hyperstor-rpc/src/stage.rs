//! Where a large read's time goes (an experiment): a few stages of its
//! way, on the client and on a storage node, each a count and a sum for
//! the process.
//!
//! Off unless `HS_STAGE_TIMES` is set (to anything but `0`): then a clock
//! is read at each stage's ends for payloads of [`LARGE`] bytes or more,
//! and nothing else changes. `hyperstor-bench remote` prints the client's
//! stages after each test; a node's metrics have its own
//! (`hyperstor_stage_microseconds_total` and `hyperstor_stage_events_total`).

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

/// Payloads from this size up are timed.
pub const LARGE: usize = 256 << 10;

/// A stage of a large read's way.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    /// The client: a whole read, from the call to its return.
    ClientRead,
    /// The client: a piece, from its request being queued to its answer
    /// reaching the caller. The node's stages and both ways on the
    /// network are in it.
    ClientAnswer,
    /// The client: an answer's payload copied out of the bulk buffers it
    /// landed in.
    ClientLand,
    /// The client: the payload checked against its blocks' CRCs.
    ClientVerify,
    /// The client: pieces copied into the buffer the read returns.
    ClientCopy,
    /// A node: a read, from its request being taken up to its answer
    /// being queued. The next three are in it.
    NodeRead,
    /// A node: waiting for a read slot and planning the read.
    NodePlan,
    /// A node: the device's reads.
    NodeDevice,
    /// A node: what was read checked against its blocks' CRCs.
    NodeFinish,
    /// A node: an answer waiting to be sent, from being queued.
    NodeQueue,
    /// A node: an answer being sent on a queue pair: its payload's RDMA
    /// WRITEs posted (and copied into bulk buffers first, where it is),
    /// then its chunks.
    NodeSend,
    /// A node: an RDMA WRITE of a piece of a payload, from being posted
    /// to its completion being seen.
    NodeWire,
}

/// How many stages there are.
pub const STAGES: usize = 12;

/// The stages' names, in [`Stage`]'s order.
pub const NAMES: [&str; STAGES] = [
    "client_read",
    "client_answer",
    "client_land",
    "client_verify",
    "client_copy",
    "node_read",
    "node_plan",
    "node_device",
    "node_finish",
    "node_queue",
    "node_send",
    "node_wire",
];

static TIMES: [AtomicU64; STAGES] = [const { AtomicU64::new(0) }; STAGES];
static NANOS: [AtomicU64; STAGES] = [const { AtomicU64::new(0) }; STAGES];
static ON: OnceLock<bool> = OnceLock::new();

/// Whether stages are timed in this process.
pub fn on() -> bool {
    *ON.get_or_init(|| std::env::var("HS_STAGE_TIMES").is_ok_and(|v| v != "0"))
}

/// Now, where stages are timed.
pub fn clock() -> Option<Instant> {
    on().then(Instant::now)
}

/// Now, for a payload of `len` bytes, where stages are timed and it is
/// large.
pub fn start(len: usize) -> Option<Instant> {
    (len >= LARGE && on()).then(Instant::now)
}

/// `stage` took `took`, once more.
pub fn record(stage: Stage, took: Duration) {
    TIMES[stage as usize].fetch_add(1, Relaxed);
    NANOS[stage as usize].fetch_add(took.as_nanos() as u64, Relaxed);
}

/// `stage` ran from `since` to now, if `since` is a time ([`start`]).
pub fn add(stage: Stage, since: Option<Instant>) {
    if let Some(t) = since {
        record(stage, t.elapsed());
    }
}

/// `stage`, for a payload of `len` bytes, ran from `at` to now.
pub fn since(stage: Stage, len: usize, at: Instant) {
    if len >= LARGE && on() {
        record(stage, at.elapsed());
    }
}

/// `stage` ran from `clock` to now, counted if the payload's `len` bytes
/// are large; `clock` is now, for the stage after it.
pub fn lap(stage: Stage, len: usize, clock: &mut Option<Instant>) {
    if let Some(t) = clock {
        let now = Instant::now();
        if len >= LARGE {
            record(stage, now.duration_since(*t));
        }
        *t = now;
    }
}

/// Each stage's count and nanoseconds so far.
pub type Snapshot = [(u64, u64); STAGES];

/// What the process counted so far.
pub fn snapshot() -> Snapshot {
    let mut s = [(0, 0); STAGES];
    for (k, e) in s.iter_mut().enumerate() {
        *e = (TIMES[k].load(Relaxed), NANOS[k].load(Relaxed));
    }
    s
}

/// The stages that ran since `before`, one after another: each one's
/// mean in µs and how many times it ran.
pub fn report(before: &Snapshot) -> String {
    let now = snapshot();
    let mut out = Vec::new();
    for k in 0..STAGES {
        let (times, nanos) = (now[k].0 - before[k].0, now[k].1 - before[k].1);
        if times > 0 {
            let mean = nanos as f64 / times as f64 / 1e3;
            out.push(format!("{} {mean:.1} ({times})", NAMES[k]));
        }
    }
    out.join("; ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stages_have_their_names_and_add_up() {
        assert_eq!(NAMES[Stage::ClientRead as usize], "client_read");
        assert_eq!(NAMES[Stage::NodeWire as usize], "node_wire");
        assert_eq!(Stage::NodeWire as usize + 1, STAGES);
        // Other tests of this process may time stages too: none times
        // this one in microseconds this long.
        let before = snapshot();
        record(Stage::ClientCopy, Duration::from_micros(3_000_000));
        record(Stage::ClientCopy, Duration::from_micros(1_000_000));
        let now = snapshot();
        let k = Stage::ClientCopy as usize;
        assert!(now[k].0 - before[k].0 >= 2);
        assert!(now[k].1 - before[k].1 >= 4_000_000_000);
        assert!(report(&before).contains("client_copy "));
        // A time that is none adds nothing, and a clock that is none
        // stays none.
        let before = snapshot();
        add(Stage::NodeQueue, None);
        let mut none = None;
        lap(Stage::NodeQueue, LARGE, &mut none);
        assert!(none.is_none());
        assert_eq!(
            snapshot()[Stage::NodeQueue as usize],
            before[Stage::NodeQueue as usize]
        );
        // A lap counts large payloads only, and restarts the clock.
        let mut clock = Some(Instant::now());
        lap(Stage::NodeQueue, LARGE - 1, &mut clock);
        assert_eq!(
            snapshot()[Stage::NodeQueue as usize].0,
            before[Stage::NodeQueue as usize].0
        );
        lap(Stage::NodeQueue, LARGE, &mut clock);
        assert_eq!(
            snapshot()[Stage::NodeQueue as usize].0,
            before[Stage::NodeQueue as usize].0 + 1
        );
    }
}
