//! Where the time of a large read or write goes: stages of its way, on
//! the client, on a storage node and on the RDMA transport, each a count
//! and a sum for the process.
//!
//! Off unless `HS_STAGE_TIMES` is set (to anything but `0`): then a
//! clock is read at each stage's ends for payloads of [`LARGE`] bytes or
//! more, and nothing else changes. `hyperstor-bench remote` prints the
//! client's stages after each test; a node's metrics have its own
//! (`hyperstor_stage_microseconds_total` and
//! `hyperstor_stage_events_total`).
//!
//! An operation's stages are counted together when it ends well
//! ([`Spans`]): the whole and each of its parts once, a part it never
//! reached with no time. So the parts of a node's read, write and
//! replicated write have their whole's count, and their means add up to
//! at most its mean. The client's stages are counted a piece (a chunk's
//! share of the read or write) each but the whole ones, and the
//! transport's a frame or an RDMA operation each.

use std::cell::Cell;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

/// Payloads from this size up are timed.
pub const LARGE: usize = 256 << 10;

/// A stage of a large read's or write's way.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    /// The client: a whole read, from the call to its return.
    ClientRead,
    /// The client: a piece of a read, from its request being queued to
    /// its answer reaching the caller. The node's stages and both ways
    /// on the network are in it.
    ClientAnswer,
    /// The client: an answer's payload copied out of the bulk buffers it
    /// landed in (RDMA).
    ClientLand,
    /// The client: a piece's payload checked against its blocks' CRCs.
    ClientVerify,
    /// The client: pieces copied into the buffer the read returns, when
    /// it came in more than one.
    ClientCopy,
    /// The client: a whole write, from the call to its return.
    ClientWrite,
    /// The client: the CRCs of a piece's blocks computed.
    ClientCrcs,
    /// The client: a piece of a write, from its request being queued to
    /// its answer reaching the caller. The node's stages and both ways
    /// on the network are in it.
    ClientWriteAnswer,
    /// A node: a client's read (plain, layered, or a member's for the
    /// primary), from its request being taken up to its answer being
    /// queued. The next three are its parts.
    NodeRead,
    /// A node: a read before the device: its checks, waiting for a read
    /// slot, and planning.
    NodePlan,
    /// A node: a read's device reads; none where every block is a hole
    /// or still in memory.
    NodeDevice,
    /// A node: what was read checked against its blocks' CRCs and the
    /// answer's CRCs made, zeros and theirs for what was never written.
    NodeFinish,
    /// A node: a client's write, from its request being taken up (its
    /// payload here) to its answer being queued. The next three are its
    /// parts.
    NodeWrite,
    /// A node: a write's payload checked against its CRCs.
    NodeWriteVerify,
    /// A node: a write's commit on this node, from being queued for it.
    NodeWriteCommit,
    /// A node: waiting for the replicas' answers once this node's commit
    /// is done.
    NodeWriteReplicas,
    /// A node: a replicated write, from its request being taken up to
    /// its answer being queued. The next two are its parts. Backfill's
    /// copies come as replicated writes too and are counted here, though
    /// no client's write waits for them; so are the replicas of a write
    /// that then fails on its primary.
    NodeRepl,
    /// A node: a replicated write's payload checked against its CRCs.
    NodeReplVerify,
    /// A node: a replicated write's commit, from being queued for it.
    NodeReplCommit,
    /// RDMA, the answerer: an answer with a large payload waiting to be
    /// sent, from being queued.
    NodeQueue,
    /// RDMA, the answerer: such an answer being sent: its payload's RDMA
    /// WRITEs posted (and copied into bulk buffers first, where it is),
    /// then its chunks.
    NodeSend,
    /// RDMA, the answerer: an RDMA WRITE of a piece of a payload, from
    /// being posted to its completion being seen.
    NodeWire,
    /// RDMA, the caller: a request with a large payload waiting to be
    /// sent, from being queued: a client's write, a node's replicated
    /// write.
    LendQueue,
    /// RDMA, the caller: such a request being sent: its payload's
    /// memory named (and copied into bulk buffers first, where it is),
    /// then its chunks.
    LendSend,
    /// RDMA, the answerer: a request's payload read from the caller's
    /// memory, from the request's arrival to its last RDMA READ's
    /// completion.
    NodePull,
}

/// How many stages there are.
pub const STAGES: usize = 25;

/// The stages' names, in [`Stage`]'s order.
pub const NAMES: [&str; STAGES] = [
    "client_read",
    "client_answer",
    "client_land",
    "client_verify",
    "client_copy",
    "client_write",
    "client_crcs",
    "client_write_answer",
    "node_read",
    "node_plan",
    "node_device",
    "node_finish",
    "node_write",
    "node_write_verify",
    "node_write_commit",
    "node_write_replicas",
    "node_repl",
    "node_repl_verify",
    "node_repl_commit",
    "node_queue",
    "node_send",
    "node_wire",
    "lend_queue",
    "lend_send",
    "node_pull",
];

static TIMES: [AtomicU64; STAGES] = [const { AtomicU64::new(0) }; STAGES];
static NANOS: [AtomicU64; STAGES] = [const { AtomicU64::new(0) }; STAGES];

/// Whether stages are timed: not asked yet, no, or yes.
static ON: AtomicU8 = AtomicU8::new(UNSET);
const UNSET: u8 = 0;
const OFF: u8 = 1;
const TIMED: u8 = 2;

/// Whether stages are timed in this process: as `HS_STAGE_TIMES` says
/// when first asked, unless [`set`] said before.
pub fn on() -> bool {
    match ON.load(Relaxed) {
        UNSET => {
            let on = std::env::var("HS_STAGE_TIMES").is_ok_and(|v| v != "0");
            // Whoever said first stays.
            let said = if on { TIMED } else { OFF };
            match ON.compare_exchange(UNSET, said, Relaxed, Relaxed) {
                Ok(_) => on,
                Err(was) => was == TIMED,
            }
        }
        said => said == TIMED,
    }
}

/// Times stages in this process from now on, or stops: for a test or a
/// tool that doesn't go by the environment.
pub fn set(on: bool) {
    ON.store(if on { TIMED } else { OFF }, Relaxed);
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

/// One operation's stages, added up as it runs and counted together at
/// its end ([`Spans::end`]). Nothing, and no clock read, where stages
/// aren't timed or the operation is small.
pub struct Spans(Option<Box<Run>>);

struct Run {
    began: Instant,
    /// Where the next lap starts.
    mark: Cell<Instant>,
    nanos: [Cell<u64>; STAGES],
    /// Answered by someone else's work ([`Spans::abandon`]).
    abandoned: Cell<bool>,
}

impl Spans {
    /// For an operation on `len` bytes that starts now.
    pub fn begin(len: usize) -> Spans {
        Spans(start(len).map(|now| {
            Box::new(Run {
                began: now,
                mark: Cell::new(now),
                nanos: [const { Cell::new(0) }; STAGES],
                abandoned: Cell::new(false),
            })
        }))
    }

    /// For an operation that isn't timed.
    pub fn off() -> Spans {
        Spans(None)
    }

    /// The next lap starts now: the time since the last one is no
    /// part's.
    pub fn mark(&self) {
        if let Some(r) = &self.0 {
            r.mark.set(Instant::now());
        }
    }

    /// `stage` ran from the last lap or mark, or the start, to now. More
    /// laps of a stage add up.
    pub fn lap(&self, stage: Stage) {
        if let Some(r) = &self.0 {
            let now = Instant::now();
            let n = &r.nanos[stage as usize];
            n.set(n.get() + now.duration_since(r.mark.get()).as_nanos() as u64);
            r.mark.set(now);
        }
    }

    /// The operation is answered by work that isn't its own, such as a
    /// member's read after this node's timed out: [`Spans::end`] counts
    /// nothing, as for an operation that failed, so the stages stay
    /// about this process's own work and the member's are counted where
    /// they ran.
    pub fn abandon(&self) {
        if let Some(r) = &self.0 {
            r.abandoned.set(true);
        }
    }

    /// The operation ended well: `whole` ran from its start to now, and
    /// each of `parts` for what its laps added up to; each is counted
    /// once. An operation that fails is dropped instead, and counts
    /// nothing.
    pub fn end(self, whole: Stage, parts: &[Stage]) {
        if let Some(r) = self.0
            && !r.abandoned.get()
        {
            record(whole, r.began.elapsed());
            for p in parts {
                record(*p, Duration::from_nanos(r.nanos[*p as usize].get()));
            }
        }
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

    /// One test for the module, as stages are on or off for the
    /// process. It looks at a node's stages only: the crate's other
    /// tests, which run beside it, time none of those.
    #[test]
    fn stages_are_counted_when_on_and_an_operations_together() {
        assert_eq!(NAMES[Stage::ClientRead as usize], "client_read");
        assert_eq!(NAMES[Stage::NodeRead as usize], "node_read");
        assert_eq!(NAMES[Stage::NodeWrite as usize], "node_write");
        assert_eq!(NAMES[Stage::NodeRepl as usize], "node_repl");
        assert_eq!(NAMES[Stage::NodeQueue as usize], "node_queue");
        assert_eq!(NAMES[Stage::NodePull as usize], "node_pull");
        assert_eq!(Stage::NodePull as usize + 1, STAGES);
        let of = |s: Stage| snapshot()[s as usize];
        let (whole, parts) = (
            Stage::NodeRepl,
            [Stage::NodeReplVerify, Stage::NodeReplCommit],
        );
        let mine = || [of(whole), of(parts[0]), of(parts[1])];

        // Off: no time is taken, and nothing is counted.
        set(false);
        assert!(!on());
        let (before, all) = (mine(), snapshot());
        assert!(start(LARGE).is_none());
        add(parts[0], start(LARGE));
        let spans = Spans::begin(LARGE);
        spans.mark();
        spans.lap(parts[0]);
        spans.end(whole, &parts);
        assert_eq!(mine(), before);
        assert!(!report(&all).contains("node_repl"));

        // On: large payloads only.
        set(true);
        assert!(on());
        assert!(start(LARGE - 1).is_none());
        Spans::begin(LARGE - 1).end(whole, &parts);
        assert_eq!(mine(), before);
        add(parts[0], start(LARGE));
        assert_eq!(of(parts[0]).0, before[1].0 + 1);
        record(parts[0], Duration::from_secs(3));
        assert_eq!(of(parts[0]).0, before[1].0 + 2);
        assert!(
            of(parts[0]).1 - before[1].1 >= 3_000_000_000,
            "a stage's time adds up"
        );
        assert!(report(&all).contains("node_repl_verify "));
        assert!(!report(&all).contains("node_repl_commit "));

        // An operation's stages are counted together at its end: a part
        // lapped twice once, with both laps' time; a part never reached
        // once, with none; the time before a mark is no part's.
        let before = mine();
        let spans = Spans::begin(LARGE);
        std::thread::sleep(Duration::from_millis(50));
        spans.mark();
        std::thread::sleep(Duration::from_millis(2));
        spans.lap(parts[0]);
        std::thread::sleep(Duration::from_millis(2));
        spans.lap(parts[0]);
        assert_eq!(mine(), before, "nothing is counted before the end");
        spans.end(whole, &parts);
        let now = mine();
        let took: Vec<u64> = (0..3)
            .map(|k| {
                assert_eq!(now[k].0, before[k].0 + 1, "each is counted once");
                now[k].1 - before[k].1
            })
            .collect();
        let (all, verify, commit) = (took[0], took[1], took[2]);
        assert!(verify >= 4_000_000, "both laps: {verify}");
        assert_eq!(commit, 0);
        assert!(all >= verify + 50_000_000, "{all} and {verify}");

        // One that fails is dropped: nothing is counted.
        let before = mine();
        let spans = Spans::begin(LARGE);
        spans.lap(parts[0]);
        drop(spans);
        assert_eq!(mine(), before);

        // One answered by work that isn't its own counts nothing either,
        // though it ends.
        let spans = Spans::begin(LARGE);
        spans.lap(parts[0]);
        spans.abandon();
        spans.end(whole, &parts);
        assert_eq!(mine(), before);

        // One that isn't timed counts nothing, on or off.
        let spans = Spans::off();
        spans.lap(parts[0]);
        spans.end(whole, &parts);
        assert_eq!(mine(), before);
        set(false);
    }
}
