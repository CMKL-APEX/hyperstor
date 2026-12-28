//! Storage node metrics on the admin port (spec/15-operations.md §16,
//! 19-administration.md §23.3, D58, D59).
//!
//! Each reactor counts into its own [`ShardMetrics`] with relaxed atomic
//! adds, which cost no system call or lock on the I/O path, and copies its
//! engine's counters into gauges once a second. A plain thread serves them
//! in Prometheus text format (`GET /metrics`) with a liveness answer
//! (`GET /health`); nothing on a reactor waits on it.

use std::io::{BufRead, BufReader, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// Upper bounds of the latency buckets, in µs: powers of two from 16 µs
/// to 65 ms, then +Inf.
pub const BOUNDS_US: [u64; 13] = [
    16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536,
];

/// A latency histogram with fixed buckets: one relaxed add per bucket hit,
/// one for the sum and one for the count.
#[derive(Default)]
pub struct Histogram {
    buckets: [AtomicU64; 14],
    sum_us: AtomicU64,
    count: AtomicU64,
}

impl Histogram {
    pub fn observe(&self, d: std::time::Duration) {
        let us = d.as_micros() as u64;
        let i = BOUNDS_US
            .iter()
            .position(|b| us <= *b)
            .unwrap_or(BOUNDS_US.len());
        self.buckets[i].fetch_add(1, Relaxed);
        self.sum_us.fetch_add(us, Relaxed);
        self.count.fetch_add(1, Relaxed);
    }
}

/// Counters and gauges of one reactor and its device.
#[derive(Default)]
pub struct ShardMetrics {
    pub writes: AtomicU64,
    pub write_bytes: AtomicU64,
    pub reads: AtomicU64,
    pub read_bytes: AtomicU64,
    pub repls: AtomicU64,
    pub repl_bytes: AtomicU64,
    pub pushes: AtomicU64,
    pub push_bytes: AtomicU64,
    /// Client writes answered with an error.
    pub write_errors: AtomicU64,
    /// Blocks of zeros in client writes dropped rather than written
    /// (34-dedup.md §37.4 A).
    pub write_zero_blocks: AtomicU64,
    /// Light scrub (09-replication.md §8.5): objects compared, objects whose
    /// copies differed, repaired, and left unresolved.
    pub scrub_objects: AtomicU64,
    pub scrub_inconsistent: AtomicU64,
    pub scrub_repaired: AtomicU64,
    pub scrub_unresolved: AtomicU64,
    /// Objects a deep scrub found with a block that failed its CRC.
    pub scrub_damaged: AtomicU64,
    /// Objects whose copies held blocks of zeros where another copy had
    /// holes (D223), and those repaired from the copy with the holes.
    pub scrub_holes: AtomicU64,
    pub scrub_holes_repaired: AtomicU64,
    /// PGs whose check of holes scrub skipped: a member didn't answer
    /// `Holds` or is from before it, or the PG changed while checking.
    pub scrub_holes_unchecked: AtomicU64,
    /// Objects a new primary pushed to members while peering (I61).
    pub peer_pushes: AtomicU64,
    /// Dedup's pass (34-dedup.md §37.10.3, D546): chunk versions read,
    /// those skipped as read this round at the same revision, and those
    /// read again for a `DedupConvert`; bytes read; units converted to
    /// references and content objects stored.
    pub dedup_chunks_read: AtomicU64,
    /// The background I/O governor (D573–D575, #746): the scale of
    /// background rates in thousandths, the windows that lowered it, and
    /// the last window's small-I/O p90 and baseline, in microseconds:
    /// reads' p90, reads' baseline, commits' p90, commits' baseline.
    pub background_scale_permille: AtomicU64,
    pub background_backoffs: AtomicU64,
    pub background_latency_us: [AtomicU64; 4],
    pub dedup_chunks_skipped: AtomicU64,
    pub dedup_chunks_convert: AtomicU64,
    pub dedup_read_bytes: AtomicU64,
    pub dedup_units_converted: AtomicU64,
    pub dedup_contents_stored: AtomicU64,
    /// Dedup's sweeps (D568): content objects marked (a write to each
    /// copy), found already marked by this sweep (nothing written), and
    /// freed.
    pub dedup_marks_written: AtomicU64,
    pub dedup_marks_unchanged: AtomicU64,
    pub dedup_contents_freed: AtomicU64,
    /// Sweep scans of a PG (D576): done in slices, started again because
    /// a reference moved under one, and done in one call after
    /// [`crate::dedup`]'s tries ran out.
    pub dedup_scans_sliced: AtomicU64,
    pub dedup_scans_again: AtomicU64,
    pub dedup_scans_whole: AtomicU64,
    /// Content ids this device's content PGs remember from lookups, as
    /// their primary (§37.10.3, #776): at most 2^20.
    pub dedup_candidates: AtomicU64,
    /// Times the reactor's thread was held for [`crate::STALL`] or more,
    /// which delays every ping it answers (I188).
    pub stalls: AtomicU64,
    /// The reactor's loop (D41), copied from `hyperstor_reactor::stats`
    /// on every tick of the stall watch.
    pub reactor_passes: AtomicU64,
    pub reactor_enters: AtomicU64,
    pub reactor_sleeps: AtomicU64,
    pub spin_hits: AtomicU64,
    pub spin_misses: AtomicU64,
    pub spin_ns: AtomicU64,
    pub spin_window_ns: AtomicU64,
    /// Reads abandoned on the read timeout (D190).
    pub read_timeouts: AtomicU64,
    /// Of those, reads a member's copy answered for the primary (D190).
    pub reads_elsewhere: AtomicU64,
    /// Reads for a push or fetch planned again because a write to their
    /// object was queued while they waited for the device (I257).
    pub push_rereads: AtomicU64,
    /// Of the objects read again, those written during every try: their
    /// key was held against writes for one more read (I285).
    pub push_holds: AtomicU64,
    /// From a client write's arrival to its answer, after every replica.
    pub write_latency: Histogram,
    /// From a client read's arrival to its answer.
    pub read_latency: Histogram,
    // Gauges, from the engine once a second.
    pub objects: AtomicU64,
    pub free_bytes: AtomicU64,
    pub data_bytes: AtomicU64,
    pub log_used_bytes: AtomicU64,
    pub log_bytes: AtomicU64,
    pub commits: AtomicU64,
    pub checkpoints: AtomicU64,
    pub checkpoint_damage: AtomicU64,
    /// Index pages deep scrub found damaged or stale (D452), and of them
    /// those written back from the cache (D453).
    pub index_damage: AtomicU64,
    pub index_rewritten: AtomicU64,
    pub index_checkpointed: AtomicU64,
    pub discarded_bytes: AtomicU64,
    pub discard_queued_bytes: AtomicU64,
    pub map_epoch: AtomicU64,
    /// What the on-device index's leaves would take for the device's
    /// block maps, by format (D408), as of the last whole pass over its
    /// index ([`hyperstor_engine::leaf`]): objects, blocks and runs
    /// sized, the bytes of each format, and passes finished.
    pub leaf_objects: AtomicU64,
    pub leaf_blocks: AtomicU64,
    pub leaf_runs: AtomicU64,
    pub leaf_per_block: AtomicU64,
    pub leaf_per_block64: AtomicU64,
    pub leaf_ranges: AtomicU64,
    pub leaf_packed: AtomicU64,
    pub leaf_passes: AtomicU64,
    /// The on-device index's page cache (HS22, D442): pages found cached,
    /// read from the device and evicted, and bytes cached and dirty.
    pub cache_hits: AtomicU64,
    pub cache_reads: AtomicU64,
    /// Index pages read in the reactor's own calls, by [`crate::IndexPath`]
    /// (`crate::IndexPath::ALL`'s order), and in all (R0, #571).
    pub index_sync_reads: [AtomicU64; 9],
    pub index_sync_read_us: [AtomicU64; 9],
    /// The engine's index reads that no path counted, worked out by the
    /// gauges once a second from the engine's total and the paths' sums at
    /// the same moment, so it never goes back (I540).
    pub index_sync_reads_other: AtomicU64,
    pub index_sync_read_us_other: AtomicU64,
    /// Index pages read through the reactor's ring for calls run without
    /// index reads (D462, #571 R2).
    pub index_ring_reads: AtomicU64,
    pub cache_evictions: AtomicU64,
    pub cache_bytes: AtomicU64,
    pub cache_dirty_bytes: AtomicU64,
    /// Connections served a request without having authenticated (D373).
    pub unauthenticated: AtomicU64,
    /// Connections dropped for a revoked certificate (D384).
    pub revoked: AtomicU64,
    /// Connections served whose session stayed encrypted (D405).
    pub encrypted: AtomicU64,
    /// Connections served whose session moved to RDMA queue pairs
    /// (13-protocol.md §13.2).
    pub rdma: AtomicU64,
    /// Connections refused a request by their certificate's role, or for
    /// showing none in mode `require` (D377).
    pub refused: AtomicU64,
}

impl ShardMetrics {
    /// Notes the engine's index reads so far (`Shard::index_reads`): what
    /// no path counted is the total less the paths' sums, read on the same
    /// thread that counts both, and kept at its highest (I540).
    pub fn note_index_other(&self, total: u64, total_ns: u64) {
        use std::sync::atomic::Ordering::Relaxed;
        let counted: u64 = self.index_sync_reads.iter().map(|a| a.load(Relaxed)).sum();
        let counted_us: u64 = self
            .index_sync_read_us
            .iter()
            .map(|a| a.load(Relaxed))
            .sum();
        self.index_sync_reads_other
            .fetch_max(total.saturating_sub(counted), Relaxed);
        self.index_sync_read_us_other
            .fetch_max((total_ns / 1000).saturating_sub(counted_us), Relaxed);
    }

    pub fn add(c: &AtomicU64, n: u64) {
        c.fetch_add(n, Relaxed);
    }

    /// Copies the reactor's counters, which only grow.
    pub fn note_reactor(&self, s: hyperstor_reactor::Stats) {
        self.reactor_passes.store(s.passes, Relaxed);
        self.reactor_enters.store(s.enters, Relaxed);
        self.reactor_sleeps.store(s.sleeps, Relaxed);
        self.spin_hits.store(s.spin_hits, Relaxed);
        self.spin_misses.store(s.spin_misses, Relaxed);
        self.spin_ns.store(s.spin_ns, Relaxed);
        self.spin_window_ns.store(s.window_ns, Relaxed);
    }
}

/// The metrics of every shard of `node`, in Prometheus text format.
pub fn render(node: u32, shards: &[(u32, Arc<ShardMetrics>)]) -> String {
    let mut o = String::new();
    let mut family = |name: &str,
                      kind: &str,
                      help: &str,
                      f: &dyn Fn(&ShardMetrics) -> Vec<(&'static str, u64)>| {
        o.push_str(&format!("# HELP {name} {help}\n# TYPE {name} {kind}\n"));
        for (dev, m) in shards {
            for (label, v) in f(m) {
                let extra = if label.is_empty() {
                    String::new()
                } else {
                    format!(",kind=\"{label}\"")
                };
                o.push_str(&format!(
                    "{name}{{node=\"{node}\",device=\"{dev}\"{extra}}} {v}\n"
                ));
            }
        }
    };
    let g = |a: &AtomicU64| a.load(Relaxed);
    family(
        "hyperstor_requests_total",
        "counter",
        "Requests served, by kind: client writes and reads, replication from primaries, backfill pushes.",
        &|m| {
            vec![
                ("write", g(&m.writes)),
                ("read", g(&m.reads)),
                ("repl", g(&m.repls)),
                ("push", g(&m.pushes)),
            ]
        },
    );
    family(
        "hyperstor_request_bytes_total",
        "counter",
        "Bytes of data in requests served, by kind.",
        &|m| {
            vec![
                ("write", g(&m.write_bytes)),
                ("read", g(&m.read_bytes)),
                ("repl", g(&m.repl_bytes)),
                ("push", g(&m.push_bytes)),
            ]
        },
    );
    family(
        "hyperstor_write_errors_total",
        "counter",
        "Client writes answered with an error.",
        &|m| vec![("", g(&m.write_errors))],
    );
    family(
        "hyperstor_write_zero_blocks_total",
        "counter",
        "Blocks of zeros in client writes dropped rather than written.",
        &|m| vec![("", g(&m.write_zero_blocks))],
    );
    family(
        "hyperstor_reactor_stalls_total",
        "counter",
        "Times the reactor's thread was held 100 ms or more, delaying every request and ping it serves.",
        &|m| vec![("", g(&m.stalls))],
    );
    family(
        "hyperstor_reactor_passes_total",
        "counter",
        "Passes of the reactor's loop: the tasks ready run, then one call into the kernel.",
        &|m| vec![("", g(&m.reactor_passes))],
    );
    family(
        "hyperstor_reactor_enters_total",
        "counter",
        "The reactor's calls into the kernel, by kind: polls, which don't wait, and sleeps, which wait for a completion.",
        &|m| {
            let sleeps = g(&m.reactor_sleeps);
            vec![
                ("poll", g(&m.reactor_enters).saturating_sub(sleeps)),
                ("sleep", sleeps),
            ]
        },
    );
    family(
        "hyperstor_reactor_spins_total",
        "counter",
        "Times the reactor polled idle instead of sleeping (--spin-us), by how it ended: work came (hit) or the window ran out and it slept (miss).",
        &|m| vec![("hit", g(&m.spin_hits)), ("miss", g(&m.spin_misses))],
    );
    family(
        "hyperstor_read_timeouts_total",
        "counter",
        "Reads that waited for the device past the read timeout, and of those, the ones a member's copy answered.",
        &|m| {
            vec![
                ("abandoned", g(&m.read_timeouts)),
                ("from_member", g(&m.reads_elsewhere)),
            ]
        },
    );
    family(
        "hyperstor_push_rereads_total",
        "counter",
        "Reads of recovery, backfill and repair planned again because their object was written while they waited for the device.",
        &|m| vec![("", g(&m.push_rereads))],
    );
    family(
        "hyperstor_push_holds_total",
        "counter",
        "Objects written during every read for a push, held against writes for one more read.",
        &|m| vec![("", g(&m.push_holds))],
    );
    family(
        "hyperstor_scrub_objects_total",
        "counter",
        "Scrub and peering: objects compared across copies, those whose copies differed by outcome, those a deep scrub found damaged, those whose copies held zeros where another had holes and those of them repaired, and those a new primary pushed while peering.",
        &|m| {
            vec![
                ("compared", g(&m.scrub_objects)),
                ("inconsistent", g(&m.scrub_inconsistent)),
                ("repaired", g(&m.scrub_repaired)),
                ("unresolved", g(&m.scrub_unresolved)),
                ("damaged", g(&m.scrub_damaged)),
                ("holes", g(&m.scrub_holes)),
                ("holes_repaired", g(&m.scrub_holes_repaired)),
                ("peering", g(&m.peer_pushes)),
            ]
        },
    );
    family(
        "hyperstor_dedup_chunks_total",
        "counter",
        "Dedup's pass: chunk versions read, skipped as read this round at the same revision, and read again because their content was stored by another unit (D546).",
        &|m| {
            vec![
                ("read", g(&m.dedup_chunks_read)),
                ("skipped", g(&m.dedup_chunks_skipped)),
                ("convert", g(&m.dedup_chunks_convert)),
            ]
        },
    );
    family(
        "hyperstor_background_scale_permille",
        "gauge",
        "The background I/O governor's scale of dedup's, sweeps', undo's and deep scrub's rates, in thousandths: 1000 at their full rates, lower while the device's small I/Os take over four times their quietest (D573).",
        &|m| vec![("", g(&m.background_scale_permille))],
    );
    family(
        "hyperstor_background_backoffs_total",
        "counter",
        "Windows (1 s) in which the background I/O governor lowered its scale (D575).",
        &|m| vec![("", g(&m.background_backoffs))],
    );
    family(
        "hyperstor_background_latency_microseconds",
        "gauge",
        "The background I/O governor's last window: the p90 latency of the device's small reads and commits (128 KiB or less), and each one's baseline, its quietest window p90 in the last hour (D574).",
        &|m| {
            let a = &m.background_latency_us;
            vec![
                ("read_p90", g(&a[0])),
                ("read_baseline", g(&a[1])),
                ("commit_p90", g(&a[2])),
                ("commit_baseline", g(&a[3])),
            ]
        },
    );
    family(
        "hyperstor_dedup_read_bytes_total",
        "counter",
        "Dedup's pass: bytes read from the device (D546).",
        &|m| vec![("", g(&m.dedup_read_bytes))],
    );
    family(
        "hyperstor_dedup_sweep_objects_total",
        "counter",
        "Dedup's sweeps: content objects marked, found already marked by the same sweep (nothing written), and freed (D568).",
        &|m| {
            vec![
                ("marked", g(&m.dedup_marks_written)),
                ("unchanged", g(&m.dedup_marks_unchanged)),
                ("freed", g(&m.dedup_contents_freed)),
            ]
        },
    );
    family(
        "hyperstor_dedup_sweep_scans_total",
        "counter",
        "Dedup's sweeps' scans of a PG: done in slices with yields between, started again because a reference moved into the PG during one, and done in one call once three tries saw references move (D576).",
        &|m| {
            vec![
                ("sliced", g(&m.dedup_scans_sliced)),
                ("again", g(&m.dedup_scans_again)),
                ("whole", g(&m.dedup_scans_whole)),
            ]
        },
    );
    family(
        "hyperstor_dedup_candidates",
        "gauge",
        "Content ids this device's content PGs remember from dedup lookups, as their primary, to tell a unit seen a second time: at most 2^20; once the newer half fills, the older half is dropped, a slice at a time (#776).",
        &|m| vec![("", g(&m.dedup_candidates))],
    );
    family(
        "hyperstor_dedup_units_total",
        "counter",
        "Dedup's pass: 64 KiB units converted to references, and content objects stored.",
        &|m| {
            vec![
                ("converted", g(&m.dedup_units_converted)),
                ("stored", g(&m.dedup_contents_stored)),
            ]
        },
    );
    family(
        "hyperstor_scrub_pgs_total",
        "counter",
        "Scrub: PGs whose check of holes was skipped, because a member didn't answer or the PG changed while checking.",
        &|m| vec![("holes_unchecked", g(&m.scrub_holes_unchecked))],
    );
    family(
        "hyperstor_device_objects",
        "gauge",
        "Objects stored on the device.",
        &|m| vec![("", g(&m.objects))],
    );
    family(
        "hyperstor_device_free_bytes",
        "gauge",
        "Free space on the device.",
        &|m| vec![("", g(&m.free_bytes))],
    );
    family(
        "hyperstor_device_data_bytes",
        "gauge",
        "Data area of the device.",
        &|m| vec![("", g(&m.data_bytes))],
    );
    family(
        "hyperstor_log_used_bytes",
        "gauge",
        "Log in use since the last checkpoint.",
        &|m| vec![("", g(&m.log_used_bytes))],
    );
    family("hyperstor_log_bytes", "gauge", "Size of the log.", &|m| {
        vec![("", g(&m.log_bytes))]
    });
    family(
        "hyperstor_index_leaf_bytes",
        "gauge",
        "Leaf bytes the on-device index would take for the device's block maps, by format (D408), as of the last pass over its index.",
        &|m| {
            vec![
                ("per_block", g(&m.leaf_per_block)),
                ("per_block64", g(&m.leaf_per_block64)),
                ("ranges", g(&m.leaf_ranges)),
                ("packed", g(&m.leaf_packed)),
            ]
        },
    );
    family(
        "hyperstor_index_mapped",
        "gauge",
        "Objects, mapped blocks and runs (contiguous both ways) in the device's block maps, as of the last pass over its index.",
        &|m| {
            vec![
                ("objects", g(&m.leaf_objects)),
                ("blocks", g(&m.leaf_blocks)),
                ("runs", g(&m.leaf_runs)),
            ]
        },
    );
    family(
        "hyperstor_index_cache_bytes",
        "gauge",
        "Bytes the on-device index's page cache holds, and of them changed since the last checkpoint; 0 on devices without the on-device index.",
        &|m| {
            vec![
                ("cached", g(&m.cache_bytes)),
                ("dirty", g(&m.cache_dirty_bytes)),
            ]
        },
    );
    for (name, help, of, other) in [
        (
            "hyperstor_index_sync_reads_total",
            "Index pages read in the reactor's own calls, which held it meanwhile, by what it was doing: serving requests (client), background reads, commits, walks of a PG's digests or holds, leaf sizing, usage walks, opening the device, the sweep of stray copies, and the rest (other).",
            (|m: &ShardMetrics| &m.index_sync_reads) as fn(&ShardMetrics) -> &[AtomicU64; 9],
            (|m: &ShardMetrics| &m.index_sync_reads_other) as fn(&ShardMetrics) -> &AtomicU64,
        ),
        (
            "hyperstor_index_sync_read_microseconds_total",
            "Microseconds the reactor spent reading index pages in its own calls, by what it was doing, as hyperstor_index_sync_reads_total.",
            |m: &ShardMetrics| &m.index_sync_read_us,
            |m: &ShardMetrics| &m.index_sync_read_us_other,
        ),
    ] {
        family(name, "counter", help, &|m| {
            crate::IndexPath::ALL
                .into_iter()
                .map(crate::IndexPath::name)
                .zip(of(m).iter().map(g))
                .chain(std::iter::once(("other", g(other(m)))))
                .collect()
        });
    }
    family(
        "hyperstor_index_ring_reads_total",
        "counter",
        "Index pages read through the reactor's io_uring for calls that run without reading the index in the reactor's own calls (leaf sizing, PG walks), many at a time.",
        &|m| vec![("", g(&m.index_ring_reads))],
    );
    family(
        "hyperstor_index_cache_total",
        "counter",
        "The on-device index's page cache: pages found cached, read from the device, and evicted.",
        &|m| {
            vec![
                ("hits", g(&m.cache_hits)),
                ("reads", g(&m.cache_reads)),
                ("evictions", g(&m.cache_evictions)),
            ]
        },
    );
    family(
        "hyperstor_index_passes_total",
        "counter",
        "Passes over the device's index that sized its leaves; the first ends minutes after a start.",
        &|m| vec![("", g(&m.leaf_passes))],
    );
    family(
        "hyperstor_commits_total",
        "counter",
        "Engine commit rounds.",
        &|m| vec![("", g(&m.commits))],
    );
    family(
        "hyperstor_checkpoints_total",
        "counter",
        "Engine checkpoints finished.",
        &|m| vec![("", g(&m.checkpoints))],
    );
    family(
        "hyperstor_checkpoint_damage_total",
        "counter",
        "Damaged checkpoint pages and directories scrub found and rewrote (D269).",
        &|m| vec![("", g(&m.checkpoint_damage))],
    );
    family(
        "hyperstor_index_damage_total",
        "counter",
        "Index pages deep scrub found damaged or older than their parents name (D452), \
         by what became of them: written back from the cache, made unneeded by a \
         checkpoint (D453), or the shard failed.",
        &|m| {
            let (found, rewritten, checkpointed) = (
                g(&m.index_damage),
                g(&m.index_rewritten),
                g(&m.index_checkpointed),
            );
            vec![
                ("rewritten", rewritten),
                ("checkpointed", checkpointed),
                ("failed", found.saturating_sub(rewritten + checkpointed)),
            ]
        },
    );
    family(
        "hyperstor_discarded_bytes_total",
        "counter",
        "Freed bytes discarded on the device (D275).",
        &|m| vec![("", g(&m.discarded_bytes))],
    );
    family(
        "hyperstor_discard_queued_bytes",
        "gauge",
        "Freed bytes waiting for a discard: until the next checkpoint, then in batches.",
        &|m| vec![("", g(&m.discard_queued_bytes))],
    );
    family(
        "hyperstor_map_epoch",
        "gauge",
        "Epoch of the cluster map this reactor holds.",
        &|m| vec![("", g(&m.map_epoch))],
    );
    family(
        "hyperstor_unauthenticated_connections_total",
        "counter",
        "Connections served a request without a TLS handshake: who would be cut off if the cluster required authenticated connections.",
        &|m| vec![("", g(&m.unauthenticated))],
    );
    family(
        "hyperstor_encrypted_connections_total",
        "counter",
        "Connections served whose TLS session stayed encrypted after the handshake, by kernel TLS: those on networks not marked trusted, once the cluster encrypts there.",
        &|m| vec![("", g(&m.encrypted))],
    );
    family(
        "hyperstor_rdma_connections_total",
        "counter",
        "Connections served whose session moved to RDMA queue pairs: those on networks whose transports list ib, where both ends have a port.",
        &|m| vec![("", g(&m.rdma))],
    );
    family(
        "hyperstor_revoked_connections_total",
        "counter",
        "Connections dropped because the caller showed a revoked certificate, at the handshake or once it was revoked.",
        &|m| vec![("", g(&m.revoked))],
    );
    family(
        "hyperstor_refused_connections_total",
        "counter",
        "Connections refused a request because their certificate's role may not send it, or because they showed none while the cluster requires authenticated connections.",
        &|m| vec![("", g(&m.refused))],
    );
    o.push_str(
        "# HELP hyperstor_reactor_spin_seconds_total Time the reactor spent polling idle instead of sleeping.\n# TYPE hyperstor_reactor_spin_seconds_total counter\n",
    );
    for (dev, m) in shards {
        o.push_str(&format!(
            "hyperstor_reactor_spin_seconds_total{{node=\"{node}\",device=\"{dev}\"}} {}\n",
            g(&m.spin_ns) as f64 / 1e9
        ));
    }
    o.push_str(
        "# HELP hyperstor_reactor_spin_window_seconds The reactor's spin window now: --spin-us, or where the adaptive window stands.\n# TYPE hyperstor_reactor_spin_window_seconds gauge\n",
    );
    for (dev, m) in shards {
        o.push_str(&format!(
            "hyperstor_reactor_spin_window_seconds{{node=\"{node}\",device=\"{dev}\"}} {}\n",
            g(&m.spin_window_ns) as f64 / 1e9
        ));
    }
    let mut hist = String::new();
    hist.push_str(
        "# HELP hyperstor_request_duration_seconds Time from a client request's arrival to its answer; writes include every replica.\n# TYPE hyperstor_request_duration_seconds histogram\n",
    );
    for (dev, m) in shards {
        for (kind, h) in [("write", &m.write_latency), ("read", &m.read_latency)] {
            let labels = format!("node=\"{node}\",device=\"{dev}\",kind=\"{kind}\"");
            let mut cum = 0;
            for (i, b) in h.buckets.iter().enumerate() {
                cum += b.load(Relaxed);
                let le = BOUNDS_US
                    .get(i)
                    .map_or("+Inf".to_string(), |us| format!("{}", *us as f64 / 1e6));
                hist.push_str(&format!(
                    "hyperstor_request_duration_seconds_bucket{{{labels},le=\"{le}\"}} {cum}\n"
                ));
            }
            hist.push_str(&format!(
                "hyperstor_request_duration_seconds_sum{{{labels}}} {}\nhyperstor_request_duration_seconds_count{{{labels}}} {}\n",
                h.sum_us.load(Relaxed) as f64 / 1e6,
                h.count.load(Relaxed)
            ));
        }
    }
    // The process's, not a shard's: where the time of large reads and
    // writes goes, where stages are timed (`rpc::stage`).
    let stage = hyperstor_client::rpc::stage::on().then(hyperstor_client::rpc::stage::snapshot);
    if let Some(s) = stage {
        let names = hyperstor_client::rpc::stage::NAMES;
        let name = "hyperstor_stage_microseconds_total";
        o.push_str(&format!(
            "# HELP {name} Time spent in each stage of large reads and writes in this process (HS_STAGE_TIMES).\n# TYPE {name} counter\n"
        ));
        for (stage, (_, nanos)) in names.iter().zip(s) {
            o.push_str(&format!(
                "{name}{{node=\"{node}\",stage=\"{stage}\"}} {}\n",
                nanos / 1000
            ));
        }
        let name = "hyperstor_stage_events_total";
        o.push_str(&format!(
            "# HELP {name} Times each stage of large reads and writes was counted in this process (HS_STAGE_TIMES).\n# TYPE {name} counter\n"
        ));
        for (stage, (times, _)) in names.iter().zip(s) {
            o.push_str(&format!(
                "{name}{{node=\"{node}\",stage=\"{stage}\"}} {times}\n"
            ));
        }
    }
    o.push_str(&hist);
    // The process's, not a shard's: how the pieces of large payloads
    // moved by RDMA, where the process has a payload region
    // (`rpc::verbs`). Without one every piece is copied, and nothing is
    // said.
    use hyperstor_client::rpc::verbs;
    if verbs::region_bytes().is_some() {
        for (name, help, values, kinds) in [
            (
                "hyperstor_rdma_in_place_total",
                "Pieces of large payloads moved by RDMA in this process with no copy of its own: read into the payload's buffer, written from it, lent from it (HS_PAYLOAD_ARENA_MB).",
                verbs::in_place(),
                3,
            ),
            (
                "hyperstor_rdma_copied_total",
                "Pieces of large payloads moved by RDMA in this process through a bulk buffer: read, written, lent, and landed answers copied out (HS_PAYLOAD_ARENA_MB).",
                verbs::copied(),
                4,
            ),
        ] {
            o.push_str(&format!("# HELP {name} {help}\n# TYPE {name} counter\n"));
            for (kind, v) in verbs::MOVES.iter().zip(values).take(kinds) {
                o.push_str(&format!("{name}{{node=\"{node}\",kind=\"{kind}\"}} {v}\n"));
            }
        }
    }
    o
}

/// How many sealing keys the node holds, in Prometheus text format.
pub fn render_sealing(node: u32, keys: usize) -> String {
    format!(
        "# HELP hyperstor_sealing_keys Sealing keys the node holds for checking capabilities; 0 until the cluster API answers.\n# TYPE hyperstor_sealing_keys gauge\nhyperstor_sealing_keys{{node=\"{node}\"}} {keys}\n"
    )
}

/// Serves `GET /metrics` and `GET /health` on `listener` from a new
/// thread, one connection at a time: scrapers are few and answers small.
///
/// With `sealing` (a node that fetches the sealing keys, D370), also how
/// many it holds: 0 until the cluster API first answers.
pub fn serve(
    listener: std::net::TcpListener,
    node: u32,
    shards: Vec<(u32, Arc<ShardMetrics>)>,
    sealing: Option<Arc<crate::sealing::Sealing>>,
) -> std::thread::JoinHandle<()> {
    std::thread::Builder::new()
        .name("hyperstord-admin".into())
        .spawn(move || {
            for conn in listener.incoming() {
                let Ok(mut s) = conn else { continue };
                let _ = s.set_read_timeout(Some(std::time::Duration::from_secs(5)));
                let mut line = String::new();
                if BufReader::new(&s).read_line(&mut line).is_err() {
                    continue;
                }
                let path = line.split_whitespace().nth(1).unwrap_or("");
                let (status, ctype, body) = match path {
                    "/metrics" => {
                        let mut body = render(node, &shards);
                        if let Some(s) = &sealing {
                            body.push_str(&render_sealing(node, s.keys().ids().len()));
                        }
                        ("200 OK", "text/plain; version=0.0.4", body)
                    }
                    "/health" => ("200 OK", "text/plain", "ok\n".to_string()),
                    _ => ("404 Not Found", "text/plain", "not found\n".to_string()),
                };
                let _ = write!(
                    s,
                    "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        })
        .expect("spawn the admin thread")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sealing_keys_held_are_counted() {
        let t = render_sealing(4, 2);
        assert!(t.contains("# TYPE hyperstor_sealing_keys gauge\n"), "{t}");
        assert!(t.ends_with("hyperstor_sealing_keys{node=\"4\"} 2\n"), "{t}");
    }

    /// I540: `other` is the engine's total less what the paths counted,
    /// and never goes back, though the paths count on after the total was
    /// taken.
    #[test]
    fn index_reads_no_path_counted_never_go_back() {
        use std::sync::atomic::Ordering::Relaxed;
        let m = ShardMetrics::default();
        m.index_sync_reads[0].store(10, Relaxed);
        m.note_index_other(15, 15_000);
        assert_eq!(m.index_sync_reads_other.load(Relaxed), 5);
        // A path counts 3 more before the next total is taken.
        m.index_sync_reads[1].store(3, Relaxed);
        let t = render(1, &[(1000, Arc::new(ShardMetrics::default()))]);
        assert!(t.contains("kind=\"other\"} 0\n"));
        m.note_index_other(16, 16_000);
        assert_eq!(m.index_sync_reads_other.load(Relaxed), 5, "not 3: kept");
        m.note_index_other(20, 20_000);
        assert_eq!(m.index_sync_reads_other.load(Relaxed), 7);
    }

    #[test]
    fn render_labels_every_shard_and_kind() {
        let a = Arc::new(ShardMetrics::default());
        ShardMetrics::add(&a.writes, 3);
        ShardMetrics::add(&a.write_bytes, 12288);
        let b = Arc::new(ShardMetrics::default());
        b.free_bytes.store(1 << 30, Relaxed);
        let t = render(4, &[(4000, a), (4001, b)]);
        assert!(
            t.contains("hyperstor_requests_total{node=\"4\",device=\"4000\",kind=\"write\"} 3\n"),
            "{t}"
        );
        assert!(t.contains(
            "hyperstor_request_bytes_total{node=\"4\",device=\"4000\",kind=\"write\"} 12288\n"
        ));
        assert!(t.contains("hyperstor_device_free_bytes{node=\"4\",device=\"4001\"} 1073741824\n"));
        assert!(t.contains("hyperstor_reactor_stalls_total{node=\"4\",device=\"4001\"} 0\n"));
        assert!(t.contains(
            "hyperstor_reactor_enters_total{node=\"4\",device=\"4001\",kind=\"sleep\"} 0\n"
        ));
        assert!(t.contains("hyperstor_reactor_spin_seconds_total{node=\"4\",device=\"4001\"} 0\n"));
        assert!(t.contains(
            "hyperstor_read_timeouts_total{node=\"4\",device=\"4001\",kind=\"from_member\"} 0\n"
        ));
        assert!(t.contains(
            "hyperstor_scrub_pgs_total{node=\"4\",device=\"4001\",kind=\"holes_unchecked\"} 0\n"
        ));
        assert!(t.contains("hyperstor_push_holds_total{node=\"4\",device=\"4001\"} 0\n"));
        assert!(t.contains("hyperstor_checkpoint_damage_total{node=\"4\",device=\"4001\"} 0\n"));
        assert!(t.contains(
            "hyperstor_index_damage_total{node=\"4\",device=\"4001\",kind=\"rewritten\"} 0\n"
        ));
        assert!(t.contains(
            "hyperstor_index_damage_total{node=\"4\",device=\"4001\",kind=\"failed\"} 0\n"
        ));
        assert!(t.contains(
            "hyperstor_index_damage_total{node=\"4\",device=\"4001\",kind=\"checkpointed\"} 0\n"
        ));
        assert!(t.contains("hyperstor_discarded_bytes_total{node=\"4\",device=\"4000\"} 0\n"));
        assert!(t.contains(
            "hyperstor_unauthenticated_connections_total{node=\"4\",device=\"4000\"} 0\n"
        ));
        assert!(t.contains("hyperstor_revoked_connections_total{node=\"4\",device=\"4000\"} 0\n"));
        assert!(
            t.contains("hyperstor_encrypted_connections_total{node=\"4\",device=\"4000\"} 0\n")
        );
        assert!(t.contains("hyperstor_rdma_connections_total{node=\"4\",device=\"4000\"} 0\n"));
        assert!(t.contains("hyperstor_refused_connections_total{node=\"4\",device=\"4000\"} 0\n"));
        assert!(t.contains(
            "hyperstor_index_leaf_bytes{node=\"4\",device=\"4001\",kind=\"packed\"} 0\n"
        ));
        assert!(t.contains("hyperstor_index_mapped{node=\"4\",device=\"4000\",kind=\"runs\"} 0\n"));
        assert!(t.contains("hyperstor_index_passes_total{node=\"4\",device=\"4000\"} 0\n"));
        assert!(t.contains(
            "hyperstor_index_cache_total{node=\"4\",device=\"4000\",kind=\"evictions\"} 0\n"
        ));
        assert!(t.contains(
            "hyperstor_index_sync_reads_total{node=\"4\",device=\"4000\",kind=\"walk\"} 0\n"
        ));
        for kind in ["open", "strays", "dedup"] {
            assert!(t.contains(&format!(
                "hyperstor_index_sync_reads_total{{node=\"4\",device=\"4000\",kind=\"{kind}\"}} 0\n"
            )));
        }
        assert!(t.contains(
            "hyperstor_index_sync_read_microseconds_total{node=\"4\",device=\"4000\",kind=\"other\"} 0\n"
        ));
        // Two more where stages are timed (HS_STAGE_TIMES), and two
        // where the process has a payload region (HS_PAYLOAD_ARENA_MB).
        let timed = 2 * hyperstor_client::rpc::stage::on() as usize;
        let region = hyperstor_client::rpc::verbs::region_bytes().is_some();
        assert_eq!(
            t.matches("# TYPE ").count(),
            50 + timed + 2 * region as usize
        );
        // The background I/O governor (D573): full rates before a window.
        assert!(t.contains(
            "hyperstor_background_latency_microseconds{node=\"4\",device=\"4000\",kind=\"commit_baseline\"} 0\n"
        ));
        assert!(t.contains("hyperstor_background_backoffs_total{node=\"4\",device=\"4000\"} 0\n"));
        // Dedup's pass (D546).
        for kind in ["read", "skipped", "convert"] {
            assert!(t.contains(&format!(
                "hyperstor_dedup_chunks_total{{node=\"4\",device=\"4000\",kind=\"{kind}\"}} 0\n"
            )));
        }
        assert!(t.contains("hyperstor_dedup_read_bytes_total{node=\"4\",device=\"4000\"} 0\n"));
        // Dedup's sweeps (D568).
        for kind in ["marked", "unchanged", "freed"] {
            assert!(t.contains(&format!(
                "hyperstor_dedup_sweep_objects_total{{node=\"4\",device=\"4000\",kind=\"{kind}\"}} 0\n"
            )));
        }
        for kind in ["sliced", "again", "whole"] {
            assert!(t.contains(&format!(
                "hyperstor_dedup_sweep_scans_total{{node=\"4\",device=\"4000\",kind=\"{kind}\"}} 0\n"
            )));
        }
        assert!(t.contains(
            "hyperstor_dedup_units_total{node=\"4\",device=\"4000\",kind=\"stored\"} 0\n"
        ));
        assert!(t.contains("# TYPE hyperstor_write_zero_blocks_total counter\n"));
        assert_eq!(t.contains("hyperstor_rdma_in_place_total"), region);
        // Histograms are cumulative and end at +Inf with the count.
        let c = Arc::new(ShardMetrics::default());
        for us in [10, 20, 100, 100_000] {
            c.write_latency
                .observe(std::time::Duration::from_micros(us));
        }
        let t = render(1, &[(1000, c)]);
        let l = "node=\"1\",device=\"1000\",kind=\"write\"";
        assert!(
            t.contains(&format!("_bucket{{{l},le=\"0.000016\"}} 1\n")),
            "{t}"
        );
        assert!(
            t.contains(&format!("_bucket{{{l},le=\"0.000128\"}} 3\n")),
            "{t}"
        );
        assert!(
            t.contains(&format!("_bucket{{{l},le=\"0.065536\"}} 3\n")),
            "{t}"
        );
        assert!(
            t.contains(&format!("_bucket{{{l},le=\"+Inf\"}} 4\n")),
            "{t}"
        );
        assert!(t.contains(&format!("_count{{{l}}} 4\n")), "{t}");
    }
}
