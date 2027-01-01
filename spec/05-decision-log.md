# Decision log

Status: **working record.** Decision points raised during implementation,
the owner's answers, and the points still open with their trade-offs.
Settled points become numbered decisions in [04-decisions.md](04-decisions.md);
the measurements behind them are in [02-benchmarks.md](02-benchmarks.md).

## Review of 2026-10-20

Raised in [01-implementation-notes.md](01-implementation-notes.md) after HS0,
HS1 and the first part of HS2.

| # | Point | Answer | Result |
|---|---|---|---|
| 1 | Defer small overwrites only on hard disks, redirect on flash (I14) | Redirect on flash | D38; storage nodes default to no deferral, `hyperstord --hdd` turns it on |
| 2 | One listening port per reactor (I19) | One port per reactor | D39 |
| 3 | The stale-primary window until map leases exist (I20) | Discussed ([below](#3-map-leases-before-or-after-the-vm-path)); then: leases now, pushes as the fast path | D42; built (HS2) |
| 4 | Failure detection by the map service only (I21, I25) | Nodes report each other | D40; to build in HS2 |
| 5 | Checkpoint spikes from whole-index checkpoints (I3) | Is there a paged, incremental or log-based approach with a sync marker? What data size can each support? Then: dense per-block maps for fragmented chunks, and eventually a cache-aware B+tree | D43. The interim checkpoint approach (fuzzy, then paged) is recommended [below](#5-checkpoints-without-the-spike) |
| 6 | Test hardware (NVMe namespace, RDMA NIC, power-loss-protected drives) | Later | G5 and HS6 measurements wait for it |
| 7 | CPU per operation before RDMA | Agreed | D41; milestone HS5b |

### Benchmark summary behind the review

From [02-benchmarks.md](02-benchmarks.md), dev-1 (one consumer NVMe SSD without
power-loss protection):

| Measurement | Result |
|---|---|
| Engine 4 KiB write, batch 1, against raw write + flush | 168 µs against 162 µs |
| Engine 4 KiB QD1 read against raw | 64 µs against 53 µs |
| Engine 4 KiB writes, batch 128: deferred against redirected (raw: 160k) | 85k against 133k ops/s (point 1) |
| Engine CPU per deferred 4 KiB write | about 5 µs (point 7) |
| Checkpoint stall at p99 (memory, batch 128) | 12.5 ms (point 5) |
| Cluster, memory devices: replicated 4 KiB write / read, QD1 | 92 µs / 40 µs (point 7) |
| Cluster, one client reactor, 4 KiB writes QD32 | 31k–47k ops/s |
| Placement, 1,024 devices | 2.2 µs per PG |
| Crash test soak | 5,000 seeds, 30,000 crashes, all consistent |
| Separate processes, `kill -9` of a node | every request succeeded afterwards, on two copies |

## Points settled after discussion

### 3. Map leases before or after the VM path

**Answer (2026-10-20): leases now, with pushes as the fast path: option A
below.** Built as D42: leases granted by the map service, two-phase map
changes (fence, then publish and push). The cluster test
`a_primary_cut_off_from_the_map_service_loses_no_acknowledged_write` cuts
a primary off from the map service while clients can still reach it.
With the lease check removed, the cut-off former primary serves stale
reads, and the test fails. With it, nothing acknowledged is lost and the
former primary refuses both reads and writes. Choosing map-service leases
over replica-granted read leases amends D23 (see D42).

The discussion as it stood:

**The window.** When the map changes (a node is marked down, a PG moves),
storage nodes learn it by polling (every 200 ms). Until they do, a primary
and replicas that are all still on the old map accept writes under the old
PG epoch. Replicas that already have the new map refuse, which bounds the
window, but doesn't close it.

**When it loses data.** Only when the old primary is still running and
reachable by clients, but has been taken out of the acting set: a network
partition from the map service, or a false detection. A node that has
really died accepts nothing. Writes acknowledged in the window go to the
old acting set; the new one never sees them, so they are lost when the
partition heals and backfill copies the new set's state.

**Option A: map leases and read leases now, before HS3** (design
09-replication.md §8.4, 06-metadata.md §4.1).

- How: every heartbeat reply renews a node's *map lease*. A node whose
  lease has run out stops accepting writes and reads for its PGs. The map
  service makes a change that removes a member effective only after that
  member's lease has expired or the member has acknowledged the new map.
  Primaries hold read leases from their replicas, as designed.
- Pros:
  - closes the hole: no acknowledged write can be lost to a partition or
    a false detection, which is the basic promise of a block store;
  - VMs (HS3) are the first real users of the data; building HS3 on a
    path that can lose writes would make every HS3 test suspect;
  - the write path is still small, so adding the lease check now is
    cheaper than retrofitting it under vhost, NVMe-oF and EC later;
  - D40 (peer reports) shortens detection, so the lease, not detection,
    becomes the main part of failover time, which is a number we choose.
- Cons:
  - failover takes at least one lease period after a failure (writes to
    the affected PGs stall for it), so the lease must be short (1–2 s)
    and heartbeats frequent;
  - more protocol: lease renewal, a bound on clock *rate* drift (monotonic
    clocks only, no synchronized time), and the map service's rule for
    when a change takes effect;
  - delays HS3 by roughly one milestone.

**Option B: push map changes, leases later.** The map service pushes each
new map to every node and waits for acknowledgements before the change
takes effect.

- Pros: shrinks the window to a round trip for every node that can be
  reached; less code than leases.
- Cons: a partitioned node can't be reached, which is exactly the case
  that loses data. B alone doesn't close the hole; it is the optimization
  that makes A's failover fast in the common case.

**Option C: after HS3.**

- Pros: VMs on hyperstor sooner; the lease design can use what HS3 teaches
  about failover time that VMs tolerate.
- Cons: the window stays open through HS3 testing; anything built on top
  assumes guarantees that aren't there yet.

**Recommendation: A, with B as its fast path, before HS3.** A 1–2 s lease,
pushes for the common case, and the lease for safety.

## Open points

### 5. Checkpoints without the spike

**Today** (01-implementation-notes.md I3): the index lives in memory; a
checkpoint serializes all of it into new extents, then writes the
superblock. The shard pauses for the whole write (12.5 ms p99 on a small
test index; it grows with the index).

**What makes the alternatives possible.** Every logged operation sets
state absolutely (map these blocks here, set this size, put this key,
delete this range). Replaying a sequence of them in order over a state
that already contains some of them ends in the same state as applying
them once. Recovery can therefore start from an index image taken
*while* commits continue, as long as replay starts from a log position
older than anything in the image.

**Option A: fuzzy checkpoint with a sync marker** (ARIES-style; the
log-based approach asked about).

1. Record the current log position `L` as the checkpoint's start (a
   marker in the log, or simply in memory until the end).
2. Serialize the index in slices, a bounded amount per commit round, while
   commits go on. Each object is written as it is when its slice runs.
3. When the last slice is durable, write the superblock: checkpoint
   extents plus *head = L*.
4. Recovery loads the image and replays from `L`; the absolute operations
   converge to the right state.

- Pros: removes the pause (each round pays a slice); small change to the
  current code; reuses the existing log and recovery path.
- Cons: still writes the whole index on every checkpoint, so checkpoint
  bandwidth grows with the index; the log must keep everything from `L`,
  so it needs room for one checkpoint's duration of writes.

**Option B: paged index with dirty-page tracking** (the paged,
incremental approach).

- Split the index into pages, naturally one or more per PG (key ranges of
  the index), each serialized separately. Track which pages changed since
  they were last written.
- A checkpoint writes only dirty pages, to new extents, then a page table
  (itself a small page) that names every page's extents; the superblock
  points at the page table. Combined with A, the dirty pages are written
  in slices too.
- Pros: checkpoint cost follows the rate of change, not the index size; a
  PG's pages can be shipped whole for backfill or moved between shards;
  it is the first half of the copy-on-write B+tree.
- Cons: more format to get right (page table, page versions, freeing
  superseded pages only after the superblock that drops them is durable);
  the whole index still lives in memory.

**Option C: the on-device copy-on-write B+tree** (08-engine.md §7.1, the
original design).

- Pros: the index no longer needs to fit in memory; checkpoints write only
  changed nodes; this is what large shards eventually need.
- Cons: the largest piece of work; read paths gain a cache and page-in
  latency.

**Option D: log-structured merge (sorted delta runs plus compaction).**

- Pros: writes are sequential and proportional to change.
- Cons: compaction brings its own spikes, and reads must merge runs; a
  poor fit for an index that is mostly point lookups by block.

**Recommendation: A now, B next, C when shards outgrow memory.** A removes
the spike with a small change. B makes checkpoint cost follow the rate of
change and gives per-PG pages that backfill and shard rebalancing can
use. C stays the long-term format. D isn't worth its compaction cost here.

#### Expected data size for each approach

Measured with `hyperstor-bench index` on dev-1 (02-benchmarks.md): 1 GiB of
4 MiB objects written sequentially, then every block overwritten in
random order with redirect-on-write (D38), the worst case for the index.

| State | Extent runs | Index RAM per TiB of data | Checkpoint per TiB | Checkpoint time per TiB |
|---|---|---|---|---|
| Written sequentially (one run per chunk) | 256 per GiB | about 1–2 GiB (the checksums, 4 bytes per 4 KiB block) | 1 GiB | about 2 s |
| Fully fragmented (one run per block) | 262,144 per GiB | about 36 GiB | 6 GiB | about 25 s |

The index RAM for the sequential case is the checkpoint size plus
structure: the measured 8 MiB per GiB is mostly write buffers the
allocator kept, not index. Fragmented chunks cost about 140 bytes of RAM
per block, in per-run map entries and their checksum vectors.

What each approach can then hold, per shard (one shard per reactor):

| Approach | What limits it | Data per shard |
|---|---|---|
| Today: whole-index checkpoint, shard paused | The pause: 2–25 ms per GiB, so a 10 ms p99 budget allows about 5 GiB (sequential) or 0.4 GiB (fragmented) | Tens of GiB at most; a test-only format |
| A: fuzzy checkpoint with a sync marker | RAM for the index; background bandwidth to rewrite the whole index each checkpoint; log room for one checkpoint's duration | With 64 GiB of RAM for the index: about 40 TiB sequential, about 2 TiB fragmented. Rewriting 6 GiB per TiB every checkpoint needs long checkpoint intervals (a log ring of several GiB) to keep background writes near 1–5% of the device |
| B: paged index, dirty pages only | RAM, as A; bandwidth now follows the pages changed, not the index size | As A for capacity; checkpoint writes drop with locality (a workload touching 10% of the index writes 10% as much). Uniform random writes over a whole shard dirty every page, the same as A |
| C: on-device copy-on-write B+tree | Device space (0.1–0.6% of data) and the cache for hot index pages | Not bounded by RAM: 100+ TiB per shard. Flush cost follows dirty leaves |
| D: log-structured merge | Device space, compaction | Like C, with compaction's write amplification |

#### A finding behind the numbers: fragmentation, not the approach

With D38, random-write VM disks end up fragmented, and a fragmented chunk
costs about 18 times the RAM of a sequential one (36 against about 2 GiB
per TiB). That decides how much data a node can hold far more than the
checkpoint approach does. Two ways to bound it, for the next engine
change:

- **A dense block map for fragmented chunks.** Once a chunk has more than
  a few dozen runs, store it as an array of (physical block, checksum),
  4 + 4 bytes per block: 8 KiB per 4 MiB chunk, **2 GiB per TiB however
  fragmented**. Physical block numbers fit in 32 bits for shards up to
  16 TiB. Recommended: no extra writes, and the index stays near the
  sequential case.
- **Defragmenting chunks in the background**, rewriting a chunk
  contiguously once its runs pass a threshold. Bounds memory too, but
  costs write amplification (a 4 MiB rewrite for every few hundred
  scattered 4 KiB writes), and helps sequential read performance.

**Recommendation, combined:** the dense block map now, together with the
fuzzy checkpoint (A). That gives about 2 GiB of RAM per TiB in every case,
so a node with 64 GiB for its index holds about 30 TiB, with no checkpoint
pause. Then paged checkpoints (B) to cut checkpoint bandwidth, and the
B+tree (C) when nodes need more data than their RAM allows.

#### Decision and prior art (2026-10-20)

**Answer:** switch fragmented chunks to a dense per-block map, and
eventually move the index to a cache-aware B+tree on the device (D43).
Proven approaches for each part:

**Switching representation by density** (the dense map):
- **XFS inode data forks** hold a file's mapping in one of three formats:
  inline in the inode, a list of extents while it fits, a B+tree of
  extents (the BMBT) when it doesn't. XFS converts between them as files
  grow and shrink. This is the closest match: hyperstor's runs and dense
  array are the same idea at chunk scale.
- **Roaring bitmaps** keep each 64 Ki range as a sorted array, a bitmap or
  runs, whichever is smallest, and convert as the range fills; widely
  used (Lucene, Spark, Druid). The conversion thresholds are the model for
  ours (convert at the size where the two encodings cost the same).
- **The adaptive radix tree** (Leis et al., ICDE 2013) picks node types by
  how many children are present. The same principle at node level.

**Dense maps with checksums** (what a dense chunk holds):
- **ZFS** indirect blocks are dense arrays of block pointers, each carrying
  the checksum of the block it points to (a Merkle tree), so integrity
  checking needs no separate checksum store.
- **SPDK's blobstore** gives each blob a dense array of cluster addresses.
- **Linux dm-thin** maps each virtual block of a thin volume to a data
  block, with a snapshot time, in the leaves of a B-tree.

**Copy-on-write B+trees on the device** (the long-term index):
- **Shadowing** (Rodeh, "B-trees, Shadowing, and Clones", ACM TOS 2008):
  a change copies the path from leaf to root and the new root commits it,
  so the tree on disk is always consistent; reference counts on nodes give
  cheap clones. The basis of Btrfs, and of what D10's snapshots and clones
  need.
- **dm-thin** (Linux device-mapper, `persistent-data`): copy-on-write
  B-trees for thin volumes and snapshots, a space map for block reference
  counts, and a transaction committed by writing the superblock. The
  nearest system to hyperstor's use: block volumes, thin provisioning,
  snapshots.
- **LMDB**: a copy-on-write B+tree with two meta pages and no write-ahead
  log. **redb**, the Rust B-tree database glidex already uses (via
  `glidex-raftstore`), follows the same design and exposes a
  `StorageBackend` trait (length, read, write, set length, sync), so it
  might run on a region of a hyperstor shard. Worth a prototype before
  writing our own (new host check: a commit rate and write amplification
  against our log-plus-checkpoint design).
- **WAFL** (NetApp) and **ZFS**: copy-on-write trees with periodic
  consistency points and an intent log between them, which is our log
  plus checkpoint, and the model for how often to commit the tree.

**Making it cache-aware:**
- **Node size = device page** (4 KiB, or 16–64 KiB for leaves holding
  dense maps: a 4 MiB chunk's dense map is 8 KiB) for the device side, and
  a node cache with a scan-resistant policy (CLOCK-Pro, 2Q or ARC) sized
  to the memory budget, so hot volumes stay in memory and cold ones cost a
  read.
- **Cache-conscious in-memory node layout** (CSB+-trees, Rao and Ross,
  SIGMOD 2000; FAST, Kim et al., SIGMOD 2010): keys packed into cache lines
  and searched without pointer chasing, for lookups on the I/O path.
- **Write-optimized variants**, if random metadata updates outrun the
  tree: **Bε-trees** (Brodal and Fagerberg 2003; TokuDB's fractal tree,
  BetrFS) buffer updates in internal nodes and are provably near-optimal
  for writes; the **Bw-tree** and **LLAMA** (Microsoft, ICDE 2013, VLDB
  2013) use delta records and a mapping table that also makes page
  checkpoints incremental. Neither needs latch-freedom here (one reactor
  owns a shard), but both reduce write amplification.

**Checkpointing until the tree exists:** ARIES-style fuzzy checkpoints
(Mohan et al., ACM TODS 1992): a begin marker, pages written while work
continues, and redo from the marker; it relies on log records that set
state absolutely, which hyperstor's do (option A above).

**Suggested order:**
1. The dense map, with the fuzzy checkpoint.
2. A redb prototype on a shard region, measured against (1).
3. Our own copy-on-write B+tree (or redb, if it measures well) with node
   reference counts for snapshots, a node cache, and per-PG subtrees so a
   PG can move between shards whole.

## Workload review (2026-10-20)

The target workloads and their implications are in
[18-workloads.md](18-workloads.md). Points raised, and the answers:

| # | Point | Answer | Result |
|---|---|---|---|
| 8 | One index for everything, or two flavours (copy-on-write B+tree for block maps, Bε-tree for metadata) | Two flavours, as recommended | D44 |
| 9 | A pool semantic for recomputable data (KV-cache offload) | Make cache pools first-class | D45 |
| 10 | A priority class above fair share for latency-critical I/O | Agreed | D46 |

## Data for pending decisions (2026-10-21)

Collected with the `collect-decision-data` skill; full tables and method
in [02-benchmarks.md](02-benchmarks.md) (2026-10-21).

| # | Open question | Data | What it implies | Recommendation |
|---|---|---|---|---|
| 11 | **When to build paged checkpoints** (point 5, option B) | Dense maps: 2 GiB of checkpoint per TiB. A 4 KiB write costs about 128 bytes of log; fuzzy checkpoints start every quarter of the log. Measured (02-benchmarks.md, log size): per TiB of shard at 50k writes/s, 826 MB/s of checkpoint writes with a 64 MiB log, 207 with 256 MiB, 52 with 1 GiB; reopening after a crash took 0.38, 0.61 and 1.5 s | A 4 TiB shard at 50k writes/s rewrites its 8 GiB index every ~10 s (about 800 MB/s) with today's 256 MiB maximum log. A 4 GiB log brings that to ~50 MB/s; paged checkpoints to whatever changed | Before shards pass about 1 TiB. A larger log trades checkpoint bandwidth for recovery time: replay runs at about 270 MiB of log per second, so a 1 GiB log means up to ~3 s of recovery per shard and a 4 GiB log ~11 s (02-benchmarks.md, recovery time). I'd raise the ceiling to 1 GiB now (bandwidth ÷4 at ≤3 s recovery) and build paged checkpoints (B) next, which fix bandwidth without lengthening recovery. |
| 12 | **The B+tree's commit model** (D43, G13) | redb, committing per transaction, writes 7.8–25 KB of metadata per update; log plus checkpoint writes 128–258 bytes | Committing the tree per transaction would multiply metadata writes by 30–100 | The tree keeps the log as its write-ahead log and commits only at checkpoints (as D43 intends); redb as-is is not a candidate for the index, but stays a reference implementation |
| 13 | **Map lease and liveness defaults** (D40, D42) | Failover stall ≈ liveness timeout + 0.1 s: 3.1 s at 2 s / 3 s, 0.78 s at 0.5 s / 0.7 s. With peer reports (now built): 2.46 s at the defaults, 0.55 s with a 0.5 s lease, as predicted (about 1.25 leases). The recommended setting, lease 0.6 s and timeout 0.8 s, measured 0.91 s without peer reports and 0.66 s with them (two runs, within 2 ms of each other) | Peer reports alone save at most the gap between the timeout and 1.25 leases (0.6 s at defaults); the lease length decides failover time | Pick a target failover time first. For agent VMs and inference, 1 s seems reasonable: lease 0.6 s, timeout 0.8 s, heartbeats every 100 ms, then peer reports. Shorter leases mean more heartbeat traffic and more risk of false detection under load; measure on real networks (G-check) |
| 14 | **Dense threshold** (I34) | Every chunk was dense after 5% random overwrites | The threshold barely matters for VM disks; sequential and immutable data (images, weights) stays in runs and costs half as much | Keep the adaptive switch; no further tuning needed |
| 15 | **Deferral on flash** (D38, settled) | End to end, redirect-on-write: 37.8k writes/s and 2.1 ms p99 at QD32, against 31.7k and 5.4 ms with deferral | Confirms D38 | — |
| 16 | **Polling window for storage reactors** (D41) | 200 µs: QD1 writes 109 → 84 µs, reads 43 → 36 µs; 50 µs gets about half of that; throughput unchanged | Each reactor burns its core for up to the window after every request, so at low load a node's reactors stay busy | Default 200 µs for `hyperstord` (its reactors own their cores, D7); 0 in the client library, which runs inside applications. Revisit with power or shared-core deployments |

Settled with the owner on 2026-10-21: point 11 as recommended (D47),
point 13 with a target of about 1 s (D48), and point 16 as recommended
(D49).

Not measurable yet: G14 (sandbox clones and rollback need snapshots and
clones, 10-volumes.md §10.3) and G15 (needs the Bε-tree).


## Data for pending decisions: administration (2026-10-21)

Collected with the `collect-decision-data` skill; tables and method in
[02-benchmarks.md](02-benchmarks.md) (2026-10-21, cluster-API load).

| # | Open question | Data | What it implies | Recommendation |
|---|---|---|---|---|
| 30 | **Do control-path threads need cores of their own?** (D58, G17) | 1000 `GetStatus` calls/s against a map service with three storage nodes in one process: with 256 CPUs, every p99 change is inside run-to-run noise (~10%); confined to 4 CPUs, QD1 read p99 goes 54–56 → 104–111 µs in both rounds, p50 unchanged, writes unaffected | Sharing cores, admin load reaches the read tail; with spare cores it doesn't show | Keep D58's rule (pin control threads off reactor cores; the installer should set `CPUAffinity=` once reactors are pinned). Repeat G17 on a small host with real devices before settling it; confidence medium. |

## Points from building administration (2026-10-21)

Raised while building AD0 and AD1 (01-implementation-notes.md I41–I52); not
settled.

| # | Point | Options | Recommendation |
|---|---|---|---|
| 31 | **One port or two for the map service** (I41) — *settled 2026-10-21: two ports are fine (D69)*: the map protocol (D5) on 8849 and the cluster API on 8850, against 03-overview.md §3's single 8850 | (a) keep two; (b) detect the protocol on a connection's first bytes; (c) move the map watch into `hyperstor.v1` as a server stream | (a) until Raft (I18) reworks the map service, then (c): one protocol family, and the API is already HTTP/2 |
| 32 | **The root CA's key on a single host** (I48) — *settled 2026-10-21: keep it on a trusted host for now; offline is allowed, not required (D70)*: the all-in-one keeps it in `/etc/hyperstor/pki`, readable by root only; D53 wants it offline | (a) keep it for trial clusters; (b) export it encrypted at install and delete it | (a) for `--all-in-one`, (b) for multi-host installs, once `cluster init` exists |
| 33 | **What `out` means** (I45): today it marks a device out and returns; with as many failure domains as copies, its PGs run degraded | (a) keep it as "service"; (b) add a "drain" that refuses when PGs would end up degraded and runs as an `Operation` until backfill ends | (b), as §23.3 asks; keep (a) as the service mode |
| 34 | **Join tokens need a map that changes at run time** (I50): D57 needs the map service to add nodes and issue certificates, and the map isn't persisted (I18) | (a) persist the working map in a file first; (b) wait for Raft | (b) if Raft is next anyway; the shared-cluster-file install covers multi-host testing until then |
| 35 | **Control threads off reactor cores** (D58, point 30): on 4 shared CPUs, API load doubles the QD1 read tail | (a) pin control threads to non-reactor cores now (`CPUAffinity=` in the units, once `--cpus` is set); (b) wait for G17 on a small host | (a) for the installer's units when it pins reactors; confirm with G17 |

## Administration (2026-10-21)

The installer, API, CLI, UI and security of the control plane
(19-administration.md §23). Proposed in conversation with options and a
recommendation each; the owner's answers:

| # | Point | Answer | Result |
|---|---|---|---|
| 17 | Where people are authenticated: a separate stateless `hyperstor-mgmt`, or inside the meta members | Separate `hyperstor-mgmt`; meta stays machine-only | D50 |
| 18 | API stack: `connectrpc` (glidex's) or `tonic` | `connectrpc` | D51 |
| 19 | glidex's session, token and Cedar code: extract a shared crate or copy it | Extract (`glidex-auth`) | D52 |
| 20 | CA: an offline root with an online intermediate, or one online CA | Root and intermediate, to simplify rotation and administration | D53 |
| 21 | Deletes: a trash with a grace period, or immediate | Trash | D54 |
| 22 | Offer a CLI as well as the UI | Yes, generated from the protos, with break-glass on a local socket | D55 |

Made while drafting and open for review: D56–D60 (certificate lifetimes
and revocation, join tokens, keeping the control path off reactors,
ports, a separate root under glidex). Host checks G17 and G18.


## Tenancy and multi-site (2026-10-21)

Asked by the owner: what makes hyperstor competitive against existing
high-performance enterprise storage, and where multi-tenancy and a
global namespace should be implemented. The answer, with options and a
recommendation each, and the owner's choices:

| # | Point | Answer | Result |
|---|---|---|---|
| 23 | Tenant as a pool per tenant, a field of every object key, or a property of the containers (lineages, buckets, filesystems, ranges) | Containers; pools shared; accounting per `(pool, tenant)` | D61 |
| 24 | Fair share per volume only, or tenants then volumes | Two levels | D62 |
| 25 | Stretch PGs across sites, or keep sites within campus latency and build multi-site above the PG layer | Above the PG layer; `site` as a failure domain within 1 ms | D63 |
| 26 | Cross-cluster replication: synchronous, or asynchronous and immutable-only | Asynchronous, immutable versions, pulled | D64 |
| 27 | Home of a KV range: creator's site and movable, per filesystem or bucket, or Raft across sites | Creator's site, movable | D65 |
| 28 | Writes while the home is unreachable: fail, or queue locally and replay | Queue locally; last-writer-wins with a per-front-end allowlist (the merge rule is open to review) | D66 |
| 29 | Where federation lives: `hyperstor-mgmt` and glidex, `hyperstor-meta`, or glidex only | `hyperstor-mgmt` standalone and glidex under glidex | D68 |

Cache-pool sources (D67) followed from 26 and D45. Host checks G19
(site round-trip limit) and G20 (the namespace across a WAN).

## Replicated map service (2026-10-21)

The next step after HS2's digests (CLAUDE.md, "Next"): Raft for the map
service, through `glidex-raftstore` (D20). Asked with options and a
recommendation each; the owner's answers:

| # | Point | Answer | Result |
|---|---|---|---|
| 30 | What `glidex-raftstore` holds: the Raft layer only (each project implements its state machine), or the Raft layer with glidex's ReDB write-set store (`Db`, `WriteSet`, tables defined per project) | Raft layer and the write-set store, as D20 says | D20 |
| 31 | Where Raft runs in `hyperstor-meta`: on the control thread's tokio runtime, or on hyperstor's reactor through an openraft runtime adapter | The tokio control thread | D71 |
| 32 | Order of work: a glidex pull request first (extract the crate, glidex uses it, behaviour unchanged), then hyperstor pins it; or a prototype in hyperstor first | glidex first, then hyperstor | — |
| 33 | How nodes and clients reach the leader; how a new leader treats leases it didn't grant; how many members | Redirect to the leader; wait 1.25 leases before changing roles, leases off the log; 3 members by default, 5 for large clusters | D72, D73, D74 |

The extraction merged in glidex as PR #141 (`fb59b71`). What it moved (glidex `crates/glidex-control-plane/src/cluster/raft/`, about 1,350 lines with tests): the log store and type config (no glidex dependency), the network (already behind a `Transport` trait), the state machine (depends on glidex's `store` module, which moves with it), and the node (depends on glidex's `NodeStore` and runtime helper, which stay in glidex behind a small interface).

## Volume headers, leases and the blocklist (2026-10-21)

The rest of HS1 (`.meta` header objects and volume leases, 06-metadata.md
§4.2, §9) and HS2's blocklist and forced takeovers. Asked with options
and a recommendation each; the owner's answers:

| # | Point | Answer | Result |
|---|---|---|---|
| 34 | Scope: headers, leases and the blocklist as one milestone, or the blocklist first | One milestone, in steps: object operations on the wire, headers, leases, the blocklist | — |
| 35 | Volume lease timing: 2 s / 10 s as specified, 1 s / 4 s, or 0.5 s / 2 s | Renew every second, expire after 4 s, batched per holder and primary | D75 |
| 36 | Enforcing a volume's single writer: blocklist only, or a lease token on every write | Blocklist only | D76 |
| 37 | Who creates and attaches volumes: the client library and the cluster API, or the library only | The library, and the cluster API and `hyperstorctl` for operators | D77 |
| 38 | I76: anyone who can reach the map service can blocklist an instance | Wait for the security work of AD | D78 |
| 39 | I77: should glidex `preempt` when it re-places a VM from a fenced node | Yes | D79 |
| 40 | I78: a forced delete of an attached volume in the API and `hyperstorctl` | Yes | D80 |

## Join tokens, the root key and recovering the map service (2026-10-22)

After AD1's joins (01-implementation-notes.md I80–I93), the owner settled
the open notes and asked how the cluster recovers when the first map
service member, or every member, is lost.

| # | Point | Answer | Result |
|---|---|---|---|
| 41 | Join tokens: in the issuing member's memory (I80), or replicated through Raft | Replicated; `meta` tokens checked by the first member until the group has a majority | D81 |
| 42 | Tokens only on the leader (I81), and TLS without a client certificate for the join (I82) | Both kept | D82, D83 |

### What each loss means today

- **The first member, after the group formed:** the others keep the map,
  the tokens (D81) and the intermediate CA, elect a leader and go on
  (tested: `join::map_service_members_join_the_first`). The root's key
  goes with the host unless it was backed up (D84); without it the
  intermediate can't be renewed, and the cluster needs a new root within
  a year. A replacement on the same addresses joins with a `meta` token
  from a surviving member and catches up from the leader; on other
  addresses it needs member changes (point 45).
- **Every member down, disks intact:** a majority restarting finds the
  map, the Raft log and the tokens on disk, elects a leader and goes on.
- **A majority lost for good:** the survivors can serve the map but not
  change it: nothing is marked down, no host joins. No way out yet
  (point 43).
- **Every member's disk lost:** the map is gone, though the data is on
  the storage nodes. No way back yet (point 44).

### Points settled the same day

The owner took each recommendation (D85–D88).

| # | Point | Options | Recommendation (taken) |
|---|---|---|---|
| 43 | **Recovering a group that lost its majority for good** | (a) `hyperstor-meta --force-alone` on a survivor, offline: it rewrites the membership to itself, starts as a group of one, and the others join again as new members; (b) only restore from a backup (point 44) into new members; (c) none: wait for the disks | (a), as etcd's `--force-new-cluster`, with rules: it refuses while another member answers; it needs an explicit flag naming the cluster id; the group gets a new generation number so the old members can't rejoin with their logs; it is audited. The survivor may lack the last commits before the loss: those map changes are lost, which leases make safe (a new leader waits them out, D73) but a host joined in that window must join again. |
| 44 | **Map backups** | (a) the leader writes a snapshot to a directory every few minutes and on every change, kept N deep; (b) `hyperstorctl map backup` fetches one through the API; (c) rebuild the map from what the storage nodes report | (a) and (b) now: the map has no secret (tokens are hashes), and a restore is `hyperstor-meta --restore FILE` into a group of one, then members join. (c) later, as a check of a restored map against the nodes. |
| 45 | **Changing the map service's members at run time** (I65) | (a) `hyperstorctl member add/remove` through openraft's joint consensus, a new member a learner until it has caught up; (b) keep members fixed at install | (a), one change at a time, refusing to go below three members unless forced; a replacement on new addresses becomes add, wait, remove. |
| 46 | **The root key's backup (D84)** | (a) warn on every install and `check` until backed up (built); (b) refuse to finish the first install without one; (c) split the root among several administrators (Shamir, k of n) | (a) now: an install that refuses breaks unattended and trial installs, and the warning repeats daily from the timer. (c) for sites with several administrators, later. |

| # | Point | Answer | Result |
|---|---|---|---|
| 43 | Recovering a group that lost its majority | A forced, offline start of one survivor, with the rules above | D85 |
| 44 | Map backups | Snapshots by the leader, and `hyperstorctl map backup`; rebuilding from the nodes later | D86 |
| 45 | Member changes at run time | Add and remove one at a time, a learner first, not below three unless forced | D87 |
| 46 | The root key's backup | Warn until backed up; Shamir splitting later | D88 |

## The rest of HS2 (2026-10-22)

Read leases, the PG log, slow replicas and the fault-injection rig.
Asked with options and a recommendation each; the owner took each
recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 47 | Read leases: build replica-granted read leases, or let map leases cover | Map leases cover; close the item | D89 |
| 48 | PG log: build it, or keep digests (I57, I61) | Keep digests; the log only if scans prove slow | D90, G21 |
| 49 | A slow or hung replica: the primary drops it per PG after an operation timeout, or leave it to liveness | The primary drops it per PG | D91 |
| 50 | Fault-injection rig: in process, or also multi-host with `tc`/netns | In process | D92 |

## People's logins and the web UI (AD2, 2026-10-22)

`glidex-auth` (D52) was to be extracted before AD2. glidex's login,
token, OIDC and Cedar code is about 8,000 lines tied to its directories,
invitations, tenancy and schema; the owner chose how much moves, and
whether the UI comes with it.

| # | Point | Answer | Result |
|---|---|---|---|
| 51 | What `glidex-auth` moves: the core only (sessions, tokens, Cedar), the core plus OIDC, everything behind a store trait, or nothing yet | The core plus OIDC | D96 |
| 52 | The React UI with the logins, or the logins behind the interim dashboard first | Both together | D97 |

Drafted for review with the plan: D98 (mgmt's state in the map
service's store, through the API, cached 10 s), D99 (`hyperstor-authd`
embeds `glidex-authd`), D100 (the UI embedded in the binary; settled
instead as files the installer copies, point 57).

### Order of work

1. **glidex PR**: `crates/glidex-auth` (sessions, tokens, step-up age,
   the generic Cedar engine, OIDC without directories), glidex using it
   with its behaviour unchanged and its tests passing; and the shared UI
   components as a package beside `glidex-ui`, glidex's UI using it.
   Merged by the owner.
2. **hyperstor PR**: the pinned `glidex-auth`; `hyperstor-authd` (D99);
   the `MgmtStore` service and table (D98); login with PAM and OIDC,
   sessions, `hst_` tokens, `hyperstorctl auth login`, the first-boot
   claim URL, Cedar roles (`viewer`, `operator`, `storage-admin`,
   `security-admin`) with step-up; HTTPS beyond loopback.
3. **hyperstor PR**: the React UI (§23.7's pages for what exists:
   overview, nodes and devices, pools, PGs, volumes, operations,
   security, audit), installed as files mgmt serves (D100), with end-to-end tests in the
   browser as glidex's.

## Snapshots and the engine (2026-10-22)

HS4 (snapshots, clones and the host read cache) came before HS3 at the
owner's request. Asked with options and a recommendation each; the owner
also proposed an engine design (a zoned log for data with large
immutable extents, an in-memory radix tree or hash for the mapping,
snapshots cut by sealing the index root and flushing its delta in the
background), discussed before deciding:

| # | Point | Answer | Result |
|---|---|---|---|
| 53 | Snapshots on today's index, or the copy-on-write B+tree first; the owner's zoned-log proposal | Split: snapshots now with the epoch in the key; seal-and-flush for checkpoints next; zones for write-once pools later | D101, D105, G23 |
| 54 | The host read cache: in the client library, or wait for `hyperstor-vhost` | The client library | D102 |
| 55 | Quiescing an attached volume: a long-poll watch, or news on renewals | Long-poll watch | D103 |
| 56 | Snapshot deletion: the engine moves blocks, or copy the data | The engine moves them | D104 |
| 58 | I123: a rollback is a new branch, so resetting an agent VM after every task reaches the chain limit in 16 resets | Reset to the newest snapshot in place | D106 |

## The open AD decisions (2026-10-22)

The owner reviewed the decisions drafted with revocation and the AD2
plan, with the options for each.

| # | Point | Answer | Result |
|---|---|---|---|
| 57 | Where the revocation list lives (store now, map push later; the map push now; short-lived certificates instead), and whether an unreadable list fails open or closed; where mgmt keeps people's state (the map service's store through the API, cached 10 s; a local database; wait for `hyperstor-kv`); how password logins reach PAM (`hyperstor-authd`, glidex's helper with hyperstor's defaults; glidex's own binary; single sign-on only); how the UI ships (in the binary; files the installer copies; a separate UI service) | The store now, pushed with the map once storage nodes use TLS, and fail open; the map service's store through the API; `hyperstor-authd`; files the installer copies, with a separate UI service later | D93, D98, D99, D100 |


## Web certificates (D107, 2026-10-22)

D107 left three ways for people to reach `hyperstor-mgmt` beyond
loopback. Asked what each means and which default to serve, with
options and a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 59 | "The cluster's CA from glidex": hyperstor's own CA, glidex's CA signing mgmt's certificate through its API, or serving glidex-ui's certificate | hyperstor's own CA | D108 |
| 60 | ACME: reload certificate files plus the node's Tailscale certificate, a built-in client with HTTP-01 (port 80) or DNS-01 (RFC 2136), or reload only | Reload and Tailscale | D109 |
| 61 | What mgmt serves beyond loopback before an operator configures a certificate: a cluster-CA certificate on every address, loopback only, or self-signed as glidex | A cluster-CA certificate on every address | D110 |

## Self-signed certificates and AD3 (2026-10-23)

The owner asked whether mgmt should serve self-signed certificates, for
when no other way is available or in an air-gapped site, and then for
AD3. Asked with options and a recommendation each:

| # | Point | Answer | Result |
|---|---|---|---|
| 62 | Self-signed certificates for mgmt: a fallback for a hand-started mgmt, an installer option with first-use pinning, or none (the cluster CA's certificate needs nothing from outside) | None; the cluster CA's, and a note for air-gapped sites | D111 |
| 63 | Where the audit log lives: append-only objects in `.meta`, rows in the map service's store, or journald only | Objects in `.meta` | D112 |
| 64 | How long audit records are kept | A year by default, configurable | D113 |
| 65 | What operators may do: as §23.9.2's table (snapshots, restore from trash), as built (no snapshots), or restore only | As the table | D114 |
| 66 | The full-pool trash rule before D27's thresholds exist: the setting now, acting with D27; all with D27; or a simple rule now | The setting now, acting with D27 | D115 |

## HS3: the vhost-user service (2026-10-23)

Before building `hyperstor-vhost`, three choices, each with options and a
recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 67 | How to implement vhost-user-blk (rust-vmm's crates as libraries on our reactor; rust-vmm's `vhost-user-backend` daemon with its own threads; all our own); how glidex stages a disk (a local control socket; through the cluster API); what to build first (the service, then glidex's driver; the service only; both at once) | rust-vmm's crates on our reactor; a local control socket; the service, then the driver | D116, D117, D118 |

## Preempting one disk (2026-10-23)

I160: preempting a volume blocklists the whole `hyperstor-vhost` it was
attached through. Asked for alternatives, with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 68 | Preempt only from a fenced node, planned moves detaching first (glidex's driver, no hyperstor change); a client instance per volume (connections multiply with VMs); per-volume identities on shared connections (a protocol change, with D33's delegates); fencing tokens per volume (unsafe without fencing every chunk) | Preempt only from a fenced node, for now | D119 |

## Long operations (AD3, 2026-10-23)

To finish AD3's operations (§23.5–§23.7), asked which calls become
long operations and where operations live, with a recommendation each:

| # | Point | Answer | Result |
|---|---|---|---|
| 69 | Which calls become long operations: flatten, purge and snapshot delete; flatten only; or none new | Flatten, purge and snapshot delete | D120 |
| 70 | Where operations live: rows of the replicated store (seen by every member, resumed by a new leader); memory on the leader; or objects in `.meta` | The replicated store | D121 |

## glidex's hyperstor driver (2026-10-23)

Before writing glidex's `hyperstor` datastore driver, three choices the
spec's table (16-glidex.md §17) didn't settle, each with options and a
recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 71 | How glidex gets and keeps its certificate (a mgmt token it enrolls with, sealed in its store and renewed; files placed on every node; each node enrolling); how a worker writes disk bytes without root (a range read/write tool, editing partitions as files; ublk devices through stord; leaving extend-root to the guest); how `stage` knows to preempt (a mark the scheduler sets at re-placement; asking hyperstor who holds the disk) | A mgmt token, sealed and renewed; the range tool; the scheduler's mark | D122, D123, D124 |

## Fencing a former leader (2026-10-23)

Asked whether a former leader still running a flatten or purge could
harm consistency or durability, with fixes and a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 72 | Whether a former leader's run of a flatten or purge can harm data: copies stay consistent and flatten only fills blocks the clone lacks, but a late volume purge could delete a new volume created with the same id. Fixes: blocklist the last leader's client before resuming (recommended); refuse reusing the id; stop on losing the lead | Fence by blocklisting | D125 |

## Block size for VMs (HS3, 2026-10-23)

glidex's driver booted a cloud image from a volume: the firmware found
no bootable device, because `hyperstor-vhost` offered 4 KiB logical
blocks and the image's GPT is in 512-byte sectors (glidex storage.md
H9). Asked how disks should look to VMs, with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 73 | 512e in `hyperstor-vhost` (read-modify-write for partial blocks, the engine unchanged); a block size per volume; glidex converting images to 4Kn | 512e in `hyperstor-vhost` | D126 |

## NFS and pNFS for unmodified clients (2026-10-24)

An investigation of how unmodified NFS clients could use the filesystem
in parallel (22-nfs.md §26), with options and a recommendation for each
choice. The owner took three; the rest of D128–D137 stay open.

A review of the proposals against RFC 8881, RFC 8434, RFC 8435 and the
Linux client (`fs/nfs`) found three that were wrong as written (D132,
D133, D134) and reopened the layout choice (D128); it also raised seven
points the spec had left implicit. Asked with options and a
recommendation each; the owner took every recommendation.

| # | Point | Answer | Result |
|---|---|---|---|
| 74 | Placing file data: F4's hash per chunk (one layout segment per 4 MiB), or stripe groups (each 64 GiB segment round-robin over `W` consecutive PGs from a random base, for every client path); the NFS server: hyperstor's own in Rust, NFS-Ganesha with a FSAL, or the kernel's `nfsd` over FUSE; where data servers run: inside `hyperstord` per reactor, a process per storage host, or gateways | Stripe groups; our own Rust server; data servers inside `hyperstord` | D127, D129, D130 |
| 75 | The review's fixes: `DATA_SYNC` instead of `FILE_SYNC` (Linux skips `LAYOUTCOMMIT` after `FILE_SYNC`); seal open, lock and delegation stateids, not layout stateids (RFC 8881 section 13.9.1); sessions and `csa_sequence` in kv with `CREATE_SESSION4_FLAG_PERSIST`; a lease check in every transaction; device IDs at the primaries' last change epoch; and both layouts, tightly coupled, over one model, chosen per export (`files` by default, `flexfiles`, or `auto` from the implementation id) | As recommended | D128, D131, D132, D133, D134 revised |
| 76 | Who moves an export's address on MDS failover: `hyperstor-nfs` itself under the kv lease (recommended); keepalived/VRRP; DNS records with client trunking | `hyperstor-nfs` itself | D138 |
| 77 | How a data server validates I/O: the sealed stateid alone, stateless, with bounded staleness after `CLOSE` or `chmod` (recommended); or opens and permission changes propagated to the `W` primaries (RFC-exact) | Stateless | D139 |
| 78 | Where pNFS reads go: the primary only, as native reads (recommended); or any in-sync replica for replicated pools | Primary only | D140 |
| 79 | Where stripe groups and kv state land in the plan: stripe groups with HS14's placement and N0 with state in kv from the start (recommended); or N0–N2 as first proposed | With HS14; kv from the start | D137 revised |
| 80 | Exports: cluster objects in kv through the API and `hyperstorctl` (recommended); or an `exports(5)` file per MDS | Cluster objects | D141 |
| 81 | Binding I/O credentials to the open: set `EXCHGID4_FLAG_BIND_PRINC_STATEID` and check that Linux honours it (recommended); or re-check the user against the file mode at the DS | Set the flag | D133 (G35) |
| 82 | Which pools may back NFS files: any pool, EC unaligned writes measured before the default is final (recommended); or replicated pools only | Any pool | D132 (G36) |
| 83 | A second review, for durability, performance and security (2026-10-29): size changes must recall RW layouts; `LAYOUTCOMMIT` takes the max; READ layouts out of kv; the address dropped before the lease can expire elsewhere; stateids unique per open (a nonce), bound to the authenticated host, with a key id for rotation; special stateids refused; a per-layout stateid for flexible files instead of a principal-bound open stateid; `all_squash` and uid ranges per export; G38 for one instance's metadata rate | All taken | D132, D133, D138 revised |

## hyperstor-vhost as a service (2026-10-24)

To install `hyperstor-vhost` for glidex and keep VMs' disks across its
restarts, asked three questions, each with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 83 | Which hosts run it (a `--vhost` flag on any role plus `--role vhost`; always with storage; its own role only); what stopping it does to attached volumes (keep them, the restart takes them back; detach them); how glidex gets at its sockets (`--vhost-user NAME`; run it as glidex) | `--vhost` on any role; keep, the restart takes them back; `--vhost-user NAME` | D142, D143, D144 |

## The audit log after a retry storm (2026-10-28)

A client retrying refused calls filled a day's audit object to about
220 MiB (I177; hyperstor #60, #61). Asked two questions, each with a
recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 84 | How to keep refusals from flooding the log: summarise repeats (the first 10 of a principal's operation and error a minute recorded, the rest counted into one record a minute; journald keeps all; recommended); a hard cap a day; sampling. And how to bound a day's object: numbered parts per member, a new one at 16 MiB (recommended); an object an hour; parts shared by members | Summarise repeats; numbered parts per member | D147, D148 |

## A node that flaps (issue #64, 2026-10-28)

A reactor stalled by long synchronous work misses its peers' 300 ms
pings, so the node went down and up again about 150 times a minute.
Asked how to stop it, with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 85 | Damping in the map service (a down node held down 2 s, doubling per flap within 10 minutes up to 60 s, and a health warning) plus long reactor work yielding (recommended); heartbeats and pings from a thread of their own; higher timeouts | Damping and yielding | D149, I183 |

## Fencing one volume of a shared client (2026-10-29)

Preempting one volume blocklisted the whole `hyperstor-vhost` that held
it, so every VM disk on its node was cut off (I160, D119). Asked how to
fence one volume, each with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 86 | How a request names its lease: a field in `Target`, protocol version 2 (recommended); a connection per attached volume, with its own instance; a flag bit and 8 bytes after the header | A field in `Target` | D150, I186 |
| 87 | D33's delegates, which nothing uses yet: defer them, leaving room in the header (recommended); build them now | Build them now | D151 |
| 88 | Upgrading a running cluster: storage nodes speak versions 1 and 2, a version 1 client fenced by instance (recommended); version 2 only, every host at once | Version 2 only | D152 |
| 89 | glidex: hyperstor only, with a glidex issue to relax its rule (recommended); a glidex pull request in the same round | The glidex pull request too | D153 |
| 90 | When glidex preempts: a stale hold found when it starts a VM recorded as running nowhere, after asking the last node to detach (recommended); only on an operator's request; no change, the rationale only | A stale hold on start | D153 |
| 91 | Found while building 90: glidex tracks a disk operation only on the node running it, so preempting every hold could cut a tool off mid-operation. Label each lease with its holder and preempt only another node's `hyperstor-vhost`, each node letting go of holds for VMs placed elsewhere (recommended); that cleanup only, no preemption beyond S23; preempt after a hold lasts 2 minutes | Label holds | D153 |

## The PG grid in the web UI (2026-10-30)

The UI showed PG states only as counts, and a pool's PGs as a table that
reloaded every 5 s: about 80 bytes of JSON per PG, 330 KB for 4,096 PGs.
Asked how to show a grid of every PG without that cost, with a
recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 92 | A call that sends a byte per PG and nothing while the map's epoch hasn't moved, polled (recommended); a stream of changed PGs; the existing list, compressed | Polled by epoch | D154, I189 |

## PG usage in the grid (2026-10-30)

Asked to shade each PG's cell by how much it holds, darker for more,
with a recommendation for each of three choices:

| # | Point | Answer | Result |
|---|---|---|---|
| 93 | Where usage comes from: primaries report changes every 30 s to the leader, kept in memory (recommended), or the map service asks every host on demand; what it measures: bytes allocated (recommended) or objects; how it is drawn: the state's colour shaded on a log scale up to the pool's fullest PG (recommended), a toggle between states and a usage heatmap, or an absolute scale | The three recommendations | D155, I191 |
| 94 | Deployed, the log scale showed the pilot's PGs (19 to 82 MiB) at levels 235 to 255, one shade. Replace it with linear from the emptiest to the fullest PG (recommended), linear from zero to the fullest, or log from the emptiest | Linear from zero to the fullest | D155 revised |

## Pool capacity for glidex (2026-10-30)

glidex's datastores page showed 0 B free for hyperstor datastores:
storage devices knew their free space but only exported it to
Prometheus, so the map service and the API had none (16-glidex.md §17).
Asked how to report it, each with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 95 | How devices send their space: a message of their own every 5 s, which an older map service refuses harmlessly (recommended); fields in `Heartbeat`, protocol version 3. How a pool's usable space is counted: its devices' bytes divided by redundancy (recommended); Ceph-style, limited by the device that fills first; raw bytes only | A message of their own; divided by redundancy | D156, I192 |

## The engine's layout and the AI workloads (2026-10-30)

Asked by the owner: whether the on-device layout (08-engine.md §7) still
fits, given storage research from 2025 and 2026, and whether the design
suits agent VMs, distributed inference, RAG and fine-tuning
(18-workloads.md). The layout's basis holds: devices opened raw, a shard
per reactor, every write atomic through the log, a CRC32C per block. The
points below are where the research or the workloads suggest a change.
None is settled. Three are for host checks (G39–G41, 17-milestones.md §22);
three of the sources are preprints, marked below.

| # | Point | Options | Recommendation |
|---|---|---|---|
| 96 | **Feature flags in the superblocks.** The device superblock carries `FORMAT_VERSION = 1` and refuses any other; the shard superblock has no version. The on-device index (D43) will be the first large format change | (a) compatible, read-only-compatible and incompatible flag words in both superblocks now (format version 2, reading version 1 as no flags), as ext4 and XFS do; (b) add them with D43's change; (c) version numbers only, with a conversion per change | (a). A few bytes, and later changes (the on-device index, stream placement, where checksums live) can then reach a running cluster one device at a time. Protocol version 2 could require every host at once (D152); a device's format can't be converted everywhere at once |
| 97 | **The allocator's write amplification on flash.** Lee, Ziegler and Leis (PVLDB 2026) made a B-tree engine write out of place, as hyperstor's does. On ordinary drives, the drive's own write amplification stayed about 1.94 at high fill, until new pages went into regions the size of the drive's erase unit (4–8 GB on the drives they measured; 32 GB when unknown), grouped by predicted death time, with cleaning on the host: then about 1.0, with 6–10× fewer flash writes and 1.65–2.24× the throughput. Hyperstor's allocator is best fit over freed 4 KiB holes (`alloc.rs`), which the drive sees as random overwrites. D105 kept it for VM pools so as not to copy live blocks on the host | (a) keep the allocator (D105 as settled); (b) regions sized to the erase unit, grouped by death time, cleaned by the host, for every pool on flash; (c) regions for write-once pools only (D105's later step) | Measure first (G39): the drive's physical writes at 50, 80 and 90 % full under a VM-like random overwrite load, today's allocator against regions. If regions save much at the fill levels pools run at, (b) as an allocation policy chosen per pool; otherwise (c) |
| 98 | **Placement handles for streams by lifetime** (NVMe Flexible Data Placement). Lan et al. (arXiv 2026, preprint), on drives with 8 handles: separating streams by lifetime took write amplification from about 3 to about 1, RocksDB's from 1.4–2.1 to 1.0–1.25; all-random streams gained little (3.95 to 3.60), gains faded above about 90 % full, and a handle shared by unlike streams rose from 1 to 1.83. Allison et al. (EuroSys 2025) reached about 1 in CacheLib. Each shard writes three streams with very different lifetimes: the log ring (seconds), checkpoint pages (one checkpoint) and data | (a) a handle per stream now, on the passthrough path, ignored by drives without FDP; (b) only with D105's write-once pools; (c) a handle per region, after point 97 | (a), then (c) if point 97 leads to regions. A hint per write, no format change. Measured with G23 and G39 |
| 99 | **Where per-block checksums live, and range keys, before D43's node format.** A dense map costs 8 bytes per block, half of it the CRC (D43). Zhao et al. (RASK, arXiv 2026, preprint) index a cloud block store by block ranges, with log-structured leaves for overlapping writes, and report up to 98.9 % less index memory than ten other indexes on four production traces. Range keys only pay if the checksums are kept elsewhere | (a) as D43 plans: per-block entries, CRCs in the leaves; (b) range keys, per-block CRCs in pages of their own on the device, read and cached by use (as 08-engine.md §7.2 already has for leaf CRC arrays); (c) range keys, checksums in NVMe protection information (per-block metadata; a 64-bit guard since NVMe 2.0), on drives formatted with metadata and only on the passthrough path | (b) as the design for D43's tree, (c) as an option where drives support it (G40). Decide with D43's node format, and prototype both against G14's sandbox fleet |
| 100 | **Media corruption in the crash test.** LeBlanc et al. (OSDI '25) verify crash consistency under a model of media corruption, not only of crashes. The engine's randomized crash test covers crashes | (a) add bit flips, lost writes and misdirected writes to `FaultDev` in that test, on the log, both superblocks, checkpoint pages and data, and check that each is caught: repaired from a replica or refused, never served; (b) leave corruption to the scrub tests | (a). It tests the claims the layout rests on (salted log blocks, alternating superblocks, per-block CRCs) and needs no new back end |
| 101 | **The order of milestones for AI workloads.** HS0–HS4 cover agent VMs. Inference, fine-tuning and RAG need HS6, HS7, HS8, HS10b, HS11–HS14, none started. The current *Next* list: §11.1's adaptive polling and reactors per NUMA node, zone or FDP placement, the on-device index, cache-pool expiry | (a) as it is; (b) HS5b and HS6 (RDMA) with HS7 (erasure coding), for the bandwidth and capacity of weights and checkpoints; then HS10b (KV-cache offload, inference ahead of checkpoint bursts); HS11, HS12 and HS13; HS8 (GPU-direct, with read-only multi-attach); HS14; (c) S3 first: HS7, HS11, HS12, then RDMA | (b). Weights read by every GPU node and checkpoints written by every node at once need RDMA and full-stripe EC first; three replicas over TCP triple checkpoint traffic. The engine items stay where point 97 and G14 put them |
| 102 | **The interface for KV-cache offload.** Cache pools (D45) give the semantics (one copy, an expiry, lost means recomputed), but no spec says what an inference engine calls. vLLM's KV connector and offload layers such as LMCache, Mooncake and NVIDIA Dynamo's KV block manager take pluggable storage back ends | (a) S3 over RDMA (HS13), for back ends that speak S3; (b) a native interface in the client library: put and get of cache-pool objects keyed by the block's hash, over the RDMA transport, with a connector for one or two engines; (c) files in the filesystem (HS14) | (b), with (a) as the fallback for any S3-capable back end. No gateway hop, and expiry and the single copy are native. G41 checks the connector interfaces before the spec is written |
| 103 | **A shared filesystem path for fine-tuning.** Training frameworks and data loaders mostly read datasets and write checkpoints as files in a shared path. NFS's N0 needs HS11 and the metadata part of HS14 (D137), so it doesn't come before the filesystem's metadata | (a) D137's order; (b) N0 right after HS11 and HS14's metadata, before HS14's own clients; (c) until then, datasets and weights as read-only snapshots attached by many hosts (D18, part of HS8) under a local filesystem, and checkpoints to a volume per node | (b), with (c) as the stopgap, pulling HS8's read-only multi-attach forward |

Sources: Lee, Ziegler and Leis, "How to Write to SSDs", PVLDB 19
(arXiv 2603.09927); Lan et al., "FDP: The Data Placement Promise of Modern
NVMe SSDs", arXiv 2610.02676 (preprint); Allison et al., "Towards Efficient
Flash Caches with Emerging NVMe Flexible Data Placement SSDs", EuroSys 2025
(arXiv 2503.11665); Zhao et al., "'Range as a Key' is the Key! Fast and
Compact Cloud Block Store Index with RASK", arXiv 2601.14129 (preprint);
LeBlanc et al., "Tool-Agnostic Verification of Crash Consistency", OSDI '25.
Also read, with nothing that changes the layout: Alibaba Cloud's "Here,
There and Everywhere" (FAST '26), Tidehunter (arXiv 2602.01873, preprint),
Zhou and Feng on erasure-coded updates (ACM TOS 2026), and Bf-Tree
(PVLDB 17) as a candidate for D44's metadata tree.

Settled on 2026-10-30: point 96 as recommended (D157). Building it found
that `hyperstord` formatted any device the engine reported as not
formatted, which included a newer format version and damaged
superblocks; D157 narrows that to blank devices (I196).

## Device weights and encryption at rest (2026-10-31)

Asked by the owner: the best way to give a host several devices, for
performance, durability and security. Hosts already serve several
devices, one reactor and port each (D39), and placement keeps copies on
different hosts. Two parts need the owner's choices: what a device's
weight is, and encryption at rest (03-overview.md §1 lists it as later;
15-operations.md §19).

**Weights.** Placement scores each device by `-ln(u) / weight`
(07-placement.md §5.2), and D156 counts a pool's space over devices with
a weight. But every device joins with weight 1 (I84), and neither the
cluster file nor the API can change it, so a 4 TB and a 30 TB device get
the same share of PGs and the smaller fills first.

| # | Point | Options | Recommendation |
|---|---|---|---|
| 104 | **What a device's weight is** | (a) its capacity, set by the map service from the device's data region when its first `DeviceSpace` report (D156) reaches the leader, in TiB, with an override the operator sets and the map keeps (`hyperstorctl device weight D W\|auto`); (b) set by the operator only, 1 until then; (c) capacity only, no override | (a). Mixed sizes fill evenly without a step to forget, and the override covers a slower drive or a slow drain. The leader commits a new weight through Raft only when the reported size differs from the weight by more than 1 %, and never over an override, so reports every 5 s don't churn the map |
| 105 | **How a weight change moves data.** Rendezvous hashing moves only the PGs whose best device changes, about the share of weight that changed. A host joining is the largest change; on 2026-10-29 an empty node's refill flapped the pilot until I187 put a budget on backfill per target | (a) at once, under I187's budget and D149's flap damping; (b) stepped: the map service raises a new device's weight in steps as each step's backfill finishes; (c) at once, with a cap on PGs backfilling in the cluster | (a), then (c) if a host joining a loaded cluster slows client I/O more than the operator accepts. Measure with a fourth pilot host before building more |
| 106 | **A pool's usable space with unequal hosts.** D156 divides the devices' sum by the copies. With domain `host` and as many hosts as copies (the pilot: 3 and 3), every host holds a copy of every PG, so the smallest host bounds the pool and the sum overstates it | (a) keep the sum, as `df` does for filesystems on one disk; (b) the most the pool can hold under its domain rule: no domain counts for more than `total / size` of it (water-filling over domains, then the same within each), computed by the leader with D156's reports; (c) Ceph's `MAX AVAIL`, limited by the device that fills first | (b), revising D156. glidex's no-overcommit rule needs a number that isn't too high; (b) is exact for the domain rule and, unlike (c), doesn't jump when one device runs ahead |
| 107 | **Uneven fill within a class.** With about 100 PGs per device (07-placement.md §5.1), each device's PG count varies by about 10 % (one standard deviation), and PGs differ in size (D155's grid shows the pilot's from 19 to 82 MiB) | (a) weights only; watch each device's space (I193) and the PG grid; (b) a balancer that sets a second, hidden weight per device from how full it is (Ceph's `crush-compat` mode), keeping placement a function of the map; (c) explicit PG overrides in the map (Ceph's `upmap`) | (a) until a device reaches D27's `nearfull` while its class has room, then (b). (c) makes the map grow with the overrides and placement no longer a pure function |

**Encryption at rest.** The network is encrypted per D25. 15-operations.md
§19 said the engine format reserves a key-id per lineage; it doesn't (no
such field is written), but D157's incompatible flags now let a format
change reach devices one at a time. Two facts constrain the choice:
peering, delta recovery and scrub compare content digests between copies
(D90), so every copy must hold the same bytes; and the GPU-direct path
(D18) reads blocks into GPU memory over RDMA, with no host step to decrypt
in. Measured on dev-2 (02-benchmarks.md, 2026-10-31), one core encrypts
4 KiB blocks at 5.6 GB/s with AES-256-XTS, 3.5 GB/s with AES-256-GCM and
1.8 GB/s with ChaCha20-Poly1305: a small share of a reactor's time.

| # | Point | Options | Recommendation |
|---|---|---|---|
| 108 | **What it protects against** | (a) drives lost, stolen or retired without wiping; (b) also a storage host's root reading data at rest, which needs storage nodes never to see plaintext; (c) (a), and erasing a volume or a tenant by deleting its key | (a) and (c). (b) means encrypting in the client (point 109's (a)), which costs the GPU-direct path and any later work on the storage side (EC partial updates, compression). Erasure by key also makes trash purges (D115) and tenant removal final without overwriting |
| 109 | **Where data is encrypted** | (a) in the client library, before a write leaves its host; (b) on the PG's primary, before it replicates: every copy holds the same ciphertext, backfill and scrub move it unchanged, and only nodes serving reads hold keys; (c) per device: self-encrypting drives (TCG Opal), dm-crypt under each device, or a key per device in the engine | (b) for volumes' data. (c) with dm-crypt loses the passthrough path (D29), and a key per device in the engine gives copies different bytes, against D90; Opal has no CPU cost but trusts drive firmware and erases only whole drives, so offer it as an install option for disposal where drives support it (G42) |
| 110 | **Cipher, and what is kept per block** | (a) AES-256-XTS, with the tweak from (lineage, branch, chunk, block): the same size, nothing stored per block, integrity left to the CRC; (b) AES-256-GCM, a nonce from the write's revision and a 16-byte tag per 4 KiB block: detects tampering, but adds 16 bytes or more per block beside D43's 8-byte entries; (c) (a) now, (b) as a later per-pool option once point 99 decides where per-block checksums live | (c). Disk encryption's usual choice; it fits point 108's threats. XTS shows when a block is rewritten with the same contents, which those threats don't cover |
| 111 | **Which key a block uses.** A volume and every clone made from its snapshots share a lineage (D21); each is a branch, a clone reads its parent's blocks, and a chunk version is keyed by lineage, chunk, branch and epoch (D4) | (a) a key per lineage, shared by a volume and its clones: erasing one needs all of them gone; (b) a key per branch, a block's key being that of the branch whose version holds it: no extra bytes, and a clone's own writes use its own key; (c) a key per tenant per pool | (b). A branch's key is deleted only when no clone reads through it, the rule its data already follows, so erasure stays per volume |
| 112 | **Where keys are kept.** Each branch's data key is stored wrapped by a key-encryption key (KEK), in the volume's header in `.meta` | (a) a cluster KEK held by the map service members as an encrypted systemd credential, TPM-sealed where the host has one (as the intermediate CA's key, I87 and G18), backed up with the root key (D84), and sent over mTLS to the primaries of a volume's PGs while it is attached; (b) an external KMS (KMIP, or Vault's transit engine) per cluster or tenant; (c) (a) by default, (b) per tenant as an option | (c), building (a) first. A cluster with no KMS still gets encryption, and a tenant whose policy names a KMS can use its own |
| 113 | **What is encrypted, and how it starts** | (a) chosen per pool when it is made: every volume in it; (b) per volume when it is made; (c) the whole cluster | (a), then (b) where a pool allows it. Existing pools stay as they are. `.meta` (headers, audit, people's state) is encrypted with the cluster key once (a) is built. A device that holds encrypted data sets an incompatible flag (D157), so a build without encryption refuses it rather than serving ciphertext as data |

Settled on 2026-10-31, every point as recommended: points 104, 105 and
107 as D158; 106 as D159, revising D156's count; 108, 109 and 113 as
D160; 110 as D161; 111 and 112 as D162.

## The engine's I/O and the reactor (2026-10-31)

Every engine call is synchronous on its reactor's thread: a commit plans
its lists, writes data and the log record, flushes, and returns
(I2), and a read waits for its blocks the same way. `UringDev` submits
to an io_uring of its own and waits on it, though 08-engine.md §6.2 puts
device I/O on the reactor's ring. While the device works, the reactor
answers no pings, accepts nothing and serves nothing. On NVMe with
power-loss protection a flush takes microseconds, so the pilot rarely
notices. Where a device is slower, peers report a healthy node silent:
on CI one commit held a reactor for up to 1.1 s, past the 600 ms peer
timeout, and nodes were marked down (I195, I200), the same pattern as
the pilot's flapping (D149, I187, I188). Hard disks (D29) write their
data extents inside the commit, at milliseconds a seek. A prototype of
point 114's first stage is built (I199), with tests; it is not settled.

| # | Point | Options | Recommendation |
|---|---|---|---|
| 114 | **Taking device waits off the reactor's thread** | (a) a completion-driven engine on the reactor's ring: a commit plans in memory, submits its writes and flush, returns to the reactor, and ends on their completions; reads submit and await the same way; (b) the engine on a thread of its own per device, the reactor handing it work over a channel; (c) pings and heartbeats answered by a thread of their own (point 85 chose against it); (d) leave it, relying on fast NVMe | (a), in stages, each its own pull request: (1) commits, one in flight at a time, with an I/O timeout (built as a prototype, I199); (2) reads, many in flight, with freed extents held until the reads that may use them end; (3) checkpoint slices and deferred in-place writes; (4) optionally, a commit planned while the previous one flushes. It keeps one reactor per core (D3, 08-engine.md §6.1) and is the submission path NVMe passthrough (D29) needs anyway. (b) costs a hop between threads per operation and threads outside the reactors' cores, and reads either wait behind flushes or need locks. (c) would make a stuck reactor look alive. (d) fails on any slower device |
| 115 | **What ends a device's wait.** Today a hung device holds its reactor, so the node stops answering and goes down: crude, but nothing hangs unseen. With (a), the reactor goes on, so something must end the wait | (a) a timeout per commit round, after which the device is failed and its PGs placed elsewhere (the path of a device returning I/O errors); (b) the same, and the node also reports the device's PGs unavailable at once while waiting longer than the peer timeout; (c) no timeout of hyperstor's: rely on the kernel's (NVMe aborts and retries a command after 30 s, then fails it) | (a), 30 s by default, as Linux gives an NVMe command, configurable per node. Requests to the device's PGs wait meanwhile, as they do today, and a primary already drops a replica that doesn't answer within 2 s (D91). (c) can leave a request waiting through several kernel retries |

Settled on 2026-10-31, both as recommended: point 114 as D165, point
115 as D166. Host check G43 (17-milestones.md §22) measures stage 1 on
the pilot.

## Pools and devices at run time (2026-10-31)

A node's devices are fixed when it joins, a pool's when the map service
first starts, and a pool's PG count when it is made (24-pools-and-devices.md
§27.1). On the pilot a free 3.5 TB NVMe drive can't be added to the node
on its host, and no pool can be made for it. Asked by the owner to design
pools whose space follows the devices added and removed, and that may
use several classes of devices. Two points were answered first:

| # | Point | Answer | Result |
|---|---|---|---|
| 116 | What "a pool's size follows its devices" means: its capacity (data rebalances, the PG count grows, removals drain first; recommended); its copy count; both | Capacity | D163 |
| 117 | How a pool uses several classes: any device of a set, by capacity (recommended); a class per copy position; tiers by preference | Any of a set | D164 |

The design (24-pools-and-devices.md §27) follows the recommendations
below; none is settled.

| # | Point | Options | Recommendation |
|---|---|---|---|
| 118 | **How a device joins a running node** | (a) `AddDevice` in the cluster API (`hyperstorctl device add`), and a node's join may append addresses after its own; the installer records `--device` and does both; (b) a node joins again with all its addresses; (c) the cluster file, read again | (a). The map service is the record of devices since D72, so a call changes it. A storage-only host has no administrator certificate, so its join may append. (c) is read only at the first start |
| 119 | **Who formats a block device, and how a device is known.** The identity half, (a)'s check of the device's and cluster's ids, is built (I203) | (a) the installer, after checking for other signatures (partition tables, LVM, Ceph BlueStore, md, filesystems), with `--force-format`; `hyperstord` formats files only, and refuses a device whose superblock names another device or cluster; (b) `hyperstord` checks signatures itself and formats; (c) as today | (a). `hyperstord` formats without asking, and a Ceph disk has no hyperstor magic; NVMe names can change at boot. Formatting is the operator's step, and the ids are fields the superblock has |
| 120 | **Device ids** | (a) named in `--shard ID@ADDR=PATH`, kept in the map, never reused; (b) by position, with removed positions left empty | (a). Removing a device that isn't a node's last would renumber the rest by position, and (b) leaves holes in every list |
| 121 | **Adding a device to a running `hyperstord`** | (a) a restart, which the installer does; (b) a reactor started without a restart | (a) now: the node's other devices keep their data and a short down is held as any (D149). (b) later, if restarts prove costly |
| 122 | **What a pool without classes uses** | (a) every device, for pools made before class sets only; a new pool names its classes; (b) every device, always | (a). With several kinds, "every device" mixes them, and a device of a new class would join pools nobody chose for it. Old pools keep their meaning, so an upgrade moves nothing |
| 123 | **Hard disks and flash in one class set** | (a) refused (§5.2), except in cache pools; (b) allowed, with a warning | (a). A write waits for its slowest copy (§8.1). A cache pool keeps one copy, so its writes don't wait on another kind |
| 124 | **How the PG count grows** | (a) split in place, then move the new PGs gradually: a pool's PG count doubles, a placement count follows later, and each device moves the objects of `p + 2^n` to their new keys without copying; (b) double and re-place at once; (c) a count fixed large enough at creation | (a), as Ceph does with `pg_num` and `pgp_num`. `pg_of` reduces by `mod 2^n`, so children start on their parent's devices; no data moves twice. (b) moves half the pool at once. (c) costs memory and peering per PG while the pool is small |
| 125 | **Who changes the PG count, and merges** | (a) the map service doubles a pool's count when it passes twice the target per device, one pool at a time, never while degraded; the operator can set it or turn it off; merges only by the operator, later; (b) only the operator; (c) both directions automatic | (a). Growth is what device additions need; a merge needs two PGs' members to agree and is rarely worth it |
| 126 | **When removing a device is refused** | (a) when a pool using it would have fewer failure domains than copies, or pass its `full` threshold without it; `--dry-run` shows what would move; (b) allowed, the pool left degraded | (a). A removal is planned; leaving pools degraded or full is what D27 and §5.3 avoid |
| 127 | **Deleting a pool that holds data** | (a) refused while it holds volumes, snapshots or trash; (b) `--force` deletes them | (a), as 19-administration.md §23 says ("delete when empty"). Deleting volumes is a separate, audited step, with trash |

Settled on 2026-10-31, every point as recommended, with three force
options the owner added: point 118 as D167, 119 as D168, 120 as D169,
121 as D170 (adding a reactor without a restart later), 122 as D171, 123
as D172 (`--force` allows a pool mixing hard disks and flash, with a
warning), 124 as D173, 125 as D174, 126 as D175 (`--force` removes a
device leaving pools degraded, never below `min`), 127 as D176
(`--force` deletes a pool's volumes, snapshots and trash first). Host
check G44 (17-milestones.md §22) measures adding a device and a split on
the pilot.

## Object storage: S3 before the whole key–value store (2026-10-31)

S3 is designed and settled (D36, 14-s3.md §14) but not built: HS12 waits
for erasure coding (HS7) and the whole of `hyperstor-kv` (HS11, D35),
neither started. Asked by the owner how hyperstor would serve object
storage, the points below are where the design could start S3 sooner, or
leaves a choice open. The object layer already has what a first gateway
needs below the index: an `S3` namespace for object keys, a key–value
table per object (an audit object holds 660,234 keys, I188), atomic
operation lists with assertions on one object, and placement by name.
All were settled on 2026-11-01 (D191–D199).

| # | Point | Options | Recommendation |
|---|---|---|---|
| 128 | **How much of `hyperstor-kv` S3 needs.** — *settled 2026-11-01: (a), HS11 as ranges and HS11b as transactions (D191)*: Every index change S3 makes (a PUT, a DELETE, a multipart completion, a version and its "latest" key) touches one key, or keys of one object name, which one range holds. D35's transactions across ranges, with the timestamp oracle, serve the filesystem (a rename across directories) | (a) split HS11: HS11a, ranges (a range is an object with a key–value table; splits, merges, the root range), atomic within a range; HS11b, transactions and the oracle; HS12 depends on HS11a; (b) as planned, HS12 after the whole of HS11 | (a). The range layer is most of what S3 needs and the engine already gives one-range atomicity; transactions keep their model-checked milestone for the filesystem |
| 129 | **S3 before erasure coding** — *settled 2026-11-01: (a) (D191)*: | (a) buckets on replicated pools first; EC pools when HS7 lands, chosen per bucket's data pool; (b) as planned, HS12 after HS7 | (a). Replicated pools are built and tested; a bucket's data moves to EC only by choosing another pool. HS7 still matters for the cost of large buckets |
| 130 | **Collecting the data an overwrite or delete leaves** — *settled 2026-11-01: (a) (D192)*: | (a) the index change also writes a collection record (the old object's chunks) in the same range, atomically; a collector deletes the chunks, then the record; (b) a collector scans buckets against the chunks they hold | (a). Nothing is scanned, a crash leaves at most a record to finish, and the cost follows the deletes, not the bucket's size |
| 131 | **Copy object** — *settled 2026-11-01: (a) (D193)*: | (a) copies the data; (b) shares the source's chunks, with a reference count per chunk object | (a) first. (b) makes copies instant (model weights, checkpoints) but every delete then reads and updates counts; it can come later without changing (a)'s objects |
| 132 | **Conditional writes** — *settled 2026-11-01: (a) (D194)*: (`If-Match`, `If-None-Match` on PUT) | (a) an engine assertion on one key of a key–value table (absent, or equal to a value's checksum), beside the object assertions there are; (b) a lock object per key | (a). One more assertion in the same atomic list; (b) costs a write per request |
| 133 | **The gateway's HTTP stack** — *settled 2026-11-01: (a) (D195)*: | (a) hyper and rustls on tokio, handing each chunk to the client library's reactors; (b) HTTP on a reactor, written for it | (a). D3 keeps third-party runtimes off the storage nodes' data path; the gateway is its own process, a hop between threads is small next to a 4 MiB chunk, and S3 over RDMA (§14.3) bypasses the gateway's data path anyway |
| 134 | **ETags** — *settled 2026-11-01: (a) (D196)*: | (a) the MD5 of a single PUT's body, as S3 does, computed as it streams; multipart as S3 does (MD5 of the parts' MD5s); CRC32C stored natively; (b) MD5 only when the client sends `Content-MD5` | (a). Clients and sync tools compare ETags with MD5s; G45 measures the cost per core |
| 135 | **Where bucket names and access keys live** — *settled 2026-11-01: bucket names in the root range, whose object is in `.meta`; access keys issued by mgmt or glidex but stored, encrypted, in `.meta`, so the gateway doesn't ask mgmt (D197)*: | (a) bucket names in the key–value store's root range, one namespace per cluster; access keys in `hyperstor-mgmt`'s credential store, per tenant, or issued by glidex per project; (b) buckets in `.meta`, as volume headers | (a). The root range is where every bucket's index range starts, and listing buckets is a range scan |
| 136 | **A bucket's pools** — *settled 2026-11-01: (a) (D198)*: | (a) a data pool and an index pool, chosen at creation: data on bulk classes (EC later), the index on flash classes (D164); a pool used by a bucket can't be deleted (24-pools-and-devices.md §27.3.4); (b) one pool for both | (a). Index ranges are small random reads and writes; data is large and written once |
| 137 | **Addressing** — *settled 2026-11-01: (a) (D199)*: | (a) path-style (`/bucket/key`) and virtual-hosted (`bucket.endpoint/key`, with a wildcard DNS name and certificate); (b) path-style only | (a), path-style first. AWS deprecated path-style for new buckets; many SDKs default to virtual-hosted |

Host check G45 (17-milestones.md §22) measures the gateway on the pilot.

## Copies a device no longer serves (2026-10-31)

Adding a 3.5 TB drive to the pilot's node 1 (02-benchmarks.md,
2026-10-31) moved node 1's copy of nearly every PG to it, but the old
copies stayed on the node's other two devices: no code removed a PG's
copy from a device that left the PG, after any rebalance, out, drain or
weight change. Asked how to remove them, with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 138 | When a device deletes its copy of a PG it has left: (a) once it is in neither `up` nor `acting` and the PG is clean (acting is up, every member live) for a grace of a minute (recommended); (b) the same, but keeping copies of devices that are only out, for a faster return | (a) | D177 |

## Device kinds (2026-10-31)

Building stage 2 of 24-pools-and-devices.md: nodes start reporting what
their devices are, but every device was labelled `nvme`, whatever it
was, and files have no media of their own. Asked before building, each
with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 139 | What happens to the `nvme` every device was given: a device whose class no operator set takes its reported kind (recommended); labels kept until an operator relabels | Take the kind | D178 |
| 140 | How a file-backed device counts for D172's rule: a kind of its own that mixes with any (recommended); the kind of the disk under its filesystem | Its own kind | D179 |

## A pool's devices (2026-10-31)

Pools that name the same class share every device of it, so a device
couldn't be in one such pool and not another except by giving it a
class of its own. Asked how a pool's devices should be chosen, with a
recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 141 | How a pool's devices are chosen: its classes, plus devices added to it, less devices removed from it (recommended); an explicit list per pool; labels only (as built); several tags per device | Classes and per-pool edits | D180 |

## Deleting a pool (2026-10-31)

Building `DeletePool` (stage 3c), two points where the design in
24-pools-and-devices.md §27.3.4 could be simpler. Asked, with a
recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 142 | Whether a deleted pool leaves the map at once, its id kept and devices deleting its data as they delete stray copies (recommended), or is marked deleting until every device reports it holds nothing | At once | D181 |
| 143 | Whether `--force` (D176: delete the pool's volumes first) comes with stage 3c or in its own pull request after it (recommended) | Its own pull request | D181 |

## Fullness thresholds (2026-11-01)

Asked by the owner what D27 is, then to draft its open points. D27 (open)
says a pool warns at `nearfull` (85 %) and refuses new allocations at
`full` (95 %), while overwrites, deletes and snapshot deletes keep
working. None of it is built. What exists:

- **A device refuses only when it has no room.** A commit that needs more
  blocks than the device has free is refused `NoSpace`, and one that adds
  keys must also leave the checkpoint's reserve (I162). The engine writes
  out of place, so near 100 % even an overwrite is refused.
- **What a guest sees.** ublk answers `NoSpace` with `ENOSPC`, which
  filesystems report as such. virtio-blk has no status for it, so a VM on
  `hyperstor-vhost` gets `VIRTIO_BLK_S_IOERR`, and its filesystem may
  remount read-only.
- **Devices fill unevenly.** About ±10 % in PG count per device (point
  107), and the pilot's PGs differ in size from 19 to 82 MiB (D155). One
  device can pass a threshold well before its pool does.
- **Space is reported.** Each device's `DeviceSpace` reaches the leader
  every 5 s (D156), and a pool's usable space is water-filled over its
  failure domains (D159). Pools whose classes overlap share devices
  (D180), so their space isn't independent.
- **Waiting on D27:** D115's `trash_on_full = purge`, refusing a device
  removal that would pass `full` (24-pools-and-devices.md §27.3), health's
  `nearfull` and `full` reasons (15-operations.md), tenants' hard limits
  (20-tenants.md), and the balancer of point 107. Cache pools evict
  instead of refusing once D45's eviction is built; until then they
  follow the same rules.

| # | Point | Options | Recommendation |
|---|---|---|---|
| 144 | **What is measured against the thresholds** | (a) the pool's usable space (D159): one number per pool, but a device can reach 100 % while its pool shows 90 %; (b) each device on its own: a device past `full` refuses new allocations to the PGs it holds, and a pool is reported `nearfull` or `full` while any device it uses is; (c) as (b) for reporting, but the map service then sets a `full` flag on every pool using that device, and all their primaries refuse new allocations (Ceph's way) | (b). The device is what runs out, and it knows at once, with no map change or 5 s report in between; writes to other devices go on. (c) stops a whole pool, and every pool sharing the device, when one device fills. Point 107's balancer keeps (b)'s partial refusals rare |
| 145 | **Where thresholds are set** | (a) cluster-wide ratios, `nearfull` 85 % and `full` 95 % by default, set with `hyperstorctl` and kept in the map; (b) per pool; (c) per device class | (a). Under point 144's (b) a threshold applies to a device, and devices are shared by pools (D180), so a per-pool ratio has no single meaning. Ratios between 50 % and 99 %, `nearfull` below `full` |
| 146 | **Room for recovery.** Backfill and recovery write to a device too; filling it with another device's copies can take the room its own PGs' writes need | (a) a third ratio, `backfillfull` (90 % by default): a device past it is skipped as a backfill target and the PG waits, degraded or remapped, with a health reason; (b) none: backfill writes until `full` | (a). Recovering a lost device must not fill the survivors to the point that their writes stop. The PG waits for space to be freed, a device to be added or an operator's weight change (D158) |
| 147 | **What `full` refuses** | (a) what grows the device's used space: writes to blocks not yet written, writes to blocks a snapshot shares (copy on write), new objects and keys; plain overwrites, deletes, discards and snapshot deletes go through; while a pool is reported `full`, creating volumes, clones and snapshots is refused too, though they take no space at once; (b) every write; only deletes and discards go through; (c) nothing on the data path: only creating and growing volumes | (a), as D27 says. The device knows whether a commit grows it; the room above `full` is what overwrites, deletes and checkpoints use. Refusing creations makes the refusal visible to an operator and glidex before a guest's write fails |
| 148 | **What a refused write does in a VM.** virtio-blk can't say "no space" (see above) | (a) answer `IOERR` at once, as now; (b) hold the request, retrying every second, for up to a set time (default 60 s), then `IOERR`: space freed in time (trash purged, a device added) lets the write finish; (c) hold it until space frees and ask glidex to pause the VM, as QEMU's `werror=stop` does | (b) for `hyperstor-vhost`; ublk keeps `ENOSPC` at once. Holding longer than the guest's own I/O timeout gains nothing, so the default rests on G46. (c) needs a glidex API to pause a VM on a storage event; worth it later, if (b) proves short |

Reported in every case: `GetStatus` and `ListPools` give each pool's
state (`ok`, `nearfull`, `full`) and the device that set it; health
gives `warn` for `nearfull` and `backfillfull` and `error` for `full`;
each change is an event in the audit log. glidex can then show a full
datastore and refuse new disks on it, whatever its overcommit setting
(a glidex pull request).

Settled on 2026-11-01, every point as recommended: points 144, 145 and
147 as D27, revised; 146 as D182; 148 as D183.

## How peers ping each other (2026-11-01)

G43's unexplained silences came from packets lost under load, which
stall a ping's TCP connection for the minimum retransmission timeout
(02-benchmarks.md, 2026-11-01). Asked, with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 149 | Whether to keep pings on TCP and record that the peer timeout can't come down (recommended), lower TCP's minimum retransmission timeout on the routes between hosts, or ping over UDP | Over UDP | D185 |
| 150 | How a UDP pong is protected: a random nonce echoed (recommended), or a MAC with a cluster key | A nonce | D185 |
| 151 | Which port a device answers pings on: its TCP port's number (recommended), or a ping port per node in the map | Its TCP port's number | D185 |
| 152 | How a node pings peers that don't answer UDP yet: both ways per peer until it first answers over UDP (recommended), or UDP once every node reports a version that has it | Both ways per peer | D185 |

## Removing a device (2026-11-01)

Building `RemoveDevice` (stage 4), one point the design in
24-pools-and-devices.md §27.2.5 left open. Asked, with a
recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 153 | What happens to a node whose last device is removed: it leaves the map with it, and the map keeps removed device and node ids so none is given again (recommended); or it stays in the map, empty, until a later `node remove` | It leaves; ids kept | D186 |

## Splitting PGs (2026-11-01)

Starting stage 5 (24-pools-and-devices.md §27.5, D173), two points the
design left open. Asked, with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 154 | When clients start using a split PG's sibling: PG by PG, each once every member has split it, the map holding a set of split PGs per pool (recommended); or the whole pool at once, devices translating requests until every PG is split | PG by PG | D187 |
| 155 | How stage 5 is cut: four pull requests (the engine's move and a device's split; the map's split state, protocol and `pool set --pgs`; the placement count rising; the autoscaler) (recommended), or two | Four | D187 |

## The autoscaler (2026-11-01)

Building stage 5d (D174), two points. Asked, with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 156 | D174's trigger, "when its PGs per device pass twice the target", reads reversed (doubling raises PGs per device; adding devices lowers them): double when the devices call for at least twice the pool's count (recommended), or as written | Twice the count | D184 |
| 157 | Whether the autoscaler is on for pools that exist when a cluster upgrades: on for every pool, the trial's pools sized so they don't split (recommended); on for new pools only; off by default | On for every pool | D184 |

## Cache data across splits (2026-11-01)

Before rolling stages 4 and 5 to the pilot, whose cache pool the
autoscaler would split three times. Asked, with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 158 | Whether a cache pool keeps its data across a split: build it before the rollout (recommended); roll out with the cache pool's autoscale off and build it later; leave it off | Build it first | D188 |
| 159 | Which pieces: a generation per cache PG, backfill for the PGs a split moves, and the generation kept on each device so a restart keeps data too (recommended); the first two only | All three | D188 |

## Cache PGs waiting for a down node (2026-11-01)

I227: a cache PG moved off a node 800 ms after it was marked down, so a
restart lost that node's share of the cache. Asked, with a
recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 160 | How a cache PG waits for a down member: a grace period, 60 s, cluster-wide (recommended); a hold set before planned restarts only; a grace period set per pool | Per pool, 60 s by default | D189 |
| 161 | What clients see for a waiting PG: a miss (recommended), or waits as for any inactive PG | A miss | D189 |
| 162 | What a write to a waiting PG does (the first answer said writes are skipped, which would leave the returning copy with an old value; asked again): it ends that PG's wait, the PG moving now (recommended); writes refused; writes wait | Ends the wait | D189 |
| 163 | Whether to delete `feature/elastic-pools`, merged into `main` in #131: delete it, later PRs to `main` (recommended), or keep it unused | Deleted | — |

## Reads off the reactor (2026-11-01)

Starting stage 2 of D165 (reads wait for the device on the reactor's
ring), four points the stage left open. Asked, with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 164 | How extents a commit frees wait for reads in flight that may use them: by generation, each read noting the generation it began in and freed extents returned once no older read is in flight (recommended); by tracking the ranges reads use, holding only those freed; or the commit waiting for every read in flight before it frees | By generation | D190 |
| 165 | What a read does while a commit is in flight: waits for it, as before, while reads already in flight go on (recommended); or reads the state before the round, from the previous extent maps the commit keeps | Waits | D190 |
| 166 | How long a read may wait for its device: the I/O timeout (30 s), past which the device is failed (recommended); or a shorter read timeout, past which a member serves the read and the device is failed only after repeated timeouts | A shorter timeout | D190: 2 s, served from a member, three in a row fail the device |
| 167 | Whether a device limits its reads in flight: 128, the rest waiting in the order they came (recommended); only by the ring's size (1024); or by bytes | 128, in order | D190 |

## How long a VM's write is held (2026-11-01)

G46 measured Linux 6.8 guests under Cloud Hypervisor and QEMU
(02-benchmarks.md): holds of 30 to 300 s cost a hung-task warning past
120 s and nothing else, and the write completes; a hold that runs out
aborts ext4's journal. Asked, with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 168 | `hyperstor-vhost`'s `--hold-full` default: 300 s, enough for an operator to purge trash or add a device, costing a guest only a warning (recommended); 60 s as before; 600 s; 3600 s, close to holding until space frees | 300 s | D183 revised |

## Key–value ranges, HS11 (2026-11-01)

Designing HS11 (25-kv-ranges.md §28) after D191 put it ahead of S3, four
points the design left open. Asked, with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 169 | What the range layer makes atomic before HS11b: one row (keys are a row and a column; ranges split only between rows) (recommended); or any keys one range holds now, failing with `CrossRange` once a split divides them | One row | D200 |
| 170 | Who splits and merges ranges: the primary of the range's PG, through the client it has, with progress in the range's attributes (recommended); the map service's leader, as long operations; or clients, when a write's answer flags a large range | The range's primary | D201 |
| 171 | What writes to the upper half do while a split copies it: wait and retry for the copy's length, reads and the lower half going on (recommended); or go on, logged and copied in a short last pass | Wait | D201 |
| 172 | When a range splits: past 64 MiB, on size only, merging neighbours under 16 MiB together (recommended); past 16 MiB; or past 64 MiB and on a sustained write rate | 64 MiB, size only | D202 |

## Networks (2026-11-02)

Designing hosts with several network ports (26-networks.md §29): GPU
hosts with eight InfiniBand rails and a 100 GbE uplink beside a 1 GbE
port the pilot uses for everything, and small hosts with one port. The
owner asked for roles and paths to follow the workload in a
reconciliation loop rather than be pinned at install, and for the loop
to run without glidex. Asked, with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 173 | Where the fabric reconciler runs: in the map service's leader (recommended); or its own service from the start | In the leader, as a module that can be separated out later | D203 |
| 174 | Where the host topology reader lives: a crate in hyperstor (recommended); its own repository shared by both; or glidex's, already built | glidex's, as a build dependency | D204 |
| 175 | Who may claim ports and devices: any orchestrator with a role of its own (recommended); glidex only at first | Any orchestrator | D205 |

Then the decisions drafted with the spec, asked for review:

| # | Point | Answer | Result |
|---|---|---|---|
| 176 | D206–D213 as drafted: control apart from data, endpoints by closeness, two loops, roles as leases with lending `off` by default (recommended; or `idle`, or `always`), health per network, the GPU NIC default per host, pairing at VM start, placement not weighing speed | Lending `idle` by default; the rest as recommended | D206–D213 |

## Copies and moves between pools (2026-11-02)

The owner asked whether volumes can be moved or copied between pools:
only by hand (`read-volume` into a file, `write-volume` out of it), with
the volume detached. Asked, with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 177 | What a copy reads: a snapshot, or the head of a detached volume (recommended); the head only, detached; or a snapshot it takes itself. Whether a move keeps the id: copy only for now (recommended), or `--move` keeping it. How data travels: through the map service's leader (recommended), or node to node. Snapshots: one point in time (recommended), or carried over | A snapshot or a detached head; a move keeping the id too; through the leader; one point in time | D214 |

## Networks: endpoints and routing (2026-11-02)

Three questions the first implementation left open (01-implementation-notes.md
I238, I239). Asked, with options and a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 178 | Where endpoints the installer proposes go: printed for the operator to add to the cluster file; or registered with the map through the API, a node setting only its own devices' (recommended) | The map, through the API: the installer proposes and maintains them | D215 |
| 179 | Endpoints sharing a subnet without routing rules: refuse them; warn (as built); or warn, and fail under strict reverse-path filtering, where connections fail (recommended) | The third | D216 |
| 180 | Who adds the routing rules: glidex's netd on glidex hosts, netplan elsewhere, hyperstor only checking (recommended); `hyperstor-install`; the operator | As recommended | D217 |

## Load and drives (2026-11-02)

The owner asked how to see read and write hot spots, whether tracking
them costs performance, which drive metrics to collect, and for a UI to
find what to optimize (27-performance.md §30). Asked, with a
recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 181 | Scope: views first, the Advisor and moving primaries later (recommended); views and the Advisor; or everything with moving primaries. Heat: operations per second with bytes in detail (recommended), bytes, or a toggle. Top volumes per PG now (recommended) or later. Drive telemetry: service time and SMART (recommended), service time only, or every log page | Views and the Advisor, no moving primaries yet; operations per second; top 5 volumes per PG; service time and SMART | D218, D219, D220, D222 |
| 182 | How `hyperstord`, running unprivileged, reads SMART logs, which need `CAP_SYS_ADMIN`: a small socket-activated root helper (recommended); the installer's root timer writing files; sysfs only for now; or the capability on `hyperstord` | The root helper | D221 |

## Scrub settings and reports (2026-11-03)

After issue #158 and the pilot's repair, the owner asked for scrub's
settings in the API and CLI, and for scrub reports, with data safety
first (28-scrub.md §31). The owner accepted every recommendation as
written (2026-11-04):

| # | Point | Options | Recommendation |
|---|---|---|---|
| 183 | Where scrub's settings live | (a) per pool, in the map, with the flags removed; (b) cluster-wide, in the map; (c) per pool, with node flags overriding | (a), D224: pools differ, and flags drift apart across hosts |
| 184 | Hole repair's default | (a) `repair`; (b) `report`, turned on per pool | (a), D225: the pilot replaced 292 copies with none showing up again; `report` leaves clones reading zeros |
| 185 | Guarding changes that weaken scrub | (a) step-up and a reason, audited, and a health warning while they last; (b) an ordinary write, audited; (c) no way to turn scrub off at all | (a), D226: deliberate and visible, without forbidding a test pool from scrubbing less |
| 186 | Where each PG's last scrub is kept | (a) replicated through Raft, batched once a minute; (b) the leader's memory, as load reports are; (c) on each device, sent with heartbeats | (a), D227: "last read" must survive failover; (b) makes every failover look like no scrub ever ran |
| 187 | Health checks | (a) overdue, reduced, skipped and unrepairable damage, as in §31.5; (b) only unrepairable damage and inconsistency, as now | (a), D228 |
| 188 | Scrub on demand | (a) an operation over the API and CLI; (b) none: wait for the schedule | (a), D229 |
| 189 | Scrub after recovery | (a) a light pass with the hole check within an hour of a push; (b) nothing extra; (c) a deep pass | (a), D230: it catches copy-path bugs early, and a deep pass reads every block for a check that digests already make |

## Per-key assertions, HS11 stage 1 (2026-11-03)

Building D194's assertion: the only checksum in the code base is CRC32C,
32 bits, with which a changed value would pass about once in four
billion races. Asked, with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 190 | What `AssertKv` compares: the exact value, sent back by the client (recommended); the value's CRC32C, as D194 read; or a new 64-bit hash | The exact value | D194 revised |

## The S3 gateway, before building it (2026-11-04)

Starting HS12, three choices D191–D199 left open. Asked, with a
recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 191 | Who issues S3 access keys, and what encrypts their secrets: the map service, under its cluster key (D162), gateways fetching them (recommended); or mgmt with a key of its own, as D197 read | The map service | D231, amends D197 |
| 192 | How buckets are created: S3's CreateBucket by any key, pools from the cluster's defaults or a named placement (recommended); or administrators only | CreateBucket | D232 |
| 193 | Where the gateway runs: any joined host with an `s3` identity, `--s3` in the installer (recommended); or beside each storage node with its identity | Any host, its own role | D233 |

## NFS and pNFS settled (2026-11-05)

The eight NFS decisions still open after the reviews of points 75–83,
gone through one by one with a recommendation for each:

| # | Point | Answer | Result |
|---|---|---|---|
| 194 | Settle D128 (both layouts, per-export policy), D131 (device IDs at the primaries' last change, forwarding), D132 (`DATA_SYNC`, `LAYOUTCOMMIT` max, recalls before size changes), D133 (sealed stateids; with the key's distribution decided: a cluster secret under the map service's cluster key as S3 keys are, fetched with the map, rotated by key id), D134 (all state in kv), D135 (RPC-with-TLS host certificates), D136 (v4.1 and 4.2 only) and D137 (N0–N4 after HS14) as written (recommended); or keep any open | All settled | D128, D131–D137 settled; D133 amended |

## Scrub metrics (2026-11-05)

Building the metrics of 28-scrub.md §31.8: the map service had no
metrics endpoint. Asked, with options and a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 198 | Where the map service serves its metrics, and to whom: a plain-HTTP port of its own, as storage nodes have; `/metrics` on the cluster API's port behind its mutual TLS; or mgmt's `/api/metrics`. For the API's port, which certificate Prometheus holds: a new `metrics` role that may read only `/metrics` (recommended), any cluster certificate, or an administrator's | The API's port, with a certificate; a new `metrics` role | D234 |
| 199 | Which members export them: every member, from its replicated records, with a leader gauge (recommended); or the leader only, as §31.8 read | Every member | D235 |

## Flakes from product behaviour, I270 (2026-11-05)

Two of the end-to-end tests that failed on slow CI runners (I270)
failed because of how the product behaves, not only because of the
tests' timing. Asked, with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 196 | When a call that changes the map answers: once the map that has the change is published (recommended); or at once, from the leader's working map, as `device add` did | Once published | D236 |
| 197 | Admin reads (`trash list`) that queue behind a purge's deletes on the same devices: D46's priority classes, with control-path reads ahead of bulk deletes (recommended); smaller purge batches or a longer CLI deadline now | D46's classes, no change now | D46 (HS10b) |

## The fabric reconciler in the leader (2026-11-06)

Before building stage 3 of HS19 (26-networks.md §29.8), two of its
inputs had no answer: where a port's role comes from, and whether
lending waits for G52. Asked, with options and a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 200 | Where a port's base role comes from: the map, set by the operator with `hyperstorctl` and the cluster file, `storage` by default for ports with endpoints and `host` otherwise (recommended); a file on each host, reported by its node; or glidex's topology or netd | The map, set by the operator | D237 |
| 201 | How stage 3 ships before G52: lending `off` by default until G52 is measured (recommended); G52 first; or `idle` at §29.8's starting values | `idle` as specified | D238 |

## Claims (2026-11-06)

Before building stage 4 of HS19 (26-networks.md §29.9), three of its
parts needed a decision. Asked, with options and a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 202 | What stage 4 covers: claims on ports, the `orchestrator` role and lending settings, with VF claims and requests in stage 5 (recommended); or VFs and grants too | Ports now, VFs in stage 5 | D239 |
| 203 | How `Watch` ships: `ListClaims` now, polled with renewals, and a stream later (recommended); or the API's first server-streaming call now | List now, stream later | D240 |
| 204 | glidex's scheduler as the first client: a glidex issue, with hyperstor's side tested end to end here (recommended); or a glidex pull request too | A glidex issue | D241 |

## Starting is not flapping (2026-11-06)

CI's end-to-end runs after #210 failed on health held at `warn` by D149's
flapping warning: nodes marked down while their devices opened, then
once more for a test's own kill, made two transitions. The owner's
answer, when shown the flakes:

| # | Point | Answer | Result |
|---|---|---|---|
| 205 | Whether a node's down before it is first heard from counts as a flap | No: starting a node isn't flapping; the product, not only the tests, changes | D242 |

## The S3 gateway's default port (2026-11-06)

Before a gateway went on the pilot, the owner asked for a port other
than 443. Asked, with a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 206 | The gateway's default port: 8848, just below the map service's 8849 and clear of the all-in-one's ports per node (recommended); 9000, MinIO's; or 8854 with the all-in-one's metrics ports moved (8854 is node 1's metrics port there) | 8848 | D247 |

## S3 bucket names per tenant (2026-11-06)

The owner asked whether tenants could have their own bucket names
without separate pools or endpoints, and how AWS S3 and R2 do it.
Proposed with 14-s3.md §14.9, from a security and a usability
standpoint; the owner accepted every recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 207 | Bucket names: a namespace per tenant, the tenant from the signing key (recommended); or one namespace per cluster, as now | A namespace per tenant | D243 |
| 208 | Another tenant's buckets: they don't exist to a key, 404 and `BucketAlreadyOwnedByYou`, with no `tenant:bucket` syntax (recommended); or RGW's cross-tenant syntax | They don't exist | D244 |
| 209 | Virtual-hosted requests: resolved in the signer's tenant under one wildcard name (recommended); or a tenant label in the hostname | One wildcard name | D245 |
| 210 | How administrators name buckets: `tenant/bucket`, with `--tenant` on bucket commands (recommended) | `tenant/bucket` | D246 |

## Realms (2026-11-06)

After per-tenant bucket names, the owner asked for a level above
tenants, like a separate S3 installation that still shares the drives,
then whether it could cover volumes and NFS too. Asked, with
recommendations; the owner chose the name and accepted the design
(20-tenants.md §24.8):

| # | Point | Answer | Result |
|---|---|---|---|
| 211 | A realm: a group of tenants, each tenant in one realm, the realm derived from the tenant (recommended); or a realm prefix on every container and bucket table | Derived from the tenant | D248 |
| 212 | A realm's pools: each pool lists the realms that may use it, pools may share drives (recommended); or pools only by placement | Pools list realms | D249 |
| 213 | Endpoints: an S3 gateway and an NFS address per realm, other realms' keys unknown to it (recommended) | Per realm | D250 |
| 214 | Hosts: unbound by default, bindable to realms (recommended); or every host bound to one realm | Unbound by default | D251 |
| 215 | Administration: roles granted on a realm, with pools, devices and hosts the cluster's (recommended) | Roles on a realm | D252 |
| 216 | The name: realm (recommended); partition, site, zone, namespace, account, S3 service | Realm | D253 |

## Buckets in the administration tools (2026-11-07)

Before stage 5's D246, the owner was asked how the administration tools
should see buckets, which live in the key–value store the map service
doesn't read, and what administrators may do with them. Asked with
recommendations; the owner took both:

| # | Point | Answer | Result |
|---|---|---|---|
| 217 | How the tools see buckets: the map service reads them from the store when asked (recommended); gateways report them into the map service; the map service asks a gateway | The map service reads them | D254 |
| 218 | What administrators may do: list, show, delete an empty bucket, usage later with counters (recommended); also usage by scanning; list only | List, show, delete empty | D255 |

## Detaching a disk in use (2026-11-07)

A glidex control-plane restart released the `hyperstor-vhost` holds of
its node's running VMs (glidex#322): the disks' sockets went, and the
guests hung on I/O until restarted. Asked whether `hyperstor-vhost`
should refuse such a detach, with the pros and cons; the owner took it:

| # | Point | Answer | Result |
|---|---|---|---|
| 219 | Refuse a detach while a hypervisor is connected (`busy`), with `force` for operators and uninstall (recommended); leave detach as it is and rely on glidex's fix | Refuse unless forced | D256 |

## HS15's design (2026-11-07)

Before HS15's per-bucket counters, host bindings and realm roles, the
owner was asked four questions, each with options and a
recommendation; the owner took every recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 220 | Per-bucket counters: exact, a delta per write in each range, folded by its primary, recounted on a split (recommended); a periodic scan; each gateway's sums flushed every few seconds | Exact, per range | D257 |
| 221 | A volume's tenant: optional at creation, inherited by clones, 0 for none (recommended); required; also settable later | Optional at creation | D258 |
| 222 | Where a host's realm binding is checked: the header's primary, on the identity named at `Hello` (recommended); tickets signed by the map service; only once the data path has mutual TLS | The header's primary | D259 |
| 223 | Where roles on a realm are enforced: in mgmt (recommended); in mgmt and in the cluster API by certificate | In mgmt | D260 |

## How a host names itself (2026-11-07)

Building D259, `Hello` turned out to carry no host name, and
`hyperstor-vhost` and `hyperstor-ublk` hold no certificate. Asked how a
host should name itself, with a recommendation; the owner took it. The
option said older nodes would ignore a name appended to `Hello`; they
refuse what they can't decode, so it travels in a message of its own,
sent only to peers new enough (D261):

| # | Point | Answer | Result |
|---|---|---|---|
| 224 | A host's name: `--host`, its hostname by default, checked against its certificate once D25 comes (recommended); a host certificate now; glidex's node id | `--host`, the hostname by default | D261 |

## Roles on a realm (2026-11-07)

Building D260, mgmt turned out to pass calls on unread, in any of three
protocols, while only the map service knows each volume's, bucket's and
key's realm. Asked where realm scoping is checked, how a grant names a
realm, what a realm's security administrators may do, and what
someone with roles only in realms sees of the cluster, with a
recommendation for each; the owner took three and chose otherwise for
the third (D262–D265):

| # | Point | Answer | Result |
|---|---|---|---|
| 225 | Where realm scoping is checked: mgmt names the realms, the map service applies them (recommended); mgmt decodes every call and answer | mgmt names, the map service applies | D262, amending D260's wording |
| 226 | How a grant names a realm: per grant, `role@realm` (recommended); one realm per person | `role@realm` | D263 |
| 227 | A realm's security administrators: S3 keys only (recommended); keys and their realm's people's grants | keys and their realm's people | D264 |
| 228 | What someone with roles only in realms sees of the cluster: nothing (recommended); read-only health | nothing | D265 |

## Engine durability after the format review (2026-11-08)

The review of the engine's on-disk format (issues #241–#253) and #241's
crash tests with a device that lies found silent loss of acknowledged
changes. Asked with recommendations; the owner took them, except the
log hash chain, which ships in v0.0.8 with the block-number change:

| # | Point | Answer | Result |
|---|---|---|---|
| 229 | Log records (#242): look-ahead refusal now and the hash chain later (recommended); both in v0.0.8; look-ahead only | Both in v0.0.8 | D266 |
| 230 | Shard superblocks (#253): mirror each slot at the region's end (recommended); three slots; the refusal check only | Mirror each slot | D267 |
| 231 | Recovery after damage: the whole device now, per PG later (recommended); per PG in v0.0.8 | Whole device now | D268 |
| 232 | Checkpoint directory (#243): a second copy and deep scrub of pages (recommended); scrub only; neither | Both | D269 |
| 233 | Block numbers (#247): relative to the shard, with the hash chain (recommended); later | With the hash chain | D270 |
| 234 | Device superblock backup (#246): at the device's end, compatible flag (recommended); only the format-device scan; not now | Yes | D271 |
| 235 | On-device index: designed after v0.0.8 (recommended); start in v0.0.8; only when RAM calls for it | After v0.0.8 | D272 |
| 236 | #249 placement and #250 experiments: both later (recommended); keep #249's design; keep both | Both later | D273 |
| 237 | Where the superblock mirrors go, since a compatible flag at the region's end lets older builds put data there: the last two blocks of the log ring, in the v0.0.8 incompatible step (recommended); the region's end with a read-only-compatible flag, new devices only; no mirrors, the refusal only | The log ring's end | D267 revised |

## Converting devices, discard and the commit measurement (2026-11-08)

Building the v0.0.8 format step (D266, D267, D270) raised when a device
converts, since converting is one-way; #245 needed a discard policy; and
#248 needs an NVMe device the engine can own. Asked with
recommendations; the owner took them:

| # | Point | Answer | Result |
|---|---|---|---|
| 238 | When a device converts to the v0.0.8 format: an explicit `hyperstorctl device upgrade` once every node runs v0.0.8 (recommended); automatically at open; automatically once the cluster records every node on v0.0.8 | The explicit command | D274 |
| 239 | Discard of freed blocks (#245): batched after each checkpoint, on by default, a per-device setting to turn it off (recommended); off by default; an `fstrim`-like command only | Batched after each checkpoint | D275 |
| 242 | A device for #248's measurement: none at hand; skip until a host exists, as a host check (G57), and move #248 out of v0.0.8 if none turns up (recommended); name one | Skip until a host exists | G57 |

## mgmt and the leader; mgmt behind a proxy (2026-11-08)

A follower host's web UI failed people's changes and logins: its mgmt
knew only its own member, which refuses writes as not the leader. The
owner asked for a redirect to the leader's UI; given the options and
their costs, they took the recommendation, and asked that mgmt be ready
for a proxy with Cloudflare's Origin CA or an organization's CA:

| # | Point | Answer | Result |
|---|---|---|---|
| 240 | A follower's UI: mgmt follows the leader for its calls, no redirect (recommended); a browser redirect to the leader's UI; both | mgmt follows the leader | D276 |
| 241 | Behind a proxy: the operator's certificate from any CA, its names allowed; proxies known by a client certificate or by address; only theirs say who calls | Yes, compatible with Cloudflare's Origin CA or the organization's CA; the details open for review | D277 |

Behind a Cloudflare tunnel with a connector on each pilot host, an
identity provider's login could come back to another host's mgmt than
the one that began it, which kept the login's state in memory (I310).
The owner chose where to keep it:

| # | Point | Answer | Result |
|---|---|---|---|
| 242 | An OIDC login's state across mgmt instances: a map service row, sealed with a key from the browser's cookie and used once, through a `glidex-auth` change (recommended); a sealed browser cookie under a key every mgmt shares; forwarding the callback to the mgmt that began it | The map service row | D278 |
| 243 | #244's remaining gap: operation-list writes (S3 object data) carry no CRCs; fix in v0.0.8 with a checksummed write op, plain to older peers (recommended); close #244 and follow up in v0.0.9; close #244 and leave it | Fix in v0.0.8 | D279 |

## Devices on storage-only hosts (2026-11-10)

Adding a storage-only host to the pilot, its NVMe drive had to
be added by hand: the installer's `--device` needed the administrator's
certificate, which only map service hosts have, and D167's other way, a
second join with a token, was never built (I334). The owner chose how
such a host may register its own devices:

| # | Point | Answer | Result |
|---|---|---|---|
| 244 | `--device` on a storage-only host: the node's certificate may add devices to its own node, at an IP it already serves on, as D215 lets it set its own endpoints (recommended); a one-time `device` token from the administrator per addition; both, with a setting to require the token | The node's certificate | D280 |

## Realms after HS15 (2026-11-09)

HS15's I303 left two points for review. Asked with a recommendation
for each, the owner took both (D283, D286):

| # | Point | Answer | Result |
|---|---|---|---|
| 245 | A realm's operations: each records its volume's tenant, and the realm's people see them all, the cluster's own staying hidden (recommended); only one's own, as built | Operations record their realm | D283 |
| 246 | Someone with roles in two realms and no realm picked: merged lists that name each row's realm, creations that could land in either refused unless they name one (recommended); a realm must be picked first; merged lists as built | Merged, each row's realm named | D286 |

## Networks on a running cluster (2026-11-10)

The pilot's hosts have 100 GbE ports on a shared subnet, but the
cluster was installed without networks, which only the cluster file
names, so storage used its 1 GbE addresses. Given the options (a
network set through the API; re-adding a device at its fast address),
the owner chose the first:

| # | Point | Answer | Result |
|---|---|---|---|
| 247 | Networks on a running cluster: `SetNetwork` through the map service, then endpoints on it (recommended); re-add a device at its fast address, without endpoints' failover or weights | Through the map service | D284 |

## A pool's copies (2026-11-10)

With a third host holding an NVMe drive, the owner asked to give the
`nvme` pool three copies. A pool's copies were fixed at creation
(24-pools-and-devices.md §27.3.2); given the implications (more copies
add a member per PG and move nothing, the pool's space falls to about its
smallest domain's when copies equal the domains, and writes wait for
the slowest copy), the owner chose to allow the change:

| # | Point | Answer | Result |
|---|---|---|---|
| 249 | A replicated pool's copies: changeable with a call of its own, a dry run and step-up, raising `size` before `min` (recommended); fixed, with a new pool and a copy of the data | Changeable | D287 |

## A host's roles (2026-11-10)

Moving a map service member off a poor host had no path: a storage host
joined with a token couldn't become a member, nor a member go back to
storage only. With 19-administration.md §23.4.3 drafted, the owner took
the recommendations:

| # | Point | Answer | Result |
|---|---|---|---|
| 248 | A host's roles: (1) the installer adds and removes the member itself (recommended), or the operator with `hyperstorctl`; (2) a demoted member's store deleted after a `map backup` (recommended), or kept; (3) the intermediate's rotation on a demote a follow-up (recommended), or a step of every demote | As recommended | D288 |

## VM disks on reactors per NUMA node (2026-11-11)

Measured first (02-benchmarks.md, 2026-11-11; I350): one
`hyperstor-vhost` reactor serves about 35,000 4 KiB reads a second
whatever the number of VMs, and a second one doubles it; the reactor's
spin helps only reads at QD1, for half again the CPU. Asked, with
options and a recommendation each:

| # | Point | Answer | Result |
|---|---|---|---|
| 250 | How many reactors, on which CPUs: one per NUMA node, on the core glidex reserves for the host there (recommended); a configured count per node on CPUs given by `--cpus`; or reactors added with load | One per node, on the reserved core | D290 |
| 251 | How a disk's work is placed: the whole disk on one reactor of its node (recommended); or its queues spread over the node's reactors, sharing its lease | The whole disk | D291 |
| 252 | Who holds a lease when a disk can move between reactors: the service, every reactor's client with its one instance id (recommended); or each reactor its own instance, with a takeover on each move | The service | D291 |
| 253 | How `hyperstor-vhost` learns a VM's node: glidex passes it in `attach` (recommended); from the guest's memory when the hypervisor connects; or from the hypervisor's allowed CPUs | From the guest's memory | D292 |
| 254 | Where a disk goes when its guest's memory isn't bound to one node: the least-loaded reactor, for the connection (recommended); or there first, then the node holding most of its pages once they are faulted in | Re-placed once memory faults in | D292 |
| 255 | How adaptive polling ships: opt-in per disk at attach (recommended); a service-wide `--spin-us`; or not now | Per disk | D293 |

## Connections to mgmt (2026-11-11)

I353 left a cap on mgmt's connections to the owner. Asked what
connects to mgmt first: browsers on the web UI (a few kept
connections each, refreshed every few seconds), `hyperstorctl
--mgmt` (one call per connection), a proxy or tunnel in front (few
connections carrying everyone, all from one address), health checks,
and plain HTTP sent to HTTPS. Nothing streams yet (I166). Before
this, a connection had no limit on its request heads or idle time.

| # | Point | Answer | Result |
|---|---|---|---|
| 256 | How to limit connections: time limits on request heads and idle kept connections, then a global cap of about 1024 and none per address (recommended); a cap per address, exempting proxies; or no cap | The recommendation | D294 |

## One-block commits by FUA (2026-11-11)

I345 measured commit rounds by `fdatasync` and by `RWF_DSYNC`
(02-benchmarks.md, 2026-11-10) and asked whether the engine should
pick FUA for one-block rounds; recommended then: not until a drive
with power-loss protection is measured.

| # | Point | Answer | Result |
|---|---|---|---|
| 257 | Whether one-block commit rounds use FUA: not yet, until G57 is measured on a drive with power-loss protection (recommended); yes, where the drive can; or every round | Yes, where the drive can | D295 |

## Writes while a PG splits (2026-11-12)

A CI run failed a write during a PG split: "gave up after 20 attempts:
PG splitting" after about 1.9 s, with the runner's commits taking up to
0.8 s (#351). The same retry loop carries every volume write, so a VM
or ublk disk would have seen an I/O error.

| # | Point | Answer | Result |
|---|---|---|---|
| 258 | How a client survives a PG that can't serve for a while: try `Unavailable`, `StaleMap` and `NotPrimary` again by time, up to about 30 s, other failures still by count (recommended); the primary holds requests for a splitting PG until the split ends; or a shorter split pause, waiting only for the PG's own queued writes | By time | D296 |

## VM disk requests over 8 MiB (2026-11-12)

v0.0.8 capped a `hyperstor-vhost` request at the 8 MiB its `size_max`
and `seg_max` add up to (I361). A boot test through UEFI firmware found
that OVMF and Cloud Hypervisor's firmware ignore those limits and read a
whole file in one request: a VM whose firmware loads a file over 8 MiB
(here a 20.8 MB EFI program) didn't boot, under both hypervisors. GRUB
reads in smaller requests, so a boot through shim and GRUB was not
affected.

| # | Point | Answer | Result |
|---|---|---|---|
| 259 | How `hyperstor-vhost` answers a request over 8 MiB: serve it in pieces of at most 8 MiB, up to 1 GiB a request (recommended); raise the cap and allocate whole; or keep 8 MiB and document it | Pieces | D297 |

## CRC32C by CPU (2026-11-12)

A proposed 4 KiB CRC32C path (PR #356) and `crc-fast` were measured
against `crc32c` 0.6.9 on Zen 2, Zen 4 and Arm (02-benchmarks.md
2026-11-12). `crc-fast` is about twice as fast on Zen 4 (AVX-512
VPCLMULQDQ) and on Arm, and slower on Zen 2; #356 is slower on blocks
out of cache on every CPU.

| # | Point | Answer | Result |
|---|---|---|---|
| 260 | Which library computes CRC32C: `crc-fast` where the CPU has AVX-512 VPCLMULQDQ or Arm's PMULL, `crc32c` elsewhere (recommended); `crc32c` only; or `crc-fast` everywhere | By CPU, in v0.0.8 | D298 |

## Tenants, projects and glidex's directories (2026-11-12)

Asked how hyperstor-mgmt and the web UI could take glidex's directories,
logins (passkeys, OIDC) and tenants. Hyperstor's tenant was only a
number on lineages, buckets and keys, and D61 planned to map glidex's
projects to it, which would have made "tenant" name two levels. The
owner proposed a project under the tenant instead, glidex's tenants as
hyperstor's, and realms as directories, for their gateways; asked the
remaining questions with a recommendation each:

| # | Point | Answer | Result |
|---|---|---|---|
| 261 | The levels: realm ↔ directory, tenant ↔ tenant, a new project ↔ project | The owner's proposal | D299, D300 |
| 262 | Who manages a realm's resources under glidex: the operator, unless it grants `role@realm` (recommended); or the directory's owners | The operator | D301 |
| 263 | S3 gateways: one per realm, so per directory, several realms per gateway later (recommended); or several realms per gateway now | One per realm | D302 |
| 264 | Project ids: unique in the cluster (recommended); or per tenant | Unique in the cluster | D300 |
| 265 | Whether a project can move to another tenant: no, as glidex today (recommended); or yes | Yes: design for it | D303 |
| 266 | Whether the operator tenant's storage is in its directory's realm (recommended); or a realm of its own | Its directory's realm | D304 |

## People from glidex directories, reviewed (2026-11-12)

The owner reviewed D305–D311 (19-administration.md §23.12), drafted
with #359, before stage 4 of #360; asked with options and a
recommendation each:

| # | Point | Answer | Result |
|---|---|---|---|
| 267 | Whether mgmt runs under glidex: yes, as hyperstor's admin UI (recommended); or not, as D50 said | Yes | D305 |
| 268 | How mgmt trusts a directory: glidex's handshake and feed through a `glidex-trust` crate (recommended); the same protocol in hyperstor's own code; or plain OIDC without a feed | The crate | D306 |
| 269 | mgmt's local logins once directories are trusted: kept (recommended); break-glass only; or none | Kept | D307 |
| 270 | Roles: cluster-wide to the operator tenant's members, tenant and project roles mapped from the feed only (recommended); also grantable in mgmt; or new storage roles in glidex | As proposed | D308 |
| 271 | Cut off from a directory: as glidex D13, until `max_staleness` (recommended); until each credential expires; or refused at once | As glidex D13 | D309 |
| 272 | The UI: mgmt's, with links and usage in glidex (recommended); that, plus a tenant's storage pages inline in glidex through mgmt's API; or glidex only under glidex | Inline in glidex too | D310 |
| 273 | Keeping a glidex cluster to its directories' projects: its identity bound to realms (recommended); checked against its admissions; or trusted | Bound to realms | D311 |

## Stage 4's open points, reviewed (2026-11-13)

Building stage 4 of #360 (mgmt trusting glidex directories) left two
points for the owner, asked with options and a recommendation each:

| # | Point | Answer | Result |
|---|---|---|---|
| 274 | A directory pins mgmt's certificate, which renewals change: as built (documented); a long-lived certificate for directories on a name or port of its own; or the next pin sent in the signed reports, a glidex change (recommended, as the pilot's directory reaches mgmt directly) | The next pin in the reports; filed as glidex#501 | D312 |
| 275 | `volume_used_bytes` in reports: 0 until the space counters exist (recommended); an estimate from PG bytes; or a walk of chunk indexes | 0 for now, with the counters filed for v0.0.8 | D313, #364 |

## D310 revised: glidex's UI through glidex's server (2026-11-14)

Revised: point 272 had glidex's UI call mgmt's API from the browser
across origins, with a directory access token and mgmt allowing the
origins it learned (I398, built on `impl/directory-ui` and removed before
it merged). The owner chose instead:

| # | Point | Answer | Result |
|---|---|---|---|
| 276 | How glidex's UI reads a tenant's storage from mgmt: the browser across origins with CORS (as built first); or glidex's server relaying a fixed set of calls with a token minted server-side | Through glidex's server: browsers never hold the token, glidex's CSP needs no change, mgmt needs no CORS | D314 |

## #360's implementation notes, reviewed (2026-11-14)

Building #360's stages 4–6 left these choices open for the owner, each
with options and a recommendation (01-implementation-notes.md). The
owner took every recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 277 | Where trust's records and the feed replica live: the map service's settings table, which checks the handshake (built, recommended); or mgmt's rows, with mgmt checking (I381) | As recommended | D315 |
| 278 | Tenants and projects gone from the feed: unlinked (built, recommended), glidex refusing the delete later; kept linked and marked `orphaned`; or only glidex refusing (I382) | As recommended | D316 |
| 279 | Names from glidex that clash: suffixes (built, recommended); left unmade until the operator renames; or the local record adopted (I383) | As recommended | D317 |
| 280 | Which realm a directory maps to: the first offer's (built, recommended); always a new one; or `default` allowed (I384) | As recommended | D318 |
| 281 | A directory's person's account: `<id>@<realm>` (built, recommended); named by display name or email; or no account rows (I388) | As recommended | D319 |
| 282 | Local and directory accounts: separate (built, recommended); linked by email; or linked by an administrator (I389) | As recommended | D320 |
| 283 | Links to roles: D308's table, membership giving nothing (built, recommended); members viewers of their tenant; or a table the operator edits (I390) | As recommended | D321 |
| 284 | An access token's age for step-up: `auth_time` (built, recommended); or never fresh (I391) | As recommended | D322 |
| 285 | The CLI's directory login: the device grant (built, recommended); relayed by mgmt; or the browser flow through mgmt (I392) | As recommended | D323 |
| 286 | `max_staleness`'s default: an hour (built, recommended); 15 minutes; or a day (I393) | As recommended | D324 |
| 287 | Where logins come back: per offer (built, recommended); a cluster setting; or an option of mgmt's (I394) | As recommended | D325 |
| 288 | Who acts for people: mgmt's own identity by name (built, recommended); a new `datastore` role; or as before (I396) | As recommended | D326 |
| 289 | Clients bound to realms: image volumes in `default` and glidex's project id on the call (built, recommended); the operator tenant's project, or a lookup or names (I397) | As recommended | D327 |
| 290 | Accounts in one browser: one session per directory, ended ones dropped (built, recommended); ended kept listed; or one account (I399) | As recommended | D328 |
| 291 | Tenant and project pickers: views (built, recommended); or acting in a tenant as in a realm (I400) | As recommended | D329 |
| 292 | Volumes across pools: pool 0 as every pool (built, recommended); a `ListPools` for tenants; or pools in `ListRealms` (I401) | As recommended | D330 |

glidex refusing to delete a project that still holds hyperstor storage
(D316) is a glidex follow-up, as is the device grant in glidex-trust's
fake directory (D323, glidex#502).

## Drives not answering (2026-11-14)

A PCIe fault on a pilot host left an NVMe controller resetting for
hours; `hyperstord`'s drive thread blocked reading it (#369). The fix
(I402) stops reading a controller that isn't `live` and reports a
reading that stops coming as the drive not answering. The owner was
asked whether health should also say so:

| # | Point | Answer | Result |
|---|---|---|---|
| 293 | Whether health warns when a device's drive isn't answering, or only the drive's note says it | Health warns | D331 |

## Other tools and Hyperstor's devices (2026-11-14)

A device Hyperstor formats whole is blank to `lsblk`, `blkid`, `wipefs`,
`fdisk` and `mkfs`: libblkid doesn't know its superblock. Asked with
options (a udev rule; a libblkid prober offered to util-linux; a GPT
partition with a type of its own) and a recommendation (the udev rule
now, the prober upstream), the owner chose the prober, and the installer
providing a patched build meanwhile:

| # | Point | Answer | Result |
|---|---|---|---|
| 294 | Where the patched util-linux is built: once per Ubuntu release, in a container (recommended); or on each host, with its build dependencies | Once per release | D332 |
| 295 | Installed by default on storage hosts, or only with an option (recommended) | Only with an option | D333 |
| 296 | When Ubuntu updates util-linux: let apt replace it and warn (recommended); hold the package; or rebuild on the host from an apt hook | Replace and warn | D334 |

## Space counters (#364), decided (2026-11-15)

The survey for #364 found that headers keep no space counters, though
§24.4 and §10.5 said they did, and proposed three designs (extend
D155's walk; sums the engine keeps up to date; deltas on the write path
into `.meta`), recommending the first. The owner decided:

| # | Point | Answer | Result |
|---|---|---|---|
| 297 | How space is counted: D155's 30 s walk per (lineage, branch), the leader per PG in memory, attributed when read (recommended); sums the engine keeps; or deltas on the write path | D155's walk | D335 |
| 298 | A clone's shared blocks: to the branch that holds them, the parent (recommended, as `rbd du`); or to the clone as well | To the parent | D336 |
| 299 | The trash, deletes under way and branches a rollback leaves: count until freed (recommended); or not | Count until freed | D337 |
| 300 | §10.5's split of head and snapshot-only bytes: exact, by laying versions in the walk; or the cheaper "written since the newest snapshot" | Exact, now, with the walk's cost measured | D338 |
| 301 | Raw or logical bytes; how old counts may be; whether D155's PG bytes keep every namespace | Logical, beside the pool's copies; 30 s; unchanged | D339 |
## hyperstorctl on the cluster's networks (2026-11-15)

`hyperstorctl io-test` and the volume commands reached devices at their
addresses, so on the pilot they measured 1 GbE while VM disks and S3
used 100 GbE (#325). Asked how they should pick networks by default,
with options (the installer writes the host's client networks into
`hyperstorctl.conf`, recommended; detect from the map's subnets and the
host's addresses; both), the owner chose the installer's line:

| # | Point | Answer | Result |
|---|---|---|---|
| 302 | Where `hyperstorctl`'s volume commands take their default networks from: the installer's `networks` line in `hyperstorctl.conf` (recommended); detected from the map; the line, else detected | The installer's line | D340 |

## The Tenancy page's questions (2026-11-15)

Building the web UI's Tenancy page (I413) raised what a security
administrator alone may read, who refuses changes to a directory's
records, where an offer's pin comes from, and what `GetSpace` sends:

| # | Point | Answer | Result |
|---|---|---|---|
| 303 | Whether `security-admin` reads realms and tenants (`ListRealms`, `ListTenants`), which it changes but couldn't read without a read role | Yes | D341 |
| 304 | Whether the map service refuses changes to what a trusted directory owns (rename, realm, move, delete of linked tenants and projects), or only the UI hides them | Refused, reason `from_directory`, for every caller; the feed's own path exempt | D342 |
| 305 | Where an offer's pin comes from in the web UI: typed; or mgmt's own certificate, with another pasted if need be | mgmt's own, with “Use another” | D343 |
| 306 | Whether `GetSpace` may leave out the row of each volume | Yes: `skip_volumes`, default every row | I413 |

## The patched libblkid and apt on Ubuntu 26.04 (#384, 2026-11-16)

On Ubuntu 26.04, util-linux's packages pin libblkid1 and each other
exactly, so D333's patched libblkid1 package left apt with unmet
dependencies. Asked with options (install the whole util-linux set,
through a local apt repository, recommended first; the library as a copy
in `/usr/local/lib`, with an apt hook removing it when Ubuntu updates
libblkid1), and asked about a symlink or update-alternatives, which
`ldconfig` undoes, the owner chose the copy:

| # | Point | Answer | Result |
|---|---|---|---|
| 307 | How the patched libblkid is installed: util-linux's whole set at `+hyperstor1`, through a local apt repository; or the library alone as a copy the loader finds first, with an apt hook removing it when Ubuntu's libblkid1 changes (recommended after the comparison) | The copy, with the hook | D344 |

## Trusting a glidex directory as a whole (#386, 2026-11-15)

Each tenant of a glidex directory needed its own offer (D306, glidex
D64). Asked whether trust could be at the directory's level, with a
directory-wide admission (every tenant, no consent) and a directory
trusted once with tenants opting in compared, the owner chose the
second, then settled its parts as recommended:

| # | Point | Answer | Result |
|---|---|---|---|
| 308 | Trust per tenant as now; a directory-wide offer admitting every tenant; or the directory trusted once and each tenant opting in | The directory trusted once, tenants opting in | D345 |
| 309 | How a directory is first trusted: an offer naming only the directory, redeemed by its owner (recommended); or the first tenant's offer | A directory offer | D345 |
| 310 | What an opt-in does: a setting per directory, `open` by default (recommended); the same, `approval` by default; always open | Per directory, `open` by default | D346 |
| 311 | A self-admitted tenant's caps: a copy of the directory's defaults (recommended); one cap for the whole realm | The directory's defaults | D347 |

## Host names on the Nodes page (2026-11-17)

The owner asked for each node's host name on the web UI's Nodes page,
to find the machine for maintenance. Nothing recorded it: nodes have an
id, a rack and devices, and D282 matched members to nodes by address.
Asked where the name is kept (in the map, recommended; the leader's
memory only, like device space; a label an operator sets), the owner
chose the map. Building it, the encoded map turned out to be what
clients (`hyperstor-vhost`, `hyperstor-ublk`, gateways) read, so a new
format would break older ones; the names are rows of the map's table
beside its head instead, replicated and persistent as the map is.

| # | Point | Answer | Result |
|---|---|---|---|
| 312 | Where a storage node's host name is kept: in the map (recommended); the leader's memory; an operator's label | In the map, as rows beside its head | D348 |

## Dirty-page logging for live migration (#397, 2026-11-19)

glidex migrates Cloud Hypervisor VMs live (glidex's
spec/32-live-migration.md); `hyperstor-vhost` didn't log the guest pages
it writes, and a ring stopped by `GET_VRING_BASE` dropped its requests
in flight (I161). Asked what a ring's stop does with them (finish them
first, recommended; or answer at once and leave them for the target to
resubmit from the in-flight buffer), the owner chose to finish them:

| # | Point | Answer | Result |
|---|---|---|---|
| 313 | A ring stopped during a migration: finish its requests in flight, logging their writes, before answering (recommended); or answer at once, the target resubmitting them through `INFLIGHT_SHMFD` | Finish them first | D349 |

## Delegate handover for live migration (#398, 2026-11-19)

glidex migrates Cloud Hypervisor VMs live (glidex spec/32-live-migration.md
§7) and asked for 11-frontends.md §11.4's plan: the target attaches as a
delegate during the copy and takes the lease at the switch. Delegates
(D151) were added by the holder for clients of its own and never became
holders. Asked how the target gets its delegate, how the source is
fenced at the switch, and how glidex checks support, the owner chose the
recommendations:

| # | Point | Answer | Result |
|---|---|---|---|
| 314 | The target's delegate: handed out by the source's `hyperstor-vhost` on glidex's request (recommended); or asked of the header by the target, naming the holder's label | Handed out by the source | D350 |
| 315 | The switch: promote, then fence the old holder in the background (recommended); fence first, then promote; the source hands the lease over itself | Promote, then fence | D351 |
| 316 | glidex's check: `hello` on each host's control socket, and the target's attach checking the storage node (recommended); also a feature in `GetStatus` | `hello` and the attach's check | D352 |

## A drive under another name (2026-11-19)

The owner asked whether a device UUID in the superblock would let the
system recognise a drive moved to another port. The superblock already
names its device and cluster, `hyperstord` checks both at open, and
devices are named by `/dev/disk/by-id/`, which follows the drive across
ports; what a port change can break is the by-id name itself, when the
transport changes. Offered finding the drive by its superblock's label
when its path is gone (no format change), or moving drives between
hosts (a map operation), the owner chose the first:

| # | Point | Answer | Result |
|---|---|---|---|
| 317 | A drive whose by-id name changed: found by its superblock's label (recommended); a UUID of its own in the superblock; moving drives between hosts | Found by its label | D353 |

## Holding I/O through outages (2026-11-20)

A pilot VM's root filesystem turned read-only on 2026-11-17: two of the
map service's three members went down together for 31 minutes, writes
failed after the client's 30 s (D296), and ext4 aborted its journal. The
owner asked for `hyperstor-vhost` to hold requests until the cluster
recovers, with a longer limit, and chose the recommendations:

| # | Point | Answer | Result |
|---|---|---|---|
| 318 | How long `hyperstor-vhost` holds a request the cluster can't serve: 1 hour (recommended), 10 or 30 minutes, or no limit; and whether reads are held too (recommended) or only writes | 1 hour, `--hold-outage`; reads, writes and write-zeroes | D354 |

## Sockets per attaching user (2026-11-21)

After glidex #584 (VMs lost their disks at `hyperstor-vhost` restarts:
I424, I425) and the uid check on volumes' sockets (I427), the owner
asked whether `hyperstor-vhost` can serve other hypervisors and
vhost-user apps besides glidex, and what that means for security. With
one group for every socket (D144), a second app either can't connect or,
once in that group, reaches every VM's disk. The owner chose to give
each socket to the user who attached it, with root naming that user:

| # | Point | Answer | Result |
|---|---|---|---|
| 319 | Who a volume's socket belongs to with several `--vhost-user`s: the first one's group for all (D144), one shared `hyperstor-vhost` group, or the user who attached it (recommended); and when root attaches for someone: `--for USER`, or the first named user | The user who attached it; root passes `--for USER` | D355; G60 and G61 checked on a pilot host |

## Shared libraries in their own repository (2026-11-21)

The owner asked how to move the libraries glidex and hyperstor share,
the UI kit included, to `CMKL-APEX/glidex-commons`. The six glidex
crates hyperstor uses depend on nothing else of glidex's (`glidex-trust`
on `glidex-tls` only), so they move cleanly; `glidex-topology` changes
with glidex's host-topology work and was the one to weigh.

| # | Point | Answer | Result |
|---|---|---|---|
| 320 | Which code moves (the six crates hyperstor uses and the UI kit, `glidex-topology` included or kept in glidex), how it moves (history kept, names kept), how dependents pin it (release tags, recommended; or revisions), how the UI kit reaches apps (the checked copy of I140, recommended; or a registry), and where the crates' specs live (glidex's `spec/`, recommended) | As recommended: all six crates and the kit, `glidex-topology` too, with their history and names; tags; the checked copy; specs in glidex | D356 |
| 322 | A pilot host was lost while 57 PGs of a `min` 1 pool had their only current copy on it (#419): keep them down until it returns, or let an operator promote an older copy on a live member | Build the forced promote (the owner, 2026-11-23) | D359 |

## Discard and write-zeroes (2026-11-22)

The owner chose discard and write-zeroes for VM disks next (HS3; I159:
discard wasn't offered, and write-zeroes wrote zero blocks). Dropping a
head version's blocks lets a read fall through to a snapshot's or a
clone parent's (08-engine.md §7.2), so either the engine learns a block
that reads as zeros, or something decides where dropping is safe.

| # | Point | Answer | Result |
|---|---|---|---|
| 321 | How to zero without allocating: the chunk's primary decides per block, with no format change (recommended), or a zero marker in the engine's block maps (never allocates; log, checkpoint and wire formats change); what a discard does to a block an older version holds: drop it so theirs shows (recommended), leave it, or write zeros; and whether the expand notice and ublk come in the same work | Per block now, the marker later with #299's format change; drop it; both, yes | D357, D358 |

## Datasets and hsfs (2026-11-24)

The owner asked for a ZFS-like interface for clients, with distributed
and concurrent reads and writes, and whether it beats pNFS for many
users and tenants (29-hsfs.md §32). Seven points, with a recommendation
each; answered "use the recommendation". Then two questions: whether
the command should be `hsfs`, and whether it stripes across clusters.

| # | Point | Answer | Result |
|---|---|---|---|
| 323 | One noun, the dataset, over volumes, filesystems and buckets, with inherited properties (recommended); or three surfaces as now | The dataset | D360 |
| 324 | Name file chunks by lineage so filesystems can be cloned (recommended, before anything is stored); or by filesystem and inode as F4 | By lineage | D362, amends F4 and D130 |
| 325 | Sealed dataset capabilities for native clients, sharing D133's key (recommended); or trust any host certificate | Capabilities | D363 |
| 326 | The object layer public but minimal (recommended); or internal to the POSIX core | Public, minimal | D364 |
| 327 | Concurrent writes without byte-range leases (recommended); or leases for strict coherence | No leases | D365 |
| 328 | `send` and `receive` as the interface to `hyperstor-sync`, files included (recommended) | Yes, after snapshots | D366 |
| 329 | Part of HS14, capabilities first (recommended) | Yes | D368 |
| 330 | The command's name: `hsfs` (the owner's suggestion; recommended over `zfs`, which OpenZFS owns on the same hosts), with `hyperstorctl dataset` as the same API | `hsfs` | D361 |
| 331 | Striping across clusters: never one file over two clusters; stripes at the home, snapshot replicas elsewhere (recommended); or PGs across clusters, against D63 | Never across clusters | D367 || 332 | How a bare-metal client mounts: FUSE over io_uring as the general mount, a preloaded library as an opt-in fast path for data-heavy jobs, pNFS where our daemon can't run (recommended); or a kernel module; or virtio-fs through VDUSE | FUSE, with interception beside it | D369 |
| 333 | How storage nodes get the sealing keys: a cluster API client in `hyperstord` on a thread of its own (recommended); or pushed to each host by the installer | The API client | D370 |
| 334 | Which requests need a capability: a per-pool flag, off by default (recommended); or every native client at once | The per-pool flag | D371 |
| 335 | Data-path mutual TLS, first stage: authentication first, encryption on untrusted networks after (recommended); or both together | Authentication first | D372 |
| 336 | How TLS starts on a connection: after `Hello` on the same ports, with modes off, allow, require (recommended); or TLS from the first byte on new ports | After `Hello`, with modes | D373 |
| 337 | Trusted networks after the handshake: plaintext as D25 says (recommended); or a MAC on each frame header | Plaintext | D374 |
| 338 | Certificates for VM hosts: join with a token like storage hosts (recommended); or issued through glidex | Join with a token | D375 |
| 339 | Where the handshake runs: on the socket in rustls, then `close_notify` back to plaintext (recommended); or handshake bytes inside protocol frames | On the socket | D376 |
| 340 | Authorization: by role with node ids and host names bound to certificates (recommended); or peers apart from clients only | By role, ids and names bound | D377 |
| 341 | Storage nodes on member hosts: their own `node` certificate with the member's as fallback (recommended); keep the member's; or their own with no fallback | Their own, member's as fallback | D378 |
| 342 | UDP pings: authenticate later (recommended) or now in stage T2; and keyed by the sealing key (recommended) or a key per pair's TLS session | Now, in T2, with the sealing key | D379 |
| 343 | Starting mode: `off` after an upgrade and `allow` on a new install (recommended); always `off`; or `require` on a new install | `off` after an upgrade, `allow` when new | D380 |

## A target's writes before its promotion (2026-11-26)

glidex's live-migration check M4 (#437) found the guest's writes failing
at the switch: Cloud Hypervisor resumes the guest on the target before
glidex can promote the delegate there, and the standby refused the
writes (D350). Asked how long the target holds them (30 s fixed,
recommended; 30 s with an option; or `--hold-outage`'s hour) and
whether reads wait too, the owner chose:

| # | Point | Answer | Result |
|---|---|---|---|
| 344 | How long a standby target holds a guest's writes before its promotion: 30 s fixed (recommended), 30 s with an option, or `--hold-outage`; and whether reads wait as well (no, recommended) | 30 s with an option (`--hold-standby`); reads go through | D381 |

## Host tokens from a bound management client (2026-11-26)

glidex's servers are to make `host` join tokens for their VM nodes
(glidex #665), and `CreateToken` refused a management client bound to
realms (D311). Asked how such a client gets to make them, the owner
chose:

| # | Point | Answer | Result |
|---|---|---|---|
| 345 | How glidex's servers make `host` tokens for VM nodes when their identity is bound to realms (2026-11-26; glidex #665): every bound client may make `host` tokens (recommended); a separate grant an administrator sets on the client; or no change, an administrator makes each token | A separate grant on the identity | D382 |

## Data-path TLS, stage T2: before building (2026-11-26)

Two choices came up while reading the code for stage T2
(30-data-path-tls.md §33.9). The second is a gap in D382, found then: a
bound client with the grant could ask for a `host` certificate under a
new name, and an unbound host attaches volumes of any realm (D251).

| # | Point | Answer | Result |
|---|---|---|---|
| 346 | How T2 closes the gap in D382's grant: bind hosts joined with a bound client's token to that client's realms (recommended); a name pattern on the grant, which a new matching name still gets past; or leave it as a cluster-wide power an administrator gives knowingly | Bind joined hosts to the client's realms | D383 |
| 347 | How the revocation list reaches storage nodes, which must refuse revoked certificates once connections are authorized by them: in the cluster map, as the blocklist and realm bindings are (recommended); or polled from the cluster API every 30 s with the sealing keys | In the cluster map | D384 |

## A standby hold glidex can see (2026-11-26)

glidex's migration check passed with D381 built (glidex#674), but found
that it can't tell a `hyperstor-vhost` that holds a standby's writes
from an older one that fails them: both answer `hello` with protocol 4
and `live_migration`. Asked whether to show it (a `standby_hold`
feature in `hello`, recommended; protocol 5; or nothing, relying on
every host being upgraded), the owner chose:

| # | Point | Answer | Result |
|---|---|---|---|
| 348 | How glidex tells a target that holds a standby's writes from one that fails them: a `standby_hold` feature in `hello` (recommended), protocol 5, or nothing | A `standby_hold` feature | D381 (amended) |

## Data-path TLS, stage T2: while building (2026-11-26)

Authorization by role (D377) named `host`, `s3` and `admin` as clients.
The tests found a fourth: a management client moves volume data with
its own `mgmt` certificate (`hyperstorctl write-volume`, glidex's image
import).

| # | Point | Answer | Result |
|---|---|---|---|
| 349 | Whether a `mgmt` certificate may send clients' messages on the data path: yes for now, and refused once `hyperstorctl --identity` lets a management client's host show a `host` certificate for the volume commands and glidex uses it (recommended); or refused now, which closes a bound client's reach to any volume's data and breaks glidex's image import at the upgrade | Yes for now, refused once `--identity` is built and glidex uses it | D385 |

## Data-path TLS: a storage host's own certificate (2026-11-27)

`hyperstor-vhost` on a storage host that is no map service member showed
its node's certificate, whose host name isn't checked (I454).

| # | Point | Answer | Result |
|---|---|---|---|
| 350 | How such a host gets a `host` certificate: the installer asks the cluster API with the node's certificate, for the host name that node reports (recommended); a `host` token as VM hosts use, a manual step on every storage host; or leave it showing the node's | The node asks the API | D386 |

## Datasets, stage H1: before building (2026-11-27)

The first cut of dataset names and properties (29-hsfs.md §32.2, §32.3).
Two facts changed the second question as first asked: volume names were
never unique, and `CopyVolume` with no name reused its source's.

| # | Point | Answer | Result |
|---|---|---|---|
| 351 | Which properties act in H1: all kept, inherited and shown, with `pool` acting and the rest marked not enforced yet (recommended); only those enforced settable; or names only | All kept; `pool` acts (`readonly` and `reads` were offered as acting too: `reads` has no replica reads to act on, and `readonly` needs leases and gateways to know it, the next part) | D388 |
| 352 | Two datasets of one project with one name: refuse new ones, copies named by none get `NAME-copy`, volumes in no project exempt (recommended); allow and qualify; or refuse everywhere, copies too | Refuse; copies get `-copy` | D387 |
| 353 | Ship the `hsfs` binary in H1, checking the name half of G64 now (recommended), or only `hyperstorctl dataset` until G64 is whole | Ship it; check the name now | D389 |

## A Kubernetes CSI driver (31-csi.md, 2026-11-27)

Asked to plan CSI support, with what is built (ublk, leases, management
clients bound to realms, data-path certificates) and what isn't (the
NVMe-oF gateway, glidex's hot-plug of disks, the filesystem), the owner
settled each choice as recommended:

| # | Point | Answer | Result |
|---|---|---|---|
| 354 | Which Kubernetes clusters first: both, nodes on the storage network through ublk first (recommended); only Kubernetes on glidex VMs; only storage-network nodes | Both, ublk first | D390 |
| 355 | The driver's language: Rust (recommended); Go | Rust | D391 |
| 356 | Access modes in the first release: RWO, RWOP and ROX (recommended); RWO and RWOP only; also RWX raw block | RWO, RWOP and ROX | D392 |
| 357 | A Kubernetes cluster's identity and where its volumes go: a management client bound to realms, the StorageClass naming the project (recommended); one project per cluster | A bound management client | D393 |
| 358 | Where a node's ublk devices are served: in the plugin, with ublk user recovery (recommended); a host service the plugin drives | In the plugin, with recovery | D394 |
| 359 | ReadOnlyMany: a read-only snapshot attachment with no lease (recommended); a clone per node | Read-only snapshot attachment | D395 |
| 360 | Packaging: an image and a Helm chart (recommended); an image and plain manifests | Image and Helm chart | D396 |

## The CSI driver's open questions (31-csi.md §34.10, 2026-11-27)

Asked to settle §34.10's questions and the decisions taken while
drafting, the owner chose as recommended:

| # | Point | Answer | Result |
|---|---|---|---|
| 361 | How each node's plugin gets its `host` certificate: the controller makes a single-use token per Kubernetes Node, in a Secret (recommended); the operator joins each node; the plugin's CSR signed through the controller | The controller's tokens | D402 |
| 362 | Topology: none in C1 (recommended); a realm topology key | None in C1 | D403 |
| 363 | Whether C1 waits for encryption on the wire (HS20 T3): no, the docs saying trusted networks only (recommended); it waits | C1 now, for trusted networks | D404 |
| 364 | D397–D401, taken while drafting: settle as written (recommended); keep open | Settled as written | D397–D401 |

## Data-path TLS, stage T3: encryption (2026-11-27)

Stage T3 encrypts sessions on networks not marked trusted (D25, D372).
`Network.trusted` is false unless set, so read literally D25 would start
encrypting every upgraded cluster at the roll. G68 then held on the
hosts' kernel (I460).

| # | Point | Answer | Result |
|---|---|---|---|
| 365 | When encryption starts: behind a cluster setting, off for an upgraded cluster and on for a new install, with addresses on no network encrypted (recommended); D25 as written, from the roll; or only on networks named and not marked trusted | Behind a setting, as recommended | D405 |
| 366 | How both ends agree: either may ask, in protocol version 12, and the answerer says which; older callers get plaintext in `allow` and are refused in `require` (recommended); or the caller decides alone | Either may ask | D406 |
| 367 | Kernel TLS first, since G68 holds and every call site then stays as it is, with records in userspace only if a host lacks it (recommended); or records in userspace first, as §33.9 had it | Kernel TLS first | D407 |

## Per-project storage in trust reports (#390, 2026-11-28)

The trust report sent glidex's per-project list (glidex D89) empty since
the repin to glidex v0.0.8 (I415), so the directory blocked no
project's delete. Asked how the list should match hyperstor's own
refusals (`holds()`), the owner chose as recommended:

| # | Point | Answer | Result |
|---|---|---|---|
| 381 | Trash: volumes in the trash count in a project's `volumes`, so a project holding only trash blocks its delete, the tenant totals unchanged (recommended); or trash doesn't count | Trash counts | D423 |
| 382 | S3 keys: not counted per project, as a key is the tenant's (recommended); or a key counts to its default project | Not per project | D423 |
| 383 | Freshness: a report may be 30 s old, accepted and noted as in glidex D89 (recommended); or a call to the cluster at delete time | Accepted | D423 |

## The on-device index's layout: measured (2026-11-27)

Proposed refinements to D43 (range keys, checksums out of the leaves,
the tree as the checkpoint, a buffer pool with swizzling, a persistent
free-space map, 64-bit addresses) were reviewed, and the first
measurements taken (02-benchmarks.md, 2026-11-27, `hyperstor-bench
layout`, and `hyperstor-bench lookup` and fio for M6 and M3). Settled
by the owner on 2026-11-28 as recommended: D408–D413, one a point.

| # | Point | Data so far | Recommendation |
|---|---|---|---|
| 368 | Leaf format: per-block entries (D43, point 99's a); range keys; range keys with packed leaves | Ranges + packed 1.1–2.6 GiB per TiB on every workload measured, 40–74% less than per-block (4.3); plain ranges reach 6.9 on fragmented VM disks | Ranges with packed leaves, after a trace check (MSR, Tencent) |
| 369 | Checksums: in the leaves; pages of their own (point 99's b); NVMe protection information where formatted (c); inline in packed entries and in pages of their own for ranges | With ranges, CRC pages are 1.11 of 1.1–2.6 GiB per TiB. A separate page costs 5% per read one at a time and halves the reads a saturated drive serves (2026-11-28, M3) | Inline in packed entries, pages of their own for ranges; (c) where drives support it (G40, M7) |
| 370 | Checkpoints as a copy-on-write tree over the log (D43, point 12) | Ranges + packed write −22% to +17% of today's paged checkpoints at 1.6–25% density, less when sparser | As D43, with ranges + packed |
| 371 | A buffer pool: a page table first, swizzling only if lookups show in profiles | Inner nodes at most 14 MiB per TiB. A page table costs 0.18–0.47 µs more per lookup than swizzled pointers, about 0.25–0.3% of a request's CPU (2026-11-28, M6) | Page table first |
| 372 | Free space at open: walked from the tree (today's rebuild); bitmap pages written at checkpoint; a tree of free extents | Open time not measured yet (M4) | Bitmap pages |
| 373 | 64-bit physical addresses in the same incompatible step | Range entries carry 64-bit already; packed leaves keep 32-bit offsets from a 64-bit base | Yes |

## The on-device index's open questions: measured (2026-11-28)

The questions 08-engine.md §7.6 left open, measured (02-benchmarks.md,
2026-11-28, `hyperstor-bench open`, `snapshots`, `metadata`, `kvcount`,
`slotted`). Settled 2026-11-28 as recommended: D415–D419.

| # | Point | Data | Recommendation |
|---|---|---|---|
| 374 | Snapshots: (a) version objects as built (D10, I115); (b) ranges shared between versions with reference counts (D44); (c) version objects and a derived head map per chunk (for each block, the version holding it; owns no blocks) | (a) is 4–30× smaller than (b) and needs no reference counts. Its reads probe versions newest first: a 4 KiB read costs 1.6–1.9× with 4 snapshots, 3–4× with 16, 10–16× with 64 in today's engine; 1–6 leaves on the device on average. (c) reads in one probe for the cost of (b)'s head alone | (c): drop reference counts from D44; build the head map when chains grow (from 4 snapshots per chunk) |
| 375 | Metadata: (a) the Bε-tree flavour from the start (D44); (b) one copy-on-write B+tree for both, a Bε-tree later where measured; (c) (b) with a larger log for metadata-heavy shards | The log costs 192 bytes per put. With 39 puts per leaf between checkpoints (1M keys, largest log), the B+tree adds 106 bytes per put. With fewer puts than leaves (100M keys), 3,477, and a Bε-tree 4–16× less, at one or two more levels per read. The pilot's metadata objects hold tens to thousands of entries, 660,000 at most once; 10M keys per PG means a key–value table of about 256 GB in a 256-PG pool | (b), with G15 on a real agent-memory load before the Bε-tree, and when a key–value table nears that size; (c) as the first lever |
| 376 | Open time in today's engine | Rebuilding the allocator takes 0.65 s at 4 GiB, 4 s at 16 and 21 s at 64 GiB of fragmented data, superlinear; tens of minutes for a 3.84 TB drive. Scanning a quarter of the log takes 8–13 s on an NVMe file, one synchronous read per header and record | Confirms D412. Before the on-device index: build the allocator in one pass from the used extents, sorted; read the log ahead in large reads |
| 377 | Protection information (G40, D409's c) | PM1733: 4096+8 and 4096+64, types 1–3, a 16-bit guard only (NVMe 1.3); PM983: none. Measured on a PM1733: the drive's own PI (PRACT) costs nothing; the kernel's costs 13% of saturated reads; 64 bytes of metadata per block cost 26% of saturated reads even without PI; 8 bytes cost nothing | Keep our CRC32C in the index (D409's a and b) everywhere; where a drive has a PI format, use 4096+8 with PRACT as a free extra check inside the drive, not in place of our checksums; don't keep CRC32C in 64-byte metadata |
| 378 | A node format ready for the Bε-tree (D44, point 375): (a) none, a later incompatible format step; (b) every node with a header (kind, level, version, flags), inner nodes slotted with room for a message buffer, messages coded as log records, a flavour per tree, a device feature bit set by the first buffered node; (c) (b), with fixed-size keys kept for block-map trees (a header flag) and slotted nodes only for metadata trees | Slotted inner nodes cost 12% per lookup (0.12–0.19 µs, about 0.1% of a read's CPU) and 0.1% of the index's space; leaves and writes unchanged. Metadata trees need variable-length keys even as plain B+trees | (c): block maps pay only a 16-byte header; reading buffered nodes is built only with the Bε-tree, behind the feature bit |

D408's sizes against real block traces still wait for the owner to
accept the SNIA trace license (MSR Cambridge, Tencent).

## Datasets, stage H1: `readonly` and buckets (2026-11-27)

`readonly` can't be enforced at the lease, because only read-write
leases exist, and the S3 gateway makes buckets without asking the map
service.

| # | Point | Answer | Result |
|---|---|---|---|
| 379 | How a read-only volume behaves: primaries refuse writes and it still attaches and reads (recommended); rw leases refused, so it can't be attached until read-only leases exist; or build read-only leases first | Primaries refuse writes | D420 |
| 380 | How the gateway learns names and properties: it asks the API at `CreateBucket`, and read-only buckets travel with the keys (recommended); or everything travels with the keys | Ask the API at `CreateBucket` | D421 |

## Datasets, stage H1: a name index (2026-11-28)

Names unique in a project (D387) were checked by reading every dataset,
so two creates at once could both take one.

| # | Point | Answer | Result |
|---|---|---|---|
| 384 | Where the index lives: a key-value table claimed by one-row batches, from any member (recommended); rows in Raft through the leader; a lock on the leader around today's scan | A key-value table | D424 |

## Key–value transactions, HS11b (2026-11-28)

What 08-engine.md §7.5 (D35) left open before 32-kv-transactions.md
could be drafted. Asked with options; the recommendations were taken.

| # | Point | Answer | Result |
|---|---|---|---|
| 385 | Isolation: snapshot isolation with locks on keys a transaction read (recommended); serializable everywhere; snapshot isolation only | Snapshot isolation + locks on reads | D425 |
| 386 | Which tables: transactional or not per table, at creation (recommended); every table | Per table | D426 |
| 387 | Commit across ranges: two phases now, async commit later if measured (recommended); async commit from the start | Two phases now | D427 |
| 388 | Timestamps: the leader's oracle, as D35 (recommended); hybrid logical clocks | The leader's oracle | D428 |
| 389 | D429–D432, taken while drafting 32-kv-transactions.md (2026-12-02): settle as written (recommended); change any | Settled as written | D429–D432 |

## Key–value transactions, K1 (2026-12-02)

Found while building K1: a one-operation commit takes its timestamp `c`
before its operation lands, so a reader at `s > c` in between misses it.
Asked with options.

| # | Point | Answer | Result |
|---|---|---|---|
| 390 | One-range commits: the range's primary tracks reads' timestamps and a commit asserts none at or after its own (recommended); two phases for every transaction; discuss first | The primary tracks reads | D446 |

## The on-device index: where a range's checksums live (2026-12-03)

After the pilot's first NVMe conversion, digests from the checksum table
(D434) stalled backfill (I490, I491). Options benchmarked on the same
drive as 2026-12-02 (02-benchmarks.md, 2026-12-03; I492): A, keep the
table and size the cache to it (up to 3.6 GB for a full 3.84 TB drive);
B, keep each range's checksums in its leaf.

| # | Point | Answer | Result |
|---|---|---|---|
| 391 | A or B: B (recommended) — with the index eight times its cache, a tenth of the pages for digests, 2.5× the 1 MiB reads and up to 2.2× the batched small writes; even with the index cached, digests 1.5× faster; A keeps the format and spends RAM | B | D449; D450 and D451 drafted for review |

## The on-device index: checksums of child pages (2026-12-03)

Asked after reviewing read-time verification and scrub: should the
index's pages form a Merkle tree, as ZFS's do? Options compared: A,
each link to an index page carries the page's checksum (the index
checks itself); B, a digest tree per PG for scrub and recovery (no new
integrity, faster comparisons; waits on G21); C, a cryptographic tree
over the data (tamper evidence; 8× the checksum bytes, slower hashing,
and every write updating hashes up to the root).

| # | Point | Answer | Result |
|---|---|---|---|
| 392 | A (recommended), B or C: A closes the one gap pages' own checksums leave, an older page of the same shard where a newer write was lost, for 4 bytes a link and no extra I/O; B only speeds comparisons; C costs index cache and write throughput for a threat we don't plan for | A; and hold D451's L3, the pilot's conversion to format 5, so its devices convert once, to 6 | D452; I520 |

## The on-device index: what deep scrub does with a damaged page (2026-12-04)

Asked after format 6 was built (I520): deep scrub failed the shard for
any index page it found damaged or stale, even one the node still held
in its page cache as the tree names it.

| # | Point | Answer | Result |
|---|---|---|---|
| 393 | Write the page back from the cache where it is cached, and fail the shard only without a copy; or always fail the shard (as built first) | Write it back | D453 |

## Quantum-safe keys: the TLS key exchange (2026-12-05)

Asked whether the cluster's keys are quantum safe. As built,
certificates are ECDSA P-256 and every TLS handshake agrees its keys by
X25519 or a NIST curve on rustls' `ring` provider: none is safe from a
quantum computer, and key exchange matters now, since recorded traffic
can be decrypted later. Symmetric keys (AES-256-GCM, ChaCha20-Poly1305,
HMAC-SHA256) are. rustls 0.23.48 offers hybrid X25519 + ML-KEM-768
only on aws-lc-rs, which every binary already links; rcgen 0.14.11 and
rustls-webpki 0.103.17 also make and verify ML-DSA certificates there.

| # | Point | Answer | Result |
|---|---|---|---|
| 394 | Move TLS to the aws-lc-rs provider for hybrid ML-KEM key exchange now (recommended), and ML-DSA certificates later with a new root once their identifiers are final; or keep `ring` | aws-lc-rs now; ML-DSA later | D458 |

## A flapping node and its PGs (2026-12-07)

From #419's third follow-up: a node up but barely running flapped for
hours, and each time it caught up it led its PGs again, so clients
waited on it. Options: A, a flapping node leads no PG another copy can
(recommended); B, hold a flapping node down longer; C, count its time
down toward down-out; D, leave it to operators.

| # | Point | Answer | Result |
|---|---|---|---|
| 395 | A (recommended): no data moves, it undoes itself, clients go to a healthy primary at once; B keeps its PGs short of a copy throughout; C copies a whole node's data for a stall that may end by itself; D left #419's VMs held for hours | A | D459 |

## The on-device index: bounding a checkpoint's hold on the reactor (2026-12-07)

Asked after the pilot's format-6 conversions: a commit that starts a
checkpoint on a device with the on-device index sealed and copied every
dirty page in one reactor poll, 542 ms on prism2. Options: A, staging
buffers used again and a fixed cap of about 8,192 dirty pages a tree;
B, staging buffers used again and the checkpoint's pages sealed and
copied in slices across rounds; C, staging buffers only.

| # | Point | Answer | Result |
|---|---|---|---|
| 396 | A (recommended): checkpoints of tens of ms, protocol unchanged, more frequent checkpoints under heavy writes; B: same checkpoints as now, every round bounded, crash-critical changes and format 6's checksums sealed in slices; C: 6× cheaper, unbounded | A, after the format-6 conversions | D460 |

## Reading the on-device index off the reactor (2026-12-07)

Asked after the pilot's format-6 conversions (I530, I531): a page the
index's cache doesn't hold is read in the reactor's own call, one at a
time. The owner asked for the trade-offs between prefetching and
resumable operations before deciding (33-index-io.md §36, hyperstor#571).

| # | Point | Answer | Result |
|---|---|---|---|
| 397 | A, prefetch then run (prediction, batched reads, a counted fallback, no tree rewrite); B1, restart a call on a miss (exact for read-only calls, commits need planning in two phases); B2, an async engine (complete, rewrites the trees and makes calls interleave); or the hybrid (recommended): B1 for read-only calls, A for commits | the hybrid | D462 |
| 399 | Commits: prefetch each list's leaves (recommended), plan in two phases, or leave them synchronous; and allocation's bitmap pages: a counted fallback, predicted from the allocator, or kept cached (recommended) | prefetch; bitmap kept cached | D463 |
| 400 | Pages read ahead: pinned up to a cap (recommended) or not; walks' read-ahead fixed and tunable (recommended), adaptive, or none; index reads on the reactor's ring with a cap per walk (recommended) or a ring or priority of their own; counters and a benchmark first (recommended) or build at once | as recommended | D464 |

## Where `.meta` places (2026-12-07)

The owner asked how `.meta`'s size is worked out and where it lives:
06-metadata.md §4.2 said three copies on the fastest device class, the
code (I73) every non-hard-disk device with copies following the hosts.
Options: NVMe only, or the fastest kind spanning enough hosts; every
flash device (as built, recommended); only the map service's hosts;
and whether operators may narrow its classes or devices.

| # | Point | Answer | Result |
|---|---|---|---|
| 401 | Every flash device on every host, copies min(3, nodes) (as built, recommended); NVMe only (may leave fewer hosts than copies); the map service's hosts only (no host to recover to with three members, load on few hosts); and an operator's narrowing of its classes or devices, now or later | As built; the spec follows the code; no narrowing for now | D465 |

## The on-device index: formats 3 to 5 once format 6 exists (2026-12-07)

Asked after the pilot's last format-4 devices were converted: can the
earlier layouts be deprecated, and does format 6 always supersede them?
Format 6 is as fast or faster wherever measured except with a 1 MiB
cache (4 KiB reads) and a single 4 KiB write (about even), and adds
checksums in every link and deep scrub of the index.

| # | Point | Answer | Result |
|---|---|---|---|
| 398 | 1, deprecate: no new devices on them, a warning when one opens, docs (recommended now); 2, open them only to convert, converting on start; 3, remove them after a release that converts (recommended after v0.0.9) | 1 | D461 |

## Key–value transactions, K2 (2026-12-07)

Before building K2: how to check its histories under faults. Asked with
pros and cons: the timestamp model (K1's checker, with outcomes unknown
to their clients read from the primary afterwards); a black-box,
Elle-style check of list-append histories; or both. Asked too how format
6 bears on it: not on the checker, which sees only the transaction API,
but on the devices the test runs on.

| # | Point | Answer | Result |
|---|---|---|---|
| 402 | The timestamp model, run on both index layouts (recommended); Elle-style black-box; both | The timestamp model | D466 |

## hsfs H2, the POSIX core (2026-12-08)

Before building H2 (29-hsfs.md §32.10), with HS11b's transactions in.
Asked with pros and cons: how to split it into pull requests; how
clients reach the metadata servers; where those run; how the FUSE mount
is built. Then, while drafting H2a: whether each change to a directory's
entries rewrites the directory's inode, which is what makes `rmdir` and
a create in it conflict, at the cost of serialising changes to one
directory.

| # | Point | Answer | Result |
|---|---|---|---|
| 403 | Metadata first, H2a–H2e (recommended); a thin slice through every layer first; the data path first | Metadata first | D467 |
| 404 | `hyperstor-rpc` message kinds with the data path's mutual TLS (recommended); Connect/gRPC | `hyperstor-rpc` | D468 |
| 405 | Its own binary (recommended); inside `hyperstord`; inside the map service's members | Its own binary | D469 |
| 406 | Our own FUSE code, `/dev/fuse` and io_uring chosen at mount (recommended); io_uring only; the `fuser` crate | io_uring only | D470 |
| 407 | Strict: every entry change rewrites the parent's inode (recommended); a `hyperstor-kv` assertion that a key or range is unchanged, first; coarse times, no guard | Strict | D471 |

## hsfs H2b, the metadata servers (2026-12-09)

After H2a, from its open points (01-implementation-notes.md I541): where
filesystems' tables live and how a dataset names its table, and what a
server does with a commit whose outcome it lost. Then, before building
H2b: how a filesystem is made, and how clients find the servers.

| # | Point | Answer | Result |
|---|---|---|---|
| 408 | A store of their own (store 3), each table `fs/<id>` by a random 128-bit id the name index records (recommended); beside S3's buckets in store 1; one store per filesystem; tables by name | Store 3, by id | D472 |
| 409 | The server settles it with `Store::outcome` before answering (recommended); answer `EIO`; retry the operation | Settle it | D473 |
| 410 | The map service, through the cluster API (recommended); a metadata server, the API forwarding; tests only until the mount | The map service | D474 |
| 411 | Servers heartbeat to the map service, which lists the live ones in the cluster map (recommended); a registry in `hyperstor-kv`; addresses at mount | The cluster map | D475 |
| 412 | (2026-12-10) What certificate the server runs with: a new `fsmeta` role, its own join tokens, allowed the sealing keys, blocklisting, heartbeats and the key–value store (recommended); a storage node's certificate on storage hosts | A role of its own | D476 |
| 413 | (2026-12-10) A storage host given `--s3 --fsmeta` with one join token: keep one token per identity and a second run (recommended); a second token option; tokens for several identities | One token per identity | D478 |
| 414 | (2026-12-10) The metadata table in a pool that requires capabilities, where nodes serve no role an exemption: nodes serve `fsmeta` certificates the store's objects and index pools require capabilities (recommended); the server seals itself capabilities for its store; refuse such index pools | The `fsmeta` exemption | D479 |
| 415 | (2026-12-10) Two mounts of one filesystem on one client share a capability: the client counts its mounts and shows the strongest (recommended); nodes keep several per lineage; one mount per client | Count in the client | D480 |
| 416 | (2026-12-10) Where a filesystem's metadata goes, now that `.meta` can't require capabilities: an index pool chosen at creation, named or inherited (recommended); the data pool; the exemption only, tables kept in `.meta` | Chosen at creation | D481 |
| 417 | (2026-12-11) File chunks' on-disk names, so nodes can place them in stripe groups from the name: the layout (W, chunk size) in the name (recommended); the client's segment and slot in the name; no stripe groups | Layout in the name | D482 |
| 418 | (2026-12-11) How primaries learn of truncates (G65): a fence per PG of each cut segment, bounded by a high-water mark in the inode (recommended); a tombstone per chunk; versions checked at read time | Fences per PG | D483 |

## hsfs H2d, the FUSE mount (2026-12-13)

Before building H2d (#631). FG2's first answer: Ubuntu's Linux 7.0 has
FUSE over io_uring, with the `fuse` module's `enable_uring` off.

| # | Question and options | Choice | Decision |
|---|---|---|---|
| 419 | (2026-12-13) FUSE over io_uring ships off and D470 allows no other path: Hyperstor turns it on, the installer for boots and the mount helper at once (recommended); the operator does, told by the error; revisit D470 and read `/dev/fuse` when it is off | Hyperstor turns it on | D484 |
| 420 | (2026-12-13) Who mounts: root only, `allow_other`, permissions checked at the server with each request's caller (recommended); users too, through `fusermount3` | Root only | D485 |
| 421 | (2026-12-13) An fstab line tried before the cluster serves (G64): the helper retries for a bounded time, `retry=` (recommended); document systemd ordering only; leave it to `nofail` | Retry, bounded | D486 |
| 422 | (2026-12-14) How glidex attaches a filesystem to a VM (H2e): a mount and a socket per VM, named by glidex (recommended); one mount and socket per filesystem on a host, shared by its VMs | A mount per VM | D487 |
| 423 | (2026-12-14) What a virtio-fs mount does when `hyperstor-vhost` restarts: keeps serving, handles opened again from what they carry (recommended); ends, and the guest remounts | Keeps serving | D488 |
| 424 | (2026-12-14) Whose ids reach the metadata server from a guest: the guest's as they are (recommended); root squashed unless allowed | As they are | D489 |
| 425 | (2026-12-14) A guest user refused where only a supplementary group lets them in, found by G78 (FUSE requests carry only the main uid and gid): the server trusts the guest kernel's check for mounts made for VMs, ids still owning what is made (recommended); keep the server's check, and document that only the main group counts in VMs | Trust the guest's check | D490 |
| 426 | (2026-12-15) Whether to build zero detection at the primary (34-dedup.md §37.4 A) now, before the pilot's measurements: now (recommended), or after them | Now | D491 |
| 427 | (2026-12-15) Whether dedup may span tenants, given the side channel: no, one tenant at most (proposed); or by explicit grant | A tenant by default; wider by an explicit grant or for tenants of one realm that turns it on | D492 |
| 428 | (2026-12-15) After A, which next on the pilot's numbers (tenant 31% at 64K, LZ4 0.58–0.68): E first (recommended), D first, both E then D, or neither | D first | D493 |
| 429 | (2026-12-15) How a shared content unit is freed: a sweep with no counts (recommended), counts with intents, or counts repaired by a sweep; asked again which suits high-performance storage | Sweep, no counts | D494 |
| 430 | (2026-12-15) Which data the dedup pass turns into references: cold data (recommended), snapshots only, or everything | Cold data | D495 |
| 431 | (2026-12-15) Dedup unit: 64 KiB (recommended; 31% on the pilot), 16 KiB (38%) or 4 KiB (44%) | 64 KiB | D496 |
| 432 | (2026-12-15) Who is charged for a shared unit: logical usage with savings shown apart (recommended), split among referrers, or the first holder | Logical, savings shown apart | D497 |
| 433 | (2026-12-15) How a blocked advisory lock waits (F7), the metadata servers keeping no state: the client retries with backoff, woken by its own unlocks, cancelled by a signal (recommended); the server keeps waiters and calls clients back | The client retries | D498 |
| 434 | (2026-12-15) A VM's locks when `hyperstor-vhost` restarts: the next process resumes the mount's session, the old client blocklisted first (recommended); the locks are lost, unknown to the guest | Resume the session | D499 |
| 435 | (2026-12-15) Deadlock detection for `fcntl` locks (`EDEADLK`): none for now, as NFS (recommended); detect, with a wait-for record per blocked lock | None for now | D500 |
| 436 | (2026-12-15) What a lock costs: a metadata call each (recommended), measured before anything else; locks kept at the client and given back when another asks | A call each | D501 |
| 437 | (2026-12-15) G79 found a guest process waiting for a lock can't be interrupted or killed (virtio-fs drops `INTERRUPT`): keep waiting locks and document it (recommended); refuse waiting locks in VMs, as virtiofsd does | Keep waiting locks | D502 |
| 438 | (2026-12-16) How long a head chunk goes unwritten before dedup takes it: 24 h settable per pool (recommended), 24 h fixed, 7 days, or 1 h | 24 h, per pool | D503 |
| 439 | (2026-12-16) How many sweeps must miss a content object before it is freed: two (recommended), one, or two then one | Two | D504 |
| 440 | (2026-12-16) How reads reach a deduplicated unit: through the primary first, redirect later (recommended); the client reads the content object, caching references; or the primary only | Client redirect | D505 |
| 441 | (2026-12-16) When dedup supports erasure-coded pools: replicated first (recommended), replicated only, or both from the start | Replicated first | D506 |
| 442 | (2026-12-15) Which fallocate(2) modes hsfs mounts answer, a punched hole fenced per D483 in each: punch, zero range and plain fallocate that only grows the size, keeping no space (recommended); punch and zero only, plain fallocate refused; punch only | Punch, zero, grow | D507 |
| 443 | (2026-12-16) When a filesystem snapshot is taken with files open for writing on several hosts: crash-consistent, every session switched to the new epoch and acknowledged (recommended); close-to-open only, open files' in-flight writes on either side | Crash-consistent | D508 |
| 444 | (2026-12-16) How a clone gets its metadata (D366 promised constant time): copied from the snapshot in the background, a long operation, data shared (recommended); an overlay on the origin's table read at the snapshot's timestamp, constant time | Copy in background | D509 |
| 445 | (2026-12-16) How a filesystem's snapshots are read: mounting `name@snap` read-only first, `.snapshot/` later in H3 (recommended); both now | Mount name@snap first | D510 |
| 446 | (2026-12-16) What rollback in place does to mounted hosts and VMs: refused while mounted unless `--force` ends the sessions (recommended); sessions always ended; live, clients keep going and see the rolled-back tree, vanished open files `ESTALE` | Live rollback | D511 |

## Key–value transactions, K3: old versions (2026-12-17)

What D430 left open for stage K3 (#680), asked with options before code.

| # | Point | Answer | Result |
|---|---|---|---|
| 447 | How a range's primary learns the safe point: ask the leader (recommended); carry it in the map; compute it from its own clock | Ask the leader | D512 |
| 448 | Holds on timestamps: a named table with the cluster API and `hsctl kv holds` (recommended); the table and calls only; defer to H3 | The table, the calls and `hsctl kv holds` | D513 |
| 449 | A read below the safe point: refused as too old (recommended); served as found | Refused | D514 |
| 450 | Locks older than the safe point: collection resolves them (recommended); left to readers | Collection resolves them | D515 |
| 451 | Locks of a transaction across ranges vs. its primary's commit record: two points, resolved locks reported per PG before versions go (recommended); the primary's version keeps its other keys (a format change); a one-hour lag (no guarantee) | Two points, with reports | D516 |
| 452 | I596's points: the mark's 5-sweep lag, reports riding on `SafePoint`, hold names, `KvHold` open to clients, G74 on the pilot. Hold names: reserved prefixes, `op/` for operators (recommended), or unchecked | Prefixes; the 5-sweep lag and reports on `SafePoint` kept as built; G74 on the pilot after deploy | D517 |
| 453 | `KvHold` open to any client: a warning for holds older than a day now, restriction to metadata servers later with `FsFloor` and `Blocklist` (recommended); restrict now | Warning now, restriction later | D518 |

## hsfs H3, part 1b: deleting snapshots (2026-12-18)

What deleting a filesystem's snapshot looks like to operators (#667),
asked with options before code.

| # | Point | Answer | Result |
|---|---|---|---|
| 454 | How a snapshot's deletion is spelled: `snapshot-destroy FS@NAME` (recommended; `destroy FS@NAME` would clash with `FS@ID`, a filesystem by its id); `destroy` with `--snapshot` | `snapshot-destroy` | D519 |
| 455 | Whether a deletion returns at once, the metadata servers freeing its data in the background (recommended), or waits until every chunk is freed | At once | D519 |
| 456 | A snapshot mounted when deleted: allowed, its mounts go stale (recommended); refused while mounted | Allowed, mounts go stale | D519 |
| 457 | D520, how a deleted snapshot's data is freed: by the metadata servers, one deletion per filesystem at a time, a session's time after the delete (recommended); a longer grace; several deletions at once | As built | D520 |
| 458 | D521, the cut floor: cuts remove versions from one past the newest snapshot kept once the newest is deleted (recommended); always from the head epoch | As built | D521 |
| 459 | D522, which versions are freed: dropped when nobody shows them, else merged without copying except across a mask (recommended); also copy what a mask separates | As built | D522 |
| 460 | I603's untrimmed masks (up to 1024 a file): later, tracked (recommended); trimmed by deletion now | Later, #688 | I603 |

## hsfs H3, part 2: live rollback (2026-12-19)

How a live rollback behaves for mounts and callers (#667), asked with
options before code.

| # | Point | Answer | Result |
|---|---|---|---|
| 461 | Mounts while the metadata is rewritten: pause until it ends (recommended); see a tree half rolled back; end their sessions | Pause | D524 |
| 462 | A rollback to a snapshot with newer ones: refused, naming them (recommended); delete them as part of it | Refused | D525 |
| 463 | Reads of a mount that hasn't learned of the rollback: refused by storage nodes under the write floor, which needs protocol 22 everywhere (recommended); served stale until its next renewal | Fenced at nodes | D526 |
| 464 | The call: waits until the rollback ends, done by the metadata servers (recommended); answers at once with an operation to watch | Waits | D525 |

## Dedup: encrypted pools (2026-12-18)

How erasure by key works in an encrypted pool with dedup on (#679),
asked with options before code.

| # | Point | Answer | Result |
|---|---|---|---|
| 465 | (2026-12-18) Encrypted pools with dedup on: content objects under the domain's key, so deleting a volume's key no longer erases the units it shares at once (they go with the sweep), a tenant's key still erases everything. As proposed, plus a purge reported erased only after the sweep and a per-volume `dedup=off` noted for DD3 (recommended); as proposed only; per-volume opt-out in the design now; leave open | As proposed, plus both | D527 |

## hsfs H3, part 3: clones (2026-12-19)

What filesystem clones allow (#667), asked with options before code.

| # | Point | Answer | Result |
|---|---|---|---|
| 466 | Scope: clones now, promote in a later part (recommended); both together | Clones now | D528 |
| 467 | Where a clone goes: any project of the origin's tenant (recommended); the origin's project only; any tenant | Any project of the tenant | D528 |
| 468 | Deleting a snapshot or destroying a filesystem that clones read through: refused, naming them (recommended); allowed, the data kept for the clones | Refused | D528 |
| 469 | Clones of clones: allowed, reads chain through (recommended); not until promote or flatten | Allowed | D528 |

## hsfs H3, part 4: promote (2026-12-19)

What makes a clone stand alone (#667), asked with options before code.

| # | Point | Answer | Result |
|---|---|---|---|
| 470 | What promote does: flatten, copying what the clone reads through (recommended); a ZFS-style swap; flatten now, swap later | Flatten | D532 |
| 471 | Its name: `flatten` (recommended); `promote` | `flatten` | D532 |
| 472 | While mounted: live (recommended); unmounted only | Live | D532 |
| 473 | Where: its own pull request after the clones' (recommended); in the clones' | Its own | D532 |

## Dedup DD2: what a sweep covers (2026-12-20)

D494 said a sweep per dedup domain; building it, the owner was asked
with options before code.

| # | Point | Answer | Result |
|---|---|---|---|
| 474 | A sweep per pool, marking every domain's content in one scan of each PG (recommended); a sweep per domain, as D494 said, each scanning every PG | Per pool | D536 |

## A format cut short (#700) (2026-12-20)

A node killed during its device's first format never started again;
the owner was asked with options before code.

| # | Point | Answer | Result |
|---|---|---|---|
| 475 | A marker written before the shards, read as not formatted, and the installer not restarting a unit it just started (recommended); the marker only; formatting again when the shards look fresh; the installer only | Marker and installer | D541 |

## ublk through outages (#701, part 3) (2026-12-20)

A ~100 s map service outage gave clients' ublk devices `EIO`; the owner
was asked with options before code.

| # | Point | Answer | Result |
|---|---|---|---|
| 476 | `hyperstor-ublk` holds requests through outages as `hyperstor-vhost` does, with `--hold-outage`; a shorter default than vhost's hour (300 s suggested), since a process waiting on a host block device sleeps uninterruptibly | As suggested, 300 s | D542 |

## Slow devices (#701, part 1) (2026-12-20)

A storage-wide slowdown failed 5 of 12 devices by the slow-read rule;
the owner was asked with options before code.

| # | Point | Answer | Result |
|---|---|---|---|
| 477 | A slow device is reported to the leader, which fails it only when it is an outlier, and none while most devices are slow (recommended); the node decides from its own devices only | The leader decides | D543 |

## Map service elections (#701, part 2) (2026-12-20)

A ~100 s map service outage on slow storage; the owner asked whether the
latest openraft helps, then chose.

| # | Point | Answer | Result |
|---|---|---|---|
| 478 | openraft 0.10.2 in glidex-commons (late votes counted), an election back-off in hyperstor-meta and a moderate heartbeat change; or the back-off alone on 0.9 | All three | D544 |

## Discards at every start (#709) (2026-12-21)

Every `hyperstord` start discarded each device's whole free space (D275's
discard after a crash, and every start looked like one); the owner was
asked with options before code.

| # | Point | Answer | Result |
|---|---|---|---|
| 479 | Drop the start's full discard and add `hsctl device trim` for space freed while discards were off or lost (recommended); remember in the checkpoint whether the discard queue was empty, so the full discard runs only after a crash or a run with discards off; keep it, paced | Remember in the checkpoint | D545 |

## Dedup passes' pace (#708) (2026-12-21)

A test cluster showed passes re-reading every cold chunk every few
seconds; the owner was asked with options before code.

| # | Point | Answer | Result |
|---|---|---|---|
| 480 | Rounds and a rate per pool: a chunk read again unchanged once a round (default 24 h), at a rate a device (default 64 MiB/s) (recommended); a rate only, still reading constantly; rounds, a rate and the design's `convert`, so a first sighting converts without waiting a round | Rounds, a rate and `convert` | D546 |

## The web UI's Filesystems page (#714) (2026-12-21)

hsfs had no page in the web UI; the owner asked for one, then was asked
with options before the design:

| # | Point | Answer | Result |
|---|---|---|---|
| 481 | A Filesystems page of its own, as the Volumes page (recommended); or one Datasets page for volumes, filesystems and buckets, as `hsfs list` | Its own page | D547 |
| 482 | No usage on the first page, added with usage over children (#713) (recommended); or a usage API first | No usage yet | D548 |
| 483 | Show the commands to mount it, `hsfs mount` and fstab lines (recommended); or nothing | Show the commands | D549 |
| 484 | Rollback (and destroying with children) confirmed by typing the name (recommended); or a plain confirm, as the Volumes page's | Typed name | D550 |

## hsfs H3's follow-ups (#713) (2026-12-22)

Four of #713's follow-ups needed the owner's choice first; each was asked
with options and a recommendation:

| # | Point | Answer | Result |
|---|---|---|---|
| 485 | VMs see children as submounts of one virtio-fs device (recommended); or one device per child; or not for now | Submounts in one device | D551 |
| 486 | Usage designed first, with quotas, as its own work (recommended); or summed on read now; or left with quotas | Design first | D552 |
| 487 | Children refused below a filesystem in no project (recommended); or names claimed in project 0; or the gap documented | Refuse children there | D553 |
| 488 | Mounting children tested in a VM (recommended); or on hs-dev with setup; or skipped | In a VM test | D554 |

## Dedup accounting and undo (DD3) (2026-12-22)

DD3's accounting and `undo` were designed in §37.10.5 and §37.10.7; the
owner was asked what was left open before code.

| # | Point | Answer | Result |
|---|---|---|---|
| 489 | Where *saved by dedup* shows: `hsctl status` and `hsctl pools`, per pool (recommended); also per domain (tenant); also as a metric | Per pool, in `status` and `pools` | D555 (amends D497) |
| 490 | Sweeps on a pool with dedup off: while it still holds content objects, so space comes back after an undo or as volumes go (recommended); only after an undo | While content remains | D555 |
| 491 | What `undo` covers: a whole pool, refused while dedup is on (recommended); a pool or one volume | A whole pool | D555 |
| 492 | When an undo fills the pool: stop at nearfull, say what is left, start again later (recommended); stop at backfillfull; pause and go on by itself | Stop at nearfull | D555 |

## hsfs usage and quotas (#724) (2026-12-22)

D552 called for usage designed first, with quotas in mind. The owner
was asked four questions before the spec section (29-hsfs.md §32.12)
was written. D560 and D561 were drafted after, open for review.

| # | Point | Answer | Result |
|---|---|---|---|
| 493 | Where a filesystem's bytes come from: the primaries' 30 s walk extended to file chunks, head and snapshot-only apart (recommended); counters in the metadata's transactions; both | The walk | D556 |
| 494 | Whether files are counted: exactly per kv range, shown, no limit yet (recommended); counted and limited by `filequota`; not counted | Counted, no limit yet | D557 |
| 495 | How `quota` and `refquota` are enforced: by the metadata servers from the latest counts, refusing growth with `EDQUOT` (recommended); exactly, by grants of bytes; shown only | From the latest counts | D558 |
| 496 | Usage and quotas per user and group: later, the counts leaving room (recommended); in this design; not planned | Later, with room left | D559 |

## Connections kept bare from `off` (2026-12-22)

Found while fixing #659: after `off` → `allow`, service connections kept
bare were refused by pools that require capabilities. The owner was asked
with options before code.

| # | Point | Answer | Result |
|---|---|---|---|
| 497 | Callers make kept bare connections again once the mode isn't `off` (recommended), with or without refusing capabilities while the mode is `off`; or a retry after a refusal; or an operator step | The first, without the refusal | D562 |

## Dedup's follow-ups and the rest of DD3 (2026-12-22)

Asked with options and a recommendation after #719:

| # | Point | Answer | Result |
|---|---|---|---|
| 498 | Candidates: kept two rounds of their pool plus a margin (recommended); refreshed without reads from a hash kept with the round; left as is | Two rounds | D563 |
| 499 | The web UI: shows and manages dedup, with `undo` behind a typed name (recommended); shows only; none for now | Show and manage | D564 |
| 500 | DD3's measurement: on a glidex-dev test cluster on `main` first, then apex decided apart (recommended); roll `main` to apex with dedup on one test pool; later | Test cluster first | Plan (no decision) |

## hsfs usage, building part 1 (2026-12-22)

Building it, the walk was found unable to see the ranges a
cut hides (they are the inode's masks, not the fences'), the design's
open point. The owner was asked:

| # | Point | Answer | Result |
|---|---|---|---|
| 501 | Blocks a cut hides that a snapshot keeps: fences record their cuts and the walk reads them (recommended); counted as `referenced` until the snapshot goes; decided later | Fences record cuts | D565 |
| 502 | The order of the build: bytes, then files, then limits, a PR each (recommended); files first | Bytes, files, limits | #724 |

## Dedup's measurement findings (2026-12-23)

The DD3 measurement on a glidex-dev test cluster (point 500) found a
pass going on after `--dedup off`, and rates too high for the cluster's
write cap. The owner was asked:

| # | Point | Answer | Result |
|---|---|---|---|
| 503 | The pass that goes on after `--dedup off`: file and fix, so a pass stops within a chunk; the rate floor: lower from 8 to 1 MiB/s a device (both recommended) | File and fix; lower the floor | #736, D566 |
| 504 | `undo`'s rate, fixed at 64 MiB/s a device since undo needs dedup off: `--rate` on `undo`, kept in the operation (recommended); keep the pool's last rate in the map; the floor only | `--rate` on undo | D566 |
| 505 | The next measurement: after 503 and 504, on disks that don't share apex's (recommended); again on the same disks with a cap measured on the host; stop | Other disks, after the fixes | Plan (no decision) |
| 506 | The rerun on the host's capped disk (GitOps' cap, about 48 MiB/s): `undo --rate 1` still hit the cap (#743). How to throttle: a pool-wide budget of writes, copies counted, now, with latency-based back-off for all background work as its own issue (recommended); budget and back-off now; fewer devices at once | Pool-wide budget now | D567 |
| 507 | The undo couldn't be cancelled for about 40 s while the map service changed leaders (#744): short batches as leases, so nodes write only while a leader asks, and a new leader resumes only after leading a while (recommended); the same plus a direct stop to the nodes | Short batches as leases | D567 |
| 508 | The sweep's bursts (#745): pace a sweep's marks and frees at the pool's `--dedup-rate` a device, copies counted, leaving a pool-wide budget to #746's governor (recommended); a pool-wide budget for sweeps now, as undo has (D567) | A device's rate | D568 |

## hsfs usage, building part 3 (2026-12-23)

Building the limits (D558, D561), how `df`'s numbers reach mounts was
open. The owner was asked:

| # | Point | Answer | Result |
|---|---|---|---|
| 509 | What `df` shows in a mount (the filesystem's `referenced`, the room its limits and the pool leave, its inodes): with metadata servers' heartbeats' answers, sent when they change, and mounts ask their server (recommended); mounts ask the leader; in the map every 30 s | Heartbeat replies | D569 |
| 510 | A pool with dedup off still holding content objects is swept at the default 64 MiB/s a device, its rate dropped with its settings (#754): keep its last `--dedup-rate` in the map, settable with dedup off (recommended); a fixed 1 MiB/s while off; the undo's budget while one runs | Keep the last rate | D570 |
| 511 | A dedup pass reads every chunk version's revision at every pass (~180k index pages a pass on a 3.5 TiB device, #763): read only those that could be due, a head seen within cold-after or a version passed this round skipped, so a rewrite can wait up to twice cold-after or a round (recommended); keep reading every revision, paced through the ring; note writes in the write path | Skip until due | D572 |
| 512 | D571's details: one sweep per ask, none queued while one runs, refused for `.meta` and an off pool with nothing to sweep, the daily clock counted from the last sweep's end; freeing after an undo takes two asks: keep one sweep per ask (recommended); add `--twice`, the leader starting the second when the first completes | Keep one per ask | D571 |
| 513 | I646's points: the sweep's scan stays one call per PG, once a sweep (batching it needs a way to see an `Absorb` between batches); a converted version isn't read again for its new revision; dedup's index reads counted as `dedup`: accept all three, the scan revisited only if holds name it after the roll (recommended); batch the sweep's scan before dedup goes on again on apex | Accept all three | I646 |
| 514 | Latency back-off for background I/O (#746): which work a per-device governor slows: dedup, sweeps and undo (recommended); also deep scrub; everything, backfill included, with a floor | Also deep scrub | D573 |
| 515 | What latency it reacts to: the device's own baseline, p99 over a multiple of its quiet median (recommended); a set target per pool; the baseline with a per-pool override | Device's own baseline | D574 |
| 516 | How the rate moves: halve over target, grow 10% a window under it (recommended); proportional to target over measured, smoothed | Proportional | D575 |
| 517 | The sweep's one-call scan of a PG can hold its reactor in proportion to the PG while a sweep runs (#770, after point 513): scan in slices and start again if a per-PG count of references added or moved changed (recommended); mark what moves while a sweep runs (a write barrier); leave it one call | Rescan if references moved | D576 |

## RoCE on an untagged network, and HS6's open points (2026-12-28)

From RoCE on the apex hosts (#678's comments of 2026-12-23), glidex's
RoCE uplinks (glidex#975, glidex spec/09-networking.md §8.7), #771, and
the points left open in #678 (2026-12-19) and #682. The owner took the
recommendations:

| # | Point | Answer | Result |
|---|---|---|---|
| 518 | Under glidex §8.7 the host address has no RoCE GID and the RoCE address takes RDMA only, but a session takes the GID of its TCP connection's address: choose the GID in the network's subnet, TCP on the host address, no protocol change (recommended); a RoCE address per endpoint in the map; a separate RoCE subnet per network | GID in the subnet | D577 |
| 519 | RoCE addresses carry RDMA only, TCP on the main addresses (recommended); allow TCP to them | RDMA only | D578 |
| 520 | A RoCE network's DSCP maps to a lossless priority, values from the network team, DSCP trust on untagged networks (recommended) | Yes | D579 |
| 521 | #678 point 1, RoCE networks on a VLAN: RoCE ports from the GID table and TCP endpoints from any host address in the subnet (recommended); VLAN addresses in `glidex-topology`; in the installer for the checks only | GID table, any address | D580 |
| 522 | #682 point 2: the path MTU in `StartRdma`, the smaller used, a new protocol version (recommended); leave it | Add it | D581 |
| 523 | #682 point 4: `SetNetwork` refuses `ib`/`roce` until every storage node reads them (recommended); no check | Refuse | D582 |
| 524 | #678 point 2: InfiniBand fabrics sharing a prefix: a port with no role hyperstor may use carries no network for the checks (recommended); a network names its fabric (partition key) | By role | D583 |
| 525 | #678 point 3: NCCL counts as used when `/etc/nccl.conf` exists or an `NCCL_` variable is set, then an unset level is 0 (recommended); say nothing | Yes | D584 |
| 526 | #682 point 1: no `bulk` class in HS6, designed only if bare metal shows backfill slowing client I/O (recommended); a second session for backfill now | Leave it out | D585 |
| 527 | #682 point 3: a transport per endpoint and the rest of §29.6 to HS19 | Already done in #683 | I599 |
| 528 | #778 question 2: daily sweeps and those an operator starts are operations | Both | D586 |
| 529 | #778: what cancelling a sweep does: abandon it, so it never completes and the next starts at its time or with Sweep now (recommended); pause it until started again | Abandon | D587 |
| 530 | #778 question 3: freeing after a sweep completes is an operation too, `dedup-free` | Yes | D588 |
| 531 | #778 question 4: passes as a backlog per pool (bytes left this round, time to finish, round start) in status, the Pools page and `hsctl pools`, with a catch-up line on the Operations page, not as operations (recommended) | Backlog, not operations | D589 |

## hsfs ids for VMs that users own (2026-12-28)

Asked by the owner: how to map ids when users own their VMs, so the
server can't trust the uids a guest sends. The owner had these written
up as proposals, then accepted them as written (2026-12-28).

| # | Point | Answer | Result |
|---|---|---|---|
| 532 | Which policy a user-owned VM gets: a map into its owner's range, passthrough named explicitly for the tenant's own (recommended); squash to one id; passthrough as today | Map, passthrough named | D590 |
| 533 | Who gives out ranges: hyperstor's registry, a start may be suggested (recommended); glidex. How big: 65536 with more extents when needed (recommended); one larger range each | Hyperstor's registry, 65536 and extents | D591 |
| 534 | Where ids are mapped and checked: the metadata server (recommended); `hyperstor-vhost`. POSIX ACLs under a map: refused until ACLs are built, then mapped (recommended); mapped now | The metadata server; ACLs refused for now | D592 |
| 535 | Bare-metal hosts whose root is a user's: grants per filesystem, capabilities and TLS required, no map (recommended); a realm per user; VMs only | Grants, no map | D593 |
| 536 | How a hostile guest is kept from files it names by a made-up node id or handle: ids encrypted per mount, handles opened again by the server's record (recommended); a table of ids given out; the server checks the parents; files' own modes alone | Encrypted ids, the server's record | D594 |

## The CSI driver's node identities (31-csi.md §34.6, 2027-01-01)

Building D402, two of its steps met D382's rule that a bound management
client lists and revokes no token or certificate. The owner chose as
recommended:

| # | Point | Answer | Result |
|---|---|---|---|
| 537 | How the CSI controller revokes a removed node's `host` identity: a client allowed `host` tokens revokes the hosts it joined with its own tokens, and only those (recommended); an administrator revokes, the controller only reports | Revokes its own hosts | D597 |
| 538 | How a node's token Secret goes once the plugin joined: the client lists the tokens it made, and the controller deletes the Secret once its token is used (recommended); the plugin deletes its own Secret, so the DaemonSet may delete Secrets | The controller, from its own tokens | D598 |
| 539 | How the CSI controller's management certificate, good for 30 days, is renewed: the controller renews it and writes it back to its Secret (recommended); the operator does from a timer outside Kubernetes, the controller only rereading the files; a join token once and the identity on a host path, as node plugins have | The controller renews it | D599 |
| 540 | Whether a snapshot or volume goes to the trash while only volumes already in the trash read its data: allow it, the purge still refusing while anything reads it (recommended); keep refusing, so Kubernetes' deletes wait for the clone's purge; the CSI driver purges clones at once | Allow it | D600 |
| 541 | #833: which copy is right where some hold blocks of zeros and others holes. Decided by rule, block by block: zeros where another version holds the block, else a hole (recommended); report it, with offsets, for an operator to choose, as the issue suggested. The owner: a person can't decide on the validity of blocks, it must be automatic | The rule, automatically, in scrub and backfill | D602 |
