# Benchmarks

Status: **working record.** Each run lists the host, the method and the
raw numbers, so later runs can be compared. Reproduce with the commands
given; the tool is `crates/hyperstor-bench`.

## Hosts

| Name | CPU | Storage | Kernel |
|---|---|---|---|
| dev-1 | AMD EPYC 9124 (16 cores, 32 threads, one socket) | one consumer NVMe SSD (WD SN770 1 TB, DRAM-less, volatile write cache, FUA supported, **no power-loss protection**), ext4 on LVM, holding the root filesystem | Linux 7.0 |
| dev-2 | 2 × AMD EPYC 7742 (128 cores, 256 threads), 1 TiB of memory | Samsung PM983 and PM1733 data-center NVMe drives (write-through cache), ext4 on md RAID; shared with other sessions | Linux 6.8 |
| dev-3 | AMD EPYC 7282 (16 cores, 32 threads, one socket; Zen 2) | Intel P4510 data-center NVMe | Linux 6.8 |
| arm-1 | Arm, 10 Cortex-X925 and 10 Cortex-A725 cores (CRC, AES, PMULL, SHA3, SVE2) | not used | Linux 6.x |

On dev-1, the engine runs on a 2 GiB file on the root filesystem, opened
`O_DIRECT` and driven through io_uring (the block back end of D29). The
file is preallocated and then written once in full, so that no read is
served from an unwritten extent and no write converts one. NVMe
passthrough can't be measured there (01-implementation-notes.md I11).

Caveats for dev-1:
- Flushes are expensive (no power-loss protection): a 4 KiB write plus
  `fdatasync` takes about 160 µs. Server drives with power-loss
  protection complete a flush in microseconds, so absolute write latencies
  here are much worse than a deployment's, and batching matters more.
- The drive is shared with the root filesystem and other work on the
  host, and it slows down once its write cache fills. Write results vary
  between runs by up to 3× after several GB of writes; compare runs made
  close together, and treat single numbers as indicative.

## 2026-10-20: engine HS0 (dev-1)

Commands:

```sh
cargo build --release -p hyperstor-bench
HS_BENCH_SECS=3 target/release/hyperstor-bench crc
HS_BENCH_SECS=3 target/release/hyperstor-bench raw  ~/hyperstor-bench/dev.img 2
HS_BENCH_SECS=3 target/release/hyperstor-bench engine ~/hyperstor-bench/dev.img 2
HS_DEFER_MAX=0 HS_BENCH_SECS=3 target/release/hyperstor-bench engine ~/hyperstor-bench/dev.img 2
HS_BENCH_SECS=2 target/release/hyperstor-bench mem
```

Every engine test runs on one shard, from one thread, with the operations
of a batch committed as one call (group commit, I2). "Per call" latency is
one `commit` or `read` call, so a batch of 32 has 32 operations in one call.
Objects are 4 MiB (like volume chunks), 64 of them, filled first by the
1 MiB test.

**CRC32C:** 6.75 GB/s on one core.

**Raw device** (io_uring, `O_DIRECT`, no engine):

| Test | ops/s | MB/s | p50 µs | p99 µs |
|---|---|---|---|---|
| 4 KiB random writes + fdatasync, batch 1 | 6020 | 24.7 | 162 | 210 |
| 4 KiB random writes + fdatasync, batch 8 | 46508 | 190.5 | 156 | 409 |
| 4 KiB random writes + fdatasync, batch 32 | 117015 | 479.3 | 250 | 919 |
| 4 KiB random writes + fdatasync, batch 128 | 160154 | 656.0 | 633 | 2165 |
| 4 KiB random reads, QD1 | 18151 | 74.3 | 53 | 88 |
| 128 KiB random reads, QD1 | 3770 | 494.1 | 224 | 850 |
| 1 MiB random reads, QD1 | 1077 | 1129.6 | 924 | 1104 |
| 4 KiB random reads, QD32 (one submit) | 128906 | 528.0 | 244 | 314 |

**Engine, deferred small writes** (`defer < 64 KiB`, the D22 default):

| Test | ops/s | MB/s | p50 µs | p99 µs |
|---|---|---|---|---|
| 1 MiB writes, new extents, QD1 | 1500 | 1572.6 | 611 | 1622 |
| 4 KiB overwrites, batch 1 | 5581 | 22.9 | 168 | 218 |
| 4 KiB overwrites, batch 8 | 32380 | 132.6 | 186 | 253 |
| 4 KiB overwrites, batch 32 | 64093 | 262.5 | 267 | 407 |
| 4 KiB overwrites, batch 128 | 84725 | 347.0 | 607 | 2765 |
| 64 KiB overwrites, batch 1 | 4959 | 325.0 | 192 | 283 |
| 64 KiB overwrites, batch 32 | 19698 | 1290.9 | 1172 | 5938 |
| 4 KiB random reads, QD1 | 14714 | 60.3 | 64 | 92 |
| 128 KiB random reads, QD1 | 6566 | 860.6 | 145 | 274 |
| 1 MiB random reads, QD1 | 1510 | 1583.3 | 652 | 828 |

**Engine, every write redirected** (`HS_DEFER_MAX=0`), run right after
the one above:

| Test | ops/s | MB/s | p50 µs | p99 µs |
|---|---|---|---|---|
| 1 MiB writes, new extents, QD1 | 196 | 205.4 | 5907 | 12459 |
| 4 KiB overwrites, batch 1 | 4713 | 19.3 | 196 | 280 |
| 4 KiB overwrites, batch 8 | 35043 | 143.5 | 216 | 345 |
| 4 KiB overwrites, batch 32 | 86722 | 355.2 | 351 | 552 |
| 4 KiB overwrites, batch 128 | 132704 | 543.6 | 928 | 1131 |
| 64 KiB overwrites, batch 1 | 4694 | 307.6 | 200 | 318 |
| 64 KiB overwrites, batch 32 | 6515 | 427.0 | 1322 | 35212 |
| 4 KiB random reads, QD1 | 14210 | 58.2 | 79 | 95 |

The 1 MiB and 64 KiB rows of this run were hit by the drive's slowdown
(they write the same data as in the run before); its 4 KiB rows wrote
less data and are comparable.

**Engine on memory** (CPU cost only, no device):

| Test | ops/s | MB/s | p50 µs | p99 µs |
|---|---|---|---|---|
| 4 KiB overwrites (deferred), batch 1 | 135010 | 553.0 | 3 | 8 |
| 4 KiB overwrites (deferred), batch 32 | 194632 | 797.2 | 78 | 93 |
| 4 KiB overwrites (deferred), batch 128 | 188294 | 771.3 | 321 | 12516 |
| 64 KiB overwrites (redirected), batch 32 | 53274 | 3491.4 | 552 | 575 |
| 4 KiB random reads, QD1 | 761876 | 3120.6 | 1 | 1 |

### Findings

1. **Engine overhead on reads is small:** 4 KiB QD1 reads take 64 µs
   against 53 µs raw; larger reads match the device.
2. **At batch 1, a write costs the same as a raw write plus flush**
   (168 µs against 162 µs): the flush dominates on this drive.
3. **Deferred small writes cost throughput on flash.** Each one is written
   twice (in the log, then in place), and at batch 128 the engine reaches
   85k ops/s against 160k raw. Redirecting every write reaches 133k.
   See I14 in 01-implementation-notes.md: deferral may be worth keeping only
   for hard disks (D29), where it turns random writes into sequential
   ones.
4. **CPU per deferred 4 KiB write is about 5 µs** (190k ops/s on one core
   with no device). That is too much for a reactor that should do several
   hundred thousand operations per second; the copies and per-operation
   allocations in the commit path are the first things to remove (I12).
5. **Checkpoints show in p99** (batch 128 on memory: 12.5 ms), because a
   checkpoint writes the whole index (I3).
6. **G5 is half run:** the NVMe passthrough path needs a dedicated
   namespace. SPDK wasn't installed for the comparison either.

## 2026-10-20: placement (dev-1)

`HS_BENCH_SECS=2 target/release/hyperstor-bench placement`: 1,024 devices
in 128 hosts and 8 racks, 3 copies, one thread, topology built once per
map (`Topology`):

| Failure domain | PGs/s | µs per PG |
|---|---|---|
| host | 449,661 | 2.2 |
| rack | 756,105 | 1.3 |

The first version rebuilt the domain list for every PG (47 µs per PG by
host); building it once per map made placement 21× faster with identical
results. Placing every PG of a 65,536-PG pool after a map change takes
about 0.15 s on one core.

## 2026-10-20: end to end, one host (dev-1)

`HS_BENCH_SECS=3 target/release/hyperstor-bench cluster mem|<dir> [reactors]`:
a map service, three storage nodes and a client in one process on
dev-1, talking over loopback TCP. A replicated pool (size 3, 128 PGs,
4 MiB chunks), eight volumes of 64 MiB, filled first. Every write goes
client → primary → two replicas, each committing to its engine; reads go
to the primary. Each reactor is pinned to its own CPU; the client is one
reactor. "QD" is the number of concurrent requests from the client.

| Test | ops/s | MB/s | p50 µs | p99 µs |
|---|---|---|---|---|
| mem, 1 reactor per node: 4 KiB random writes, QD1 | 10083 | 41.3 | 92 | 116 |
| mem, 1 reactor per node: 4 KiB random writes, QD32 | 30899 | 126.6 | 591 | 8445 |
| mem, 1 reactor per node: 4 KiB random reads, QD1 | 25385 | 104.0 | 40 | 57 |
| mem, 1 reactor per node: 4 KiB random reads, QD32 | 80482 | 329.7 | 219 | 1003 |
| mem, 1 reactor per node: 1 MiB writes, QD4 | 755 | 791.8 | 5200 | 8780 |
| mem, 1 reactor per node: 1 MiB reads, QD4 | 2218 | 2325.7 | 1648 | 3793 |
| mem, 4 reactors per node: 4 KiB random writes, QD1 | 6638 | 27.2 | 137 | 234 |
| mem, 4 reactors per node: 4 KiB random writes, QD32 | 46959 | 192.3 | 338 | 12884 |
| mem, 4 reactors per node: 4 KiB random reads, QD1 | 17785 | 72.8 | 56 | 89 |
| mem, 4 reactors per node: 4 KiB random reads, QD32 | 74617 | 305.6 | 206 | 1966 |
| mem, 4 reactors per node: 1 MiB writes, QD4 | 598 | 627.5 | 6335 | 12156 |
| mem, 4 reactors per node: 1 MiB reads, QD4 | 1441 | 1510.6 | 2351 | 8553 |
| files, 1 reactor per node: 4 KiB random writes, QD1 | 1906 | 7.8 | 495 | 628 |
| files, 1 reactor per node: 4 KiB random writes, QD32 | 4921 | 20.2 | 4957 | 19816 |
| files, 1 reactor per node: 4 KiB random reads, QD1 | 10363 | 42.4 | 94 | 141 |
| files, 1 reactor per node: 4 KiB random reads, QD32 | 35838 | 146.8 | 511 | 2295 |
| files, 1 reactor per node: 1 MiB writes, QD4 | 368 | 386.0 | 7821 | 77929 |
| files, 1 reactor per node: 1 MiB reads, QD4 | 1237 | 1296.9 | 2791 | 7876 |

### Findings

1. **The software path costs about 40 µs for a read and 90 µs for a
   replicated write** at QD1 on memory devices: two (read) or four
   (write) loopback TCP hops plus engine work. This is the floor to
   improve before RDMA (HS6) can matter.
2. **One client reactor tops out near 31k–47k writes and 75k–80k reads
   per second.** Several reactors per client (and per volume) are needed
   for more; the per-request copies in the client and daemon (payload
   copied into each frame, once per replica) are the first CPU to remove.
3. **More reactors per node raised QD32 write throughput by half** (more
   PGs committing in parallel) but **raised QD1 latency** (137 µs against
   92 µs): a request now often wakes a sleeping reactor on another core.
   Adaptive polling (spin briefly before sleeping in the kernel) is the
   usual fix.
4. **p99 write latency of 8–13 ms on memory** comes from engine
   checkpoints, which write the whole index (I3).
5. **On files, the three nodes share one consumer SSD without power-loss
   protection**, so every write waits for three flushes on the same
   drive (QD1: 495 µs; QD32: 4.9k ops/s). This says more about the
   test host than about hyperstor; a real cluster has a drive per node.

## 2026-10-20: separate processes, and a node killed (dev-1)

The README's cluster: `hyperstor-meta` and three `hyperstord` processes on
dev-1, each shard on a 1 GiB file created by `hyperstord` (sparse, so the
first write to each block also updates the ext4 journal, I28), driven by
`hyperstor-bench remote 127.0.0.1:19000` (2 s per test).

| Test | ops/s | MB/s | p50 µs | p99 µs |
|---|---|---|---|---|
| 4 KiB random writes, QD1 | 942 | 3.9 | 994 | 1538 |
| 4 KiB random writes, QD32 | 2383 | 9.8 | 10388 | 34090 |
| 4 KiB random reads, QD1 | 10684 | 43.8 | 92 | 139 |
| 4 KiB random reads, QD32 | 36460 | 149.3 | 451 | 2304 |
| 1 MiB writes, QD4 | 391 | 410.0 | 10138 | 16853 |
| 1 MiB reads, QD4 | 1250 | 1310.4 | 2787 | 7928 |

Then `kill -9` of node 1's `hyperstord`, a 3 s wait (the map service marks
it down after 2 s), and the same workload for 1 s per test: every request
succeeded, now with two copies per write.

| Test | ops/s | MB/s | p50 µs | p99 µs |
|---|---|---|---|---|
| 4 KiB random writes, QD1 | 1006 | 4.1 | 968 | 1643 |
| 4 KiB random writes, QD32 | 5301 | 21.7 | 5074 | 28416 |
| 4 KiB random reads, QD1 | 10327 | 42.3 | 94 | 128 |
| 4 KiB random reads, QD32 | 26158 | 107.1 | 1283 | 2358 |
| 1 MiB writes, QD4 | 616 | 646.1 | 6347 | 10381 |
| 1 MiB reads, QD4 | 1157 | 1213.5 | 3152 | 6264 |

Writes were faster degraded because each one waits for two flushes on the
shared drive instead of three.

## 2026-10-20: index size and checkpoint cost (dev-1)

`target/release/hyperstor-bench index <scratch file>`: one shard on a
buffered file on dev-1's disk, deferral off (D38). 1 GiB of 4 MiB objects
written sequentially, a checkpoint; then every block overwritten once in
random order (batches of 64), another checkpoint. Run twice, identical
results. "Index RAM" is the growth of the process's resident memory, which
for the sequential case is mostly write buffers the allocator keeps.

| 1 GiB of data | extent runs | index RAM MiB | checkpoint MiB | checkpoint ms | index RAM GiB per TiB | checkpoint GiB per TiB |
|---|---|---|---|---|---|---|
| written sequentially | 256 | 8.1 | 1.0 | 2 | 8.1 | 1.0 |
| every block overwritten (fully fragmented) | 262144 | 35.8 | 6.0 | 25 | 35.8 | 6.0 |

### Findings

1. **Checksums set the floor:** 4 bytes per 4 KiB block, 1 GiB per TiB.
2. **Fragmentation multiplies the index** by about 18 in RAM and 6 on
   disk, since every run carries a map entry and its own checksum vector.
   With redirect-on-write on flash (D38), random-write volumes get there.
3. **A whole-index checkpoint takes 2–25 ms per GiB**, so today's format
   pauses for seconds per TiB. The capacity each checkpoint approach
   allows, and the dense block map that bounds fragmentation, are in
   05-decision-log.md, point 5.

## 2026-10-21: dense maps, fuzzy checkpoints, decision data (dev-1)

Collected with `scripts/collect-decision-data.sh decisions cluster` (raw
output and host record under `target/decision-data/`, not committed),
plus `hyperstor-bench redb` and `hyperstor-bench failover`, with
`HS_BENCH_SECS=5`. The engine runs in buffered files on dev-1's disk for
the aging and pause tables, and in memory for the latency A/B.

### Index aging under random 4 KiB overwrites

1 GiB of 4 MiB chunks written sequentially, then overwritten at random,
redirect-on-write (D38); a checkpoint after each step. "Block maps" is
the estimated memory of the maps (calibrated, I35).

| Dense maps | overwrites | runs | dense chunks | block maps MiB | process growth MiB | checkpoint MiB | block maps GiB per TiB |
|---|---|---|---|---|---|---|---|
| off | 0 | 256 | 0 | 1.0 | 8.5 | 1.0 | 1.0 |
| off | 0.05× | 25,137 | 0 | 4.1 | 10.6 | 1.5 | 4.1 |
| off | 0.25× | 103,214 | 0 | 13.6 | 20.8 | 3.0 | 13.6 |
| off | 1× | 226,755 | 0 | 28.7 | 34.9 | 5.3 | 28.7 |
| off | 3× | 261,501 | 0 | 32.9 | 40.3 | 6.0 | 32.9 |
| on | 0 | 256 | 0 | 1.0 | — | 1.0 | 1.0 |
| on | 0.05× | 25,137 | 256 | 2.0 | — | 2.0 | 2.0 |
| on | 0.25× | 103,214 | 256 | 2.0 | — | 2.0 | 2.0 |
| on | 1× | 226,755 | 256 | 2.0 | — | 2.0 | 2.0 |
| on | 3× | 261,500 | 256 | 2.0 | — | 2.0 | 2.0 |

(Process growth isn't meaningful for the second run in the same process:
the allocator reuses the first run's memory.)

4 KiB reads from the page cache, aged index: 364k/s (p50 2.6 µs) with run
maps, 441k/s (p50 2.2 µs) with dense maps.

### Commit latency while checkpoints run

Memory device, 2 GiB aged once (dense maps), 16 MiB log so checkpoints
recur, batches of 32 random 4 KiB overwrites for 5 s.

| Checkpoint | commits | checkpoints | slices | p50 µs | p99 µs | p99.9 µs | max µs | metadata bytes per write |
|---|---|---|---|---|---|---|---|---|
| whole (one round) | 66,545 | 65 | 65 | 69 | 79 | 132 | 3,629 | 257 |
| fuzzy, 1 MiB slices | 66,585 | 65 | 325 | 69 | 88 | 644 | 744 | 257 |
| fuzzy, 256 KiB slices | 67,279 | 66 | 1,056 | 68 | 212 | 230 | 262 | 258 |
| fuzzy, 64 KiB slices | 66,204 | 65 | 4,160 | 70 | 109 | 119 | 776* | 258 |

\* A single outlier in this run; the previous run's 64 KiB maximum was
145 µs. 64 KiB is now the default (I33).

### Whole-checkpoint pause against data size (buffered file)

| Data | state | dense maps | checkpoint MiB | pause ms |
|---|---|---|---|---|
| 1 GiB | sequential | off | 1.0 | 2 |
| 1 GiB | aged 1× | off | 5.3 | 16 |
| 1 GiB | aged 1× | on | 2.0 | 4 |
| 4 GiB | sequential | on | 4.1 | 23 |
| 4 GiB | aged 1× | off | 21.4 | 269 |
| 4 GiB | aged 1× | on | 8.1 | 14 |

Pauses on the shared drive vary by up to 10× between runs (flushes); the
sizes are exact.

### G13 baseline: a copy-on-write B+tree for the index's updates

`hyperstor-bench redb`: redb 3, a block-map table with 524,288 entries
(2 GiB of data's worth), random updates in transactions of 1 or 32, each
made durable; the engine on the same disk with the same pattern, where
every update is also a 4 KiB data write.

| Store | updates per commit | commits/s | updates/s | p50 µs | p99 µs | metadata bytes written per update |
|---|---|---|---|---|---|---|
| redb, fsync per commit | 1 | 4,126 | 4,126 | 218 | 342 | 24,896 |
| redb, fsync per commit | 32 | 1,294 | 41,395 | 740 | 1,117 | 7,833 |
| engine (log + fuzzy checkpoint), with the data | 1 | 2,263 | 2,263 | 427 | 663 | 4,096 |
| engine (log + fuzzy checkpoint), with the data | 32 | 530 | 16,963 | 1,843 | 2,816 | 128 |

The engine's batch-1 figure is one whole log block per commit (records
are padded to 4 KiB); at batch 32 the log costs 128 bytes per update,
257 with checkpoints included (table above).

### Failover stall

`hyperstor-bench failover`: four nodes, one reactor each, memory devices;
a client writes one volume continuously; the node holding its chunk 0's
primary is stopped; the stall is from the stop to the first successful
write. Three runs per setting.

| Map lease | liveness timeout | peer reports (D40) | stall p50 ms | stall max ms |
|---|---|---|---|---|
| 2,000 ms (default) | 3,000 ms (default) | off | 3,115 | 3,128 |
| 500 ms | 700 ms | off | 783 | 785 |

After peer reports were built (a second run, `hyperstor-bench failover`):

| Map lease | liveness timeout | peer timeout | stall p50 ms | stall max ms |
|---|---|---|---|---|
| 2,000 ms | 3,000 ms | off | 2,964 | 3,132 |
| 2,000 ms | 3,000 ms | 1,000 ms | 2,457 | 2,460 |
| 500 ms | 700 ms | off | 784 | 784 |
| 500 ms | 700 ms | 300 ms | 552 | 553 |

With peer reports the stall sits at about 1.25 leases, as predicted: the
map service still waits out the dead node's lease before it republishes.

The recommended 1 s target (05-decision-log.md point 13), measured with
`scripts/collect-decision-data.sh failover` twice, back to back, at the
commit after peer reports and cache pools. Both runs, three stops each:

| Map lease | liveness timeout | peer timeout | stall p50 ms, run 1 | run 2 | stall max ms |
|---|---|---|---|---|---|
| 2,000 ms | 3,000 ms | off | 2,962 | 3,108 | 3,112 |
| 2,000 ms | 3,000 ms | 1,000 ms | 2,458 | 2,461 | 2,462 |
| 600 ms | 800 ms | off | 913 | 913 | 914 |
| 600 ms | 800 ms | 300 ms | 662 | 663 | 664 |
| 500 ms | 700 ms | off | 783 | 784 | 785 |
| 500 ms | 700 ms | 300 ms | 551 | 551 | 552 |

The stall follows two simple rules, to within a few milliseconds:

- without peer reports, the liveness timeout plus about 110 ms (the
  liveness check's period and the client's retry);
- with peer reports, 1.25 leases less the age of the dead node's last
  heartbeat (up to 100 ms): 750 − 88, 625 − 74, 2,500 − 42 ms. The
  quarter is the map service's margin for clock-rate drift (I29), so it
  is the floor while leases are the fence.

Peer reports cut the 1 s setting from 0.91 to 0.66 s. These are loopback
numbers with no load: they say nothing yet about false detections, which
decide how short the lease can safely be.

### Recovery time against log length

`hyperstor-bench replay`: a 1 GiB log on a memory device filled with
redirect-on-write records (64 writes per record, checkpoints held off),
the shard dropped without a clean stop, then opened again. Opening
includes loading the checkpoint, replaying, and the new checkpoint every
open writes.

| Log replayed | records | writes replayed | recovery ms | writes replayed per second |
|---|---|---|---|---|
| 64 MiB | 8,192 | 524,288 | 294 | 1.78 M |
| 256 MiB | 32,768 | 2,097,152 | 998 | 2.10 M |
| 700 MiB | 89,600 | 5,734,400 | 2,591 | 2.21 M |

About 270 MiB of log per second on one core, so recovery time grows with
the log: up to about 3 s for a 1 GiB log, about 11 s for 4 GiB (three
quarters replayed at most; shards recover in parallel, one per reactor).
On a device, reading the log adds little at NVMe speeds.

### End to end, before and after a regression fix

`hyperstor-bench cluster mem 1`, replicated writes at size 3. With dense
maps, `stats()` walked every block map, and the daemon called it after
every commit (fixed: `index_stats()` is separate, I37).

| Build | Deferral | 4 KiB writes QD1 p50 µs | 4 KiB writes QD32 ops/s | QD32 p99 µs |
|---|---|---|---|---|
| before the fix | off (D38) | 353 | 8,733 | 7,823 |
| after the fix | off (D38) | 101 | 37,765 | 2,065 |
| after the fix | on (64 KiB) | 100 | 31,714 | 5,409 |

### Adaptive polling (D41)

`HS_SPIN_US=N hyperstor-bench cluster mem R`: storage and client reactors
poll for N µs after activity before sleeping in the kernel. 2 s per test.

| Reactors per node | Polling window | 4 KiB writes QD1 p50 / p99 µs | 4 KiB writes QD32 ops/s | 4 KiB reads QD1 p50 / p99 µs |
|---|---|---|---|---|
| 1 | off | 109 / 183 | 36,677 | 43 / 72 |
| 1 | 50 µs | 96 / 131 | 38,331 | 37 / 59 |
| 1 | 200 µs | 84 / 130 | 38,426 | 36 / 54 |
| 4 | off | 140 / 1,092 | 67,729 | 56 / 101 |
| 4 | 50 µs | 139 / 224 | 66,852 | 48 / 96 |

### Checkpoint traffic and recovery against log size

`hyperstor-bench logsize` (also part of `decisions`). 2 GiB of 4 MiB chunks
on a memory device, aged by one full pass of random 4 KiB overwrites (dense
maps, 64 KiB slices, a 4 MiB index), then batches of 32 random overwrites
until three checkpoints finish. Recovery: the shard is dropped as a
checkpoint starts (a quarter of the log to replay, the most fuzzy
checkpoints leave unless one falls behind) and opened again. The last column
scales checkpoint traffic to a 1 TiB shard, since the index grows with it.

| Log MiB | writes | checkpoints | checkpoint MiB each | log B per write | checkpoint B per write | checkpoint MB/s at 50k writes/s | replayed MiB | open ms | MB/s at 50k writes/s per TiB |
|---|---|---|---|---|---|---|---|---|---|
| 64 | 393312 | 3 | 4.0 | 128 | 32.3 | 1.6 | 16 | 382 | 826 |
| 256 | 1572960 | 3 | 4.0 | 128 | 8.1 | 0.4 | 64 | 608 | 207 |
| 1024 | 6291552 | 3 | 4.0 | 128 | 2.0 | 0.1 | 256 | 1498 | 52 |

Checkpoint traffic falls in exact proportion to the log size. Opening costs
about 0.3 s plus 4.5 ms per MiB replayed (about 225 MiB/s, in line with the
replay benchmark above).

### Findings

1. **Dense maps cap the index at 2 GiB per TiB**, against 33 GiB
   estimated (40 GiB of process growth) without them; reads are slightly
   faster. **Every chunk went dense after 5% random overwrites**, so dense
   is the steady state for VM disks.
2. **Fuzzy checkpoints remove the pause:** with 64 KiB slices the worst
   commit is 0.15–0.8 ms against 3.6 ms, at no cost in throughput.
3. **A copy-on-write B+tree committed per transaction writes 30–100× more
   metadata** (7.8–25 KB per update) than the log plus checkpoint
   (128–258 bytes). The B+tree of D43 must keep the log as its write-ahead
   log and commit only at checkpoints.
4. **Failover takes about the liveness timeout plus 0.1 s.** With peer
   reports (D40) detection gets faster, but the map service still waits
   out the dead node's lease, so the floor is about 1.25 leases: the lease
   length is the main lever (0.78 s with a 0.5 s lease).
5. **D38 holds end to end:** with redirect-on-write, replicated writes
   reach 19% more throughput than with deferral, with 2.6× lower p99.
6. **Adaptive polling cuts QD1 latency by 15–23%** (200 µs window) and
   the 4-reactor write p99 by 5×, with no throughput change; the rest of
   the per-request cost is system calls and copies (D41's remaining
   work). `hyperstord` now polls for 200 µs by default.
7. **Whole-index checkpoints get expensive for large shards even when
   fuzzy:** at 2 GiB of checkpoint per TiB, a 4 TiB shard taking 50k
   writes per second would rewrite its 8 GiB index about every 10 s
   (checkpoints start every 64 MiB of log at 128 bytes per write), about
   800 MB/s of background writes. Paged checkpoints, or a much larger log,
   are needed before shards get that big (05-decision-log.md).


## 2026-10-21: cluster-API load against I/O latency, G17 first part (dev-2)

Host **dev-2**: AMD EPYC 7742, 2 sockets, 256 CPUs, 1 TiB of memory, Linux
6.8 (not the dev-1 host of the sections above). Commit `a29162f` plus the
`adminload` suite. Question (G17, D58): does load on the cluster API
move client I/O latency?

Method: `hyperstor-bench adminload` runs a map service with its cluster
API and three storage nodes on **memory devices** in one process, and
the client workload (pinned to CPU 1) for 3 s per test: idle, then while
4 threads call `GetStatus` at 1000 calls/s in total over keep-alive
HTTP/1.1, twice each, back to back. Memory devices remove the drive, so
what's left is CPU and scheduling interference, which is G17's concern.
Each `GetStatus` crosses to the map service's reactor and clones the map
(64 PGs).

```sh
HS_TAIL=1 HS_BENCH_SECS=3 scripts/collect-decision-data.sh adminload
HS_TAIL=1 HS_BENCH_SECS=3 taskset -c 0-3 target/release/hyperstor-bench adminload
```

p99 in µs, idle → under API load, for rounds 1 and 2 (p50 didn't move
by more than 7% anywhere):

| Test | 256 CPUs | 4 CPUs |
|---|---|---|
| 4 KiB writes, QD1 | 147 → 170, 165 → 175 | 205 → 175, 188 → 195 |
| 4 KiB writes, QD32 | 2773 → 2917, 2951 → 2828 | 2259 → 2352, 2358 → 2204 |
| 4 KiB reads, QD1 | 64 → 67, 74 → 72 | **56 → 104, 54 → 111** |
| 4 KiB reads, QD32 | 1359 → 1438, 1403 → 1464 | 1154 → 1208, 1141 → 1228 |
| `GetStatus` itself, p50 / p99 | 76 / 437, 80 / 298 | 154 / 3344, 188 / 3429 |

Throughput changed by less than 3% everywhere except reads on 4 CPUs
(−3 to −5%).

### Findings

1. **With cores to spare, API load doesn't show:** every change on the
   256-CPU run is within the difference between the two idle rounds
   (about 10%), so a 5% threshold (G17) can't be confirmed on this host
   at this run length.
2. **Sharing four cores, the QD1 read tail doubles** (p99 54–56 → 104–111
   µs, the same in both rounds) while p50 stays at 41–42 µs: an API call
   occasionally takes the core a reactor would have polled on. Writes,
   slower per call, hide it. This is the all-in-one install on a small
   machine, and it supports D58's rule that control-path threads run on
   cores of their own.
3. **The API answers 1000 status calls per second at 80 µs p50** with
   spare cores; every call clones the map on the map service's reactor,
   which will grow with the map (§23.3's local-map reads would avoid the
   reactor entirely).
4. Not measured yet: load on storage nodes' admin ports (metrics aren't
   built), real devices, and the 50 UI watchers of G17.

## 2026-10-21: request counters on the I/O path, A/B against main (dev-2)

Question: do the storage nodes' new metric counters (I49: two relaxed
atomic adds per request, gauges copied once a second) cost anything?
`hyperstor-bench cluster mem 1` (three storage nodes of one reactor on
memory devices, 3 s per test), built from `main` (`cdff61f`) and from
this branch, run alternately twice:

```sh
HS_BENCH_SECS=3 hyperstor-bench cluster mem 1
```

| Test (ops/s; p99 µs) | main, run 1 | branch, run 1 | main, run 2 | branch, run 2 |
|---|---|---|---|---|
| 4 KiB writes, QD1 | 7485; 154 | 7563; 154 | 7548; 155 | 7640; 151 |
| 4 KiB writes, QD32 | 26839; 2557 | 26362; 2734 | 25563; 2897 | 26893; 2640 |
| 4 KiB reads, QD1 | 18789; 65 | 18813; 65 | 18884; 66 | 19053; 64 |
| 4 KiB reads, QD32 | 53973; 1337 | 53689; 1341 | 54372; 1325 | 54206; 1336 |
| 1 MiB writes, QD4 | 514; 12724 | 518; 12662 | 511; 13366 | 525; 12251 |
| 1 MiB reads, QD4 | 1466; 4774 | 1525; 4269 | 1501; 4457 | 1520; 4460 |

Then again with latency histograms added (a clock read per client
request and three more relaxed adds when it is answered), alternately:

| Test (ops/s; p99 µs) | main, run 1 | branch, run 1 | main, run 2 | branch, run 2 |
|---|---|---|---|---|
| 4 KiB writes, QD1 | 7578; 154 | 7579; 154 | 7593; 154 | 7555; 153 |
| 4 KiB writes, QD32 | 26551; 2707 | 26546; 2662 | 26432; 2724 | 26841; 2581 |
| 4 KiB reads, QD1 | 18740; 65 | 18719; 66 | 18731; 66 | 18731; 66 |
| 4 KiB reads, QD32 | 54291; 1333 | 53860; 1342 | 54324; 1327 | 53857; 1347 |
| 1 MiB writes, QD4 | 511; 13808 | 519; 12486 | 511; 13026 | 520; 12305 |
| 1 MiB reads, QD4 | 1490; 4340 | 1505; 4867 | 1478; 4800 | 1523; 4183 |

### Findings

1. **Counters cost nothing measurable:** every difference in the first
   table is smaller than the difference between two runs of one build.
2. **Histograms cost at most about 1% at QD32 reads** (53860 and 53857
   against 54291 and 54324 ops/s, in both pairs), the most
   request-heavy test; elsewhere nothing shows. Acceptable for always-on
   metrics; a coarser clock would remove it if it matters.

## 2026-10-21: refilling a returning node, delta recovery (dev-2)

Question: how much does a node that returns after a short absence get
sent, now that backfill sends only objects whose digests differ (I57),
against a whole refill, and how long until its PGs are clean? Four
storage nodes of one reactor on 512 MiB memory devices, a pool of 3
copies and 64 PGs in 1 MiB chunks, one 256 MiB volume. Node 3 is
stopped; once the map service marks it down, a share of the chunks is
overwritten (spread evenly over the volume); node 3 is started again on
its old devices. "Whole refill" is what node 3 holds, which is what the
previous backfill sent. Run twice through the collect script (commit
`77b0d45`):

```sh
scripts/collect-decision-data.sh rejoin
```

| Chunks changed | node 3's copies (MiB) | sent to node 3, MiB | whole refill, MiB | until clean, run 1 s | run 2 s |
|---|---|---|---|---|---|
| 3 of 256 (1%) | 192 | 2.0 | 192 | 0.18 | 0.14 |
| 26 of 256 (10%) | 192 | 16.0 | 192 | 0.22 | 0.14 |
| 256 of 256 (100%) | 192 | 192.0 | 192 | 0.48 | 0.46 |

### Findings

1. **A returning node is sent what changed on its copies, to the
   block:** 2 MiB for 1% of the volume (96 times less than a whole
   refill), 16 MiB for 10% (12 times less). Of the 3 and 26 chunks
   changed, node 3 held 2 and 16.
2. **Time to clean drops by about two thirds** at 1–10% changed (0.14–
   0.22 s against 0.46–0.48 s). At these sizes most of it is the
   backfiller's 100 ms pass and the map's round trips, so on real
   volumes, where copying dominates, the gain follows the bytes.
3. **When everything changed, delta costs only a digest list more:**
   at 100% it sends the same 192 MiB as a whole refill, plus one list of
   about 40 bytes per object, in the same time.

The data path itself didn't change; checked with `hyperstor-bench
cluster mem 1` (three storage nodes of one reactor on memory devices,
3 s per test), built from `main` (`e5657f8`) and from this branch
(`77b0d45`, scrub off as in every bench), run alternately twice:

| Test (ops/s; p99 µs) | main, run 1 | branch, run 1 | main, run 2 | branch, run 2 |
|---|---|---|---|---|
| 4 KiB writes, QD1 | 7480; 154 | 7507; 155 | 7443; 155 | 7514; 154 |
| 4 KiB writes, QD32 | 25088; 2917 | 26119; 2732 | 25482; 2831 | 26349; 2672 |
| 4 KiB reads, QD1 | 18779; 65 | 18843; 65 | 18493; 66 | 18819; 65 |
| 4 KiB reads, QD32 | 53764; 1343 | 54168; 1330 | 53259; 1360 | 54405; 1326 |
| 1 MiB writes, QD4 | 516; 12685 | 516; 12670 | 529; 12113 | 523; 12576 |
| 1 MiB reads, QD4 | 1492; 4604 | 1521; 4391 | 1527; 4241 | 1502; 5423 |

4. **No cost on the I/O path:** every difference is within the spread
   between two runs of one build.

## 2026-10-21: deep scrub against I/O, and the cost of a digest list (dev-2)

**Deep scrub against I/O** (I60). Question: what does a deep scrub cost
the I/O path? `hyperstor-bench cluster <dir> 1`: three storage nodes of
one reactor on 1 GiB `O_DIRECT` files (ext4 on md RAID of data-center
NVMe, shared with other sessions), 3 s per test, scrub off against
`HS_SCRUB_MS=500` (a pass every 0.5 s, so a deep pass every 3.5 s, far
more often than the default daily light and weekly deep), alternately
twice; commit `bbdc0cd` plus scrub pacing:

```sh
hyperstor-bench cluster target/bench-files 1
HS_SCRUB_MS=500 hyperstor-bench cluster target/bench-files 1
```

Whole objects read at once (as built):

| Test (ops/s; p99 µs) | off, run 1 | scrub, run 1 | off, run 2 | scrub, run 2 |
|---|---|---|---|---|
| 4 KiB writes, QD1 | 1988; 581 | 1901; 1529 | 1988; 583 | 1904; 988 |
| 4 KiB writes, QD32 | 6055; 11792 | 5745; 14321 | 6028; 11689 | 5798; 13487 |
| 4 KiB reads, QD1 | 3956; 318 | 3801; 341 | 3997; 316 | 3790; 353 |
| 4 KiB reads, QD32 | 12355; 6680 | 11551; 9723 | 12290; 6736 | 11483; 9840 |
| 1 MiB writes, QD4 | 301; 25119 | 323; 24839 | 327; 24226 | 302; 26457 |
| 1 MiB reads, QD4 | 1212; 6383 | 1190; 7189 | 1222; 6093 | 1182; 7380 |

In 256 KiB pieces with a pause after each (tried, then reverted):

| Test (ops/s; p99 µs) | off, run 1 | scrub, run 1 | off, run 2 | scrub, run 2 |
|---|---|---|---|---|
| 4 KiB writes, QD1 | 1989; 582 | 1749; 1180 | 1987; 586 | 1756; 1204 |
| 4 KiB writes, QD32 | 6017; 11620 | 5635; 13194 | 6047; 11710 | 5671; 12992 |
| 4 KiB reads, QD1 | 3992; 312 | 3649; 875 | 4003; 314 | 3668; 855 |
| 4 KiB reads, QD32 | 12327; 6695 | 10889; 9152 | 12299; 6738 | 10968; 8423 |
| 1 MiB writes, QD4 | 352; 25304 | 269; 27776 | 330; 24421 | 280; 25503 |
| 1 MiB reads, QD4 | 1230; 6175 | 1147; 7451 | 1228; 6329 | 1166; 6946 |

**The cost of a digest list** (I57). `hyperstor-bench digest`: one PG
on a memory device, the time to list it and digest every object, from
the index; run twice through the collect script:

| Objects in the PG | blocks each | run 1: ms; µs per object | run 2: ms; µs per object |
|---|---|---|---|
| 10,000 | 1 | 4.5; 0.45 | 4.6; 0.46 |
| 100,000 | 1 | 62.5; 0.63 | 62.7; 0.63 |
| 1,000 | 256 (1 MiB) | 5.3; 5.3 | 5.3; 5.3 |
| 500 | 1024 (4 MiB) | 24.9; 50 | 9.5; 19 |

### Findings

1. **With a deep pass every 3.5 s (weekly by default), deep scrub costs
   4–6% of throughput**; p99 rises most for QD32 reads (+45%) and QD1 writes.
   At the default (weekly), a device of 1 TiB is read for about 4.5 hours
   a week at 64 MiB/s, with this cost meanwhile.
2. **Smaller reads made it worse** (−12% throughput, QD1 read p99
   ×2.7), so the cost is the extra device and CPU work, not one long
   synchronous read; pieces were reverted. Deep scrub belongs in the
   `bulk` class (D46), at a rate measured on dedicated drives.
3. **A digest list costs about 0.5 µs per small object and 20–50 µs per
   4 MiB chunk**, so a PG of 10,000 chunks (40 GiB) lists in 0.2–0.5 s on
   each side. Against that, a whole refill of the same PG moves 40 GiB;
   a PG log would only pay off for PGs of millions of objects with few
   writes missed.

## 2026-10-21: failover with peering (dev-2)

Question: does peering (I61), one digest round trip per PG on the new
primary's first request, lengthen failover? The failover suite of
2026-10-21 (PR #4), run twice through the collect script with peering
built in:

```sh
scripts/collect-decision-data.sh failover
```

| Map lease | down after | peer timeout | before (PR #4), p50 ms | with peering, run 1 | run 2 |
|---|---|---|---|---|---|
| 2000 ms | 3000 ms | off | 2962–3108 | 3103 | 3103 |
| 2000 ms | 3000 ms | 1000 ms | 2458–2461 | 2452 | 2453 |
| 600 ms | 800 ms | off | 913 | 920 | 1050 |
| 600 ms | 800 ms | 300 ms | 662–663 | 660 | 660 |
| 500 ms | 700 ms | off | 783–784 | 780 | 780 |
| 500 ms | 700 ms | 300 ms | 551 | 550 | 549 |

### Findings

1. **Peering doesn't move failover**: every setting is within the
   spread measured before, except 600/800 ms without peer reports in
   run 2 (1050 ms in all three of its stops, against 920 ms in run 1).
   Peering would shift every row alike, so that is the liveness tick's
   alignment in that run, not peering; D48's 1 s target is met with peer
   reports (660 ms) either way.
2. **Peering costs the I/O path nothing measurable** (a map lookup per
   request to a primary): `hyperstor-bench cluster mem 1`, `main`
   (`e5657f8`) against this branch (`da7b3eb`), alternately twice:

| Test (ops/s; p99 µs) | main, run 1 | branch, run 1 | main, run 2 | branch, run 2 |
|---|---|---|---|---|
| 4 KiB writes, QD1 | 7443; 155 | 7473; 154 | 7426; 156 | 7407; 155 |
| 4 KiB writes, QD32 | 25726; 2791 | 25936; 2761 | 25462; 2865 | 25676; 2831 |
| 4 KiB reads, QD1 | 18779; 66 | 18646; 65 | 18833; 64 | 18547; 65 |
| 4 KiB reads, QD32 | 54465; 1326 | 53984; 1339 | 53765; 1344 | 53914; 1339 |
| 1 MiB writes, QD4 | 519; 13372 | 523; 13034 | 523; 12683 | 524; 12783 |
| 1 MiB reads, QD4 | 1514; 4583 | 1502; 4637 | 1517; 4214 | 1536; 4153 |

## 2026-10-21: the map service's leader fails (dev-2)

Question: how long does I/O stop when the map service's leader dies
(D71–D73)? Three members on loopback, four storage nodes knowing all
three, 400 ms leases and a 700 ms liveness timeout; Raft heartbeats
every 50 ms and elections after 200–400 ms (I64). After the leader is
stopped, one client writes 1 MiB chunks without pause for 3.4 s; the
longest gap between two successful writes is the stall. Three runs:

```sh
cargo test --release -p hyperstor-daemon --test meta_group -- --nocapture
```

| Run | Longest gap between writes |
|---|---|
| 1 | 461 ms |
| 2 | 460 ms |
| 3 | 368 ms |

### Findings

1. **A map-service failover costs about one lease of I/O** (0.37–0.46 s
   with 400 ms leases): storage nodes serve on until their leases run
   out, the election takes 200–400 ms, and the new leader grants leases
   at once (D73). At the default 600 ms lease, expect about 0.7 s.
2. **Role changes wait 1.25 leases longer** (D73), so a storage node that
   fails at the same moment is detected about 0.5 s later than usual.

## 2026-10-22: forced takeover, and leases on the I/O path (dev-2)

Question: how long does a forced takeover take with D75's 1 s / 4 s
leases, and do the blocklist checks cost the I/O path anything (D76)?

1. **Takeover.** The cluster test `a_forced_takeover_blocklists_the_old_holder`
   (four storage nodes in one process, 400 ms map leases), timed around
   `take_over` (the old holder stopped renewing just before) and
   `preempt` (the holder still renewing), five runs:

```sh
cargo test --release -p hyperstor-daemon --test cluster -- a_forced --nocapture
```

| Run | `take_over` | `preempt` |
|---|---|---|
| 1 | 3.996 s | 3.764 s |
| 2 | 3.993 s | 3.770 s |
| 3 | 3.993 s | 3.766 s |
| 4 | 3.997 s | 3.768 s |
| 5 | 4.010 s | 3.793 s |

2. **I/O path.** `HS_BENCH_SECS=3 hyperstor-bench cluster mem 1`, `main`
   (`586d476`) against this branch, alternately twice:

| Test (ops/s; p99 µs) | main, run 1 | branch, run 1 | main, run 2 | branch, run 2 |
|---|---|---|---|---|
| 4 KiB writes, QD1 | 7536; 153 | 7419; 155 | 7428; 156 | 7460; 154 |
| 4 KiB writes, QD32 | 26891; 2594 | 26291; 2686 | 26396; 2687 | 26325; 2688 |
| 4 KiB reads, QD1 | 18710; 65 | 18360; 66 | 18542; 66 | 18427; 69 |
| 4 KiB reads, QD32 | 54232; 1336 | 53582; 1350 | 53848; 1337 | 53567; 1352 |
| 1 MiB writes, QD4 | 517; 13129 | 515; 12896 | 525; 12449 | 517; 12726 |
| 1 MiB reads, QD4 | 1510; 4863 | 1501; 4364 | 1521; 4320 | 1493; 4504 |

### Findings

1. **A forced takeover takes one volume lease, 4 s** (D75): it waits
   for the old holder's lease to run out from its last renewal; the
   blocklist round adds a few milliseconds, since every node
   acknowledges the pushed map at once (I75). It would add up to 1.25
   map leases (0.75 s at the default) for a node that doesn't answer.
   A preemption takes the same, less the time since the holder's last
   renewal.
2. **The blocklist costs the I/O path nothing measurable**: one map
   lookup per request, skipped while the list is empty. The two builds
   differ by no more than run to run (about 2%).

## 2026-10-22: the rest of HS2 on the I/O path (dev-2)

Question: do the slow-replica timeout (D91), the repair hold and the
failed-device check cost the write path anything? `HS_BENCH_SECS=3
hyperstor-bench cluster mem 1`, `main` (`08407b4`) against this branch,
alternately twice, at three stages of the branch:

| Branch build | 4 KiB writes QD1, ops/s (main; branch) | 4 KiB writes QD32, ops/s (main; branch) |
|---|---|---|
| a reactor timer per replica per write | 7468, 7520; 7238, 7227 | 25687, 26443; 25328, 24916 |
| one reactor timer per write | 7416, 7471; 7229, 7220 | 26306, 26475; 25622, 25735 |
| coarse deadlines, one ticker per reactor | 7423, 7403; 7401, 7412 | 26774, 26336; 25965, 26251 |

Reads (4 KiB QD1 and QD32, 1 MiB QD4) differed by no more than run to
run in every build.

### Findings

1. **A reactor timer is not free on the I/O path.** Each is an io_uring
   timeout: a submission, and an entry that stays in the kernel until
   it fires, so a 2 s timeout at 7,000 writes a second keeps about
   14,000 of them pending. One per write cost about 3% of write
   throughput. Coarse deadlines (a sorted map per reactor, woken by one
   50 ms ticker) cost nothing measurable; use them for any per-request
   timeout.
2. **The rest of HS2 costs the I/O path nothing measurable** with them:
   QD1 writes are within 0.3% of `main`, QD32 within 2% (run to run).

## 2026-10-22: a volume through ublk, first look (dev-2)

Question: does a `hyperstor-ublk` device carry ordinary block I/O, and
roughly how fast, before a test host with NVMe-backed nodes (G22)? An
all-in-one cluster of three nodes from `hyperstor-test` (each a 1 GiB
file on the shared root filesystem, flushed at every commit), a 512 MiB
volume filled first, served with `--depth 64`; fio 3.36, `libaio`,
direct, 10 s per job:

```sh
fio --name=t --filename=/dev/ublkb0 --rw=randread --bs=4k --iodepth=1 \
    --ioengine=libaio --direct=1 --time_based --runtime=10 --size=512M
```

| Job | IOPS | MiB/s | p50 µs | p99 µs |
|---|---|---|---|---|
| 4 KiB random read, QD1 | 3,391 | 13.2 | 276 | 371 |
| 4 KiB random read, QD32 | 11,442 | 44.7 | 2,245 | 6,980 |
| 4 KiB random write, QD1 | 748 | 2.9 | 1,286 | 1,679 |
| 4 KiB random write, QD32 | 3,544 | 13.8 | 7,242 | 33,817 |
| 1 MiB write, QD4 | 285 | 284.7 | 13,304 | 25,821 |
| 1 MiB read, QD4 | 789 | 789.0 | 4,620 | 7,897 |

### Findings

1. **It works end to end**: raw I/O across chunk boundaries, ext4, a
   detach and attach with the data intact, and fio at depth (`ublk::`
   test, run with `HS_UBLK=1`).
2. **A full cluster was an I/O error.** A first run used a 2 GiB volume
   on a cluster that holds under 1 GiB; writes past that failed with
   `EIO`, because a shard out of space was answered `Io`. It is now
   answered `NoSpace` and the device fails the write with `ENOSPC`; the
   test fills a 4 GiB volume and checks for it.
3. **These numbers are this cluster's, not ublk's**: writes are bound by
   the scratch files' flushes on a shared disk (the same path to memory
   devices does 7,400 4 KiB writes a second at QD1), and three nodes
   and the client share the host's cores with other work. What ublk and
   its one queue cost needs the comparison of G22.

## 2026-10-22: paged checkpoints (dev-2)

### Checkpoint traffic against the share of chunks written

`hyperstor-bench paged`. 2 GiB of 4 MiB chunks on a memory device (a
4 MiB index of dense maps; chunk keys spread over 128 PGs, as a volume's
are), aged by one full pass of random 4 KiB overwrites, a 256 MiB log.
Then batches of 32 random overwrites to the first share of the chunks,
until three checkpoints finish after two to settle. "Whole" is one page:
the checkpoint before D105. The second-last column scales the traffic to a
1 TiB shard with the same share written.

| Chunks written | checkpoint | pages | pages written per checkpoint | checkpoint B per write | checkpoint MB/s at 50k writes/s per TiB | open ms |
|---|---|---|---|---|---|---|
| 100% | whole | 1 | 1.0 | 8.07 | 207 | 392 |
| 100% | paged | 32 | 32.0 | 8.26 | 211 | 372 |
| 10% | whole | 1 | 1.0 | 8.07 | 207 | 307 |
| 10% | paged | 32 | 13.0 | 3.36 | 86 | 331 |
| 1% | whole | 1 | 1.0 | 8.07 | 207 | 301 |
| 1% | paged | 32 | 2.0 | 0.52 | 13 | 296 |

### Recovery against the log replayed, before and after

`hyperstor-bench replay` (the method of "Recovery time against log
length" above), main and this branch built from the same sources, run back
to back. Before boxing the deferred write in the logged operation, the
added physical blocks made every operation 80 bytes instead of 56, and
reading and replaying the log took 12–17% longer; boxed, it is back to
56 bytes.

| Log replayed | main: open ms (runs) | paged, boxed: open ms (runs) | log scan ms (main / paged) | replay ms (main / paged) |
|---|---|---|---|---|
| 64 MiB | 410–415 (5) | 423 (1) | — | — |
| 256 MiB | 1,424–1,455 (5) | 1,449–1,478 (3) | 761 / 747–750 | 383 / 364 |
| 700 MiB | 3,704–4,562 (5) | 3,752–4,396 (3) | 1,997 / 1,927–2,185 | 1,046 / 977–1,012 |

The 700 MiB row varies by 20% between runs of the same binary (a shared
host, with other sessions' builds), so it shows no difference either way.

### Findings

1. **Checkpoint traffic follows the share of the index that changes**:
   2.4× less when a tenth of the chunks are written, 16× less for a
   hundredth. Pages are cut by key range, and a volume's chunks spread
   over every PG, so a hot tenth of the chunks still touches 40% of the
   pages.
2. **Uniform random writes gain nothing** (every page changes each
   quarter of the log) and pay about 2% for the directory and page
   headers. The log-size table above still holds for them.
3. **Recovery time is unchanged**: reading every page in one batch costs
   no more than the one blob did, and the logged operation stays the same
   size.

## 2026-10-23: checkpoint page size (dev-2)

`hyperstor-bench paged`, as above, with page sizes from 16 to 128 KiB.
The default chunk is 4 MiB, so a chunk's dense block map is 8 KiB; a
128 KiB page holds about 16 chunks. "Of which directory" is the
directory's share of the checkpoint bytes (it is written by every
checkpoint, whatever changed). Load average about 3 on a shared host;
open times are within run-to-run variation.

| Chunks written | page | pages | pages written per checkpoint | directory KiB | checkpoint B per write | of which directory | checkpoint MB/s at 50k writes/s per TiB | open ms |
|---|---|---|---|---|---|---|---|---|
| 100% | whole | 1 | 1.0 | 0.1 | 8.07 | 0% | 207 | 385 |
| 100% | 128 KiB | 32 | 32.0 | 1.9 | 8.26 | 0% | 211 | 376 |
| 100% | 64 KiB | 64 | 64.0 | 3.9 | 8.51 | 0% | 218 | 371 |
| 100% | 32 KiB | 128 | 128.0 | 7.8 | 9.02 | 0% | 231 | 367 |
| 100% | 16 KiB | 256 | 256.0 | 15.5 | 10.03 | 0% | 257 | 370 |
| 10% | whole | 1 | 1.0 | 0.1 | 8.07 | 0% | 207 | 308 |
| 10% | 128 KiB | 32 | 13.0 | 1.9 | 3.36 | 0% | 86 | 305 |
| 10% | 64 KiB | 64 | 26.0 | 3.9 | 3.46 | 0% | 89 | 316 |
| 10% | 32 KiB | 128 | 51.0 | 7.8 | 3.60 | 0% | 92 | 303 |
| 10% | 16 KiB | 256 | 51.0 | 15.5 | 2.02 | 2% | 52 | 305 |
| 1% | whole | 1 | 1.0 | 0.1 | 8.07 | 0% | 207 | 303 |
| 1% | 128 KiB | 32 | 2.0 | 1.9 | 0.52 | 1% | 13 | 299 |
| 1% | 64 KiB | 64 | 3.0 | 3.9 | 0.41 | 2% | 10 | 300 |
| 1% | 32 KiB | 128 | 5.0 | 7.8 | 0.37 | 4% | 9 | 296 |
| 1% | 16 KiB | 256 | 5.0 | 15.5 | 0.23 | 14% | 6 | 299 |

### Findings

1. **Smaller pages help a busy volume only once a page nears one
   chunk's map.** A volume's chunks spread over every PG, so its hot
   chunks land in different pages: halving the page doubles the pages
   written and leaves the bytes about the same (10% of the chunks: 3.36
   B per write at 128 KiB, 3.60 at 32 KiB). At 16 KiB, about two chunks
   a page, each hot chunk costs its own page: 2.02 B per write, 40% less.
2. **Every halving costs uniform writes**, which change every page: +2%
   at 128 KiB, +5% at 64, +12% at 32 and +24% at 16 against one page.
   Most of it is padding (each page is rounded up to whole blocks) and
   page headers, not the directory.
3. **The directory stays small** (0.4% of the index at 16 KiB, about
   8 MiB per TiB of shard) but is written every time: at 16 KiB it is 14%
   of what a checkpoint writes when 1% of the chunks change.
4. **128 KiB stays the default** (01-implementation-notes.md I150). The
   gain from smaller pages is small until 16 KiB, which costs a quarter
   more for VM disks written all over, the common case with dense maps
   (benchmarks above). What the hot-volume case needs is fewer pages per
   volume, which the on-device index of D43 gives by writing changed
   nodes, not smaller pages.

## 2026-10-29: lease identities on the I/O path, A/B against main (dev-2)

Question: does carrying a lease identity on every request, and checking
it against the blocklist (D150), cost the I/O path anything?
`hyperstor-bench cluster mem 1` (three storage nodes of one reactor on
memory devices, 3 s per test), built from `main` (`3475d8b`) and from
this branch, run alternately twice:

```sh
HS_BENCH_SECS=3 hyperstor-bench cluster mem 1
```

| Test (ops/s; p99 µs) | main, run 1 | branch, run 1 | main, run 2 | branch, run 2 |
|---|---|---|---|---|
| 4 KiB writes, QD1 | 7322; 157 | 7275; 159 | 7271; 159 | 7267; 159 |
| 4 KiB writes, QD32 | 26273; 2668 | 25752; 2771 | 25646; 2798 | 26046; 2666 |
| 4 KiB reads, QD1 | 18350; 66 | 18510; 66 | 18255; 67 | 18270; 67 |
| 4 KiB reads, QD32 | 53423; 1354 | 53740; 1343 | 53813; 1340 | 53687; 1340 |
| 1 MiB writes, QD4 | 521; 12776 | 513; 13240 | 521; 12285 | 507; 12751 |
| 1 MiB reads, QD4 | 1488; 5514 | 1512; 4457 | 1484; 5747 | 1494; 4494 |

### Findings

1. **Nothing measurable**: every difference between the builds is within
   the difference between two runs of one build (about 2%). The
   identity adds 8 bytes to each request's target; the blocklist is
   empty here, so its lookups are skipped, as in a cluster with no
   recent take-over.
2. Not measured: a non-empty blocklist, where each client request costs
   two hash lookups instead of one (I186).

## 2026-10-29: refilling an empty node (dev-2)

A three-host pilot cluster flapped when a rebuilt host rejoined empty:
every node reported the others silent while backfill ran, and for a
while no node was up (I187). The same happens on one host with the
end-to-end harness: an all-in-one cluster of 3 nodes (1 reactor each,
1 GiB devices, peer timeout 600 ms, loopback), a 512 MiB volume with
384 MiB written, node 2 killed, its device file deleted and node 2
started again:

```sh
cargo test --release -p hyperstor-test --test manage an_empty_node_is_refilled_without_flapping
```

| Build | Runs | Nodes reported silent during the refill | Refill to health ok |
|---|---|---|---|
| `main` (`3a1e7d5`) | 3 | node 2, 1–2 times each run | not within 180 s (flapping warns for 10 min) |
| at most 2 PG backfills per reactor, 8 MiB window each | 4 | none | 18.4–18.8 s |
| pings on their own connection only | 2 | none | 10.5–10.6 s |
| 16 MiB backfill budget per target only | 2 | none | 10.2–10.9 s |
| both (this branch) | 2 | none | 10.2–10.9 s |

### Findings

1. **Pings queued behind backfill.** A primary started a backfill for
   every PG it led at once, each with up to 16 pushes of up to 4 MiB in
   flight, all on its one connection to the target; a ping sent after
   them waited until they were on the wire. No request held the
   target's connection for more than 100 ms (measured with a temporary
   log in its server loop), so the target was not slow to answer.
2. Either change alone stops the flapping here. Capping the number of
   PG backfills slows a refill (18 s against 10 s) and kept PGs at one
   copy longer: the randomized failure test lost a write at seed 3
   (`too few copies`) when a second node died before the first was
   refilled. A byte budget per target bounds the same queue without
   that cost.
3. Not measured: a 1 GbE link, where 16 MiB of pushes is about 140 ms
   ahead of each replicated write; nor a client's write latency while
   a node is refilled.

## 2026-10-30: a returning node and a large table (pilot, dev-2)

The three-host pilot (nodes 0 and 1 on two dual-socket hosts, node 0 on
dev-2; node 2 on dev-1; 2 devices of 64 GiB per node, files on the root
filesystem, peer timeout 300 ms, 1 GbE between dev-1 and the others)
ran I187. Node 2 came back after about 7 hours down, its devices out,
and the cluster still flapped (I188):

| Time | Event (map service) |
|---|---|
| +0.4 s, +2.8 s, +7.2 s | node 2 up, reported silent by nodes 0 and 1 0.4 s later, held down 2, 4 and 8 s |
| +15.6 s | node 2 up for good; node 1, then node 0, reported silent and held down 2 s, for 0.5 s at once |

Only 67 pushes (280 MB) reached node 2: the refill was small. A build
logging device open times and reactor holds, installed on every node
and each restarted once:

| Node | Device open times | Reactor held after open |
|---|---|---|
| 0 | 80 ms, 2,036 ms | 270 ms |
| 1 | 77 ms, 1,986 ms | 270 ms |
| 2 | 56 ms, 4,366 ms | 457 ms |

Each slow device holds the PG of a `.meta` audit day written before
I185's parts: 660,234 key–value entries, 215 MB. On a copy of node 0's
slow device, on dev-2, with a test program around `hyperstor_engine::open`
and `Shard::digest`:

| Measure | Before | After |
|---|---|---|
| Open, page cache warm (3 runs) | 1.36–1.56 s (4.0 s cold) | 0.66–0.69 s |
| The table's digest, the reactor held | 289–290 ms at once | 216 parts of 1 MiB, longest 1.4–1.5 ms, 293 ms in all |

### Findings

1. **The time is CPU in the index, not I/O**: 9 io_uring submissions
   and 10 ms in system calls per open. A third of it was two copies of
   the checkpoint's index made for replay when there was no log to
   replay; the rest is decoding and inserting 660,234 entries.
2. A node came up on its fast device's heartbeat while its slow device
   was still opening; peers pinged the slow one.
3. A reactor held by the digest missed its peers' answers, and reported
   them: two held at once marked a healthy node down.
4. In the end-to-end harness, a stale node coming back, out and in
   again, with 64 GiB devices and the 300 ms peer timeout did not flap:
   its tables are small. The in-process tests reproduce each cause with
   a slow device instead (I188).
5. **Deployed** (main at `2eb859a`, I188), after the audit day was
   pruned, with a rolling install on all three hosts: each node went down
   once for its restart and came up once. Node 2's slower device opened
   in 3.3 s and the node came up 0.1 s after it; no other node was
   reported, `hyperstor_reactor_stalls_total` stayed 0 on every device,
   and a 32 MiB I/O test passed from every host (25–28 MiB/s writes,
   86–102 MiB/s reads).


## 2026-10-31: ciphers for encryption at rest (dev-2)

For 05-decision-log.md points 109 and 110: one core of dev-2 (AMD EPYC
7742, AES-NI), OpenSSL 3.0.13, 4 KiB blocks, 3 s each:

```sh
openssl speed -seconds 3 -bytes 4096 -evp aes-256-xts   # and the others
```

| Cipher | Per core |
|---|---|
| AES-256-XTS | 5.6 GB/s |
| AES-256-GCM | 3.5 GB/s |
| ChaCha20-Poly1305 | 1.8 GB/s |

### Findings

1. A reactor writing 1 GB/s would spend under a fifth of its core on
   XTS, a little more on GCM. These are OpenSSL's numbers; the Rust
   crate the engine would use needs its own measurement when it is
   chosen.


## 2026-10-31: device waits off the reactor (G43; pilot and dev-2)

Host check G43 (17-milestones.md §22) for D165's first stage (I199):
the pilot (three hosts, 2 devices of 64 GiB per node, files on an ext4
RAID 1 of NVMe drives, peer timeout 300 ms) with `main` after #97
(`64a4a82`) on every host since 03:25 UTC, against the 23 hours before
on older builds.

**Before, at the pilot's normal load** (journals of all three nodes and
both map service members that log it):

| Node | Reactor holds of 100 ms or more | Longest | Cause |
|---|---|---|---|
| 0 | 11 | 205 ms | each a commit of one list taking 105–212 ms: the flush, on the reactor |
| 1 | 0 | | |
| 2 | 0 | | |

Every node marked down (7) and every peer reported silent in those 23
hours lines up with a deliberate restart or reinstall: the pilot doesn't
flap at its normal load.

**After, under load.** `hyperstor-bench remote` against the pilot's map
service, from node 1's host, into eight test volumes made for it and
purged after (`HS_BENCH_SECS=10`):

| Test | ops/s | p50 | p99 |
|---|---|---|---|
| 4 KiB random writes, QD1 | 943 | 1.09 ms | 1.38 ms |
| 4 KiB random writes, QD32 | 15,008 | 2.13 ms | 3.08 ms |
| 4 KiB random reads, QD1 | 2,372 | 0.40 ms | 0.63 ms |
| 4 KiB random reads, QD32 | 22,629 | 0.63 ms | 5.47 ms |
| 1 MiB writes, QD4 | 63 (66 MB/s) | 55 ms | 256 ms |
| 1 MiB reads, QD4 | 106 (111 MB/s) | 21 ms | 273 ms |

`hyperstor_reactor_stalls_total` stayed 0 on all six devices; no node
logged a hold, a slow commit or a device wait of 100 ms or more.

**A returning node.** The same benchmark (`HS_BENCH_SECS=40`); node 2
stopped 30 s in and started again 90 s later:

| Time | Event |
|---|---|
| +0 s | node 2 stopped; both peers report it silent within 0.4 s; marked down at +0.44 s |
| +0 to +91.7 s | every PG of pool 1 (128) and `.meta` (256) degraded, writes go on with two copies |
| +90.5 s | node 2 started; its devices open in 0.9 and 1.0 s; up at +91.7 s |
| +94.7 s | 36 PGs backfilling |
| +98.7 s | every PG clean |

The benchmark's numbers matched the first run (4 KiB QD32 writes 19,415
ops/s, p99 2.58 ms).

**The I/O timeout on a real device.** A scratch cluster on dev-2's host
(map service and three nodes on localhost, separate from the pilot),
node 2's device a 2 GiB loop file behind `dm-delay` (Linux 6.8), the
same benchmark writing (`HS_BENCH_SECS=30`):

| `dm-delay` | Seen |
|---|---|
| 0 | as usual |
| 2 s (writes and flushes) | each commit "waited 4,094–4,110 ms for the device", without a reactor hold; the primaries on nodes 0 and 1 dropped the device from 20 PGs as too slow (D91). Then four reactor holds of 1,993–2,020 ms with no commit behind them: reads, which still wait in the device's calls. Node 2 was reported silent and marked down five times, held 4, 8, 16, 32 and 60 s (D149) |
| 60 s | a commit of 1,872 lists waited 30,000 ms and the device was failed ("the device took over 30000 ms to write a commit", D166); the map service placed its PGs elsewhere and node 2 came up. That commit's own work took 526 ms on the reactor |
| back to 0 | the abandoned writes completed; the device-mapper device, the loop device and the module were removed |

### Findings

1. **Commits no longer hold a reactor**, at 15,000 writes a second on
   the pilot and with a device delaying each write and flush 2 s.
2. **The I/O timeout works on a real kernel device**: the device was
   failed at 30 s, its PGs moved, its node came back, and nothing was
   left behind.
3. **Reads are now what holds a reactor on a slow device**: with a 2 s
   delay, reads held node 2's reactor 2 s at a time and the node flapped
   until it was held down 60 s. Stage 2 (reads) comes next (D165);
   stage 3 matters too, as a commit's own work took 526 ms once.
4. **A returning node catches up in about 4 s** after a 90 s absence
   under writes, without a reactor hold.
5. Not explained: three single reports of a peer silent for 300–400 ms
   during 1 MiB tests and just after node 2 returned, with no reactor
   hold logged on the reported node. One reporter is not enough to mark
   a node down, and none was. Pings may wait behind large transfers on
   the host or the network; worth a look before lowering timeouts.
6. The 1 MiB p99s of 190–275 ms are long next to their p50s; not looked
   into.

## 2026-10-31: a device added to a running node (G44, first half; pilot)

The pilot (prism2, prism1 and gpu-dev2; three map service members, each
host a storage node with two 64 GiB files) on the build of
`feature/elastic-pools` after #106 and #108 (stages 1a–1d, D167–D169),
installed host by host, followers first: each came back healthy, and
prism1 kept the lead. Then prism1's free NVMe drive (Samsung
MZWLJ3T8HBLS, 3.84 TB), formatted by the owner to 4 KiB sectors (LBA
format 2), was added to node 1:

```sh
sudo hyperstor-install install --node 1 --device /dev/disk/by-id/nvme-SAMSUNG_MZWLJ3T8HBLS-00007_<serial>
```

| Step | Result |
|---|---|
| The installer | probed the drive (nothing found), registered it as device 1002 at the node's next port, formatted it with the cluster's id, wrote its udev rule (`hyperstor:hyperstor`, 0660), recorded it in `install.conf`, restarted node 1: 2 s |
| Node 1 | opened devices 1002, 1001 and 1000 in 3, 49 and 53 ms |
| Weight | 3.4922 (its capacity in TiB), against 0.0615 for each file |
| Placement | node 1's copy moved to 1002 for 242 of `.meta`'s 256 PGs and 126 of `vol`'s 128 (expected about 97 %: 3.49 / (3.49 + 2 × 0.0615)) |
| Backfill | about 8.8 GiB onto 1002; health ok again 94 s after the install (about 95 MiB/s, under I187's budget) |
| Meanwhile | no reactor hold logged on prism1, no node marked down or up |
| Pool space | unchanged (`vol` 117.4 GiB free of 126.0 GiB): the smallest host bounds it (D159) |

### Findings

1. **Adding a whole disk works end to end on real hardware**: by-id
   name, signature probe, registration, format, udev, restart, weight,
   backfill, with no flapping.
2. **A large device takes almost all of its host's copies**, as the
   weights say. The pool doesn't grow until the other hosts do (D159).
3. **The old copies stay**: just after the backfill, node 1's two files
   show the same free space as before. Whether and when stray copies are
   removed is to be checked.
4. Not measured yet: the p99 latency of a VM disk during the backfill
   (no load was running), and G44's second half, PG splits (stage 5).
5. **The kernel refused to add the reformatted namespace again**, a
   second after the format to 4 KiB sectors (Linux 6.8.0-138): `nvme6c6n1:
   Inconsistent Atomic Write Size, Namespace will not be added:
   Subsystem=512 bytes, Controller/Namespace=4096 bytes`. The subsystem
   kept the atomic write size it had at boot, in the old 512-byte
   sectors. The existing `nvme6n1` stayed and took the new sector size,
   and has served device 1002 since, without an I/O error. Whether the
   namespace comes back after a reboot or a controller reset (expected,
   as the sizes then agree) is to be checked in a quiet window: device
   1002 out, reset the controller, in again. If it didn't, `hyperstord`
   would stop node 1 entirely, its file devices with it, since a device
   it can't open fails the whole node; that deserves a fix of its own.

## 2026-11-01: peer silences under load (pilot)

G43's finding 5 left three single reports of a peer silent for 300–400
ms unexplained. Looked into with every node's journal for 2026-10-31 and
a new load test with probes. The pilot: three hosts on 1 GbE (MTU 1500,
node 2 routed to the others), `main` at `66927ef` (#121) on every host,
peer timeout 300 ms, pings every 100 ms on a connection of their own
(I187), each given 200 ms.

**The day's reports.** Of the 58 silence reports on 2026-10-31:

| Kind | Reports | Seen as |
|---|---|---|
| A peer restarted on purpose (rolling reinstalls) | 48 | both devices of each other node report at once; the map service marks the node down, or it is back before a second node reports |
| A process-wide pause on the reported node | 5 | node 0, 09:49:46 UTC: both its reactors "held 431 ms" in the same millisecond, and 118 ms together 4 s later; nodes 1 and 2 reported it and it was marked down for 2 s |
| Unexplained (G43's) | 5 | one device of one node, 300 or 400 ms, during the 1 MiB tests and 2 s after node 2 returned; no hold on the reported node |

**The load test.** `HS_BENCH_SECS=30 hyperstor-bench remote` from node
2's host, into eight 64 MiB volumes made for it (ids 0–7) and purged
after; meanwhile ICMP pings every 50 ms on each of the six paths, and
the kernel's TCP counters (`nstat`) and each connection's retransmits
(`ss -ti`) before and after.

| Test | ops/s | p50 | p99 |
|---|---|---|---|
| 4 KiB random writes, QD1 | 880 | 1.12 ms | 1.72 ms |
| 4 KiB random writes, QD32 | 12,485 | 2.49 ms | 4.77 ms |
| 4 KiB random reads, QD1 | 1,927 | 0.50 ms | 1.20 ms |
| 4 KiB random reads, QD32 | 4,254 | 7.83 ms | 9.32 ms |
| 1 MiB writes, QD4 | 56 (59 MB/s) | 70 ms | 129 ms |
| 1 MiB reads, QD4 | 91 (96 MB/s) | 42 ms | 85 ms |

| Probe | Idle | 4 KiB tests | 1 MiB tests |
|---|---|---|---|
| ICMP round trip, worst of six paths | 0.3 ms | 4.4 ms | 9.1 ms |
| ICMP pings lost, all six paths (about 600 per path and phase) | 0 | 1 | 9 |
| TCP segments retransmitted, all hosts | | 8,241 in 3.5 min, nearly all fast retransmits on data |
| TCP retransmission timeouts, all hosts | | 12 in 3.5 min |
| Retransmits lost again | | 580 |
| Ping connections that retransmitted (of 10 in both snapshots) | | 6, 1–3 segments each |

No node was reported silent and no commit was slow. Node 2's device
2000 held its reactor 100–153 ms seven times, all during the 1 MiB
reads.

### Findings

1. **The silences come from lost packets, not from queues or the
   reactors.** Under 1 MiB load the network drops a few packets in a
   thousand (the NICs drop none, so the switch or the router does),
   while round trips stay under 10 ms. A ping is one small segment on a
   quiet connection: a lost ping or pong is recovered only by the
   retransmission timeout (at least 200 ms, `rto:201` on every
   connection) or a tail loss probe that waits as long, and the pings
   after it queue behind it on the same connection. With 200 ms per
   ping and a check every 100 ms, the silence comes out at 300 or 400
   ms, as logged, and only on the one reactor whose connection lost the
   packet, while the node's other reactor on the same path sees nothing.
2. **They are harmless now and set a floor.** A report from one node
   marks nothing down. But a peer timeout under about 500 ms (two
   retransmission timeouts and a tick) would turn a lost retransmit
   into a report from that node, and two at once into a down. The
   timeouts shouldn't be lowered while pings ride on TCP.
3. **One pause is still unexplained**: node 0's two reactors held 431 ms
   together (finding of the day's logs above). Two threads held exactly
   as long points at something they share (a lock, the process, the
   host; the host also runs Ceph), not at a device. Nothing else in the
   journal at that time. A held reactor should log what it was running.
4. **1 MiB reads hold a reactor on a healthy device**: 100–153 ms on a
   consumer NVMe (WD SN770) behind ext4. Stage 2 of D165 removes that.
5. G43's 1 MiB p99s of 190–275 ms were not the network either; here
   they were 129 ms (writes) and 85 ms (reads) with round trips under
   10 ms, so the time is spent in the nodes.

## 2026-11-01: a guest's write held while the cluster is full (G46; dev-2)

Host **dev-2**, Linux 6.8.0 (Ubuntu 24.04), Cloud Hypervisor v53.0 and
QEMU 8.2.2. The guest is the host's kernel (6.8, so Ubuntu 24.04's) with
a busybox initramfs, two vCPUs, a virtio-blk disk with two queues over
`hyperstor-vhost`. A three-node test cluster with every device past
52 % and the full ratio at 51 %, so every new block is refused (D182).
The guest mounts ext4 (made by the host's `mkfs.ext4`, written sparsely,
so the journal and the free blocks are new to the cluster), writes a
1 MiB file with `dd conv=fsync`, and the test raises the full ratio to
95 % after the hold. One more run per hypervisor lets the hold run out
(`--hold-full 30`, space never freed).

```sh
HS_VM=1 HS_G46=30,60,120,300 cargo test --release -p hyperstor-test --test vm a_guest_waits -- --nocapture
```

| Held | Write took | Guest kernel | Afterwards |
|---|---|---|---|
| 30 s | 30.9 s (CH), 30.7 s (QEMU) | nothing | file intact, ext4 read-write |
| 60 s | 60.9 s, 60.7 s | nothing | same |
| 120 s | 120.9 s, 120.7 s | nothing | same |
| 300 s | 301.0 s, 300.8 s | `INFO: task jbd2/vda-8 blocked for more than 122 seconds` and the same for `dd`, once each, at 247 s | same |
| past the hold (30 s) | `IOERR` at 30.0 s | `I/O error, dev vda`, `failed to convert unwritten extents ... potential data loss`, then `Aborting journal on device vda-8` 6 s later | journal aborted: the filesystem refuses writes until it is remounted after a check |

Both hypervisors behaved the same.

### Findings

1. **The guest doesn't time out a held write.** Linux 6.8's virtio-blk
   has no timeout handler: `/sys/block/vda/queue/io_timeout` doesn't
   exist, so the block layer never aborts, retries or resets. Neither
   hypervisor times requests out either.
2. **A hold costs only warnings.** Past the hung-task timeout (120 s,
   checked every 120 s, so first logged between 120 and 240 s blocked)
   the kernel logs each blocked task once; nothing else changes, and the
   write completes normally when space returns.
3. **What hurts is the hold running out.** One `IOERR` on a data write
   loses the data, and on a journal write aborts ext4's journal: the
   guest needs a remount, usually a reboot and a check.
4. So the 60 s default is safe but short: anything up to several
   minutes costs the guest nothing, and an operator freeing space takes
   minutes. Still to check: the newest kernel, and Windows' viostor
   driver (a Windows guest wasn't at hand).

## 2026-11-01: reads off the reactor on the pilot (D190)

The load test of the peer-silence entry above, repeated with #129, #134
and #145 (D190) installed on every host (`main` at `3eaabbe`), then 1
MiB reads alone. `HS_BENCH_SECS=30 hyperstor-bench remote` from node
2's host into eight 64 MiB volumes in pool 1 (ids 0–7, purged after),
with the same ICMP and TCP probes.

| Test | ops/s | p50 | p99 | Before (ops/s, p50, p99) |
|---|---|---|---|---|
| 4 KiB random writes, QD1 | 939 | 1.03 ms | 1.61 ms | 880, 1.12 ms, 1.72 ms |
| 4 KiB random writes, QD32 | 14,145 | 2.08 ms | 4.74 ms | 12,485, 2.49 ms, 4.77 ms |
| 4 KiB random reads, QD1 | 1,795 | 0.50 ms | 1.30 ms | 1,927, 0.50 ms, 1.20 ms |
| 4 KiB random reads, QD32 | 15,827 | 1.45 ms | 4.48 ms | 4,254, 7.83 ms, 9.32 ms |
| 1 MiB writes, QD4 | 64 | 58 ms | 148 ms | 56, 70 ms, 129 ms |
| 1 MiB reads, QD4 | 55 | 69 ms | 147 ms | 91, 42 ms, 85 ms |

No peer was reported silent, no read timed out or went to another
member, and no reactor held during the 1 MiB reads (seven holds of
100–153 ms before). Node 0's two file devices held their reactors
about 170 ms in the same millisecond once, during the 4 KiB writes,
with commits on both waiting as long: a process-wide pause like the
431 ms one above, shorter.

**1 MiB reads, alone** (`HS_BENCH_ONLY`, 20–30 s each, several runs):

| Build on the two serving nodes | QD1 | QD2 | QD4 |
|---|---|---|---|
| `main` (with D190) | 80–89 ops/s, p99 15–17 ms | 61, p99 59 ms | 55–58, p99 135–153 ms |
| `7aa8321` (just before #145) | 83–86, p99 16–17 ms | 58–61, p99 57–61 ms | 56–59, p99 138–145 ms |
| Synthetic: Python, 1 MiB answers from the same two hosts | 107, p99 9.5 ms | 111, p99 33 ms | 111, p99 237 ms |

### Findings

1. **D190 does what it was for**: 4 KiB reads at QD32 went from 4,254
   to 15,827 ops/s (3.7×), as reads stop waiting behind each other on
   the reactor, and 1 MiB reads no longer hold it.
2. **The slower 1 MiB reads aren't D190.** The build from before #145
   gives the same numbers on the two serving nodes. The cluster
   changed instead: device 2 (3.5 TiB NVMe on node 0) joined on
   2026-11-01, after the earlier test, beside device 1002 (node 1). Pool
   1 has class `any`, and by weight (3.49 against 0.06 for the 63 GiB
   file devices) they now hold the primary of 240 of its 256 PGs.
   Earlier, part of the bench's reads were served by node 2's own
   devices; now nearly all come over the network from nodes 0 and 1
   into node 2's one 1 GbE port.
3. **The tail is the network; the throughput isn't, yet.** The nodes
   answered in 1.35 ms on average, the client used under a third of a
   CPU, and one connection per worker changed nothing. Two TCP streams
   into node 2 reach 122 MB/s together, and the synthetic test holds
   111 ops/s at QD4. Its p99 of 237 ms is lost retransmits: at QD4 the
   serving hosts retransmit 4× as many segments as at QD1 and lose 5×
   as many retransmits. Why Hyperstor's 1 MiB reads lose throughput
   above QD1 while the synthetic test doesn't is still open.
4. **With the NVMe devices out of pool 1** (`pool remove-device` of
   devices 2 and 1002; its primaries then 33–49 on each of the six file
   devices, 90 of 256 on node 2), 1 MiB reads came back: 104 ops/s at
   QD1 (p99 16 ms), 85 at QD2 (p99 59 ms), 82–84 at QD4 (p50 46–48
   ms, p99 145–164 ms). Close to the earlier 91, with the same long
   tail from lost retransmits.

## 2026-11-02: hyperstor's TCP over IPoIB against 1 GbE (G48, first part)

Two of the pilot's HGX A100 hosts (2 × EPYC 7742, ConnectX-6 HDR
InfiniBand at 200 Gb/s per port, IPoIB in datagram mode with MTU 2044,
one subnet manager; and the 1 GbE LAN the pilot uses for everything).
On one host, a temporary one-node cluster apart from the pilot:
`hyperstor-meta` and `hyperstord --buffered` with its device on tmpfs
(`/dev/shm`), a pool of one copy, so no drive and no replication is
measured, only the client's path to the node. On the other,
`HS_BENCH_SECS=10 hyperstor-bench remote MAP` (one client reactor),
built from `feat/fabric`. The cluster listened on the 1 GbE address,
then on an IPoIB address.

| Test | 1 GbE ops/s | 1 GbE MB/s | 1 GbE p50/p99 µs | IPoIB ops/s | IPoIB MB/s | IPoIB p50/p99 µs | IPoIB, 4 reactors ops/s | MB/s |
|---|---|---|---|---|---|---|---|---|
| 4 KiB random writes, QD1 | 2700 | 11.1 | 364 / 664 | 6874 | 28.2 | 125 / 266 | 4775 | 19.6 |
| 4 KiB random writes, QD32 | 23086 | 94.6 | 1154 / 4036 | 23228 | 95.1 | 1117 / 4125 | 39715 | 162.7 |
| 4 KiB random reads, QD1 | 2576 | 10.6 | 358 / 1600 | 9367 | 38.4 | 84 / 198 | 8615 | 35.3 |
| 4 KiB random reads, QD32 | 22904 | 93.8 | 1113 / 4138 | 22002 | 90.1 | 1132 / 4230 | 34338 | 140.6 |
| 1 MiB writes, QD4 | 112 | 117.3 | 35713 / 38846 | 693 | 726.5 | 5649 / 9007 | 927 | 972.4 |
| 1 MiB reads, QD4 | 112 | 117.4 | 35672 / 38045 | 780 | 818.0 | 5488 / 9367 | 687 | 720.5 |

Findings:
1. **Large I/O: 6–7 times the 1 GbE path** (117 MB/s, its line rate,
   against 730–970 MB/s), with no RDMA: stage 1 of HS19 alone pays.
2. **Small I/O at QD1: 3–4 times lower latency** (4 KiB reads 84 µs at
   p50 against 358 µs).
3. **One connection over IPoIB is far below the port** (about 0.8 GB/s of
   25 GB/s): datagram mode carries 2 KiB frames without offloads. QD32
   at 4 KiB stays at the same 23k ops/s on both networks with one server
   reactor, so the limit there is per connection or per reactor, not the
   wire; four reactors take it to 34–40k. The client's single reactor at
   QD4 bounds the 1 MiB runs. Still to measure for G48: connected mode,
   several clients, the 8 ports at once (which needs G47's routing
   rules), and a host port on the 100 GbE bond.

## 2026-11-02: load reports (D218–D220)

Whether counting per-PG requests, top volumes and device service time
(27-performance.md §30.2) costs I/O. Host **dev-2** (Linux 6.8.0), shared
with other sessions (load average 3–5 of 256 CPUs). A is main at bac050d,
B this branch (`feat/perf-heat`), both release builds; a whole cluster in
one process on memory devices, where the counting is the largest share
of a request's cost. A, B, A, B back to back, 10 s per test:

```sh
HS_BENCH_SECS=10 hyperstor-bench cluster mem
```

| Test | A ops/s | B ops/s | A p99 µs | B p99 µs |
|---|---|---|---|---|
| 4 KiB random writes, QD1 | 7088, 6743 | 7012, 6895 | 162, 209 | 175, 167 |
| 4 KiB random writes, QD32 | 24151, 23976 | 23917, 23677 | 2986, 3022 | 3030, 3055 |
| 4 KiB random reads, QD1 | 17217, 17135 | 17236, 17063 | 71, 72 | 77, 72 |
| 4 KiB random reads, QD32 | 51426, 51387 | 51357, 51164 | 1400, 1402 | 1405, 1408 |
| 1 MiB writes, QD4 | 567, 566 | 575, 578 | 11760, 11541 | 11213, 11598 |
| 1 MiB reads, QD4 | 1534, 1504 | 1553, 1516 | 4118, 4110 | 3995, 4123 |

**Findings.**

1. No difference beyond the runs' own spread. The largest, 4 KiB writes
   at QD32, is 1.1 % fewer operations (23,797 against 24,064 on average),
   while the two A runs at QD1 differ by 5 %.
2. On a real device the counting is a smaller share still: a 4 KiB write
   here takes 140 µs on memory, and a flush to flash adds its own.

## 2026-11-02: reading the SMART log under load (G54)

Whether reading a drive's SMART / health log (27-performance.md §30.3)
stalls its I/O. The pilot, main at 386cd13 installed on every host; pool
3 (`nvme`, two copies) on its two NVMe drives (Samsung PM1733,
MZWLJ3T8HBLS, PCIe 4.0 x4, one on each of two hosts). From node 0's host,
a 16 GiB scratch volume in pool 3, filled with random data, read 4 KiB at
random at QD32 through the client library with its read cache off; ten
2-minute phases, alternately quiet and with both drives' logs read once a
second through `hyperstor-smart` (Get Log Page 02h and Identify
Controller), the second drive's over ssh. The volume was deleted after.

```sh
HS_POLL='sudo hyperstor-smart health DRIVE0 && ssh HOST1 sudo hyperstor-smart health DRIVE1' \
HS_BENCH_SECS=120 HS_PHASES=10 HS_GIB=16 hyperstor-bench smartpoll MAP_ADDR 3
```

| Phase | ops/s | p50 µs | p99 µs | p99.9 µs | max µs |
|---|---|---|---|---|---|
| quiet | 49548 | 648 | 1092 | 1215 | 6143 |
| polled | 49982 | 627 | 1100 | 1218 | 7405 |
| quiet | 49680 | 626 | 1115 | 2723 | 6274 |
| polled | 49490 | 651 | 1107 | 2836 | 6142 |
| quiet | 49501 | 636 | 1147 | 3026 | 6493 |
| polled | 49745 | 631 | 1141 | 3007 | 8309 |
| quiet | 49745 | 636 | 1126 | 3012 | 5921 |
| polled | 49496 | 636 | 1146 | 3009 | 6298 |
| quiet | 46410 | 690 | 1229 | 3051 | 8995 |
| polled | 49146 | 626 | 1156 | 3009 | 7942 |

600 polls in all, none failed. Each drive served 23,000–26,000 reads a
second, its own read p99 (the leader's service time, §30.2) in the
bucket up to 512 µs in the last, polled, phase.

**Findings.**

1. No stall: polled and quiet phases are the same within their spread
   (p99 1100–1156 µs polled, 1092–1229 µs quiet; p99.9 and the max move
   together across both). Polling every 30 s, the default, is 30 times
   less often than this.
2. Request latency here is mostly the network and replication, not the
   drive (p50 about 640 µs at QD32, the drive's about a tenth of it). A
   pause shorter than about 1 ms per poll would hide in it; the max per
   phase, 6–9 ms either way, bounds a longer one. Checked for this model
   and firmware only (EPK9GB5Q); G54 stays open for other drives.

## 2026-11-02: the load test with held reactors named (I232; pilot)

The load test of the entry above, repeated once #155 (I232: a held
reactor logs where the time went) was installed on every host (`main`
at `aa6e347`), to catch node 0's process-wide pause in the act. Pool 1
without the NVMe devices, as in finding 4 above.
`HS_BENCH_SECS=30 hyperstor-bench remote` from node 2's host into eight
64 MiB volumes in pool 1 (ids 0–7, purged after); no ICMP or TCP
probes this time.

| Test | ops/s | p50 | p99 | 2026-11-01 (ops/s, p50, p99) |
|---|---|---|---|---|
| 4 KiB random writes, QD1 | 1,123 | 0.87 ms | 1.50 ms | 939, 1.03 ms, 1.61 ms |
| 4 KiB random writes, QD32 | 15,542 | 1.93 ms | 4.82 ms | 14,145, 2.08 ms, 4.74 ms |
| 4 KiB random reads, QD1 | 2,643 | 0.46 ms | 0.61 ms | 1,795, 0.50 ms, 1.30 ms |
| 4 KiB random reads, QD32 | 21,522 | 0.81 ms | 4.91 ms | 15,827, 1.45 ms, 4.48 ms |
| 1 MiB writes, QD4 | 65 | 57 ms | 136 ms | 64, 58 ms, 148 ms |
| 1 MiB reads, QD4 | 84 | 47 ms | 181 ms | 82–84, 46–48 ms, 145–164 ms (finding 4) |

### Findings

1. **No reactor held.** `hyperstor_reactor_stalls_total` stayed 0 on
   all eight devices, so node 0's pause didn't recur and I232 had
   nothing to name. It was rare before too (once on 2026-10-31, once in
   the run above); the logs will now say whether a task, the scheduler
   or the kernel held it when it comes back.
2. **One peer silence, again without a hold.** During the 1 MiB tests,
   node 0's device 1 reported node 1 silent for 300 ms; node 1 logged
   nothing then, kernel included. Like G43's unexplained silences, it
   points at the network rather than the reactor.
3. **Commits waited on node 2's file devices while the volumes were
   filled**: seven of 101–123 ms in the run's first seconds, none after.
4. **The 4 KiB tests were faster than on 2026-11-01** (reads at QD32
   15,827 → 21,522 ops/s, at QD1 1,795 → 2,643). One run of each, with
   pool 1 now on file devices only, so not read as a change in the code.
   1 MiB reads at QD4 are as in finding 4 above.

## 2026-11-04: the S3 object layer's PUT and GET, in process (I264)

Whether a PUT writing one chunk at a time is fast enough (I262), and
what four in flight change (`Config::in_flight`). On dev-2, shared with
other sessions: a 3-node in-process cluster (one 256 MiB memory device
each, pool 1 replicated 3 ways, loopback TCP), the object layer on one
client reactor; four 16 MiB PUTs in 4 MiB chunks, written in 1 MiB
pieces, then one object read back 4 MiB at a time. Two rounds of each,
alternating.

```sh
cargo test --release -p hyperstor-daemon --test cluster s3_put_throughput -- --ignored --nocapture
```

| Chunk writes in flight | PUT (MiB/s) | GET, one chunk at a time (MiB/s) |
|---|---|---|
| 1 | 90, 177 | 259, 665 |
| 4 | 118, 145 | 698, 715 |

### Findings

1. **Not settled here.** The rounds vary by 2× and overlap: every node,
   the client and the replication share one host's loopback and memory,
   so this measures the software path, not disks or a network. Four in
   flight is no worse; the pilot decides (I264's open issue).
2. **The first GET round was slow** (259 MiB/s) and later ones not, with
   nothing else changed: warm-up of the in-process cluster, not the
   gateway.

## 2026-11-06: eight reactors, eight ports in one subnet (G47)

Whether traffic from 8 addresses in one IPoIB subnet leaves by each
address's own port, with and without a routing rule per source address.
Two of the pilot's HGX A100 hosts (Linux 6.8.0, ConnectX-6 HDR, IPoIB in
datagram mode, eight ports in one /24, `arp_ignore=1`, `arp_announce=2`,
`rp_filter` 2). The rules are glidex netd's (glidex networking M9): a
table and a rule `from ADDR` at priority 1000 per address.

On the serving host, a temporary one-node cluster apart from the pilot:
`hyperstor-meta`, and `hyperstord --buffered` with 8 devices on tmpfs,
each served on one of the 8 IPoIB addresses (`--shard ADDR:PORT=PATH`),
one reactor per device on its own CPU; a pool of one copy, 128 PGs. On
the other host, one client reactor, main at 262507a:

```sh
HS_BENCH_SECS=20 HS_BENCH_ONLY="1 MiB reads, QD4" hyperstor-bench remote MAP
```

The serving host's `tx_bytes` per port (`/sys/class/net/PORT/statistics`)
were read before and after. For the run without rules, all 8 were
deleted right after one of netd's passes and the run finished before the
next; netd restored them 34 s later. 15 s runs, except the first (20 s).

| Port | With rules, MB sent | Without rules | With rules, again |
|---|---|---|---|
| ibp12s0 | 2351 | 0 | 2248 |
| ibp18s0 | 3314 | 16249 | 3188 |
| ibp75s0 | 1322 | 0 | 1168 |
| ibp84s0 | 1750 | 0 | 1620 |
| ibp141s0 | 2812 | 0 | 2663 |
| ibp148s0 | 1781 | 0 | 1649 |
| ibp186s0 | 2208 | 0 | 2101 |
| ibp204s0 | 1932 | 0 | 1803 |
| **Client MB/s** | 848 | 1052 | 1064 |

**Findings.**

1. **With the rules, each reactor's replies leave by its own port**; all
8 ports carry traffic. The shares follow how many chunks each device
holds, not routing (the requests' RX was spread the same way).
2. **Without them, everything leaves by one port**, the port of the
subnet's first route in the main table (`ibp18s0` here), while requests
still arrive on all 8.
3. **One client doesn't tell the throughput apart** (1052 against
1064 MB/s; the first run, 848): its single
reactor, about 1 GB/s over IPoIB (G48), is the limit, far below one
port. What the spread is worth needs several clients at once, G48's
remaining part.


## 2026-11-06: a backfill under load with I257 (pilot)

Whether backfill holds a reactor once its reads are on the ring (I257).
Every host ran the build from `main` installed that morning, which has
I257. Eight 64 MiB volumes in pool 1 (ids 0–7, purged after). From node
2's host (so the client shared node 2's 1 GbE link), `HS_BENCH_ONLY="4 KiB random writes, QD32"` (then `QD1`)
`HS_BENCH_SECS=150 hyperstor-bench remote`, and 25 s in,
`hyperstorctl out --device 2000`, which moves about 125 of pool 1's
PGs to device 2001 by backfill. `in` after each run. A device that comes
back in still holds its data, so it is brought up to date by recovery,
not backfill, and shows no backfill. *Correction (2026-11-07):* only
within `STRAY_GRACE` (60 s, D177) of the move; device 2000's log shows
it deleted its copies a minute after each `out` here, so each `in` was a
backfill too (see 2026-11-07, finding 3).

| Run | Backfill | 4 KiB writes (ops/s) | p50 | p99 |
|---|---|---|---|---|
| No load | 35 s | – | – | – |
| Baseline, QD32 | – | 1,377 | 1.97 ms | 251 ms |
| During backfill, QD32 | 130 s | 1,028 | 2.31 ms | 267 ms |
| Baseline, QD1 | – | 256 | 0.88 ms | 104 ms |
| During backfill, QD1 | 64 s | 300 | 0.87 ms | 117 ms |

### Findings

1. **No reactor held for a device read, and no read timed out.**
   `hyperstor_push_rereads_total` stayed 0: writes spread over 128
   objects never hit one while its push was read, so the pilot didn't
   exercise the re-read path (the cluster test does).
2. **The sending nodes' connection writer held the reactor 100–125 ms,
   all on a CPU** (seven times, nodes 1 and 0): it joined every queued
   4 MiB push into one buffer. Fixed by I283.
3. **Node 0 held its reactor 100–506 ms inside `io_uring_enter`, off a
   CPU** (36 times, from the first baseline on, with or without
   backfill). Another session was building Rust on node 0's host, whose
   root RAID holds node 0's device files: I/O pressure stayed about 41%
   "full". This and finding 4, not the code, are why the baselines are
   a tenth of 2026-11-02's and p99 is in the hundreds of ms; not
   comparable. *Correction (2026-11-07):* that pressure figure
   doesn't show the builds contended for the disks; Hyperstor's own
   services account for it (see 2026-11-07, finding 4).
4. **Node 2 was reported silent, and reported its peers silent, many
   times** (43 reports in the hour), and was marked down and flapping
   after the runs. Its own reactor never held. During the runs, node
   2's link carried the client's traffic as well as its own, and the
   QD32 run's backfill into device 2001; some of those silences may be
   that. But after the load stopped, pings on the 1 GbE network to and
   from node 2's host still lost 2–20% of packets with the link idle,
   and none between nodes 0 and 1. Node 2's NIC counted no errors, drops
   or carrier changes. Seven hours later the loss was gone (0% each
   way, no silences, health ok). Cause unknown: the cable or switch,
   or something on node 2's host, which also runs other work (a VM,
   vGPU daemons; I/O pressure about 60% "some" when checked). Fewer
   silences involving node 2 were logged every day since 2026-11-02
   (8–40). The next run should drive the load from a host that isn't a
   node.

## 2026-11-07: the backfill test with the client off node 2 (pilot)

The test of 2026-11-06 rerun with the client on node 1's host, which is
on the same subnet as node 0's; node 2's host is behind a router. No
spare host could reach the nodes' network, so the client still shared
node 1's 1 GbE link. Every host ran the build from `main` installed that
morning, which has I283; node 0's host built nothing, and node 1's host
ran one `-j2` test build of another session. Same commands as
2026-11-06: `HS_BENCH_SECS=150 hyperstor-bench remote` with
`HS_BENCH_ONLY="4 KiB random writes, QD32"` (then `QD1`), and 25 s in,
`hyperstorctl out --device 2000`; `in` after each run.

| Run | Backfill | 4 KiB writes (ops/s) | p50 | p99 |
|---|---|---|---|---|
| Baseline, QD32 | – | 15,688 | 1.78 ms | 5.3 ms |
| During backfill, QD32 | 38 s (about 140 PGs) | 11,412 | 1.83 ms | 5.7 ms |
| Baseline, QD1 | – | 1,129 | 0.85 ms | 2.2 ms |
| QD1, after `out` | none seen | 1,116 | 0.81 ms | 3.2 ms |
| During backfill, QD1 (own run) | 38 s (about 130 PGs) | 943 | 0.79 ms | 1.8 ms |

### Findings

1. **No reactor held on any node,** in the baselines or the runs with
   `out` and `in`, and no re-read, stall or read timeout. On 2026-11-06
   the connection writer held reactors 100–125 ms seven times while the
   same number of PGs moved; I283 is the likely reason, though the load
   differed.
2. **The baselines are 11 times (QD32) and 4 times (QD1) those of
   2026-11-06, with p99 about 5 ms instead of 250 ms.** The client
   moved off node 2's host and its routed path, and node 0's host built
   nothing. Backfill under QD32 took about as long as with no load on
   2026-11-06 (38 s against 35 s) and cost 27% of the writes.
3. **The QD1 run had no backfill to measure:** pool 1 was clean at the
   first check, 4 s after `out`. Device 2001 still held the PGs' copies
   from the QD32 run: a device deletes a copy only once the PG has been
   served elsewhere for `STRAY_GRACE` (60 s, D177), and `out` came 35 s
   after `in`. Its log shows the deletions at 06:35–06:36 UTC, after the
   last `in`; device 2000 deleted its own about a minute after each
   `out`, so each `in` was a backfill (21–24 s, no load). A run of its
   own four hours later backfilled about 130 PGs in 38 s, costing 16%
   of the QD1 writes; again no reactor held, and 9 Raft heartbeat
   timeouts to node 2's member.
4. **I/O pressure on these hosts is Hyperstor's own waiting.** On
   nodes 0 and 1, `io.pressure` "full" was 55–80% for the whole host
   and at the same level in the cgroups of `hyperstord`, the map
   service and `hyperstor-vhost`, with no task in uninterruptible
   sleep and node 0's root RAID nearly idle. Tasks waiting in
   `io_uring_enter` with requests in flight count as I/O wait, so the
   figure doesn't show disk contention, here or on 2026-11-06.
5. **Node 2's routed path still shows under load.** Node 2 reported a
   peer silent twice (300 ms), and the map service leader on node 0's
   host logged 19 Raft heartbeat timeouts (50 ms) to node 2's member and
   3 to node 1's during the 15 minutes; none in the two quiet hours
   before. Before and after the runs, 500 pings at 10 ms between every
   pair of nodes lost none, but a 10 s TCP stream (about 0.6–0.9
   Gb/s) to or from node 2's host had 1,100–2,800 retransmits on the
   sending host, against 6–15 between nodes 0 and 1 (host-wide
   counters, so other traffic counts too). That makes the routed path
   the first suspect for the long tail of 1 MiB reads from node 2's
   host (2026-11-01, finding 4), not yet shown.

### 1 MiB reads from a node on each side of the router

Why 1 MiB reads lose throughput above QD1 (2026-11-01, finding 3).
Pool 1 as above (its NVMe devices out since 2026-11-01). `HS_BENCH_SECS=30
hyperstor-bench remote` with `HS_BENCH_ONLY="1 MiB reads, QD1;…QD2;…QD4"`
(QD1 and QD2 added to the bench by this change), twice from
each client host, alternating; each host's `nstat` counters around every
run. From node 1's host, reads of node 0 cross the switch and reads of
node 2 the router; from node 2's host, all remote reads cross the router.

| Client | QD1 | QD2 | QD4 |
|---|---|---|---|
| Node 1's host | 109 ops/s (114 MB/s), p99 15 ms | 94–97, p99 166–204 ms | 88–98, p99 250–261 ms |
| Node 2's host | 110–111 (115–117 MB/s), p99 14 ms | 105–108, p99 47–48 ms | 106–110, p99 112–174 ms |

| Client | Sender | Retransmits | Lost again | RTOs |
|---|---|---|---|---|
| Node 1's host | node 0 (switch) | 14,000–14,400 | 630–750 | 1–6 |
| | node 2 (router) | 26,300–26,900 | 1,710–1,760 | 51–53 |
| Node 2's host | node 0 (router) | 18,000–19,400 | 740–970 | 4–11 |
| | node 1 (router) | 17,100–17,600 | 960–1,020 | 13–15 |

Per run of all three tests, host-wide. No reactor held. While node 1's
host was the client, its device 1002 reported nodes 0 and 2 silent once
(300 ms), and the map service leader logged 16 Raft heartbeat timeouts
to node 1's member, 10 to node 2's.

6. **QD1 already fills the client's 1 GbE port** (114–117 MB/s), so
   more depth can't add throughput, only queue: QD2 and QD4 are
   1 GbE's line rate less what drops cost. Hyperstor doesn't lose
   throughput above QD1 in itself; from node 2's host it now holds
   106–110 ops/s at QD4, as the synthetic test of 2026-11-01 did.
7. **The tail is drops where several senders meet one 1 GbE port,
   and the routed path into node 1's host is the worst of them.** Every
   sender retransmits thousands of segments per run, on both kinds of
   path; but node 2's sends into node 1's host lose about twice as many
   and cost 50 retransmission timeouts (at least 200 ms each) a run,
   which is the p99 of 250 ms at QD4 with the client there. That path is node 2's host's
   router hop, the same that showed 1,100–2,800 retransmits in 10 s of
   one TCP stream (finding 5); why it drops more than the switch
   alone is not known. Fewer drops would need pacing or a
   shared window across a client's connections, or a faster network
   (G48), not changes on the data path.

## 2026-11-07: an RDMA baseline between two hosts (HS6)

What the fabric gives before any hyperstor code runs on it: the target
for HS6's transport. Two of the pilot's HGX A100 hosts (Linux 6.8.0,
ConnectX-6 HDR at 200 Gb/s, one InfiniBand fabric with one subnet
manager), one port on each, perftest from the distribution's packages:

```sh
ib_write_bw  -d mlx5_0 -D 3 -F --report_gbits [SERVER]
ib_write_lat -d mlx5_0 -D 3 -F [SERVER]
ib_send_lat  -d mlx5_0 -D 3 -F [SERVER]
```

| Test | Result |
|---|---|
| RDMA write, 64 KiB, one queue pair | 175.3 Gb/s (21.9 GB/s) |
| RDMA write latency, 2 bytes | 1.65 µs average |
| SEND latency, 2 bytes | 1.72 µs average |

### Findings

1. **The fabric's round trip is about 50 times shorter than hyperstor's
   software path.** A QD1 read costs about 40 µs end to end on loopback
   TCP and a replicated write about 90 µs (2026-10-20, end to end); one
   port answers in under 2 µs. HS5b's copies and HS6's transport both
   come out of those 40–90 µs.
2. **One port carries 22 GB/s**, about 20 times what one client reactor
   read over IPoIB in G47 (about 1 GB/s). Using it needs RDMA reads and
   writes started by the server (13-protocol.md §13.2), not more TCP
   streams.
3. **Both hosts have the verbs libraries, headers and perftest**, the
   ports are active, and the locked-memory limit is unlimited, so HS6 can
   be built and tested on them. Each also has a 100 GbE bond that offers
   RoCE v2 GIDs, for the RoCE side.

## 2026-11-07: payloads not copied into or out of frames (HS5b, I300)

`HS_BENCH_SECS=3 hyperstor-bench cluster mem 1` (the end-to-end
benchmark of 2026-10-20: a map service, three storage nodes of one
reactor each and a client in one process, loopback TCP, size 3) on one
of the pilot's HGX A100 hosts (Linux 6.8.0, other sessions' load about
2.3). Main at 48c8ed09 (before) and the same with I300 (after), run
alternately, three rounds each; medians, with the range of ops/s.

| Test | ops/s before | ops/s after | Change | p50 µs before → after |
|---|---|---|---|---|
| 4 KiB random writes, QD1 | 6758 (6699–6833) | 6719 (6641–6819) | −0.6% | 146 → 146 |
| 4 KiB random writes, QD32 | 23584 (22881–23589) | 23523 (23435–23679) | −0.3% | 1048 → 1021 |
| 4 KiB random reads, QD1 | 16854 (16473–16998) | 16683 (16437–16909) | −1.0% | 58 → 59 |
| 4 KiB random reads, QD32 | 50802 (50648–51179) | 51324 (51031–51325) | +1.0% | 415 → 407 |
| 1 MiB writes, QD4 | 504 (503–504) | 580 (579–585) | +15.1% | 7774 → 6719 |
| 1 MiB reads, QD1 | 756 (755–765) | 798 (789–802) | +5.6% | 1295 → 1223 |
| 1 MiB reads, QD2 | 1082 (1069–1086) | 1231 (1231–1237) | +13.8% | 1824 → 1550 |
| 1 MiB reads, QD4 | 1509 (1501–1516) | 1878 (1870–1881) | +24.5% | 2557 → 1960 |

Five more rounds of the two 4 KiB QD1 tests alone, 5 s each: writes
6745 → 6776 ops/s (+0.5%), reads 16685 → 16590 (−0.6%), the ranges
overlapping.

### Findings

1. **Large I/O gains 6–25%** from removing the copies of I300; the
   gain grows with queue depth, as more of each reactor's time went to
   copying.
2. **4 KiB is unchanged**, within the run-to-run range. A first
   comparison showed QD1 about 2% slower, but its two builds were on
   different commits of main (the change on an older one); built on the
   same commit, the difference went.
3. **1 MiB still takes 1.2 ms at QD1** over loopback: what is left is
   the client's copy into its frame, the engine's copy into an aligned
   buffer (I12), zeroed receive buffers, and the CRCs computed again by
   the engine. Those are the next HS5b items, with registered buffers.

## 2026-11-07: CRC32C at hardware speed (HS5b, I304)

What each step of a 1 MiB write or read costs on one of the pilot's HGX
A100 hosts (AMD EPYC 7742, Linux 6.8.0), from a small program built
with `--release` (2000 iterations after 20 to warm up):

| Step, per MiB | µs |
|---|---|
| memcpy, warm | 26.9 |
| memcpy, cold (a 64 MiB ring) | 138.9 |
| Zeroing in place | 15.2 |
| A fresh zeroed `Vec`, one write per page | 18.0 |
| CRC32C, `crc32c` 0.6.8 | 183.8 |
| CRC32C per 4 KiB block, `crc32c` 0.6.8 | 203.9 |
| CRC32C, `crc32c` 0.6.9 (or 0.6.8 built with SSE4.2) | 40.9 |
| CRC32C per 4 KiB block, `crc32c` 0.6.9 | 54.6 |

End to end, `HS_BENCH_SECS=3 hyperstor-bench cluster mem 1` as in the
section before: main at 944997d3 (before) and the same with `crc32c`
0.6.9 (after), run alternately, three rounds each; medians, with the
range of ops/s.

| Test | ops/s before | ops/s after | Change | p50 µs before → after |
|---|---|---|---|---|
| 4 KiB random writes, QD1 | 6702 (6697–6790) | 6858 (6785–6862) | +2.3% | 147 → 144 |
| 4 KiB random writes, QD32 | 23752 (23726–24065) | 24012 (23993–24367) | +1.1% | 1014 → 973 |
| 4 KiB random reads, QD1 | 16447 (16434–16795) | 17175 (17132–17234) | +4.4% | 61 → 58 |
| 4 KiB random reads, QD32 | 51859 (51133–51993) | 53087 (52890–54025) | +2.4% | 402 → 397 |
| 1 MiB writes, QD4 | 586 (581–590) | 756 (754–762) | +29.0% | 6590 → 5124 |
| 1 MiB reads, QD1 | 803 (803–810) | 1282 (1270–1285) | +59.7% | 1226 → 768 |
| 1 MiB reads, QD2 | 1218 (1215–1228) | 1875 (1871–1887) | +53.9% | 1557 → 973 |
| 1 MiB reads, QD4 | 1882 (1871–1897) | 2789 (2779–2824) | +48.2% | 1946 → 1333 |

### Findings

1. **CRCs were the largest cost per byte**: 184 µs per MiB, seven times
   a warm copy, taken about five times along a replicated write. With
   0.6.9 they cost 41 µs.
2. **The gain is larger than removing the copies** (I300: 6–25%), and
   adds to it: 1 MiB reads at QD1 now take 0.77 ms, from 1.3 ms before
   either change.
3. **The remaining copies and zeroing cost 15–30 µs per MiB each while
   warm**, so they matter less than the CRC the engine computes again
   (41 µs per node).

## 2026-11-08: The engine keeps the CRCs a write came with (HS5b, I306)

`HS_BENCH_SECS=3 hyperstor-bench cluster mem 1` on one of the pilot's
HGX A100 hosts (AMD EPYC 7742, Linux 6.8.0), as in the section before:
the `crc32c` 0.6.9 branch at cbf65f36 (before) and the same with the
engine taking the CRCs each node has checked on arrival (after), run
alternately, three rounds each; medians, with the range of ops/s.

| Test | ops/s before | ops/s after | Change | p50 µs before → after |
|---|---|---|---|---|
| 4 KiB random writes, QD1 | 6934 (6913–6950) | 6923 (6807–7012) | −0.2% | 143 → 142 |
| 4 KiB random writes, QD32 | 24930 (24787–25024) | 25371 (25105–25385) | +1.8% | 1063 → 1044 |
| 4 KiB random reads, QD1 | 17154 (17142–17230) | 17234 (17113–17244) | +0.5% | 58 → 58 |
| 4 KiB random reads, QD32 | 52158 (51853–52426) | 52737 (52369–52895) | +1.1% | 398 → 395 |
| 1 MiB writes, QD4 | 762 (755–766) | 803 (794–809) | +5.4% | 5032 → 4784 |
| 1 MiB reads, QD1 | 1298 (1284–1302) | 1299 (1293–1306) | +0.1% | 763 → 762 |
| 1 MiB reads, QD2 | 1877 (1868–1881) | 1882 (1881–1891) | +0.3% | 969 → 966 |
| 1 MiB reads, QD4 | 2793 (2770–2830) | 2835 (2788–2850) | +1.5% | 1338 → 1328 |

### Findings

1. **1 MiB writes gain 5%**, with no overlap between the runs: one CRC
   pass less on each of the three nodes, about 55 µs per MiB each (the
   per-block cost in the section before).
2. **Reads and 4 KiB writes don't change** beyond the run-to-run range:
   reads never took the engine's write path, and at 4 KiB a CRC costs
   about 0.2 µs.

## 2026-11-08: opening a shard with the log look-ahead (I308)

A shard's open now reads the rest of its log ring after the scan stops
(D266). The ring is at most 1 GiB (262,144 blocks), the size of every
shard of 16 GiB or more. Measured on one of the pilot's HGX A100 hosts
(Linux 6.8.0, root filesystem on two NVMe drives in RAID 1, other
sessions' load), with a throwaway test around `hyperstor_engine::open`:
a 4 GiB file, zeroed by writing, formatted with one shard and a 1 GiB
ring, `FileDev` with and without `O_DIRECT`, opened three times.

| Build | Open, `O_DIRECT` | Open, page cache |
|---|---|---|
| Before (no look-ahead) | 1.6–2.0 ms | — |
| Look-ahead, a fresh 16 MiB buffer per read | 1.11 s | 0.76 s |
| Look-ahead, one 16 MiB buffer reused | 0.43–0.47 s | 0.20–0.21 s |

The same 1 GiB file read with `dd iflag=direct`: 2.7 s at `bs=1M`,
0.54 s at 4M, 0.46 s at 16M.

### Findings

1. **A fresh zeroed buffer per read cost more than the reads**: each
   16 MiB allocation is new pages, faulted in by the read. One buffer
   for the whole look-ahead takes 60% off.
2. **What is left is the read itself**, about 2.3 GB/s here, so a
   restart costs about half a second a shard on this host, once. The
   hash chain (D266) doesn't remove the read: a gap is proven only by a
   record found after it.

## 2026-11-09: A client's write sent from its own buffer (HS5b, I324)

`HS_BENCH_SECS=3 hyperstor-bench cluster mem 1` on one of the pilot's
HGX A100 hosts (AMD EPYC 7742, Linux 6.8.0), as in the sections before:
main at 00b3fa7f (before) and the same with each chunk's piece of a
client's write sent from the caller's buffer (after), run alternately,
three rounds each; medians, with the range of ops/s.

| Test | ops/s before | ops/s after | Change | p50 µs before → after |
|---|---|---|---|---|
| 4 KiB random writes, QD1 | 6556 (6547–6614) | 6570 (6516–6617) | +0.2% | 153 → 152 |
| 4 KiB random writes, QD32 | 25506 (25221–25560) | 25344 (25079–25602) | −0.6% | 1002 → 1019 |
| 4 KiB random reads, QD1 | 17164 (17043–17308) | 17176 (17163–17372) | +0.1% | 58 → 58 |
| 4 KiB random reads, QD32 | 51716 (51487–52362) | 51690 (51511–51906) | −0.1% | 404 → 407 |
| 1 MiB writes, QD4 | 799 (796–800) | 833 (827–835) | +4.3% | 4867 → 4627 |
| 1 MiB reads, QD1 | 1296 (1294–1317) | 1295 (1284–1315) | −0.1% | 759 → 758 |
| 1 MiB reads, QD2 | 1873 (1872–1899) | 1883 (1875–1913) | +0.5% | 971 → 964 |
| 1 MiB reads, QD4 | 2806 (2804–2817) | 2817 (2801–2822) | +0.4% | 1331 → 1329 |

### Findings

1. **1 MiB writes gain 4%**, with no overlap between the runs: one copy
   of each write less on the client, which in this benchmark shares the
   host with the three nodes.
2. **Nothing else changes** beyond the run-to-run range: reads send no
   payload, and pieces under 16 KiB are still copied into their frame.

## 2026-11-09: Buffers not zeroed before they are overwritten (HS5b, I327)

What allocating, filling and checking a 1 MiB buffer costs on one of
the pilot's HGX A100 hosts (AMD EPYC 7742, Linux 6.8.0, glibc malloc),
from a small program built with `--release` (3000 iterations after 50
to warm up), per MiB:

| Step | Main thread, µs | Page faults | Spawned thread, µs |
|---|---|---|---|
| `Vec` of 1 MiB, filled by a copy | 24–28 | 0 | 28 |
| 4 KiB-aligned allocation of 1 MiB, filled by a copy | 599 | 257 | 28 |
| 4 KiB-aligned allocation of 256 KiB, filled by a copy | 632 | 260 | 25 |
| Over-allocated by 4 KiB and aligned by hand, copy | 15 | 0 | 15 |
| CRC32C per 4 KiB block (check on arrival) | 56 | 0 | — |
| Check, then zeroed aligned allocation and copy | 685 | — | — |
| Copy and check fused, block by block | 667 | — | — |

End to end, `HS_BENCH_SECS=3 hyperstor-bench cluster mem 1` as in the
sections before: main at c0a522c5 (before) and the same with neither
receive buffers nor the engine's aligned copies zeroed (after), run
alternately, three rounds each; medians, with the range of ops/s.

| Test | ops/s before | ops/s after | Change | p50 µs before → after |
|---|---|---|---|---|
| 4 KiB random writes, QD1 | 6371 (6347–6408) | 6384 (6353–6407) | +0.2% | 157 → 156 |
| 4 KiB random writes, QD32 | 24126 (23093–24354) | 24365 (23201–24453) | +1.0% | 1054 → 1091 |
| 4 KiB random reads, QD1 | 16664 (16318–16715) | 16677 (16666–16786) | +0.1% | 61 → 61 |
| 4 KiB random reads, QD32 | 50364 (49687–50473) | 50756 (50222–50996) | +0.8% | 418 → 412 |
| 1 MiB writes, QD4 | 799 (786–812) | 835 (817–839) | +4.5% | 4841 → 4607 |
| 1 MiB reads, QD1 | 1267 (1248–1289) | 1254 (1237–1275) | −1.0% | 778 → 781 |
| 1 MiB reads, QD2 | 1858 (1841–1868) | 1861 (1802–1874) | +0.2% | 979 → 972 |
| 1 MiB reads, QD4 | 2755 (2750–2777) | 2795 (2762–2829) | +1.5% | 1356 → 1313 |

### Findings

1. **1 MiB writes gain 4.5%**, with no overlap between the runs: a
   replicated write zeroed six buffers of its size (the primary's and
   two replicas' receive buffers and the three nodes' aligned copies).
2. **Reads don't move beyond the run-to-run range**: they zero one
   buffer, the client's.
3. **Fusing the check with the copy isn't worth it**: the CRC is limited
   by its instruction, not by reading memory, so it saves about 15 µs
   per MiB, and would move the check into the engine's commit loop.
4. **Large 4 KiB-aligned allocations on the main thread fault every
   page in**, 20 times the cost of the copy; on other threads, and for
   a `Vec`, glibc reuses its heap. The daemon allocates on its reactor
   threads; `hyperstor-bench engine` runs on the main thread, so its
   large reads and writes carry this cost.

## 2026-11-10: Write data written from the buffer it arrived in (HS5b, I343)

`HS_BENCH_SECS=3 hyperstor-bench cluster mem 1` on one of the pilot's
HGX A100 hosts (AMD EPYC 7742, Linux 6.8.0), as in the sections before:
main at 89d9a494 (before) and the same with large request payloads
received into aligned buffers and written from them (after), run
alternately, three rounds each; medians, with the range of ops/s.

| Test | ops/s before | ops/s after | Change | p50 µs before → after |
|---|---|---|---|---|
| 4 KiB random writes, QD1 | 6358 (6289–6396) | 6334 (6215–6388) | −0.4% | 156 → 157 |
| 4 KiB random writes, QD32 | 23493 (23303–23647) | 23362 (23352–23630) | −0.6% | 1018 → 1037 |
| 4 KiB random reads, QD1 | 16971 (16803–17067) | 17072 (16790–17088) | +0.6% | 59 → 59 |
| 4 KiB random reads, QD32 | 51730 (51548–51984) | 51858 (50954–52519) | +0.2% | 407 → 402 |
| 1 MiB writes, QD4 | 871 (855–889) | 957 (926–961) | +9.9% | 4371 → 4020 |
| 1 MiB reads, QD1 | 1300 (1292–1308) | 1293 (1291–1313) | −0.5% | 762 → 763 |
| 1 MiB reads, QD2 | 1895 (1858–1914) | 1877 (1864–1883) | −0.9% | 955 → 956 |
| 1 MiB reads, QD4 | 2815 (2806–2908) | 2848 (2848–2888) | +1.2% | 1293 → 1284 |

### Findings

1. **1 MiB writes gain 10%**, with no overlap between the runs: four
   copies of each write less (the primary's clone and its aligned copy,
   and each replica's aligned copy).
2. **Small writes pay nothing once the shared buffer is kept off their
   path.** A first version wrapped every frame's payload, replies and
   empty ones included, and every engine write in a shared buffer: two
   runs of the same A/B had 4 KiB writes at −2.2% and −1.1% (QD1) and
   −2.4% and −1.5% (QD32), outside the runs' range, with 1 MiB writes
   at +12.0% and +9.4%. Without those allocations they are within it.
3. **Reads don't change**: they carry no request payload.

## 2026-11-10: Commit rounds by `fdatasync` and by FUA (#248, G57, I345)

`hyperstor-bench commit` on one of the pilot's hosts (AMD EPYC 7282,
16 cores, Linux 6.8.0), on a 2 GiB file on an ext4 partition of a
drive the pilot doesn't use: a WD SN770 1 TB (DRAM-less, volatile
write cache, `queue/fua` 1, no power-loss protection, firmware
731100WD). The host was otherwise idle. The file is
preallocated and written once, so every write overwrites an allocated
block and ext4 has no metadata to commit.

```sh
cargo build --release -p hyperstor-bench
HS_BENCH_SECS=10 target/release/hyperstor-bench commit <scratch>/dev.img 2   # three times
```

A round is N 4 KiB writes at random offsets, made durable three ways,
one round at a time through one io_uring (`O_DIRECT`):

- **writes, then `fdatasync`**: what the engine does (§7.3), two waits;
- **writes + drained `fdatasync`**: the same in one submit, the
  `fsync` marked `IOSQE_IO_DRAIN`;
- **`RWF_DSYNC` writes**: each write durable by itself.

Medians of the three runs (p99 ranges in brackets):

| Round | Durable by | rounds/s | p50 µs | p99 µs | flushes per round |
|---|---|---|---|---|---|
| 1 × 4 KiB | writes, then `fdatasync` | 5194 | 187 | 250 (245–259) | 1 |
| 1 × 4 KiB | writes + drained `fdatasync` | 5124 | 191 | 246 (245–247) | 1 |
| 1 × 4 KiB | `RWF_DSYNC` | **5965** | **166** | **184** (184–187) | 0 |
| 8 × 4 KiB | writes, then `fdatasync` | **5306** | **178** | **255** (254–257) | 1 |
| 8 × 4 KiB | writes + drained `fdatasync` | 5111 | 183 | 321 (263–480) | 1 |
| 8 × 4 KiB | `RWF_DSYNC` | 4192 | 228 | 290 (287–484) | 0 |
| 32 × 4 KiB | writes, then `fdatasync` | **2894** | **321** | **532** (443–784) | 1 |
| 32 × 4 KiB | writes + drained `fdatasync` | 2822 | 324 | 568 (502–877) | 1 |
| 32 × 4 KiB | `RWF_DSYNC` | 1903 | 483 | 1839 (932–2371) | 0 |

A block trace of a 1-second pass (bpftrace on `block:block_rq_issue`)
showed what reached the drive: 26,218 flushes (`FF`) for the
`fdatasync` rounds, one each, and 99,650 writes with FUA (`WFS`) for
the `RWF_DSYNC` rounds, one per block, with no flush. So ext4 sends
`RWF_DSYNC` on an overwrite as FUA, as 08-engine.md §6.2 assumed.

### Findings

1. **A one-block round is faster with FUA**: 11% lower p50, 26% lower
   p99 and 15% more rounds per second. The write and its durability
   are one command instead of two.
2. **Rounds of several blocks are slower with FUA**, and more so the
   larger the round: 21% fewer rounds at 8 blocks, 34% fewer at 32,
   and at 32 a p99 more than three times as high. Each FUA write is programmed to flash
   by itself, while one flush covers every write of the round. The
   drive has no DRAM, so this may differ on drives that have it.
3. **Submitting the `fdatasync` with the writes gains nothing**: the
   drained `fsync` waits for the writes in the kernel instead of in the
   engine, and the device round trips are the same.
4. So, on a drive with a volatile cache: FUA for a round of one block,
   a flush for larger rounds. The engine's rounds are usually several
   blocks (data and log records), so this is a small gain; a drive
   whose cache is write-through needs neither (the kernel drops both).

Not measured, as the host has no namespace the engine could own: NVMe
passthrough (`uring_cmd` on `/dev/ngXnY`) with FUA, polled queues
(`nvme.poll_queues` is 0), and a drive with power-loss protection
(G57 stays open for them).

## 2026-11-10: The map service's commits with checkpointed applies (I341)

The map service flushes each applied Raft entry unless
`RaftSettings::checkpointed_applies` is on (glidex D31), which defers the
flush to a checkpoint every 100 entries or 1 s. A/B in the same run, back
to back, twice per host: three members over loopback TCP, their stores
and Raft logs on the disk under test, the leader committing 500 map
changes one after another (each waits for its commit). Two maps (3 pools
of 128 or 2048 PGs, 3 copies) and two changes: the map's head alone (an
epoch), and a device out or in, which moves PGs (the map is recomputed
between commits: outside the latencies, inside commits per second).

```sh
hyperstor-bench mapcommit <scratch dir on the disk> 500
```

**prism2** (AMD EPYC 7742, kernel 6.8; ext4 on md RAID1 of two Samsung
PM983, write cache write through): p50 ms, run 1 / run 2.

| Map | Change | off p50 | on p50 | off p99 | on p99 | off per s | on per s |
|---|---|---|---|---|---|---|---|
| 4 nodes, 3x128 PGs | epoch | 2.05 / 2.02 | 1.75 / 1.95 | 3.80 / 3.60 | 3.32 / 3.61 | 451 / 460 | 527 / 472 |
| 4 nodes, 3x128 PGs | device out/in | 4.52 / 4.76 | 4.13 / 4.66 | 5.56 / 5.52 | 5.09 / 5.44 | 155 / 187 | 223 / 201 |
| 32 nodes, 3x2048 PGs | epoch | 8.65 / 9.18 | 8.06 / 8.43 | 10.87 / 12.21 | 10.35 / 10.45 | 114 / 96 | 119 / 114 |
| 32 nodes, 3x2048 PGs | device out/in | 12.32 / 12.01 | 10.32 / 10.48 | 13.88 / 14.64 | 14.91 / 14.46 | 42 / 42 | 45 / 44 |

**gpu-dev2** (AMD EPYC 9124, kernel 7.0; ext4 on a WD SN770, write
cache write back):

| Map | Change | off p50 | on p50 | off p99 | on p99 | off per s | on per s |
|---|---|---|---|---|---|---|---|
| 4 nodes, 3x128 PGs | epoch | 2.11 / 2.15 | 1.93 / 2.06 | 3.71 / 3.74 | 3.47 / 3.71 | 453 / 447 | 495 / 463 |
| 4 nodes, 3x128 PGs | device out/in | 4.62 / 4.64 | 4.91 / 4.78 | 6.23 / 6.07 | 6.41 / 5.98 | 200 / 203 | 193 / 193 |
| 32 nodes, 3x2048 PGs | epoch | 11.08 / 11.40 | 11.09 / 11.33 | 14.88 / 14.80 | 14.85 / 14.94 | 93 / 89 | 91 / 87 |
| 32 nodes, 3x2048 PGs | device out/in | 15.83 / 15.38 | 13.90 / 14.03 | 17.36 / 18.07 | 17.33 / 16.66 | 35 / 36 | 43 / 41 |

Maxima were 4–8 ms on the small map and 15–300 ms on the large one, in
either setting and on both hosts, with no pattern between them.

### Findings

1. **Checkpointed applies save 10–15% of a commit that moves PGs on a
   large map** (12.2 → 10.4 ms on prism2, 15.6 → 14.0 ms on gpu-dev2, at
   p50), and 3–15% of a head-only change on prism2; elsewhere the
   difference is within the run-to-run range. p99 isn't worse.
2. **The apply's flush isn't what a commit waits for.** Even on the
   consumer drive with a write-back cache, a commit of the map's head
   takes 2 ms either way: the Raft log's flush on a majority and the
   round trips remain, and they are the same in both settings.
3. **The map's size is**: the same change costs 2 ms on the small map
   and 8–11 ms on the large one, which writes and compares 6144 PG rows
   (`store::save` reads every PG row to find the changed ones). A large
   cluster's commits would gain more from saving only what changed than
   from either flush setting.
4. **Keeping checkpointed applies on is safe on these numbers:** a small
   gain, no loss, and `--force-alone` re-applies the log first (I341).

## 2026-11-10: HS5b, before and after: CPU and latency per operation (I346)

`HS_BENCH_SECS=3 hyperstor-bench cluster mem 1` on one of the pilot's
HGX A100 hosts (AMD EPYC 7742, Linux 6.8.0): main at 48c8ed09, before
HS5b's first change (I300), against main at d7d47c2b, after its last
(I343), both with the CPU lines added to the benchmark (I346). Run
alternately, five rounds each; medians, with the range of CPU per
operation. CPU per operation is the CPU time of every thread of the
process (the client, the map service and the three nodes of one reactor
each) over a test, divided by its operations; idle, before the tests,
the process takes 0.01 s of CPU per second in both. The client's own
copy of each write's data (`data.clone()` in the benchmark loop) is
counted in both.

| Test | ops/s before → after | p50 µs before → after | p99 µs before → after | CPU µs per op before → after | CPU change |
|---|---|---|---|---|---|
| 4 KiB random writes, QD1 | 6752 → 6385 (−5.4%) | 146 → 155 | 168 → 179 | 207 (207–208) → 222 (217–222) | +6.8% |
| 4 KiB random writes, QD32 | 23312 → 23638 (+1.4%) | 1053 → 1054 | 3032 → 3791 | 154 (153–155) → 150 (148–152) | −2.2% |
| 4 KiB random reads, QD1 | 16863 → 17263 (+2.4%) | 59 → 58 | 71 → 70 | 63 (63–64) → 62 (62–67) | −1.6% |
| 4 KiB random reads, QD32 | 50744 → 52114 (+2.7%) | 417 → 402 | 1415 → 1384 | 48 (48–48) → 46 (46–48) | −4.3% |
| 1 MiB writes, QD4 | 506 → 953 (+88.3%) | 7717 → 4007 | 13519 → 9585 | 5356 (5345–5502) → 2953 (2922–3028) | −44.9% |
| 1 MiB reads, QD1 | 752 → 1291 (+71.7%) | 1301 → 762 | 1668 → 1061 | 1627 (1599–1637) → 1035 (1033–1060) | −36.4% |
| 1 MiB reads, QD2 | 1066 → 1900 (+78.2%) | 1848 → 953 | 2622 → 1696 | 1596 (1572–1642) → 1007 (988–1012) | −36.9% |
| 1 MiB reads, QD4 | 1487 → 2850 (+91.7%) | 2592 → 1283 | 4633 → 2638 | 1608 (1573–1637) → 986 (977–993) | −38.7% |

4 KiB random writes at QD1 alone, 15 s per run, alternately, three
rounds each:

| Test | ops/s before → after | p50 µs before → after | CPU µs per op before → after |
|---|---|---|---|
| 4 KiB random writes, QD1, 15 s | 6333 (6280–6474) → 6724 (6501–6755), +6.2% | 150 → 144 | 220 (216–220) → 208 (208–213), −5.5% |

With the memory devices warmed (written once from end to end before the
nodes start, as the benchmark now does: I346), the same 3 s test, five
rounds each, alternately:

| Test | ops/s before → after | CPU µs per op before → after |
|---|---|---|
| 4 KiB random writes, QD1, warm devices | 6827 (6041–6884) → 7210 (7149–7245), +5.6% | 203 (202–227) → 194 (192–195), −4.8% |

### Findings

1. **Large I/O does nearly twice the work per second at 36–45% less
   CPU per operation.** 1 MiB writes go from 506 to 953 ops/s and from
   5.4 ms to 3.0 ms of CPU each; 1 MiB reads from 1.6 ms to 1.0 ms of
   CPU each. The copies HS5b removed (I300, I324, I327, I343), the CRC32C
   at hardware speed (I304) and the CRCs kept from the wire (I306)
   together.
2. **4 KiB reads gain 2–3%, and use 2–4% less CPU.**
3. **4 KiB writes use 5% less CPU per operation in a 15 s run.** In the
   3 s suite they look 5% slower: they are the first test after the
   shards open, and on the benchmark's memory devices that start costs
   more since #257 (I346). Bisected over the 48 merges between the two
   commits: #254 at 201–203 µs of CPU per write and #257 at 215–220
   (five rounds each, alternately; 195 against 210 with one codegen unit
   and fat LTO, so not code layout). #257 changed only how a shard
   opens: its look-ahead reads the whole log ring, and on a `MemDev`
   (`vec![0; n]`, untouched pages) that maps the ring to the zero page,
   so each first write to a ring page afterwards replaces a mapped page
   instead of filling an empty one. The run takes about 58,000 more
   minor faults (535,000 against 477,000), and over 15 s the two builds
   are the same (200–203 against 200–204 µs). A real device, read and
   written with `O_DIRECT`, has no such faults. With warmed devices the
   3 s test shows what the 15 s one does: 5% less CPU per write.
4. **What a 4 KiB operation still costs**, in CPU of the whole process:
   about 210 µs for a replicated write, across the client, the primary
   and two replicas, and 62 µs for a read at QD1. With 4 KiB of data
   that is a cost per request, not per byte; how it splits between
   system calls, the reactor, encoding and the engine's commit isn't
   measured here (`perf` isn't open to users on this host,
   `perf_event_paranoid` 4). That is what HS6 starts from.

## 2026-11-11: VM disks through `hyperstor-vhost`: one reactor's ceiling, and spinning (I350)

Question: what would adaptive polling and a reactor per NUMA node
(11-frontends.md §11.1, HS3) gain? fio 3.36 (`libaio`, direct) in Cloud
Hypervisor v53.0 guests (2 vCPUs, 1 GiB, two queues of 128; the guest
kernel 6.8.0) on volumes served by `hyperstor-vhost`, on a development
host (AMD EPYC 7742, two sockets, 8 NUMA nodes, Linux 6.17.0). The
cluster is `hyperstor-test`'s all-in-one, three nodes of 1 GiB with
three copies, on the same host, with its data on tmpfs; so these are
the frontend's costs over loopback, not a storage host's. The harness is
`crates/hyperstor-test/tests/vm_bench.rs`:

```sh
ln -s /dev/shm/e2e target/tmp/e2e    # the scratch directory on tmpfs
HS_VMB=1 HS_VMB_VMS=1,2,4,8 HS_VMB_SVCS=1 cargo test --release -p hyperstor-test --test vm_bench -- --nocapture
HS_VHOST_SPIN_US=200 HS_VMB=1 ...    # the reactor's completion spin in hyperstor-vhost
```

Runs alternated, three rounds each; medians, with ranges. CPU is
`hyperstor-vhost`'s user and system time over a boot (fill and jobs).

### One reactor's ceiling

Every VM at QD32 on its own volume, 10 s per job (2 s ramp), each VM
over 64 MiB; one `hyperstor-vhost` process (today's one reactor for
every disk) against two, each serving half the VMs:

| VMs | 4 KiB random reads, 1 process | 2 processes | 4 KiB random writes, 1 process | 2 processes |
|---|---|---|---|---|
| 1 | 36753 (36317–36902) | 37001 (33277–37306) | 20983 (20007–21120) | 19503 (19244–20818) |
| 2 | 34569 (33643–36631) | 65750 (63326–70766) | 19558 (18342–23186) | 21106 (19932–22134) |
| 4 | 34410 (33649–35104) | 67845 (60010–68046) | 21132 (17599–21340) | 22131 (19438–23639) |
| 8 | 33835 (33293–34143) | 65857 (60899–67602) | 20820 (20767–22227) | 21715 (20129–23134) |

IOPS are the sum over the VMs. With one process, reads took 12.0–12.4 s
of its CPU in a 14 s boot (12 s of jobs), one core; with two, 24 s.

### Spinning

One VM, each job over 256 MiB (the harness now writes 128 MiB, so that
eight VMs after it don't fill the cluster), 10 s (2 s ramp); the
reactor's completion spin off (as today) against 200 µs (hyperstord's
default, `--spin-us`):

| Job | IOPS, no spin | IOPS, spin 200 µs | Mean latency µs | p99 µs |
|---|---|---|---|---|
| 4 KiB random reads, QD1 | 8879 (8845–9328) | 9875 (9782–9903), +11.2% | 112 → 101 | 138 → 119 |
| 4 KiB random writes, QD1 | 4196 (3831–4359) | 4219 (4173–4679), +0.5% | 238 → 236 | 296 → 305 |
| 4 KiB random reads, QD32 | 37164 (35295–37768) | 35477 (34577–37377), −4.5% | 861 → 902 | 1744 → 1826 |
| 4 KiB random writes, QD32 | 20254 (18700–20360) | 20300 (19196–20881), +0.2% | 1579 → 1576 | 3325 → 3260 |
| 1 MiB reads, QD4 | 1451 (1168–1480) | 1397 (1271–1476), −3.7% | 2755 → 2861 | 4685 → 4685 |
| 1 MiB writes, QD4 | 980 (890–991) | 908 (891–1024), −7.3% | 4076 → 4403 | 5996 → 6651 |

`hyperstor-vhost` took 45.6 s of CPU over the six jobs (75 s) without
the spin and 68.7 s with it (+51%).

### Findings

1. **One reactor is a host's ceiling for VM disks.** One
   `hyperstor-vhost` process serves about 35,000 4 KiB reads a second
   whatever the number of VMs, at one core: about 30 µs of its CPU per
   read. Two processes double it (66,000), so reactors per NUMA node
   should scale about as far as cores are given to them. A storage
   host's NVMe drives serve far more; this is the frontend's limit,
   and RDMA doesn't lift it (the cost is CPU in the frontend, not the
   network).
2. **Writes here are the test cluster's limit** (about 21,000 a second
   with three nodes sharing one host), not the frontend's: one process
   ran under a core (9.5–10.6 s). At about 38 µs of its CPU per write
   (an upper bound), one reactor would cap a host near 25,000 writes a
   second.
3. **Spinning only helps latency-bound reads.** 4 KiB reads at QD1:
   +11% IOPS, −10% latency, −14% at p99. Nothing at QD32 or for writes,
   whose QD1 latency is the cluster's commit. It costs half again the
   CPU, spent while waiting. Polling the virtqueues as §11.1 describes
   would also save the guest's notification exits, a few µs more.
4. **So:** reactors per NUMA node first (01-implementation-notes.md
   I350); adaptive polling as an option for latency-critical VMs, not
   the default.

## 2026-11-11: A guest's NUMA node as `hyperstor-vhost` sees it (G59)

Question (D292): can `hyperstor-vhost` place a disk on the reactor of
its guest's NUMA node from the guest's memory alone? A development host
(AMD EPYC 7742, two sockets, 8 NUMA nodes, Linux 6.17.0), Cloud
Hypervisor v53.0 and QEMU 8.2.2, 1 GiB guests on memfd memory with a
volume through `hyperstor-vhost`. No hugepages: the host had none
reserved.

1. **The system calls.** A memfd mapped and bound to a node with
   `mbind(MPOL_BIND)`, then mapped again in the same process and in
   another one: `get_mempolicy(MPOL_F_ADDR)` on the other mappings
   returns `bind` and the node (1 and 5 tried), before and after their
   pages are faulted in, and the pages land on that node. A memfd's
   policy is shared by every mapping of it.
2. **Real hypervisors.** `crates/hyperstor-test/tests/vm_numa.rs`
   (`HS_G59=1`) boots each guest, writes 768 MiB into its root
   filesystem, then 48 MiB to the disk and back three times, and samples
   `/proc/<pid>/numa_maps` (the kernel's `get_vma_policy`, as
   `get_mempolicy(MPOL_F_ADDR)` uses) of `hyperstor-vhost` and of the
   hypervisor every 250 ms:

| Guest | Policy in `hyperstor-vhost`'s mapping | Seen at | Pages `hyperstor-vhost` touched | The hypervisor's pages |
|---|---|---|---|---|
| Cloud Hypervisor, `host_numa_node=3` | `bind:3` | 0.75 s, at the memory table | 2 MiB, node 3 | not readable from another process |
| Cloud Hypervisor, unbound | `default` | 0.50 s | 2 MiB, node 7 | not readable from another process |
| QEMU, `host-nodes=3,policy=bind` | `bind:3` | 0.26 s | 2 MiB, node 3 | 580 MiB, node 3 |
| QEMU, unbound | `default` | 0.26 s | 2 MiB, node 7 | 595 MiB, node 7 |

### Findings

1. **A bound guest's node is known when the memory table arrives**,
   under both hypervisors, from `hyperstor-vhost`'s own mapping, before
   the guest has faulted in more than a few MiB. D292's placement works
   as decided.
2. **An unbound guest's I/O buffers tell its node.** The pages
   `hyperstor-vhost` touches for I/O were on the node holding the rest
   of the guest's memory from the first I/O, about a second after boot.
   `move_pages` on the buffers it already maps gives that without
   faulting in guest memory itself; a read of an unfaulted memfd page
   would allocate it under `hyperstor-vhost`'s policy.
3. **Cloud Hypervisor's `/proc/<pid>/numa_maps` read empty from another
   process of the same user**, so the hypervisor's own view isn't a
   source to rely on.
4. **Open:** hugepage-backed guests (hugetlbfs has its own policy
   handling), and guests large enough to spread over several nodes.

## 2026-11-11: VM disks on a reactor per NUMA node (I357)

Question: does a reactor per NUMA node (D290–D292) lift the one-reactor
ceiling measured above (I350), and does a guest whose memory isn't
bound land on its own node's reactor? Same host, guests, cluster and
harness as that section; `vm_bench.rs` gained `HS_VMB_CPUS` (the
service's `--cpus`), `HS_VMB_NODES` (VM `i` on the `i`-th node: memory
bound with `host_numa_node`, the process pinned with `taskset` to the
node's CPUs but its first, which is the reactor's) and
`HS_VMB_UNBOUND=1` (pinned, memory not bound). One `hyperstor-vhost`
process; each VM at QD32 on its own volume, 10 s per job, one round
each (so ±5% or so, as the ranges above):

```sh
ln -s /dev/shm/e2e target/tmp/e2e
HS_VMB=1 HS_VMB_JOBS= HS_VMB_CPUS=48,80 HS_VMB_NODES=3,5 HS_VMB_VMS=2,4 \
  cargo test --release -p hyperstor-test --test vm_bench -- --nocapture
```

| Reactors (`--cpus`) | VMs, nodes | 4 KiB random reads | `hyperstor-vhost` cores | 4 KiB random writes |
|---|---|---|---|---|
| 1 (48) | 2, nodes 3 and 5 | 31370 | 0.89 | 20077 |
| 1 (48) | 4 | 31147 | 0.86 | 20346 |
| 2 (48, 80) | 2, bound | 67440 | 1.75 | 19382 |
| 2 (48, 80) | 4, bound | 54744 | 1.58 | 17822 |
| 2 (48, 80) | 2, not bound | 67286 | 1.76 | 23300 |
| 2 (48, 80) | 4, not bound | 61075 | 1.59 | 23088 |
| 4 (48, 80, 96, 112) | 4, nodes 3, 5, 6, 7 | 79585 | 2.60 | 21195 |
| 4 | 8 | 88332 | 2.91 | 22770 |

- **Every disk ran where it should.** Bound guests went to their node's
  reactor at connect: with two reactors, one disk each for 2 VMs and
  two each for 4; with four, one and two each. Guests not bound started
  on the least-loaded reactor and moved to their pages' node within the
  first seconds of I/O: the same split.
- **Reads scale with reactors, up to a ceiling elsewhere.** One reactor
  serves 31,000 reads a second at one core, as before (the 35,000 above
  was unpinned). Two serve 2.1 times that with 2 VMs, as two processes
  did (65,750). Four serve 80,000–88,000, not 4 times: at 2.6–2.9 cores
  the reactors aren't full, so something else is the limit, most likely
  the test cluster's three storage nodes on the same host (not
  measured here). A host's storage cluster sets that limit in
  production.
- **Writes don't change** (about 20,000 a second): the test cluster's
  three copies bind them, as above.
- Pinning a guest that isn't bound still gets the full gain: the move
  costs nothing measurable over 10 s.

## 2026-11-11: A polled VM disk (D293, I359)

Question: what does a disk attached with `poll` (D293) give a VM, and
what does it cost? Same host, guest, cluster and harness as the
sections above; `vm_bench.rs` gained `HS_VMB_POLL=1` (the disk attached
with `"poll": true`). One VM, its memory bound to node 3 and its process
pinned there, its disk on the reactor on CPU 48 (`HS_VMB_CPUS=48
HS_VMB_NODES=3 HS_VMB_VMS=1`), `--poll-us` at its default (50 µs),
10 s per job, four rounds alternating off and on:

```sh
HS_VMB=1 HS_VMB_RT=10 HS_VMB_VMS=1 HS_VMB_CPUS=48 HS_VMB_NODES=3 \
  HS_VMB_JOBS=randread-4k-1,randwrite-4k-1,randread-4k-32 [HS_VMB_POLL=1] \
  cargo test --release -p hyperstor-test --test vm_bench -- --nocapture
```

| 4 KiB, one VM | off (4 rounds) | mean | polled (4 rounds) | mean | |
|---|---|---|---|---|---|
| reads/s, QD1 | 8,065 · 8,633 · 6,742 · 6,814 | 7,564 | 7,924 · 9,649 · 9,868 · 9,453 | 9,224 | +22% |
| read latency, QD1 (µs) | 123 · 115 · 148 · 146 | 133 | 126 · 103 · 101 · 105 | 109 | −18% |
| writes/s, QD1 | 3,750 · 4,053 · 4,019 · 3,800 | 3,906 | 3,922 · 4,175 · 4,486 · 4,384 | 4,242 | +9% |
| reads/s, QD32 | 35,737 · 35,510 · 32,817 · 32,354 | 34,105 | 26,793 · 33,236 · 32,649 · 33,696 | 31,594 | −7% |
| service CPU over the three jobs (s of 38) | 19.5 · 19.6 · 20.2 · 20.4 | 19.9 | 36.1 each | 36.1 | +81% |

- **Polling helps one request at a time:** QD1 reads a fifth faster and
  about 24 µs sooner, p99 too (150–187 µs to 124–154 µs); writes, which
  wait on three copies, a tenth. The first polled round was the
  slowest of the four, as if the first run after a build were cold.
- **Deep queues gain nothing, and may lose a little:** at QD32 the reactor
  is already busy, and the ring's extra passes take some of its time
  (−3% leaving out the first polled round).
- **It costs about a core while the disk is busy:** the reactor doesn't
  sleep while the polled disk has requests running, so it spins whether
  or not the VM needs it. Idle, it sleeps once the window passes (the
  test checks under a quarter of a core over 2 s).
- This is a larger gain at QD1 than the reactor's completion spin alone
  gave (+11%, I350): the guest no longer exits to notify.

## 2026-11-12: CRC32C by CPU: `crc32c` against `crc-fast` (D298, I377)

Question: is there a faster CRC32C than `crc32c` 0.6.9 (I304) for the
engine's and the protocol's unit, one CRC a 4 KiB block? Tried: `crc4k`
(PR #356: three `crc32` streams over a 4 KiB block joined by
PCLMULQDQ), the same with software prefetch, and `crc-fast` (1.6.0, then
1.10.0 with `default-features = false, features = ["std"]`), on four
CPUs. A standalone harness first checks that every library gives the
same CRC, then times 4 KiB blocks of a 64 KiB buffer (in cache), 4 KiB
blocks of a 64 MiB buffer (not in cache: what a block just read from a
device is, since AMD CPUs don't place DMA writes in the cache) and 1 MiB
calls over the 64 MiB buffer; one core (`taskset -c 8`; on arm-1 also a
Cortex-A725 core), 2 s per case, three rounds, which agreed within 3%.
`hyperstor-bench crc` now times both libraries the same way:

```sh
HS_BENCH_SECS=2 taskset -c 8 hyperstor-bench crc
```

ns per call, `crc-fast` 1.10.0 (1.6.0 within 3% of it everywhere):

| CPU | library | 4 KiB in cache | 4 KiB not in cache | 1 MiB not in cache |
|---|---|---|---|---|
| EPYC 7742, Zen 2 (dev-2) | `crc32c` | 217 | **330** | 15.3 GB/s |
| | `crc-fast` | 275 | 565 | **17.4 GB/s** |
| | `crc4k` (#356) | **159** | 498 | 15.6 GB/s |
| EPYC 7282, Zen 2 (dev-3) | `crc32c` | 226 | **356** | 14.4 GB/s |
| | `crc-fast` | 288 | 640 | **16.4 GB/s** |
| | `crc4k` (#356) | **170** | 567 | 14.5 GB/s |
| EPYC 9124, Zen 4, AVX-512 VPCLMULQDQ (dev-1) | `crc32c` | 192 | 197 | 19.6 GB/s |
| | `crc-fast` | **90** | **105** | **45.3 GB/s** |
| | `crc4k` (#356) | 144 | 390 | 19.3 GB/s |
| Cortex-X925 (arm-1) | `crc32c` | 221 | 264 | 18.5 GB/s |
| | `crc-fast` | **84** | **157** | **36.1 GB/s** |
| Cortex-A725 (arm-1) | `crc32c` | 438 | 436 | 10.8 GB/s |
| | `crc-fast` (1.6.0) | **207** | **211** | **28.4 GB/s** |

Findings:

1. **`crc-fast` is about twice as fast where the CPU has wide carry-less
   multiplies**: 2.1× on 4 KiB in cache and 1.9× out of it on Zen 4 with
   AVX-512 VPCLMULQDQ, 1.7–2.6× on both Arm cores. Its run-time
   detection picked `x86_64-avx512-vpclmulqdq` and
   `aarch64-neon-pmull-sha3` there.
2. **Without AVX-512 it is slower on blocks**: 0.79× in cache and
   0.57× out of it on both Zen 2 CPUs; only 1 MiB calls gain (1.13×).
   So the choice is by CPU (D298): `crc-fast` on x86-64 with AVX-512F,
   VL and VPCLMULQDQ and on aarch64 with CRC, AES and PMULL, `crc32c`
   elsewhere. `hyperstor-bench crc` names the choice.
3. **`crc4k` is the fastest in cache on x86 (1.3×) and the slowest out
   of it** (0.52–0.65×), on every CPU; software prefetch takes it from
   498 to 480 ns on dev-2, not enough. Blocks read from a device are out
   of cache, so #356 is not taken.
4. **The checksum is a small share of an operation**: about 0.1% of a
   replicated 4 KiB write's CPU and 1.4% of a 1 MiB write's (#356's
   arithmetic, I346's method); the gain shows where the CPU is the limit.
5. Correctness on each kernel family: every length 0 to 8,192 bytes from
   every offset in a cache line against `crc32c` (1,573,056 cases per
   CPU), continuations from non-trivial seeds, and buffers flush against
   guard pages, passed on Zen 2, Zen 4 and arm-1 (`crc-fast` 1.10.0).
   `hyperstor_codec::tests::the_two_libraries_agree_everywhere` keeps
   the first two.


## 2026-11-15: The space walk's cost (D338, #364)

Host dev-1 (AMD EPYC 9124), shared with other sessions; release build.
Command: `hyperstor-bench space-walk`. One PG's index in memory: 4 MiB
chunks (1,024 blocks) written whole (one run), in 64 runs of 8 blocks,
or every other block (a dense map); a third of chunks with two older
versions (snapshots), so 1⅔ objects a chunk. Each walk in slices of
4,096 objects, as on a reactor; the best of five. *Before* is D155's
sum of blocks (`pg_blocks`' loop); *after* is the walk primaries now
make, which also lays each chunk's versions over each other (bit sets
of their blocks; a lone version is counted without laying).

| Chunks | Shape | Objects | Walk before | Walk after | Longest slice before | Longest slice after |
|---|---|---|---|---|---|---|
| 10,000 | whole | 16,668 | 0.4 ms | 1.9 ms | 0.09 ms | 0.47 ms |
| 10,000 | 64 runs | 16,668 | 14.8 ms | 19.5 ms | 3.71 ms | 4.79 ms |
| 10,000 | dense | 16,668 | 10.0 ms | 13.6 ms | 2.49 ms | 3.36 ms |
| 100,000 | whole | 166,668 | 16.7 ms | 39.8 ms | 0.43 ms | 1.03 ms |
| 100,000 | 64 runs | 166,668 | 151.1 ms | 193.9 ms | 3.73 ms | 4.80 ms |
| 100,000 | dense | 166,668 | 106.2 ms | 140.2 ms | 2.77 ms | 3.56 ms |

- The walk costs 1.3× D155's on fragmented and dense maps, where
  reading the block maps dominates both, and 2–5× on whole chunks,
  where D155's walk did almost nothing (a run's length per object) and
  the new one adds a hash-map update per chunk; at most 40 ms per
  100,000 chunks (400 GB) every 30 s.
- The longest slice, what a request can wait behind, grows from 3.7 ms
  to 4.8 ms at worst; slices still end after 4,096 objects (or the end
  of the chunk under way).
- A first version laid sorted ranges over each other: dense maps then
  took 7× D155's time, with 17 ms slices; bit sets brought it to the
  numbers above.

## 2026-11-21: Socket ownership across restarts and through a 0711 directory (G60, G61)

Questions (D355): does systemd keep a socket's group across restarts
when the runtime directory is the unit's own, and can hypervisors open a
socket by its path in a directory they can't list? A pilot host (Linux
6.8.0, systemd 255.4, Cloud Hypervisor v54.1, Pylon on Cloud Hypervisor
v55.0.0, QEMU 8.2.2).

1. **G60.** A transient unit (`systemd-run --pipe --wait`) as `User=hyperstor`,
   `SupplementaryGroups=` the VMs' group, `RuntimeDirectory=`,
   `RuntimeDirectoryMode=0711` and `RuntimeDirectoryPreserve=yes`, run
   three times. Each start prints the socket's and the directory's owner
   and mode; the first binds a socket, mode 0660, and gives it to the
   VMs' group. Seen: `socket none; dir hyperstor:hyperstor 711`, then
   twice `socket hyperstor:<VMs' group> 660; dir hyperstor:hyperstor 711`.
   The same with the directory also given to the VMs' group (as
   `hyperstor-vhost` does under D144): the next start found the socket
   `hyperstor:hyperstor` (I425).
2. **G61.** A socket bound by root, `hyperstor:<VMs' group>`, mode 0660,
   in a directory `hyperstor:hyperstor`, listening for one connection
   and printing the peer's uid. Each hypervisor run with
   `setpriv --reuid --regid --groups` as glidex's VMMs run (its user,
   its group, and the group of `/dev/kvm`), with one vhost-user-blk disk
   on that socket. With mode 0711: Cloud Hypervisor, Pylon and QEMU each
   connected (the listener saw glidex's uid), then failed on the
   handshake the listener didn't answer. With mode 0750: each failed to
   connect with `EACCES` and nothing reached the listener. With 0711,
   `nobody` got `EACCES` on `connect`, and glidex's user got `EACCES` on
   `ls` of the directory.

## 2026-11-25: Map commits that compare without encoding every PG (#317, I443)

`store::save` used to encode every PG of the map into a keyed row and
compare them all against the store on each commit. It now walks the
stored PG rows and the map's PGs side by side, both in `(pool, pg)`
order, and encodes each PG into one reused buffer, so only changed rows
are built. Same suite as 2026-11-10 (I341), with `main` (`1664dd89`) and
the change built from the same base and run back to back, twice:

```sh
hyperstor-bench mapcommit <scratch dir on the disk> 500
```

**prism2** (AMD EPYC 7742, kernel 6.17; ext4 on md RAID1 of two
Samsung PM983): p50 ms, run 1 / run 2.

| Checkpointed applies | Map | Change | main p50 | new p50 | main per s | new per s |
|---|---|---|---|---|---|---|
| off | 4 nodes, 3x128 PGs | epoch | 2.01 / 2.08 | 1.78 / 1.74 | 464 / 447 | 520 / 523 |
| off | 4 nodes, 3x128 PGs | device out/in | 4.42 / 5.16 | 4.38 / 4.37 | 212 / 184 | 214 / 214 |
| on | 4 nodes, 3x128 PGs | epoch | 1.87 / 2.06 | 1.54 / 1.67 | 497 / 453 | 590 / 549 |
| on | 4 nodes, 3x128 PGs | device out/in | 4.23 / 4.91 | 4.09 / 4.30 | 221 / 190 | 228 / 217 |
| off | 32 nodes, 3x2048 PGs | epoch | 8.36 / 9.84 | 5.63 / 6.25 | 116 / 100 | 174 / 157 |
| off | 32 nodes, 3x2048 PGs | device out/in | 11.39 / 12.88 | 8.59 / 8.88 | 43 / 41 | 50 / 49 |
| on | 32 nodes, 3x2048 PGs | epoch | 8.33 / 8.35 | 5.46 / 5.47 | 113 / 118 | 181 / 175 |
| on | 32 nodes, 3x2048 PGs | device out/in | 10.90 / 11.03 | 7.32 / 6.73 | 42 / 45 | 54 / 54 |

Where the time went on the large map, measured in process (a test
timing each part 200 times, the store on the same disk):

| Part | Before | After |
|---|---|---|
| Building the write set without Raft (`save` against a local store, its flush included) | 4.26 ms | 1.47 ms |
| Encoding every PG into a keyed row | 2.70 ms | not done |
| Reading every PG row in a read transaction | 0.39 ms | 0.39 ms |
| `store::load` (each member reloads the map after each entry) | 2.6–3.2 ms | unchanged |

And inside the leader's commit (experiment builds, timing `save` in the
committer; p50 over the run):

| Map | Building the write set | The whole `save` (with Raft) |
|---|---|---|
| 4 nodes, 3x128 PGs | 0.37–0.45 ms | 3.3–4.0 ms |
| 32 nodes, 3x2048 PGs | 1.6–1.7 ms | 5.1–5.2 ms |

A run with each member's reload after an entry skipped gave a large-map
epoch commit of 5.0–5.5 ms against 5.5–5.7 ms with it.

### Findings

1. **A commit on the large map takes a third less** (8.3–9.8 → 5.5–6.3 ms
   at p50 for the epoch, 10.9–12.9 → 6.7–8.9 ms for a device out or in),
   and commits per second rise by about half for the epoch. The small
   map gains 0.2–0.4 ms on the epoch and is within the runs' spread
   otherwise.
2. **Raft's part no longer depends on the map's size**: 3.0 ms on the
   small map, 3.5 ms on the large one. What still does is reading and
   comparing the stored PG rows inside the write (about 1.3 ms more on the
   large map) and the 13 KB head rewritten whole.
3. **Each member's reload of the whole map after an entry is CPU, not
   latency**: skipping it changes p50 by at most 0.5 ms. It costs about
   3 ms of CPU per entry per member on this map.

## 2026-11-27: The reactor's spin window, counted and adaptive (HS5b, I457)

Question: what does `hyperstord`'s fixed 200 µs spin window (I38) cost
and give, on slow and fast paths, and does a window that adapts (I457)
keep the gain for less CPU? Two Cloud Hypervisor guests (12 vCPUs of an
AMD EPYC 7742, 31 GiB, Ubuntu 24.04, kernel 6.8), one on **prism2** and
one on **prism1**, each with a ConnectX-6 (InfiniBand HDR, 200 Gb/s)
passed through. Builds of `main` and of the branch from the same base,
run back to back. These are virtual machines: the shape of the results
should hold, but the numbers want confirming on bare metal.

### The branch against `main`, defaults unchanged

`HS_BENCH_SECS=3 HS_SPIN_US=200 hyperstor-bench cluster mem 1` (three
nodes and the client in one process, over loopback), on the prism2
guest, three rounds alternating; medians. `main` is `d7772108`; the
adaptive column sets `HS_SPIN_ADAPTIVE=1`.

| Test | `main`: ops/s, mean µs, CPU µs/op | Branch | Change | Branch, adaptive | Change |
|---|---|---|---|---|---|
| 4 KiB random writes, QD1 | 6398, 152, 623 | 6574, 148, 606 | +2.8% ops, −2.7% CPU | 6437, 148, 618 | +0.6% ops, −0.8% CPU |
| 4 KiB random writes, QD32 | 21003, 1179, 188 | 21503, 1168, 184 | +2.4% ops, −2.3% CPU | 21771, 1202, 182 | +3.7% ops, −3.5% CPU |
| 4 KiB random reads, QD1 | 15406, 60, 214 | 15743, 59, 211 | +2.2% ops, −1.5% CPU | 14429, 66, 179 | −6.3% ops, −16.4% CPU |
| 4 KiB random reads, QD32 | 44024, 470, 90 | 44554, 460, 89 | +1.2% ops, −1.2% CPU | 46100, 455, 85 | +4.7% ops, −5.5% CPU |
| 1 MiB writes, QD4 | 835, 4697, 3795 | 776, 4970, 3999 | −7.1% ops, +5.4% CPU | 783, 4832, 3757 | −6.2% ops, −1.0% CPU |
| 1 MiB reads, QD1 | 1028, 981, 1765 | 1000, 997, 1788 | −2.7% ops, +1.3% CPU | 1035, 990, 1521 | +0.7% ops, −13.9% CPU |
| 1 MiB reads, QD2 | 1559, 1186, 1511 | 1481, 1255, 1558 | −5.0% ops, +3.1% CPU | 1593, 1177, 1307 | +2.2% ops, −13.5% CPU |
| 1 MiB reads, QD4 | 2341, 1599, 1315 | 2261, 1636, 1355 | −3.4% ops, +3.0% CPU | 2315, 1597, 1223 | −1.1% ops, −7.0% CPU |

The same comparison on the previous base (`a74b1200`) gave 4 KiB
+0.8–2.7% ops at 0.4–2.5% less CPU, and 1 MiB +0.8–1.6% ops. The 1 MiB
tests vary by up to ±7% between rounds (1 MiB writes: `main` 835–900,
the branch 764–892), so their sign differs between the two bases; the
4 KiB gain is the same on both.

### Across two hosts

fio 3.36 (`libaio`, direct, 20 s, a 2 GiB range of an 8 GiB volume) on
the prism2 guest through `hyperstor-ublk`; the map service and node 0
there, node 1 on the prism1 guest; a pool of two copies, one per host;
devices on tmpfs, so the network and the software are what is measured.
Base `a74b1200`, two rounds rotating the order; medians. CPU is both
hosts' `hyperstord` (user and system) per I/O.

Over IPoIB (datagram mode, MTU 2044; RTT 0.1–0.2 ms):

| Job | `main`: IOPS, p50 µs, CPU µs/IO | Branch | Branch, adaptive |
|---|---|---|---|
| 4 KiB random writes, QD1 | 3182, 305, 653 | 3296, 293, 634 | 3322, 289, 595 |
| 4 KiB random writes, QD32 | 18178, 1909, 126 | 17531, 1909, 132 | 17872, 1962, 129 |
| 4 KiB random reads, QD1 | 6259, 152, 220 | 6367, 147, 217 | 6244, 153, 148 |
| 4 KiB random reads, QD32 | 25225, 1589, 86 | 27712, 1425, 79 | 27052, 1466, 79 |
| 1 MiB writes, QD8 | 911, 8094, 2821 | 944, 7897, 2810 | 938, 7995, 2791 |
| 1 MiB reads, QD8 | 949, 8192, 1189 | 925, 8258, 1211 | 949, 8094, 1087 |

Over the guests' virtio network (plain TCP):

| Job | `main`: IOPS, p50 µs, CPU µs/IO | Branch | Branch, adaptive |
|---|---|---|---|
| 4 KiB random writes, QD1 | 2398, 395, 793 | 2393, 393, 786 | 2318, 412, 596 |
| 4 KiB random writes, QD32 | 12646, 2392, 165 | 13689, 2785, 169 | 15501, 2093, 144 |
| 4 KiB random reads, QD1 | 5072, 168, 242 | 5109, 169, 239 | 4812, 180, 164 |
| 4 KiB random reads, QD32 | 25246, 1581, 86 | 27365, 1417, 80 | 26369, 1483, 82 |
| 1 MiB reads, QD8 | 538, 13238, 1532 | 555, 11026, 1541 | 511, 14287, 1299 |

(1 MiB writes over TCP: 231 IOPS in every column; the branch's CPU
reading was lost to a restarted process.)

### What the window costs and gives

Off (`--spin-us 0`), the fixed 200 µs window and the adaptive window
under 200 µs, on the branch; medians of two or three rounds.

| Path | Job | Off: IOPS, CPU µs/IO | 200 µs | Adaptive |
|---|---|---|---|---|
| Memory (`hyperstor-bench cluster mem`, 3 rounds) | 4 KiB writes, QD1 | 5576, 234 | 7027, 567 | 6707, 594 |
| | 4 KiB reads, QD1 | 13044, 74 | 17755, 193 | 15081, 176 |
| Two hosts over IPoIB (fio) | 4 KiB writes, QD1 | 2906, 241 | 3549, 594 | 3459, 577 |
| | 4 KiB reads, QD1 | 5909, 70 | 6668, 209 | 6590, 140 |
| A trial cluster on one guest's virtio disk (files, three copies; fio) | 4 KiB writes, QD1 | 296, 677 | 286, 3068 | 280, 1042 |
| | 4 KiB reads, QD1 | 1345, 107 | 1353, 489 | 1357, 137 |

On the virtio disk, the counters showed 38–97% of spins ending in a hit,
each saving only a thread's wake-up for tens of µs of polling; the
adaptive window settled at 2–7 µs there. At QD32 and for 1 MiB the
three settings were within about 10% of one another everywhere, except
4 KiB reads at QD32 on the disk, where spinning gave 10% more.

### Findings

1. **The cheaper pass gives 1–3% at 4 KiB**, at as much less CPU per
   operation, on two bases; it costs nothing measurable elsewhere.
2. **The fixed window pays only where the path is fast.** At QD1 it
   gives 13–36% on memory and across hosts over InfiniBand, for 2.4–3
   times the CPU per I/O; on a slow disk it gives nothing for 4.5
   times the CPU.
3. **The adaptive window keeps most of the gain and stops spinning on a
   slow device:** 9–33% less CPU per I/O at QD1 across hosts, at most
   about 5% slower than the fixed window. On fast paths its idle
   stretches are shorter than the ceiling, so it stays near it and
   saves less there; the spin itself still costs a core while it runs.
4. **So:** adapting under `--spin-us` is the better default (for the
   owner, I457); spending less per spin needs a spin that doesn't enter
   the kernel.

## 2026-11-27: The on-device index's leaf formats on real block maps (D43, point 99)

Question: before D43's node format is fixed (#299), how big is the index
in each candidate format, and what does a copy-on-write tree write per
checkpoint against today's paged checkpoints? `hyperstor-bench layout`
drives writes through a real shard on a memory device (its allocator,
redirect-on-write, dense maps; deferral off, as storage nodes on flash
run, D38), then sizes each format from the shard's mappings. The
formats are a model, not built: 4 KiB nodes 70% full, 24-byte inner
entries, a 32-byte object header per leaf, CRC32C 4 bytes per block.

- **Per-block:** D43 as planned and point 99's option (a): an entry
  per block (block u32, physical u32, CRC), 12 bytes; *64-bit*, 16.
- **Ranges:** (block u32, count u32, physical u64), 16 bytes a run;
  CRCs in pages of their own (point 99's option b).
- **Ranges + packed:** as ranges, but a stretch of logically adjacent
  runs is stored as one packed entry (block, count, a 64-bit base, a
  u32 offset per block) where that is smaller.

4 GiB of 4 MiB chunks, filled sequentially, then overwritten at random
(4 KiB uniform; 4 KiB with 90% of writes on 10% of the space; sizes
4 KiB–1 MiB, half 4 KiB). `HS_GIB=4 HS_INTERVAL_BLOCKS=16384
hyperstor-bench layout`; deterministic (seeded).

### Index size, GiB per TiB of data (on the device, CRCs included)

| Workload | Runs | Today, in RAM | Per-block | Per-block, 64-bit | Ranges | Ranges + packed |
|---|---|---|---|---|---|---|
| Written sequentially | 1,024 | 1.0 | 4.33 | 5.78 | 1.13 | 1.13 |
| Random 4 KiB, 0.05× | 100,551 | 2.0 | 4.33 | 5.78 | 1.68 | 1.68 |
| Random 4 KiB, 0.25× | 412,706 | 2.0 | 4.33 | 5.78 | 3.39 | 2.57 |
| Random 4 KiB, 1× | 906,836 | 2.0 | 4.33 | 5.78 | 6.11 | 2.57 |
| Random 4 KiB, 3× | 1,046,006 | 2.0 | 4.33 | 5.78 | 6.87 | 2.57 |
| Hot 10%, 4 KiB, 3× | 530,044 | 2.0 | 4.33 | 5.78 | 4.04 | 2.57 |
| Mixed sizes, 3× | 114,396 | 2.0 | 4.33 | 5.78 | 1.75 | 1.75 |

Of which CRC pages: 1.11 GiB per TiB in the range formats. Inner nodes,
the part a buffer pool keeps in RAM: at most 51 MiB per TiB (per-block,
64-bit), 14 MiB for ranges + packed.

### Bytes written per changed block, per checkpoint

The log (today's records, which the tree keeps as its write-ahead log)
is the same for every format: 128–144 bytes per 4 KiB block changed,
10–11 for the mixed sizes. Then the checkpoint: today's paged format
(128 KiB pages, measured), against each format's copy-on-write pages
(the leaves holding a changed block, their ancestors and, for ranges,
CRC pages; modelled). Density is the share of the shard's blocks
changed between checkpoints; today a checkpoint starts when a quarter
of the log is used (08-engine.md §7.3), about 2 million blocks, so 1–10%
of a shard of 100 GiB–1 TiB.

| Workload | Density | Today | Per-block | Per-block, 64-bit | Ranges | Ranges + packed |
|---|---|---|---|---|---|---|
| Random 4 KiB | 0.1% (1 GiB, 256 blocks) | 8,387 | 3,832 | 3,984 | 6,393 | 5,587 |
| | 0.4% (1 GiB, 1,024) | 2,289 | 2,715 | 3,007 | 3,736 | 2,388 |
| | 1.6% (4 GiB, 16,384) | 544 | 1,094 | 1,403 | 1,448 | 629 |
| | 25% (4 GiB, 262,144) | 40 | 85 | 113 | 111 | 47 |
| Hot 10%, 4 KiB | 0.1% | 4,854 | 2,196 | 2,520 | 3,101 | 1,990 |
| | 1.6% | 599 | 473 | 532 | 604 | 469 |
| | 25% | 77 | 160 | 210 | 108 | 81 |
| Mixed sizes | 0.1% | 1,434 | 316 | 335 | 438 | 438 |
| | 1.6% | 497 | 259 | 274 | 267 | 267 |
| | 25% | 39 | 80 | 103 | 29 | 29 |

### Findings

1. **Range keys alone lose on fragmented VM disks.** After one random
   overwrite of every block, plain ranges take 6.1 GiB per TiB, more
   than per-block entries (4.3); after three, 6.9. A range entry costs
   more than a block's.
2. **Ranges with packed leaves win everywhere:** 1.1–2.6 GiB per TiB,
   40–74% less than per-block entries, and never more than 2.6 however
   fragmented. On sequential data the leaves shrink by 99.6% (0.02
   against 4.30 GiB per TiB), RASK's order of reduction; with the CRCs
   counted, by 74%.
3. **Once ranges compress the leaves, checksums are most of the
   index** (1.11 of 1.13–2.57 GiB per TiB). Moving them into NVMe
   protection information (point 99's option c) is what would cut it
   further.
4. **The inner levels are small**: at most 14 MiB per TiB with ranges +
   packed, so a buffer pool keeps them in RAM easily, against today's
   1–2 GiB per TiB for the whole index.
5. **A copy-on-write tree of ranges + packed writes about what today's
   checkpoints write** at 1.6% and 25% density (−22% to +17%), and less
   at sparser densities on hot or mixed writes. Per-block entries write
   up to twice as much at 1.6% on uniform random writes, plain ranges
   up to 2.7 times. The log, about 130 bytes per 4 KiB block, is
   unchanged.

Not covered: snapshots and clones (ranges shared between versions),
real traces (MSR Cambridge and Tencent's on SNIA IOTTA need their
license accepted; `HS_TRACE` reads MSR's format), the read cost of
separate CRC pages (M3) and open time (M4).

## 2026-11-28: A page table against swizzled pointers, and cold reads of separate CRC pages (M6, M3)

### Lookup cost (M6)

`hyperstor-bench lookup` (`HS_FRAMES=262144`, then `4194304`), pinned to
one idle CPU of a 2× AMD EPYC 7742 host: a tree of real 4 KiB frames,
119 entries per node, two million random lookups from the root, each
level a binary search in its node. Swizzled: the child pointer is the
frame. Page table: the child's page number is looked up in a hash table
of page number to frame, as a pool that can evict any page needs.

| Frames | Depth | Swizzled, ns per lookup | Page table, multiplicative hash | Page table, SipHash |
|---|---|---|---|---|
| 262,164 (1 GiB) | 4 | 492 | 669 | 730 |
| 4,194,602 (16 GiB) | 5 | 831 | 1,304 | 1,386 |

A page table costs 0.18–0.47 µs more per lookup, out of caches. A 4 KiB
read costs about 190 µs of CPU end to end and a replicated write about
520 µs (memory devices, the bench's `cluster mem`, 2026-11-27): one
lookup per copy is about 0.25–0.3% of that. Swizzling isn't worth its
complexity until profiles say otherwise.

### Cold reads with checksums elsewhere (M3)

fio 3.36, `io_uring`, `O_DIRECT`, random reads over a 16 GiB file on ext4
on two Samsung PM983 (1.92 TB) NVMe drives in RAID 1, 30 s per job, two
rounds (within 1%); medians. "Adjacent": the checksum page next to the
data, read as one 8 KiB read. "Separate": two 4 KiB reads at random
places, submitted and completed together. A request is one 4 KiB of
data with its checksums.

| Job | Reads/s | Requests/s | Per request at QD1 | p99, µs |
|---|---|---|---|---|
| One 4 KiB read, QD1 | 5,312 | 5,312 | 188 µs | 197 |
| Adjacent (8 KiB), QD1 | 5,157 | 5,157 | 194 µs | 199 |
| Separate (2 × 4 KiB), QD1 | 10,085 | 5,042 | 198 µs | 198 |
| One 4 KiB read, QD32 | 155,200 | 155,200 | | 297 |
| Adjacent (8 KiB), QD32 | 143,206 | 143,206 | | 322 |
| Separate (2 × 4 KiB), QD32 | 163,545 | 81,772 | | 471 |

1. **One request at a time, a separate checksum page costs 5%** (two
   reads in parallel wait for the slower); adjacent, 3%.
2. **When the drives are the limit, a separate page halves the
   requests a device serves** (155,200 to 81,772 a second); adjacent
   costs 8%.
3. So separate CRC pages suit large ranges, where one page serves 4 MiB
   of reads, and cost most on small random reads of fragmented data,
   exactly where packed leaves are used. Keeping CRCs inline in packed
   entries (8 bytes a block, as today's dense maps) and in their own
   pages for ranges avoids the extra read where it hurts: on the
   fragmented workloads of 2026-11-27 that is about 2.9 GiB per TiB
   instead of 2.6.

## 2026-11-27: The cost of encrypting the data path (G69, D407, I462)

Question: what kernel TLS (D407) costs a reactor against plaintext after
the handshake, for 4 KiB and 1 MiB reads and writes (G69). Bare metal:
**prism2** (client; 2× AMD EPYC 7742, kernel 6.17) calling **prism1**
(server; 2× AMD EPYC 7742, kernel 6.8) over the pilot's `fast` network
(200 Gb/s, not marked trusted), each end one reactor pinned to one core,
one connection. The pilot's cluster was not touched: the benchmark has
its own listener and throwaway certificates.

```sh
hyperstor-bench tls-certs DIR                  # copied to the server
hyperstor-bench tls-serve ADDR:PORT DIR        # on prism1
HS_BENCH_SECS=3 hyperstor-bench tls ADDR:PORT DIR   # on prism2
```

Requests are `Ping`s carrying the data (writes) or asking for it (reads),
answered by the server's reactor, so this is the wire and the frames
alone: no engine, no replication. Userspace records aren't built (D407),
so there is no third column. Two runs; the second (the first within 5%,
except 1 MiB QD1 writes, 597 MB/s):

| Op | Size | QD | Plaintext ops/s, MB/s | Kernel TLS ops/s, MB/s | Change | p50 µs, plaintext → TLS | CPU s/GB client, server: plaintext → TLS |
|---|---|---|---|---|---|---|---|
| write | 4 KiB | 1 | 12048, 49 | 9886, 40 | −18% | 82 → 100 | 5.52, 6.31 → 7.47, 8.44 |
| write | 4 KiB | 16 | 37922, 155 | 29041, 119 | −23% | 433 → 530 | 2.98, 4.51 → 4.90, 5.93 |
| read | 4 KiB | 1 | 11700, 48 | 9713, 40 | −17% | 84 → 102 | 6.51, 5.94 → 8.55, 7.98 |
| read | 4 KiB | 16 | 38062, 156 | 29534, 121 | −22% | 377 → 513 | 4.57, 3.90 → 6.40, 6.13 |
| write | 1 MiB | 1 | 775, 812 | 506, 531 | −35% | 1283 → 2084 | 0.30, 0.92 → 0.79, 1.50 |
| write | 1 MiB | 16 | 1049, 1100 | 637, 667 | −39% | 15164 → 24997 | 0.26, 0.91 → 0.75, 1.46 |
| read | 1 MiB | 1 | 1601, 1679 | 737, 772 | −54% | 615 → 1357 | 0.40, 0.38 → 0.92, 0.89 |
| read | 1 MiB | 16 | 2593, 2719 | 1036, 1087 | −60% | 6141 → 15405 | 0.37, 0.37 → 0.88, 0.91 |

Findings:

- **One core is the limit either way**, not the 200 Gb/s link:
  plaintext moves 1.1–2.7 GB/s per connection, kernel TLS 0.5–1.1.
- **Kernel TLS costs about 0.5 s of CPU per GB on each end** (AES-GCM in
  the kernel, one direction encrypting and the other decrypting): at
  1 MiB that is twice plaintext's CPU, and the throughput of one
  connection on one core falls by 35–60%.
- **At 4 KiB the cost per request is about 18 µs** of round trip at QD1, and 22–23% fewer requests a second at QD16;
  the per-request work of the frames dominates either way (5–8 s/GB).
- So a reactor that encrypts carries about half the large-I/O bandwidth
  it would in plaintext. A storage fabric that only the cluster reaches
  should be marked trusted; encryption is for networks shared with
  others, where the cost buys what D25 asks.
- **No NIC offload on the pilot** (checked 2026-11-28, `ethtool -k`):
  `fast` runs on two 100 Gb/s ConnectX-6 ports (PCI `15b3:101b`, not
  the Dx) in an 802.3ad bond, under a VLAN and a bridge on prism2 and a
  bridge on prism1. Every port and device shows `tls-hw-tx-offload` and
  `tls-hw-rx-offload` `off [fixed]`, the BlueField-3's ConnectX-7 port
  too (its crypto firmware wasn't checked). Even on cards that offer it
  the bridge would likely stand between the socket and the card;
  untested. So on the pilot the numbers above are encryption's cost.
- Not measured: several connections per core, and the full data path
  (engine, replication).

## 2026-11-28: The on-device index's open questions: open time, snapshots, metadata, protection information (M4, M7, G40; #299)

The questions 08-engine.md §7.6 left open, measured on a 2× AMD EPYC
7742 host, each run pinned to idle CPUs. Points 374–377 in
05-decision-log.md.

### Open time today (M4)

`hyperstor-bench open` (`HS_GIBS=4,16,64`; with `HS_OPEN_DIR`, on a file
with `O_DIRECT` through io_uring on ext4 on two Samsung PM983 in RAID 1).
One shard filled with 4 MiB objects; "random" then overwrites as much
again 4 KiB at a time at random; "log ¼ full" then writes one-block
records until a quarter of the log is used (just under where a fuzzy
checkpoint starts) and drops the shard, as a crash would. Times from
`Shard::open_times` (new), in ms.

| GiB | Device | Case | Runs (k) | Checkpoint MiB | Records | Checkpoint | Log scan | Replay | Allocator | Open | Bitmap KiB (D412) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 4 | memory | random, clean | 907 | 8.1 | 0 | 5 | 43 | 0 | 654 | 702 | 300 |
| 4 | memory | random, log ¼ | 1,036 | 8.1 | 19,660 | 6 | 442 | 649 | 781 | 2,046 | 300 |
| 16 | memory | sequential, clean | 4 | 16.3 | 0 | 27 | 65 | 0 | 1 | 94 | 1,056 |
| 16 | memory | random, clean | 3,628 | 32.2 | 0 | 41 | 74 | 0 | 4,039 | 4,153 | 1,056 |
| 16 | memory | random, log ¼ | 3,978 | 32.2 | 31,457 | 41 | 824 | 1,503 | 4,691 | 7,339 | 1,056 |
| 64 | memory | sequential, clean | 16 | 65.3 | 0 | 75 | 64 | 0 | 6 | 146 | 4,128 |
| 64 | memory | random, clean | 14,507 | 129.0 | 0 | 92 | 81 | 0 | 21,131 | 21,305 | 4,128 |
| 64 | memory | random, log ¼ | 14,991 | 129.0 | 31,457 | 94 | 498 | 2,419 | 23,804 | 27,193 | 4,128 |
| 4 | NVMe file | random, log ¼ | 1,036 | 8.1 | 19,660 | 11 | 8,178 | 653 | 809 | 9,827 | 300 |
| 16 | NVMe file | random, clean | 3,628 | 32.2 | 0 | 34 | 331 | 0 | 3,972 | 4,338 | 1,056 |
| 16 | NVMe file | random, log ¼ | 3,978 | 32.2 | 31,457 | 34 | 13,077 | 1,512 | 4,675 | 19,689 | 1,056 |

1. **Rebuilding the allocator dominates, and grows faster than the
   data:** 0.65 s at 4 GiB, 4.0 s at 16 and 21 s at 64 GiB of
   fragmented data (0.7, 1.1 and 1.45 µs per run). Each extent is
   reserved by splitting a free extent in two ordered maps. A 3.84 TB
   drive as fragmented would take tens of minutes. Bitmap pages (D412)
   read 32 KiB per GiB of device: 117 MiB for 3.84 TB, well under a
   second.
2. **Scanning the log is slow on a device:** 8–13 s for a quarter of
   the log on the NVMe file against 0.4–0.8 s in memory. The scan reads
   one record header at a time, then the record, each a synchronous
   read. Reading ahead in large reads would bring it near the memory
   figure. This is independent of the on-device index.
3. Loading today's checkpoint is fast (under 0.1 s at 64 GiB) and
   replay is 1.5–2.4 s for a quarter of the log, most of it copying the
   index for a possible second replay (I188).

### Snapshots: version objects against ranges shared with reference counts

`hyperstor-bench snapshots` (`HS_GIB=4`): 1,024 chunks of 4 MiB written
whole, then k snapshots; each epoch writes the given share of the blocks
4 KiB at a time at random into the chunk's version for that epoch (D10,
as built: a new version object holding only the blocks written). Sizes
in the packed leaf format (D408), from the engine's real maps.
"Shared" models the other design: one head map per chunk, and per
snapshot a copy of every head leaf its later writes changed (a
copy-on-write tree with reference counts, D44). Reads: 100,000 random
4 KiB reads at the head, newest version first; "layered" is today's
`read_layered` through every version, "one object" the same read from
one object, both in memory.

| Written per epoch | Snapshots | Version objects MiB | Shared: head + leaves kept, MiB | Versions probed (mean / p99) | Leaves touched (mean / p99) | Layered read, ns | One object, ns |
|---|---|---|---|---|---|---|---|
| 1% | 1 | 0.2 | 0.9 | 2.0 / 2 | 1.04 / 2 | 1,575 | 1,351 |
| 1% | 4 | 0.8 | 8.6 | 4.9 / 5 | 1.23 / 2 | 2,645 | 1,399 |
| 1% | 16 | 3.1 | 96.1 | 15.7 / 17 | 1.97 / 3 | 6,055 | 1,432 |
| 1% | 64 | 12.2 | 373.7 | 48.1 / 65 | 4.18 / 6 | 22,328 | 1,924 |
| 10% | 1 | 1.5 | 7.1 | 1.9 / 2 | 1.24 / 2 | 1,532 | 1,346 |
| 10% | 4 | 6.0 | 27.2 | 4.1 / 5 | 2.49 / 4 | 2,218 | 1,473 |
| 10% | 16 | 23.7 | 96.5 | 8.6 / 17 | 4.95 / 10 | 4,711 | 1,434 |
| 10% | 64 | 94.7 | 374.0 | 10.5 / 47 | 5.99 / 25 | 16,479 | 1,618 |

1. **Version objects are 4–30× smaller** than sharing ranges: a shared
   tree keeps a whole 4 KiB leaf for every leaf a snapshot's later
   writes touch, while a version holds only the blocks written. They
   also need no reference counts: each version owns its blocks.
2. **Their cost is on the read path.** A read at the head probes
   versions newest first until one holds the block: a mean of 4–5 with
   4 snapshots, 16 with 16, 48 with 64 when epochs write little. In
   today's engine a 4 KiB read costs 1.6–1.9× with 4 snapshots, 3–4×
   with 16, 10–16× with 64. On the device, the versions of a chunk sit
   next to each other in key order, so probes share leaves: 1–6 leaves
   touched on average, p99 up to 25 with 64 busy epochs.
3. A head read needs one probe if each chunk also has a map of its
   head: for each block, the version holding it. It is derived from the
   versions, owns nothing (so still no reference counts), costs what
   the shared design's head costs (4 MiB here) and can be rebuilt from
   them.

### Metadata: a copy-on-write B+tree against a Bε-tree, over the log (D44, G15)

`hyperstor-bench metadata`. Today's engine logs 192 bytes per key–value
put (32-byte key, 64-byte value, 64 puts a round). With the largest log
(1 GiB), a checkpoint starts every 256 MiB of log: about 1.4 million
puts. The model: entries of 100 bytes, 28 to a leaf; puts to uniformly
random keys; at each checkpoint, the B+tree writes every leaf changed
and its ancestors (119 children per inner node), and the Bε-tree every
node changed (16 children per inner node, a buffer of 33 messages,
the fullest child flushed when a buffer overflows). Steady state, 5
intervals after 3.

| Keys | Leaves | Puts per checkpoint | Per leaf | B+tree pages per put | Bε pages per put | B+tree bytes per put | Bε bytes per put | Heights (B+ / Bε) |
|---|---|---|---|---|---|---|---|---|
| 1M | 35,714 | 3,571 | 0.10 | 1.04 | 0.22 | 4,244 | 884 | 4 / 5 |
| 1M | 35,714 | 35,714 | 1.00 | 0.64 | 0.14 | 2,619 | 561 | 4 / 5 |
| 1M | 35,714 | 1,398,101 (largest log) | 39.1 | 0.026 | 0.006 | 106 | 23 | 4 / 5 |
| 10M | 357,142 | 35,714 | 0.10 | 1.04 | 0.15 | 4,245 | 604 | 4 / 6 |
| 10M | 357,142 | 1,398,101 (largest log) | 3.91 | 0.25 | 0.06 | 1,034 | 261 | 4 / 6 |
| 100M | 3,571,428 | 357,142 | 0.10 | 1.04 | 0.10 | 4,245 | 420 | 5 / 7 |
| 100M | 3,571,428 | 1,398,101 (largest log) | 0.39 | 0.85 | 0.13 | 3,477 | 526 | 5 / 7 |

1. **The log already batches updates for the tree.** Where a shard has
   tens of puts per leaf between checkpoints (1 million keys), the
   B+tree adds 106 bytes per put to the log's 192, and a Bε-tree saves
   little.
2. **With more keys than puts per checkpoint, the Bε-tree writes 4–16×
   less:** at 10 million keys the B+tree adds 5.4× the log's bytes
   (1,034 per put), at 100 million 18× (3,477); the Bε-tree 1.4× and
   2.7×. It costs one or two more levels and a search of buffers on
   each read.
3. A larger log is the cheaper lever: B+tree pages per put fall with
   puts per leaf per checkpoint.

### Key–value entries in a running cluster (point 375)

What the metadata tree would hold today, on the four-host pilot
(2026-11-28). `hyperstor-bench kvcount PATH` (new) opens a copy of a
device offline and counts entries per PG; it prints counts only.
Copies of the two file devices of one host: they hold 2–3 PGs of
`.meta` each (the NVMe devices, by weight, hold the rest), up to 22
entries per PG; the largest object of the volume pool had 293. The
largest metadata objects are the audit log's, one per day
(`hyperstorctl audit list --since 365d`, counted by day): 21–116
records a day in a normal week, and one day of at least 9,783 (the
listing stops at 10,000). The largest seen was 660,000, one day of a
client stuck in a loop (2026-10-24, I188).

The key–value store is what can grow past that: a range splits at
64 MiB (25-kv-ranges.md §28.4), about 670,000 entries of 100 bytes, and
a PG holds many ranges. Ten million keys in one PG, where the Bε-tree
starts to pay (above), is a table of about 256 GB in a pool of 256 PGs.

### Inner nodes ready for the Bε-tree (point 378)

`hyperstor-bench slotted` (`HS_LEAVES=262144`, then `4194304`), pinned
to one idle CPU: two million random lookups, each through the page
table (D411), in a tree whose leaves hold 16-byte keys. "Fixed": inner
nodes with fixed 16-byte keys (object, block) and 8-byte children.
"Slotted": a 2-byte slot per entry from the front of the page and
records (key length, key, child) from the back, leaving room for a
message buffer that stays empty; what a metadata tree needs for its
variable-length keys anyway. Best of three.

| Leaves | Inner nodes | Children per node | Depth | Inner pages | ns per lookup |
|---|---|---|---|---|---|
| 262,144 (1 GiB) | fixed | 119 | 4 | 2,223 | 978 |
| 262,144 (1 GiB) | slotted | 106 | 4 | 2,499 | 1,095 |
| 4,194,304 (16 GiB) | fixed | 119 | 5 | 35,548 | 1,621 |
| 4,194,304 (16 GiB) | slotted | 106 | 5 | 39,948 | 1,807 |

Slotted inner nodes cost 12% more per lookup (0.12–0.19 µs, about 0.1%
of a 4 KiB read's CPU, 190 µs) and 12% more inner pages (inner pages
are under 1% of the index, so 0.1% of its space). The depth is the
same. Leaves and writes don't change: a checkpoint writes the same
pages, and an empty buffer is a 2-byte length.

### Protection information on the drives at hand (M7, G40)

`nvme id-ns` and `nvme id-ctrl` (nvme-cli). All drives are formatted
512-byte blocks without metadata today.

| Drive | NVMe | Formats offered | Protection information |
|---|---|---|---|
| Samsung PM1733 3.84 TB | 1.3 | 512, 512+8, 4096, 4096+8, 4096+64 | Types 1–3, first or last 8 bytes of metadata; 16-bit CRC guard only (the 64-bit guard needs NVMe 2.0's extended formats) |
| Samsung PM983 1.92 TB | 1.2 | 512, 4096 | None |

The PM1733's 4096+64 format leaves 56 bytes per block beside the 8 of
protection information: room for our own CRC32C.

**Speed, measured 2026-11-28** on one PM1733 taken out of the pilot
for the purpose (another 2× EPYC 7742 host, Linux 6.8, fio 3.36), each
format made with `nvme format --ms=0` (metadata in a separate buffer).
Random 4 KiB over the first 32 GiB, written in full first so reads hit
the media; 20 s per job after 2 s of ramp; QD32 with 4 jobs; fio pinned
to 8 CPUs of the drive's NUMA node. "Block": `io_uring`, `O_DIRECT` on
the block device, as the engine does today. "Passthrough":
`io_uring_cmd` on the namespace's character device. "PRACT": the drive
inserts protection information on writes and checks and strips it on
reads. "Host PI": fio computes the 16-bit guard and the drive checks it.
IOPS, with p99 latency in µs and fio's CPU in %.

| Format | Path | Reads QD1 | Reads QD32 × 4 | Writes QD1 | Writes QD32 × 4 |
|---|---|---|---|---|---|
| 4096 | block | 4,706 (301, 6) | 873,870 (313, 97) | 4,132 (399, 5) | 588,996 (362, 67) |
| 4096 | passthrough | 4,983 (208, 4) | 1,024,777 (285, 85) | 4,990 (206, 4) | 590,620 (362, 50) |
| 4096+8, PI type 1 | block, the kernel's PI | 4,677 (301, 5) | 758,923 (346, 88) | 4,075 (399, 6) | 580,729 (391, 80) |
| 4096+8, PI type 1 | passthrough, PRACT | 4,978 (212, 4) | 1,018,346 (285, 85) | 4,988 (208, 4) | 589,804 (362, 52) |
| 4096+8, PI type 1 | passthrough, host PI | 4,880 (285, 10) | 255,540 (643, 100) | 4,987 (196, 10) | 256,631 (610, 100) |
| 4096+64, PI type 1 | passthrough, host PI | 4,829 (285, 10) | 248,938 (635, 100) | 4,987 (196, 10) | 258,128 (627, 100) |
| 4096+64, no PI | passthrough, 64 bytes of metadata | 4,974 (218, 4) | 753,190 (297, 85) | 4,984 (208, 5) | 590,530 (371, 65) |

1. **The drive's own protection information costs nothing**: with
   PRACT, reads and writes match the plain format at every depth. It
   guards the drive's internal path only, not the host's memory or the
   bus before the controller. The engine gets it through passthrough,
   or on the block device by turning off the kernel's own generation
   and checks (`integrity/write_generate` and `read_verify` in sysfs),
   after which Linux's NVMe driver sets PRACT; that path is not
   measured here (G40).
2. **The kernel's protection information costs 13% of saturated
   reads** (874k to 759k) and 13 points more CPU on writes: the block
   layer computes and checks the 16-bit guard in software.
3. **Host PI in fio is CPU-bound** (100% at 250k IOPS): fio computes
   the T10 CRC16 in software. It measures fio, not the drive; our
   engine already computes CRC32C in hardware for every block.
4. **64 bytes of metadata per block cost 26% of saturated reads**
   (1.02M to 753k) even without protection information; writes and
   QD1 are unchanged. 8 bytes cost nothing (PRACT row). Keeping our
   CRC32C in a drive's metadata is not free on reads at saturation.
5. Passthrough serves 17% more saturated reads than the block device
   (1.02M against 874k) with less CPU, a lead for #248 (G57).
6. One read at a time takes about 200 µs on this host in every format,
   slow for this drive; the host's power settings were not checked.
   It is the same for every row, so the comparison holds.

## 2026-11-28: Open time after D417 (#467, #468)

`hyperstor-bench open` as in the open-time section above (same host,
same CPUs, same cases), after building the allocator in one pass and
reading the log ahead in 16 MiB reads (I467). Before → after, in ms.

| GiB | Device | Case | Allocator | Log scan | Open |
|---|---|---|---|---|---|
| 4 | memory | random, clean | 654 → 85 | 43 → 57 | 702 → 147 |
| 16 | memory | random, clean | 4,039 → 379 | 74 → 72 | 4,153 → 474 |
| 16 | memory | random, log ¼ | 4,691 → 310 | 824 → 832 | 7,339 → 2,866 |
| 64 | memory | random, clean | 21,131 → 1,299 | 81 → 87 | 21,305 → 1,477 |
| 64 | memory | random, log ¼ | 23,804 → 1,229 | 498 → 525 | 27,193 → 4,383 |
| 4 | NVMe file | random, log ¼ | 809 → 91 | 8,178 → 669 | 9,827 → 1,540 |
| 16 | NVMe file | random, clean | 3,972 → 354 | 331 → 349 | 4,338 → 763 |
| 16 | NVMe file | random, log ¼ | 4,675 → 314 | 13,077 → 1,173 | 19,689 → 3,337 |

1. **The allocator is 8–19× faster** and now grows about linearly with
   the runs: 90 ns a run at 64 GiB (was 1.45 µs).
2. **The log scan on a device is 11–12× faster**; in memory it is
   unchanged, as there it was never the reads that cost.
3. **Opening 64 GiB of fragmented data takes 1.5 s clean and 4.4 s with
   a quarter of the log to replay** (was 21 and 27 s). Replay is now the
   largest part, most of it copying the index for a possible second
   replay (I188).

## 2026-11-29: The on-device index's leaves on the pilot's own disks (D408, I470)

D408's sizes checked against real block maps instead of traces (MSR's
were skipped): the four-host pilot, hyperstor `1f62b41e` (with #480),
each device's first pass over its index after the roll (2026-11-28,
18:34 UTC), read from the admin ports (`hyperstor_index_leaf_bytes`,
`hyperstor_index_mapped`). The three NVMe devices hold the pools of VM
disks, written by people's VMs for weeks; the others, 64 GiB files, hold
the test volumes and metadata. Leaf bytes per mapped 4 KiB block, keys
of objects included.

| Device | Objects | Data GiB | Runs | Blocks per run | Per-block, 64-bit | Ranges | Ranges + packed |
|---|---|---|---|---|---|---|---|
| NVMe (node 0) | 107,664 | 380.8 | 1,053,186 | 94.8 | 16.03 | 0.20 | 0.12 |
| NVMe (node 1) | 112,550 | 397.2 | 177,896 | 585.2 | 16.03 | 0.06 | 0.06 |
| NVMe (node 3) | 69,341 | 244.2 | 2,279,943 | 28.1 | 16.03 | 0.60 | 0.41 |
| 7 files, together | 6,053 | 22.9 | 7,026 | 854 | 16.03 | 0.05 | 0.05 |
| All | 295,608 | 1,045.2 | 3,518,051 | 77.9 | 16.03 | 0.24 | 0.16 |

Per TiB of data, with leaves 70% full and, for the range formats, the
checksums in pages of their own (1.11 GiB per TiB, D409):

| Format | GiB per TiB |
|---|---|
| Per-block (D43 as first planned) | 4.30 |
| Per-block, 64-bit | 5.73 |
| Ranges | 1.20 |
| Ranges + packed (D408) | 1.17 |

1. **D408 holds on real disks: 1.17 GiB per TiB**, 73% less than
   per-block entries and 80% less than per-block with 64-bit addresses;
   at the low end of the 1.1–2.6 the synthetic workloads gave
   (2026-11-27), because the pilot's disks are mostly written in long
   runs (78 blocks a run on average).
2. **Almost all of it is checksums**: leaves take 0.06 GiB per TiB, the
   CRC pages 1.11. A smaller index now means a smaller checksum, not
   fewer entries.
3. **Packing pays where disks fragment**: the most fragmented device
   (28 blocks a run) takes 0.41 bytes a block packed against 0.60 as
   ranges, 32% less; the least fragmented gains nothing.

## 2026-12-02: The on-device index against today's block maps, and the pilot's first converted node (HS22 X4d, #486)

Question: what does the on-device index (D433–D445) cost in throughput,
latency and memory against the block maps in RAM, and what did
converting the pilot's node 2 change?

### The engine alone, on the same disk

Host: one AMD EPYC 9124 (16 cores), WD_BLACK SN770 1 TB (a consumer
NVMe drive, the filesystem holding node 2's device files), Linux 7.0.
Command, once per layout:

```sh
HS_BENCH_SECS=5 HS_BENCH_OBJECTS=2048 [HS_BENCH_INDEX=tree [HS_INDEX_CACHE_MIB=1]] \
  hyperstor-bench engine <file> 16
```

8 GiB of 4 MiB objects written in 1 MiB pieces, then the overwrites and
reads of the engine suite over them, one shard, one thread, every call
synchronous. "Tree" is the default cache (256 MiB, more than this
index); "1 MiB cache" makes most index pages come from the drive.

| Test | Runs ops/s | Tree ops/s | Tree, 1 MiB cache | Runs p50 / p99 µs | Tree p50 / p99 µs | 1 MiB cache p50 / p99 µs |
|---|---|---|---|---|---|---|
| 1 MiB writes, new extents, QD1 | 2,218 | 2,005 (−10%) | 1,932 | 421 / 873 | 474 / 923 | 474 / 1,947 |
| 4 KiB overwrites, batch 1 | 5,591 | 3,986 (−29%) | 3,025 | 169 / 218 | 237 / 365 | 305 / 1,048 |
| 4 KiB overwrites, batch 8 | 34,120 | 16,272 (−52%) | 4,879 | 188 / 270 | 471 / 683 | 1,488 / 3,852 |
| 4 KiB overwrites, batch 32 | 71,509 | 21,922 (−69%) | 5,374 | 284 / 422 | 1,406 / 2,249 | 5,932 / 6,723 |
| 4 KiB overwrites, batch 128 | 99,092 | 23,880 (−76%) | 6,465 | 684 / 1,088 | 5,250 / 6,516 | 19,658 / 24,775 |
| 64 KiB overwrites, batch 1 | 4,832 | 4,027 (−17%) | 2,613 | 194 / 301 | 232 / 426 | 352 / 1,211 |
| 64 KiB overwrites, batch 32 | 14,317 | 10,512 (−27%) | 4,623 | 2,141 / 3,559 | 2,920 / 5,573 | 6,664 / 13,957 |
| 4 KiB random reads, QD1 | 17,203 | 18,956 (+10%) | 6,730 | 56 / 117 | 52 / 63 | 152 / 181 |
| 128 KiB random reads, QD1 | 6,751 | 5,321 (−21%) | 2,611 | 140 / 276 | 185 / 255 | 366 / 593 |
| 1 MiB random reads, QD1 | 1,597 | 1,083 (−32%) | 556 | 614 / 860 | 919 / 1,095 | 1,787 / 2,298 |

| | Runs | Tree | Tree, 1 MiB cache |
|---|---|---|---|
| Process memory after the suite | +62 MiB | +99 MiB (24 MiB of it dirty index pages) | +15 MiB |
| Index cache hits / reads from the drive | – | 37.7 M / 0 | 14.6 M / 401 k |
| Checkpoint after the suite | 10 ms | 26 ms | 1 ms |
| Open after it | 343 ms | 395 ms | 360 ms |

1. **Small overwrites are where the tree costs: 29% fewer at batch 1,
   76% fewer at batch 128**, where the tree stops near 24,000 writes a
   second, about 40 µs of CPU a write. Each write decodes the whole
   leaf it changes, edits it and encodes it again
   (`tree/map.rs`, `edit_keeping`), and sets its checksum and bitmap
   bits page by page; with 8 GiB overwritten at random the leaves are
   packed and full. Editing leaves in place is the fix, and needs no
   format change.
2. **Large reads are 21–32% slower** because ranges keep their
   checksums in the table (D434) and a read looks each block's up on its
   own: 256 descents of the table for 1 MiB (`MapTree::lookup`). One
   descent per table page would make it a few; no format change.
3. **4 KiB reads are no slower** (52 against 56 µs p50, p99 63 against
   117): with the index cached, the drive's read dominates; the
   difference in p99 is within this consumer drive's noise.
4. **An index larger than its cache costs a drive read per miss**:
   4 KiB reads 152 µs instead of 52 with a 1 MiB cache. The default
   256 MiB holds the index of about 210 GiB of data at D408's
   1.17 GiB per TiB; the pilot's 3.5 TiB drives would hold about 4 GiB
   of index, so random reads over a whole drive would miss.
5. Memory here is not the tree's case: 8 GiB of data takes little RAM
   as runs. Its saving is on large, fragmented devices (2026-11-29:
   4.30 GiB per TiB in RAM against a bounded cache).
6. An earlier run on an 8 GiB file that the 8 GiB fill nearly filled
   gave overwrite rates of 1.6 M a second and failed its reads; it is
   discarded.

### The pilot's node 2, converted (2026-12-01 22:04 UTC)

Node 2's two 63 GiB file devices (3.3 GiB of data each, about 850,000
blocks in 950 runs) were asked with `hsctl device upgrade --device D
--index tree` and converted at a restart of the node.

| | Before (runs) | After (tree) |
|---|---|---|
| Conversion at open | – | 111 ms and 152 ms |
| Device open | 6,755 and 6,854 ms | 6,720 and 6,760 ms |
| Node resident memory | 78 MiB (after 4 h 40 min) | 55 MiB (after 1 h) |
| Index cache | – | 3.7 and 4.8 MiB, no reads from the drive |
| Node down while restarting | | about 15 s; health ok 18 s after the start |

1. **Converting is quick**: 111–152 ms for 3.3 GiB of data; the open
   time is the same, so most of the 6.7 s is not the index.
2. The devices take no requests yet (none of their PGs is primary with
   traffic), so the pilot shows nothing about I/O; the engine figures
   above stand for it.
3. `hsctl nodes` asked of a follower shows a blank FORMAT for the two
   devices: formats reported by nodes are kept only by the leader
   (D274), while the ask (`>4`) is in the replicated map, so a follower
   shows `>4` until the conversion and blank after. The leader shows 4.
   Fixed by #497 (I485): a follower asks the leader for the formats.

## 2026-12-02: The on-device index after X4d's write-path fixes (#486)

Same host, drive, file and command as the morning's comparison (8 GiB of
data in a 16 GiB file), with the fixes of I486, and the same build for
both layouts. Also on memory (`hyperstor-bench mem`, `HS_BENCH_OBJECTS=200`,
2 s a test), where only the CPU counts.

### On the drive

| Test | Runs | Tree before | Tree now | Now against runs |
|---|---|---|---|---|
| 1 MiB writes, new extents, QD1 | 2,215 | 2,005 | 2,044 | −8% |
| 4 KiB overwrites, batch 1 | 5,624 | 3,986 | 5,007 | −11% |
| 4 KiB overwrites, batch 8 | 33,740 | 16,272 | 27,284 | −19% |
| 4 KiB overwrites, batch 32 | 72,502 | 21,922 | 52,537 | −28% |
| 4 KiB overwrites, batch 128 | 99,623 | 23,880 | 68,081 | −32% |
| 64 KiB overwrites, batch 1 | 4,757 | 4,027 | 4,483 | −6% |
| 64 KiB overwrites, batch 32 | 14,287 | 10,512 | 15,239 | +7% |
| 4 KiB random reads, QD1 | 19,793 | 18,956 | 18,914 | −4% |
| 128 KiB random reads, QD1 | 6,842 | 5,321 | 6,372 | −7% |
| 1 MiB random reads, QD1 | 1,589 | 1,083 | 1,743 | +10% |

Tree: process memory +136 MiB (38 MiB of it dirty index pages; runs
+62 MiB), checkpoint after the suite 50 ms (runs 11), open 434 ms (341).
With a 1 MiB cache, 4 KiB reads still take 153 µs against 52, and
overwrites 3–11× fewer: an index larger than its cache costs a read
per miss (#502).

### On memory

| Test | Runs | Tree before | Tree now |
|---|---|---|---|
| 4 KiB overwrites, batch 1 | 149,394 | 21,415 | 96,894 |
| 4 KiB overwrites, batch 128 | 188,460 | 9,416 | 195,868 |
| 64 KiB overwrites, batch 1 / 32 | 71,618 / 68,711 | 6,922 / 15,498 | 12,165 / 34,134 |
| 4 KiB random reads | 777,444 | 372,842 | 391,576 |
| 128 KiB random reads | 59,583 | 19,483 | 51,547 |
| 1 MiB random reads | 7,268 | 2,489 | 6,744 |

1. **Batched small writes went from a quarter of runs' rate to two
   thirds or more on the drive, and to par on memory.** Each write used
   to rebuild its leaf twice (unmap, then map), and the object's record
   in the metadata tree once more; now a block over a block is patched
   in place and the record too.
2. **What remains on the drive is the copy-on-write tree's own writing**:
   on memory batch 128 is at par, so the 32% on the drive is the index
   pages each round writes (D444) and the checkpoints they bring.
   Bε-style buffering (D416, #502) is the lever for it; FDP placement
   (G75, #501) for what it costs the drive.
3. **Large reads are at par or better**: one walk of the leaves for the
   whole range, and checksums a table page at a time.
4. **64 KiB overwrites into fragmented leaves still cost CPU** (on
   memory a sixth of runs' rate): each still decodes and codes its whole
   leaf, which a packed leaf makes long. On the drive it is within 6%.
5. Crash tests: 2,000 runs each of the three tree-device tests, 36,000
   crashes recovered and checked; the tree and metadata trees' model
   tests, 200 seeds.

## 2026-12-03: Checksums in a table by physical block or in the leaves (I490's options A and B, #506)

Question: on the pilot, digests from the tree stalled backfill (I490,
I491) because a range's checksums are in a table by physical block
(D434), read in scattered order. Would keeping them in the leaves
(option B) beat keeping the table and sizing the cache to it (option A)?

Host: the same as 2026-12-02 (one AMD EPYC 9124, WD_BLACK SN770 1 TB);
that drive also holds a pilot node's device files, which were serving
traffic, so latencies at p99 vary between repeats. Command, per layout
and cache:

```sh
HS_BENCH_SECS=5 HS_BENCH_OBJECTS=2048 HS_BENCH_INDEX=tree \
  [HS_BENCH_INLINE_CRCS=1] HS_INDEX_CACHE_MIB={1,4,256} \
  hyperstor-bench engine <file> 16
```

8 GiB of 4 MiB objects, then the suite's overwrites (which fragment
them) and reads, then a digest of every object (new: `digest sweep`).
B is a prototype (`tree::mapleaf::INLINE_CRCS`): every stretch coded as
packed entries, 8 bytes a block (offset and checksum), and no table. A
real B would keep ranges with 4 bytes a block, so its leaves would be
about half the prototype's. The index here is about 26 MiB (A) and
32 MiB (B, prototype), so a 4 MiB cache holds an eighth of it, as
256 MiB holds a sixteenth of a full 3.84 TB pilot drive's table. A and B
at 4 and 256 MiB ran three times, alternating; the table gives the
median, and the index pages read and written per operation, which
repeat to within a few percent.

| Test | A, 4 MiB: ops/s (pages read / written per op) | B, 4 MiB | A, 256 MiB | B, 256 MiB |
|---|---|---|---|---|
| 4 KiB overwrites, batch 1 | 3,796 (0.76 / 1.92) | 3,699 (0.95 / 1.80) | 2,515 | 2,806 |
| 4 KiB overwrites, batch 8 | 8,304 (1.16 / 2.43) | 10,527 (0.94 / 1.81) | 17,430 | 22,279 |
| 4 KiB overwrites, batch 32 | 7,296 (1.44 / 2.51) | 12,680 (0.94 / 1.76) | 24,326 | 27,719 |
| 4 KiB overwrites, batch 128 | 6,286 (1.55 / 2.33) | 13,952 (0.93 / 1.76) | 37,422 | 40,519 |
| 64 KiB overwrites, batch 32 | 4,010 (1.25 / 2.22) | 5,294 (0.93 / 1.84) | 8,144 | 7,478 |
| 4 KiB random reads, QD1 | 5,337 (1.60) | 7,081 (0.93) | 13,850 | 14,573 |
| 128 KiB random reads, QD1 | 2,547 (3.14) | 4,589 (0.94) | 5,472 | 5,750 |
| 1 MiB random reads, QD1 | 634 (13.2) | 1,603 (0.93) | 1,480 | 1,598 |
| Digest of an object (1,024 blocks), µs p50 | 3,329 (44.8 pages) | 336 (3.9) | 79 | 53 |
| Index cache at the end / process memory | 3 MiB / +22 MiB | 3 MiB / +43 MiB | 25 MiB / +59 MiB | 32 MiB / +73 MiB |

With a 1 MiB cache (one run each), smaller than the prototype's inner
nodes and leaves in use: digests 2,562 against 347 µs (52 against 4
pages), 1 MiB reads 751 against 1,420 a second, but 4 KiB reads 6,686
against 5,431 and writes mixed (A ahead at batch 1 and 64 KiB, B at
batches 8 and 128).

1. **When the index is larger than its cache, B reads one page per
   operation where A reads one to fifteen**: the leaf, whose checksums
   come with it, against the leaf and a table page per stretch of
   physical blocks. Digests read a tenth of the pages and take a tenth
   of the time (336 against 3,329 µs an object); 1 MiB reads are 2.5×
   as many, 4 KiB reads 33% more, batched 4 KiB writes 27–122% more.
2. **B writes fewer pages per small write** (1.8 against 1.9–2.5): no
   table page beside the leaf.
3. **With the index cached, B is still ahead on CPU**: digests 53
   against 79 µs (the checksums are read with the leaf), reads within
   10%; writes vary with the drive's other traffic between repeats, and
   B is ahead at the median but for 64 KiB writes in batches of 32.
4. **B's index is larger in the prototype** (32 against 25 MiB here),
   because packed entries keep an 8-byte offset a block; with ranges
   and 4 bytes a block, B would be about as large as A's leaves and
   table together.
5. A single 4 KiB write is about even (3,796 against 3,699), and the
   prototype's leaves are twice a real B's, which favours A here.

### Format 5 as built (D449, I496)

The same host, drive and command with `HS_BENCH_INDEX=tree4` (format 4)
and `tree` (format 5, checksums in range entries in the leaves), two
alternating runs each; the drive's other traffic still varies them, so
both runs are given.

| Test | Format 4, 4 MiB cache | Format 5, 4 MiB cache | Format 4, 256 MiB | Format 5, 256 MiB |
|---|---|---|---|---|
| Digest of an object, µs p50 (pages read) | 2,658 / 2,900 (55 / 39) | 181 / 174 (2.0 / 1.9) | 55 / 60 | 52 / 50 |
| 1 MiB random reads, ops/s (pages per read) | 725 / 675 (15.4 / 11.5) | 1,627 / 1,480 (0.85) | 1,466 / 1,413 | 1,435 / 1,445 |
| 128 KiB random reads | 3,112 / 2,710 (3.4 / 2.8) | 4,748 / 4,557 (0.84) | 5,434 / 5,237 | 5,203 / 5,263 |
| 4 KiB random reads | 7,267 / 5,283 (1.6 / 1.5) | 8,082 / 7,080 (0.84) | 13,588 / 13,575 | 12,990 / 13,085 |
| 4 KiB overwrites, batch 1 (pages written per op) | 3,848 / 1,776 (1.9 / 1.6) | 3,711 / 2,306 (1.5) | 2,406 / 2,391 | 2,071 / 1,477 |
| 4 KiB overwrites, batch 32 | 8,481 / 5,342 (2.5 / 2.3) | 13,322 / 9,677 (1.5) | 18,309 / 33,653 | 28,996 / 25,328 |
| 4 KiB overwrites, batch 128 | 8,324 / 5,825 (2.4 / 2.2) | 14,182 / 8,175 (1.3) | 40,198 / 30,232 | 39,285 / 39,510 |
| Index cache at the end | 3 MiB | 3 MiB | 24 MiB | 32 MiB |

On memory (`hyperstor-bench mem`, 200 objects, 2 s a test, two runs,
CPU alone), format 5 against format 4: 4 KiB overwrites at batch 1
124,500 against 97,000 a second, at batch 8 201,000 against 193,000;
4 KiB reads 186,000 against 144,000–152,000; digests 83 against
87–106 µs; batches of 32 and 128 vary with when checkpoints fall,
135,000–208,000 for both.

1. **As the prototype measured, and better on digests**: with the index
   eight times its cache, a digest reads 2 pages instead of 39–55 and
   takes 175 µs instead of 2.7–2.9 ms (15×; the prototype's packed
   entries took 336 µs), 1 MiB reads are 2.2× as many, and batched
   small writes write 1.3–1.5 index pages each instead of 2.2–2.5.
2. **With the index cached, the formats are within the drive's
   noise**, and on memory format 5 is as fast or faster: its leaf gives
   a read its checksum without a table lookup.
3. **Its index is a third larger** here (32 against 24 MiB): leaves
   are split to three quarters full, so the checksums they carry take
   more room than in the table's full pages. The leaf count, not the
   cache, sets how much of an index a cache holds; D442's 256 MiB
   budget stays.

## 2026-12-01: The transport layer in front of TCP (HS6, I503)

Question: does putting the session's frames behind a transport
(`hyperstor_rpc::transport`, I503) cost anything on TCP? It should not:
the TCP transport is the same writer and the same readers, reached
through an enum.

`HS_BENCH_SECS=3 hyperstor-bench cluster mem 1` (three nodes and the
client in one process, over loopback) on the prism2 guest (a Cloud
Hypervisor guest, 12 vCPUs of an AMD EPYC 7742, kernel 6.8), `main` at
`29a7643b` against the branch, eight rounds alternating (three with
`main` first, five with the branch first). Medians; the change is the
median of the eight per-round ratios, with their range.

| Test | `main`: ops/s, mean µs, CPU µs/op | Branch | Change in ops/s, per round | Range over rounds |
|---|---|---|---|---|
| 4 KiB random writes, QD1 | 6204, 152, 202 | 6206, 158, 210 | +0.9% | −15% to +9% |
| 4 KiB random writes, QD32 | 26336, 919, 137 | 22667, 1006, 158 | −1.2% | −31% to +6% |
| 4 KiB random reads, QD1 | 12050, 82, 79 | 12638, 78, 76 | +0.3% | −8% to +11% |
| 4 KiB random reads, QD32 | 43762, 462, 52 | 46457, 450, 51 | +5.0% | −9% to +23% |
| 1 MiB writes, QD4 | 975, 3946, 2844 | 914, 4249, 3054 | −4.6% | −10% to +6% |
| 1 MiB reads, QD1 | 1161, 848, 1104 | 1124, 884, 1148 | +1.1% | −7% to +6% |
| 1 MiB reads, QD2 | 1720, 1085, 1088 | 1658, 1139, 1111 | −0.9% | −12% to +6% |
| 1 MiB reads, QD4 | 2588, 1414, 1069 | 2444, 1533, 1103 | −0.3% | −14% to +11% |

- **No difference that this guest can show.** The per-round changes
  have both signs in every test, and their medians lie between −4.6%
  and +5.0%.
- **The guest itself moved more than that:** `main` alone ranged from
  11,596 to 18,787 ops/s on 4 KiB reads at QD1 over the eight rounds,
  and from 5,348 to 8,172 on writes. The numbers want confirming on
  bare metal, where a difference of a percent would show.

## 2026-12-01: Sessions on InfiniBand queue pairs against TCP over IPoIB (HS6, I505)

Question: what does moving a session's frames from TCP over IPoIB to an
RDMA queue pair (I504, I505) give, end to end, before data moves by RDMA
reads and writes? Today every frame goes as `SEND`s of up to 16.5 KiB,
copied once at each end.

Two Cloud Hypervisor guests (12 vCPUs of an AMD EPYC 7742, 31 GiB,
Ubuntu 24.04, kernel 6.8, rdma-core 2610.0.8), one on **prism2** and one
on **prism1**, each with a ConnectX-6 (InfiniBand HDR, 200 Gb/s) passed
through; IPoIB in datagram mode. The map service, storage node 0 and the
client on the prism2 guest, storage node 1 on the prism1 guest; one
device each, a 4 GiB file on tmpfs; a pool of two copies, one a host; an
8 GiB volume through `hyperstor-ublk`, filled first. `hyperstord
--spin-us 200`. `fio --direct=1 --ioengine=libaio --time_based
--runtime=20` on the block device. The same binaries both ways:
`HS_RDMA=1` in the environment of the storage nodes and the client, or
not. Four rounds, alternating which goes first, the nodes restarted for
each; medians. With `HS_RDMA=1`, `rdma res show qp` lists three queue
pairs under each storage node and two under the client, and none under
the map service; without, none.

| Test | TCP over IPoIB: ops/s, p50 µs, p99 µs | Queue pairs | ops/s | p50 | CPU µs per op, nodes and client |
|---|---|---|---|---|---|
| 4 KiB random writes, QD1 | 3889, 247, 379 | 7847, 119, 175 | +102% | −52% | 582 → 310 (−47%) |
| 4 KiB random writes, QD32 | 17905, 1909, 3359 | 31832, 995, 1262 | +78% | −48% | 164 → 80 (−52%) |
| 4 KiB random reads, QD1 | 7317, 128, 218 | 10676, 86, 139 | +46% | −33% | 243 → 207 (−15%) |
| 4 KiB random reads, QD32 | 30559, 1212, 1892 | 71680, 424, 786 | +135% | −65% | 102 → 45 (−56%) |
| 1 MiB writes, QD8 | 976, 7537, 16450 | 1023, 7274, 16613 | +5% | −3% | 3561 → 3095 (−13%) |
| 1 MiB reads, QD8 | 940, 7963, 14483 | 1192, 6488, 8716 | +27% | −19% | 2202 → 2150 (−2%) |

- **Small requests gain most:** 46% to 135% more operations per second
  at 4 KiB, with the median latency a third to two thirds lower, for
  less CPU per operation at both ends. The spread over the four rounds
  doesn't overlap in any 4 KiB test (QD1 writes: 3,755 to 4,424 over
  TCP, 7,539 to 8,223 on queue pairs).
- **Large transfers gain little yet:** 5% and 27% at 1 MiB, where the
  rounds' ranges overlap for writes (916 to 1,130 against 996 to
  1,250). A 1 MiB payload is 63 chunks, each copied twice; the wire
  carried 1 to 1.2 GiB/s of the 23 GiB/s it has. This is what §13.2's
  RDMA reads and writes are for.
- **CPU is still the limit.** The storage nodes used about two cores in
  every test, spinning (I38); the queue pairs' poller spins with the
  reactor's window.
- These are virtual machines, with memory devices: the shape should
  hold, the numbers want confirming on bare metal with NVMe.

## 2026-12-03: Child checksums in the index's inner nodes (D452, I520)

Question: what does making the index a Merkle tree cost, each inner
entry carrying its child's checksum (28 bytes instead of 24, 145
entries a node instead of 170), each page read from the device checked
against it, and each checkpoint sealing its changed pages from the
leaves up?

Host: one AMD EPYC 7742 (ext4 on md RAID of data-center NVMe, shared
with other sessions). The prototype covers the block-map tree only
(I520); format 5 with and without it, alternating, two runs each:

```sh
HS_BENCH_SECS=2 HS_BENCH_INDEX=tree [HS_BENCH_CHILD_CRCS=1] hyperstor-bench mem
HS_BENCH_SECS=5 HS_BENCH_OBJECTS=2048 HS_BENCH_INDEX=tree [HS_BENCH_CHILD_CRCS=1] \
  HS_INDEX_CACHE_MIB={4,256} hyperstor-bench engine <file> 16
```

(The prototype's switch, `HS_BENCH_CHILD_CRCS`, is gone with it: format 6
as built is `HS_BENCH_INDEX=tree`, format 5 `tree5`, as in the next
section.)

On the file (8 GiB of 4 MiB objects, as 2026-12-03 above), ops/s for
run 1 / run 2, and index pages read / written per operation where
they differ from 0:

| Test | Without, 4 MiB cache | With, 4 MiB | Without, 256 MiB | With, 256 MiB |
|---|---|---|---|---|
| 4 KiB overwrites, batch 1 | 2,781 / 2,792 (0.85 / 1.51) | 2,772 / 2,677 (0.85 / 1.57) | 5,668 / 5,746 | 5,793 / 5,553 |
| 4 KiB overwrites, batch 32 | 5,040 / 5,007 (0.84 / 1.50) | 5,003 / 4,952 (0.84 / 1.54) | 33,624 / 33,992 | 33,739 / 33,413 |
| 4 KiB overwrites, batch 128 | 5,219 / 5,152 (0.84 / 1.37) | 5,139 / 5,090 (0.84 / 1.39) | 63,344 / 63,458 | 63,582 / 62,602 |
| 64 KiB overwrites, batch 32 | 3,906 / 3,884 | 3,816 / 3,852 | 10,398 / 11,062 | 10,564 / 9,725 |
| 4 KiB random reads, QD1 | 2,849 / 2,827 (0.84) | 2,836 / 2,834 (0.84) | 4,998 / 4,978 | 5,009 / 4,994 |
| 1 MiB random reads, QD1 | 965 / 955 (0.86) | 965 / 951 (0.85) | 864 / 861 | 866 / 857 |
| Digest of an object, ops/s | 2,507 / 2,500 (1.88) | 2,517 / 2,428 | 11,542 / 11,853 | 11,593 / 11,676 |
| Checkpoint at the end, ms | 5 / 6 | 6 / 4 | 115 / 116 | 119 / 121 |

On memory (CPU alone), ops/s, run 1 / run 2 of the suite, then four
more alternating runs of the overwrites alone (`HS_BENCH_ONLY="4 KiB
overwrites, batch"`):

| Test | Without | With |
|---|---|---|
| 4 KiB overwrites, batch 1 | 162,576 / 162,839; 164,486, 161,969, 155,882, 164,738 | 145,700 / 160,934; 163,448, 163,289, 148,276, 162,388 |
| 4 KiB overwrites, batch 8 | 232,843 / 238,454; 236,723, 226,646, 227,261, 234,582 | 189,445 / 182,979; 235,613, 230,534, 197,734, 230,349 |
| 4 KiB overwrites, batch 32 | 228,984 / 199,010; 232,409, 227,037, 232,745, 233,182 | 226,305 / 213,905; 232,996, 229,696, 232,360, 227,365 |
| 4 KiB random reads, QD1 | 350,093 / 356,707 | 346,188 / 351,573 |
| 1 MiB random reads, QD1 | 6,886 / 6,972 | 6,888 / 6,925 |
| Digest of an object, ops/s | 27,504 / 26,726 | 26,114 / 26,792 |

1. **On a device, the cost is within the drive's noise**, with the
   index 8× its cache or fully cached: reads read the same 0.84 index
   pages each (the check compares a stored value, with no hashing),
   and writes write 2–4% more pages (1.54–1.57 against 1.50–1.51 at
   batches 1 and 32): fewer entries a node make a few more inner pages.
2. **On memory, reads and digests are unchanged** (within 1–3%).
3. **4 KiB overwrites at batch 8 ran 15–20% slower in three of six
   runs with child checksums, and in none of six without**; the other
   three were within 2%. Profiled below: it was scheduling on the
   shared host, not the checksums.
4. The checkpoint with the index cached took 3% longer (119–121
   against 115–116 ms), the walk that seals children first.

### The batch-8 slowdown, profiled

`perf` isn't open to us on this host (`perf_event_paranoid` 4), so by
measurement: the same test on memory, alternating, pinned or not, and
two switches in a build made for it (not kept) that each skip one part
of the prototype: the leaf's check in a descent (one more page-table
lookup per descent) and the checkpoint's walk that seals children
first. Median ops/s of 4 KiB overwrites at batch 8:

| Runs | Without | With | Without the leaf's check | Without the seal walk |
|---|---|---|---|---|
| Overwrites alone, one core (`taskset -c 40`), 8 each | 216,900 | 216,200 | — | — |
| Overwrites alone, not pinned, 10 each | 211,400 | 211,900 (one at 194,137) | — | — |
| Overwrites alone, 8 cores of one NUMA node, 10 each | 214,000 | 215,600 | — | — |
| Overwrites alone, one NUMA node, 6 each | 237,418 | 236,939 | 235,904 | 236,150 |
| The whole suite, one NUMA node, 5 each | 235,328 | 233,156 | 234,960 | 234,199 |

1. **The 15–20% dips were the host's scheduling, not the checksums:**
   every one came from a run not pinned, on a host shared with other
   sessions; in 35 pinned runs with child checksums none fell more
   than 2% below its set's median.
2. **What is left is at most 1%, within the runs' spread** (the
   whole suite: 233,156 against 235,328, ranges 230,709–235,608 and
   233,909–237,803); at batch 1 the variants are within 0.3%. Most of
   it goes with the leaf's check, a second page-table lookup for a
   page its caller looks up again next; a descent that returns the
   leaf's frame removes it, for format 6.


### Format 6 as built (D452, I520)

The same host and suite with every tree's links carrying checksums
(block-map and metadata trees, the bitmap, overflow chains), against
format 5, both pinned to 8 cores of one NUMA node (`taskset -c
40-47`), alternating: `HS_BENCH_INDEX=tree5` and `tree` (format 6).
Memory, five runs each, medians in ops/s:

| Test | Format 5 | Format 6 |
|---|---|---|
| 4 KiB overwrites, batch 1 | 161,866 | 160,840 (−0.6%) |
| 4 KiB overwrites, batch 8 | 233,441 | 229,867 (−1.5%) |
| 4 KiB overwrites, batch 32 / 128 | 230,730 / 227,601 | 230,634 / 227,255 |
| 64 KiB overwrites, batch 1 / 32 | 42,351 / 49,516 | 42,275 / 49,235 |
| 4 KiB / 1 MiB random reads, QD1 | 355,803 / 6,957 | 353,816 / 6,979 |
| Digest of an object | 27,446 | 27,498 |
| Opening, ms | 20–22 | 19–21 |

The file, two runs each, medians, and index pages read / written per
operation where they differ from 0:

| Test | Format 5, 4 MiB cache | Format 6, 4 MiB | Format 5, 256 MiB | Format 6, 256 MiB |
|---|---|---|---|---|
| 4 KiB overwrites, batch 1 | 2,730 (0.85 / 1.50) | 2,763 (0.85 / 1.58) | 5,830 | 5,820 |
| 4 KiB overwrites, batch 32 | 5,007 (0.84 / 1.51) | 4,996 (0.84 / 1.53) | 33,369 | 33,116 |
| 4 KiB overwrites, batch 128 | 5,177 (0.84 / 1.36) | 5,162 (0.84 / 1.40) | 63,179 | 62,690 |
| 64 KiB overwrites, batch 32 | 3,836 | 3,791 | 8,453 (8,408, 8,498) | 8,202 (8,571, 7,833) |
| 4 KiB random reads, QD1 | 2,860 (0.83) | 2,842 (0.83) | 4,990 | 4,998 |
| 128 KiB random reads, QD1 | 1,729 | 1,692 | 2,268 | 2,274 |
| 1 MiB random reads, QD1 | 947 | 939 | 863 | 864 |
| Digest of an object | 2,413 | 2,492 | 11,200 | 11,288 |
| Checkpoint at the end, ms | 2 | 3–6 | 117–118 | 119–120 |
| Opening, ms | 490–542 | 485–516 | 617–629 | 595–605 |

1. **Every test is within 1–3% of format 5**, either way; the largest
   gap in favour of format 5, 64 KiB writes at batch 32 with the index
   cached, is within its own runs' spread (7,833–8,571).
2. **Small writes write 1–5% more index pages** with the index 8× its
   cache (1.58 against 1.50 at batch 1): fewer entries a node.
3. **Reads read the same pages**, and opening, which reads the bitmap
   to build free space, takes as long: its pages are checked against
   their parents' records with no hashing beyond each page's own.

### Converting to format 6, and deep scrub's list (D452, D453, I520)

`HS_CONVERT_OBJECTS=155000 cargo test --release -p hyperstor-engine
--test engine many_fragmented_objects_convert -- --ignored --nocapture`:
155,000 objects of ten one-block runs each (1.55 million runs) on a
memory device, the same host:

| From | Converted in | Index pages | Listing them after opening | Device reads to list | Reading every page |
|---|---|---|---|---|---|
| Format 5 | 22.8 s | 20,677 | 0.5 ms | 0 | 38 ms |
| Format 2 (block maps in memory) | 22.9 s | 20,681 | 0.7 ms | 0 | 39 ms |

1. **Converting to format 6 takes as long from format 5 as from format
   2**: both build the two trees whole. The pilot's device 2 took about
   156 s to convert to format 4 (I489, I490), so expect about as long a
   stop per device.
2. **Deep scrub's list holds the shard for under a millisecond** and
   reads nothing from the device: it is made from inner pages, which
   opening leaves in the cache. Reading the pages is spread over the
   deep period, one a step.

## 2026-12-02: A shared receive queue and RDMA reads and writes against TCP over IPoIB (HS6, I524)

Question: with a reactor's sessions on one shared receive queue (I523)
and payloads larger than a chunk moved by RDMA reads and writes that the
answerer starts (I524), do sessions on queue pairs still do what the
chunks alone did (2026-12-01, I505), and what do large transfers get?

The same two guests, cluster, volume and `fio` commands as on
2026-12-01 (I505): one guest on **prism2** with the map service,
storage node 0 and the client, one on **prism1** with storage node 1;
InfiniBand HDR; a device each on tmpfs; a pool of two copies; an 8 GiB
volume through `hyperstor-ublk`; `hyperstord --spin-us 200`. The same
binaries both ways, `HS_RDMA=1` or not. **One round** of 20 seconds a
test, the nodes restarted between the two: enough for the direction,
not for close comparisons with other days. With `HS_RDMA=1`, three
queue pairs under each storage node, two under the client, none under
the map service.

| Test | TCP over IPoIB: ops/s, p50 µs, p99 µs | Queue pairs | ops/s | p50 | CPU µs per op, nodes and client |
|---|---|---|---|---|---|
| 4 KiB random writes, QD1 | 4023, 237, 358 | 7089, 132, 224 | +76% | −44% | 563 → 353 (−37%) |
| 4 KiB random writes, QD32 | 16737, 2179, 4293 | 38104, 815, 1335 | +128% | −63% | 178 → 76 (−57%) |
| 4 KiB random reads, QD1 | 7559, 123, 200 | 10727, 86, 130 | +42% | −31% | 235 → 207 (−12%) |
| 4 KiB random reads, QD32 | 28068, 1335, 2089 | 80669, 383, 610 | +187% | −71% | 111 → 41 (−63%) |
| 1 MiB writes, QD8 | 944, 8028, 16908 | 1128, 6521, 13828 | +19% | −19% | 3556 → 2896 (−19%) |
| 1 MiB reads, QD8 | 835, 9110, 16056 | 1085, 6980, 10945 | +30% | −23% | 2181 → 2037 (−7%) |

- **Small requests kept their gain** on the shared receive queue: 42%
  to 187% more operations per second than TCP at 4 KiB, as on
  2026-12-01 (46% to 135%). A 4 KiB payload fits a chunk and still goes
  in one.
- **Correct first.** Before these runs `fio --verify=crc32c` wrote and
  read back 2 GiB at 1 MiB, 1 GiB at 64 KiB, 512 MiB at 16 KiB and
  256 MiB at 4 KiB through the same volume with no error. The ports'
  counters (`hw_counters`) showed RDMA reads and writes answered at the
  callers' ends, and no receiver-not-ready, out-of-sequence or repeated
  request at either.
- **Large transfers: 19% and 30% over TCP, and the wire is not the
  limit.** About 1.1 GiB/s of the 23 GiB/s it has. The client used a
  whole core at 1 MiB both ways (0.90 and 0.97 of one, `hyperstor-ublk`
  with one reactor), and each end still copies a payload once between
  the frame's buffer and the registered one (I524), on top of the
  copies into and out of the device files on tmpfs. What RDMA reads and
  writes took away is the 63 chunks a megabyte went in; what remains is
  the copy at each end and a client on one core.
- These are virtual machines with memory devices, measured once. In our
  own trials before this work, plain verbs transfers of 1 MiB between
  these guests (perftest, and a test program of ours) ran at about half
  the wire's rate in two runs of five, which we did not chase on
  virtual machines: the numbers, and above all the large transfers, are
  to be taken on bare metal with NVMe.

## 2026-12-07: HS6 on bare metal: queue pairs of #560 against #514's (I523–I525)

The guests' numbers above, taken again on the hosts themselves, with
#514's transport (main at 72b984be) beside this branch, after the review
changes of I523–I525 (windows per lent buffer, a completion asked for
every eighth chunk send, no timer on the poller's wait).

- **Hosts:** prism2 (node 0, the map service on CPUs 56–57, the client
  on CPU 54) and prism1 (node 1); `hyperstord --cpus 52` on each.
  ConnectX-6, InfiniBand HDR 200 Gb/s through one switch; prism2's port
  was a card otherwise passed through to guests, bound to `mlx5_core` for
  the run. A scratch cluster, not the pilot's.
- **Storage:** an 8 GiB file in `/dev/shm` on each node, as in the guests
  (prism1's disk is shared with other work and capped 1 MiB writes in a
  first run). Pool 1: two copies (`min 1`), 64 PGs, 4 MiB chunks,
  failure domain host.
- **Command:** `HS_BENCH_CPUS=54 HS_BENCH_SECS=10 hyperstor-bench remote
  MAP`. #560: `network ibnet both trusted transports tcp|tcp,ib subnet
  IB/LEN` in the cluster file; #514: no network, `HS_RDMA=1` or none.
- **Method:** three rounds of the four, in a different order each round;
  medians. Queue pairs in RTS during each run (`rdma res show qp`): 10 on
  prism2 and 23 on prism1 in every RDMA run, 5 and 20 (those of other
  work) in every TCP one.
- **Plain verbs** between the two ports at 1 MiB (`ib_write_bw` and
  `ib_read_bw -s 1048576 -D 8 -F`): 191 and 196 Gb/s. The half rate seen
  between the guests was theirs.

| Test (ops/s) | main TCP | #514 RDMA | #560 TCP | #560 `tcp,ib` | #560 vs #514 | #560: ib vs tcp | client CPU µs/op, #514 → #560 |
|---|---|---|---|---|---|---|---|
| 4 KiB random writes, QD1 | 4,818 | 8,816 | 4,718 | 8,553 | −3% | +81% | 16.2 → 17.5 |
| 4 KiB random writes, QD32 | 16,474 | 46,817 | 16,428 | 44,774 | −4% | +173% | 7.1 → 9.2 |
| 4 KiB random reads, QD1 | 11,448 | 18,974 | 11,991 | 18,776 | −1% | +57% | 16.7 → 17.1 |
| 4 KiB random reads, QD32 | 38,743 | 100,325 | 38,776 | 96,915 | −3% | +150% | 7.1 → 8.2 |
| 1 MiB writes, QD4 | 960 | 1,130 | 956 | 1,110 | −2% | +16% | 353 → 297 |
| 1 MiB reads, QD1 | 1,008 | 1,490 | 1,023 | 1,364 | −8% | +33% | 227 → 194 |
| 1 MiB reads, QD2 | 1,468 | 2,143 | 1,488 | 1,923 | −10% | +29% | 234 → 205 |
| 1 MiB reads, QD4 | 2,030 | 2,381 | 2,019 | 2,266 | −5% | +12% | 279 → 260 |

Latency, p50/p99 µs, #514 → #560: 4 KiB writes QD1 85/516 → 88/521,
QD32 551/1,422 → 576/1,463; 4 KiB reads QD1 46/338 → 47/424, QD32
274/1,477 → 289/1,571; 1 MiB writes QD4 3,408/6,910 → 3,525/6,864;
1 MiB reads QD1 615/1,048 → 677/1,142, QD4 1,395/3,671 → 1,555/3,908.

**Findings.**

1. Against TCP on the same port, #560's queue pairs give +57% to +173%
   at 4 KiB and +12% to +33% at 1 MiB, on bare metal as in the guests.
2. Before the review changes, the client's CPU per 4 KiB write at QD1
   was 31.2 µs against #514's 15.9: a completion asked for on every send
   that held a chunk buffer woke the reactor once more a request, and the
   poller's one-second timer was armed and cancelled on every wait
   (io_uring timeout and cancel paths in the profile; 4.2 `io_uring_enter`
   a write against 3.2). With a completion every eighth such send and no
   timer, it is 17.5 µs.
3. Small operations are within 1% to 4% of #514 in operations, with 2%
   to 30% more client CPU an operation (most at QD32, where its window of
   8 chunks a session, against #514's 96, grants credit back in more
   chunks). A window of 16 took QD32 writes to 8.0 µs, for 97 sessions a
   side instead of 157; left at 8.
4. 1 MiB reads are 5% to 10% slower than #514's chunks, with 7% to 15%
   less client CPU: the answer lands by RDMA WRITE in a bulk buffer, is
   copied into a vector, then into the caller's buffer, and each read
   binds and invalidates a window. 1 MiB writes are within 2%.
5. The guests' 1.1 GiB/s at 1 MiB is about 2.4 GB/s here; plain verbs
   carry 24 GB/s, so the copies and the client's one reactor are the
   limit, not the link.

**Again at 73c83053** (the rest of the review, 79a656a2, with main at
33e664d5 merged; main at 33e664d5 beside it), the same way, three
rounds of the four: within 1% to 2% of the above. #560 `tcp,ib` against
main's RDMA, in operations a second: 4 KiB writes 8,419 against 8,685
(QD1) and 43,925 against 45,612 (QD32); 4 KiB reads 18,697 against
19,303 and 97,978 against 100,288; 1 MiB writes 1,111 against 1,143;
1 MiB reads 1,385 against 1,483 (QD1), 1,933 against 2,117 (QD2) and
2,244 against 2,320 (QD4). Client CPU an operation: 17.3 against 16.1 µs
(4 KiB writes, QD1), 8.8 against 7.0 (QD32), 297.9 against 351.3 (1 MiB
writes). The waiting queue pairs counted, the node's narrower drop and
the device's reads asked cost nothing measurable.

## 2026-12-07: An index checkpoint's commit, capped and staged (D460, I532)

`cargo test --release -p hyperstor-engine --test engine
checkpoint_commits_with_a_large_cache -- --ignored --nocapture`, on
prism2 (development host, shared): format 6 on a memory device, a
1 GiB index cache, 3 million objects with a key-value pair each, then
60,000 commits of 4 random updates. Before: main at a3d860c9; after:
the branch, each built in a target directory of its own.

| | Commit p50 | Commit p99 | Commits that checkpointed | Their median | Their worst |
|---|---|---|---|---|---|
| Before (half the cache, a new buffer a page) | 102 µs | 151 µs | 8 | 141 ms | 204 ms |
| After (8,192 pages, a buffer used again) | 120 µs | 191 µs | 51 | 37 ms | 47 ms |

1. **A checkpoint's commit holds the reactor a quarter as long.** Of a
   capped one, copying its 8,192 pages took about 5.5 ms (0.7 µs a
   page, against 6.6 µs into new buffers) and sealing them bottom-up
   for format 6's child checksums 16 to 24 ms, now the larger part.
2. **Checkpoints come about six times as often** under this load, and
   other commits' p99 rose by 40 µs: pages written by one checkpoint
   are changed again in the next.

## Reactor pass budget (I533), 2026-12-07

`hyperstor-bench cluster mem 1` (3 nodes in one process, 1 reactor each, memory devices, size 3), on prism2, three runs each, base
(main at the branch's base) and branch alternating, while other builds ran on the host. IOPS, mean of three:

| Workload | Base | Pass budget |
|---|---|---|
| 4 KiB random writes, QD1 | 7,211 | 7,248 |
| 4 KiB random writes, QD32 | 22,416 | 22,743 |
| 4 KiB random reads, QD1 | 17,200 | 17,644 |
| 4 KiB random reads, QD32 | 50,940 | 50,801 |
| 1 MiB writes, QD4 | 866 | 928 |
| 1 MiB reads, QD1 | 1,304 | 1,289 |
| 1 MiB reads, QD4 | 2,853 | 2,852 |

No change past the runs' spread (1 MiB writes vary 704 to 963 on base alone). Two earlier versions of the change were slower and were
dropped: running tasks woken by completions first in every pass (4 KiB QD32 writes about 18,500, 1 MiB QD4 writes about 650), and
collecting the ready queue into a new vector each pass (4 KiB QD32 writes about 19,250 with the budget off).

## 2026-12-07: Index pages one at a time against 32 at a time (#571, R0, I535)

`HS_BENCH_SECS=1 HS_BENCH_OBJECTS=2048 HS_BENCH_INDEX=tree
HS_INDEX_CACHE_MIB={4,256} HS_BENCH_ONLY="4 KiB overwrites, batch
32;digest sweep;index pages" hyperstor-bench engine <file> 16`, on
prism2 (development host, shared; ext4 on md RAID of data-center
NVMe), format 6, O_DIRECT through io_uring. "Index pages" reads two
disjoint random sets of the shard's index pages, one with a read at a
time, as a cache miss on a reactor does today, the other 32 at a time.

| Cache | One at a time | 32 at a time | Gain | Digest sweep, objects/s (p50) | Index pages read per object |
|---|---|---|---|---|---|
| 4 MiB (the index about 8× it) | 181 µs a page (5,524/s) | 10.2 µs a page (97,732/s) | 17.7× | 3,056 (387 µs) | 1.62 |
| 256 MiB (the index cached) | 190 µs a page (5,254/s) | 11.2 µs a page (89,661/s) | 17.1× | 25,348 (39 µs) | 0 |

1. **A cold walk is held by its reads, not its CPU**: 8× fewer
   digests a second with the index 8× its cache, at 1.6 pages an
   object.
2. **Reading those pages 32 at a time is 17× faster a page** on this
   drive: what read-ahead and prefetching (#571) can recover,
   before any of it moves off the reactor. The pilot's own drives
   are still to measure (hyperstor#571).


## 2026-12-09: A read's verified CRCs in the engine's buffer, plain and layered, on bare metal (#598, I551)

#598 (merged as 0ff40442) answers a read with the CRCs the engine checked
its blocks against and with the engine's buffer as the frame's payload;
the client returns a read answered whole by one piece as it came.
Measured before the merge: main at f18725eb against #598 with that main
merged in.

- **Hosts, storage, pool:** as in the 2026-12-07 bare-metal section
  above (prism2 node 0 with the map service and the client, prism1 node
  1; an 8 GiB file in `/dev/shm` on each; two copies, 64 PGs, 4 MiB
  chunks); `network ibnet both trusted transports tcp,ib`.
- **Command:** `HS_BENCH_ONLY="<test>" HS_BENCH_CPUS=54 HS_BENCH_SECS=10
  hyperstor-bench remote MAP`, one test per process, a fresh cluster per
  round. Both builds carry the layered-read test of this section's pull
  request: lineages written whole at epoch 1 and every other 64 KiB again
  at epoch 2, read through layers `(0, 0, 2)`, so each 1 MiB read takes
  half its blocks from each layer.
- **Method:** three rounds, base and #598 in turn, the order changed in
  the second; medians. CPU is the bench process's (the client's) per
  operation.

| Test | main ops/s | #598 ops/s | Δ | p50 µs | p99 µs | client CPU µs/op |
|---|---|---|---|---|---|---|
| 1 MiB reads, QD1 | 1,407 | 1,745 | +24% | 663 → 512 | 1,077 → 931 | 188 → 138 |
| 1 MiB reads, QD4 | 2,479 | 3,127 | +26% | 1,422 → 1,194 | 3,492 → 2,687 | 244 → 159 |
| 1 MiB layered reads, QD1 | 1,198 | 1,460 | +22% | 726 → 560 | 1,145 → 963 | 191 → 140 |
| 1 MiB layered reads, QD4 | 2,195 | 2,784 | +27% | 1,719 → 1,377 | 3,658 → 2,839 | 253 → 160 |
| 1 MiB writes, QD4 | 1,165 | 1,152 | −1% | 3,433 → 3,467 | 5,417 → 5,475 | 288 → 289 |

Rounds (ops/s), main then #598: reads QD1 1,395/1,407/1,415 and
1,745/1,673/1,766; QD4 2,479/2,443/2,484 and 3,071/3,131/3,127; layered
QD1 1,194/1,204/1,198 and 1,451/1,460/1,469; layered QD4
2,169/2,197/2,195 and 2,784/2,768/2,803; writes 1,162/1,165/1,165 and
1,157/1,152/1,152.

**Findings**

1. Plain 1 MiB reads gain as #592's first commit did on 522df1e1 (+25%,
   +27%): the gain holds on the newer main.
2. Layered reads gain as much (+22%, +27%) and still cost about 15% more
   than plain ones in both builds.
3. The client spends about 50 µs less CPU per 1 MiB read at QD1 and
   85–95 µs less at QD4: the copy into the result that #598 removes.
4. Writes are 1% slower in every round. #598 doesn't change the write
   path; we read it as a difference between builds.
5. Not measured: NVMe devices, three copies, reads answered by another
   copy after a timeout, memory.

## 2026-12-15: Fingerprint and compression costs per 4 KiB, for dedup (34-dedup.md §37.7, I580)

- **Host:** prism2, AMD EPYC 7742 (Zen 2, SHA-NI), one core, while
  other sessions' builds ran (load average about 4 of 256 CPUs).
- **Command:** `taskset -c 200 hyperstor-bench fingerprint $(find
  /usr/lib/x86_64-linux-gnu /usr/bin /usr/share/doc -type f -size +16k |
  head -4000)`. The hashes run over 256 MiB of incompressible data, out
  of cache; lz4 also over the first 512 MiB of the files.
- **Crates:** crc32c 0.6, xxhash-rust 0.8 (xxh3), blake3 1, aws-lc-rs 1
  (SHA-256), lz4_flex 0.11.

| Per 4 KiB | Time | Rate |
|---|---|---|
| CRC32C | 318 ns | 12.9 GB/s |
| xxh3-128 | 326 ns | 12.6 GB/s |
| BLAKE3 | 1,802 ns | 2.3 GB/s |
| SHA-256 (aws-lc, SHA-NI) | 2,529 ns | 1.6 GB/s |
| lz4 compress, random data | 894 ns | 4.6 GB/s |
| lz4 compress, the files | 6,896 ns | 0.59 GB/s |

1. On the files, lz4 per 4 KiB block leaves 53% of the input; 0.5% of
   their blocks are zeros. Binaries and libraries are a stand-in for a
   VM's root file system, not a measurement of the pilot's disks.
2. A strong hash per 4 KiB is about 2% of a 4 KiB write at QD1 over
   RDMA (p50 85–88 µs, 2026-12-07 above); compressing it about 8%.
3. A scratch run of the same code an hour earlier gave the same numbers
   within 7%.

## 2026-12-15: Dedup estimate on the pilot, first run (34-dedup.md §37.7, I580, I582)

`hsctl dedup-estimate --rate 50`, built from a013c40f, run on one pilot
host by the session that runs the pilot, with the owner's go: 26 Active
volumes, 1,184,936 MiB read in 23,699 s (6 h 35 min), exit 0. Blocks of
the volumes' own branches 254,682,915; read through clone parents
8,864,206. Sample 1 in 256.

| Unit | Units (est.) | Zero | Branch | Tenant | PG | Cluster | LZ4 | Sampled |
|---|---|---|---|---|---|---|---|---|
| 4K | 238,501,888 | 0 | 38.0% | 43.1% | 4.5% | 52.5% | 0.68 | 931,648 |
| 16K | 60,330,240 | 0 | 33.3% | 37.8% | 2.7% | 47.3% | 0.63 | 235,665 |
| 64K | 15,301,120 | 0 | 26.9% | 31.1% | 1.2% | 40.4% | 0.58 | 59,770 |

1. **Flawed: units were sampled by content** (I582). All-zero units of
   a size share one fingerprint, which wasn't in the kept slice at any
   size, so ZERO reads 0 and zeros left UNITS too; any very common
   unit counted likewise in full or not at all. The kept distinct
   contents (SAMPLED × the share left) and LZ4 are unbiased.
2. **Bounds.** Distinct contents at 4K, scaled: 113 M across the
   cluster, 136 M per tenant, 148 M per branch. Non-zero units lie
   between the estimate above (238.5 M) and the blocks read
   (254.7 M + 8.9 M), so the 4K savings lie within about 52–57%
   (cluster), 43–49% (tenant), 38–44% (branch) and 5–14% (PG).
3. A second run with the fixed tool (exact unit counts) follows.

## 2026-12-15: Dedup estimate on the pilot, second run (34-dedup.md §37.7, I582, I584)

`hsctl dedup-estimate --rate 100`, built from 403200a3, on the same
pilot host by the session that runs the pilot, with the owner's go:
the same 26 volumes, 1,199,612 MiB read in 11,996 s (3 h 20 min),
exit 0. Blocks of the volumes' own branches 258,434,078; read through
clone parents 8,863,839. Sample 1 in 256.

| Unit | Units (est.) | Zero | Branch | Tenant | PG | Cluster | LZ4 | Sampled |
|---|---|---|---|---|---|---|---|---|
| 4K | 240,667,099 | 17,546,351 | 92.5% | 92.5% | 89.4% | 92.6% | 0.68 | 69,590 |
| 16K | 60,656,436 | 4,186,134 | 92.0% | 92.0% | 89.4% | 92.0% | 0.63 | 18,871 |
| 64K | 15,306,650 | 1,028,897 | 91.4% | 91.4% | 88.8% | 91.4% | 0.58 | 5,116 |

1. **Flawed: shared units were sampled twice** (I584). Units of
   lineages with clones reached the content slice only when their
   identity was sampled too, so their distinct contents were
   undercounted about 256 times. The percentages are wrong; the
   session that runs the pilot flagged them against the first run.
   UNITS and ZERO are right: zeros are 6.8% of the 4K units, 6.3% of
   the 64K ones.
2. **Combined with the first run.** The first run's distinct contents
   were sampled by content only, so they are unbiased; over this run's
   unit counts (the volumes grew 1.2% between the runs) they give:

   | Unit | Branch | Tenant | PG | Cluster |
   |---|---|---|---|---|
   | 4K | 38.6% | 43.6% | 5.4% | 52.9% |
   | 16K | 33.7% | 38.1% | 3.2% | 47.6% |
   | 64K | 26.9% | 31.1% | 1.2% | 40.4% |

   The first run's unit estimate was within 1% of this run's count, so
   its shares stand nearly as they were. A third run with I584's tool
   would confirm them.


## 2026-12-16: HS6 on InfiniBand against plain verbs, between two guests (HS6)

HS6's measurement: what a session on queue pairs gives beside TCP on the
same port, and how far both are from the port itself (the baseline of
2026-11-07), with main at de08ab41. The bare-metal run of 2026-12-07 was
taken at #560; this is main since, on guests, **one round**.

- **Guests:** two of the development hosts' virtual machines, 12 virtual
  CPUs each, an InfiniBand HDR port at 200 Gb/s in each (`mlx5_0`). A:
  the map service on CPUs 8–9, storage node 0 (`hyperstord --cpus 4`)
  and the client on CPU 6. B: storage node 1 (`--cpus 4`). The layout of
  2026-12-07.
- **Storage:** an 8 GiB file in `/dev/shm` on each node. Pool 1: two
  copies (`min 1`), 64 PGs, 4 MiB chunks, failure domain host.
- **Command:** `HS_BENCH_CPUS=6 HS_BENCH_SECS=10 hyperstor-bench remote
  MAP`, with `network ibnet both trusted transports tcp|tcp,ib subnet
  IB/LEN` in the cluster file; the cluster made again for the second
  run.
- **Plain verbs** between the two ports, perftest, once each
  (`ib_write_bw` and `ib_read_bw -D 5 -F --report_gbits`, the latency
  tools with `-n 200000 -F`):

| Plain verbs | Result |
|---|---|
| RDMA write, 64 KiB / 1 MiB, one queue pair | 193.7 / 193.1 Gb/s |
| RDMA read, 64 KiB / 1 MiB, one queue pair | 127.6 / 183.5 Gb/s |
| SEND latency, 2 bytes / 4 KiB | 2.15 / 4.15 µs average (p99 4.24 / 7.66) |
| RDMA write latency, 2 bytes / 4 KiB | 2.11 / 3.85 µs average (p99 4.18 / 6.99) |
| RDMA read latency, 2 bytes / 4 KiB | 4.01 / 4.59 µs average (p99 4.17 / 4.76) |

| Test | TCP: ops/s | `tcp,ib`: ops/s | Change | p50 µs | p99 µs | Client CPU µs per op |
|---|---|---|---|---|---|---|
| 4 KiB random writes, QD1 | 4,139 | 8,376 | +102% | 218 → 91 | 483 → 535 | 30.4 → 17.3 |
| 4 KiB random writes, QD32 | 14,753 | 41,117 | +179% | 2,135 → 653 | 4,467 → 1,576 | 26.1 → 9.2 |
| 4 KiB random reads, QD1 | 11,792 | 19,031 | +61% | 70 → 45 | 277 → 349 | 26.2 → 14.6 |
| 4 KiB random reads, QD32 | 41,920 | 91,708 | +119% | 724 → 292 | 1,956 → 1,382 | 22.1 → 8.0 |
| 1 MiB writes, QD4 | 766 | 1,093 | +43% | 4,948 → 3,513 | 11,107 → 8,141 | 514.6 → 312.3 |
| 1 MiB reads, QD1 | 1,091 | 1,596 | +46% | 894 → 568 | 1,205 → 1,053 | 423.0 → 173.9 |
| 1 MiB reads, QD2 | 1,490 | 2,431 | +63% | 1,231 → 763 | 2,254 → 1,737 | 394.6 → 169.8 |
| 1 MiB reads, QD4 | 1,974 | 3,102 | +57% | 1,866 → 1,211 | 3,912 → 2,829 | 378.3 → 170.4 |

- **The queue pairs carried it.** Queue pairs in RTS on the port during
  the runs (`rdma res show qp`): 8 on A and 6 on B with `tcp,ib`, 3 and
  3 with `tcp`. Across the `tcp,ib` run the ports counted 18,483 RDMA
  reads and 71,307 RDMA writes received on A and 4,399 RDMA reads on B
  (`hw_counters`), none across the TCP run; no receiver-not-ready,
  out-of-sequence, acknowledgement timeout or repeated request in
  either.
- **QD1 latency against the port.** A 4 KiB read takes 45 µs at the
  median and a write to two copies 91 µs; a request and its answer of
  4 KiB on the bare port take 4.6 µs (`ib_read_lat`). The wire is about
  a tenth of the read; the rest is the software path at both ends
  (2026-11-07, finding 1). TCP on the same port: 70 and 218 µs.
- **Throughput against the port.** 1 MiB reads at QD4 move 3,253 MB/s
  (26 Gb/s) through one client reactor, and 1 MiB writes 1,146 MB/s to
  two copies; one queue pair of plain verbs moves 183 to 194 Gb/s. As
  on 2026-12-07 (finding 5), the copies and the client's one reactor
  are the limit, not the link. Node 0 shares the client's guest, so the
  reads it serves do not cross the link.
- The p99 of 4 KiB at QD1 is no better with queue pairs (535 against
  483 µs for writes, 349 against 277 for reads); one round on guests
  does not say why, and it was not looked into here.
- These are virtual machines with memory devices, measured once: the
  direction, not the figures. Main has moved since 2026-12-07 (I551 and
  I553 among others), so the two days are not one comparison. A
  bare-metal run at this main follows, below.

## 2026-12-16: HS6 on InfiniBand against plain verbs, on bare metal (HS6)

The section above, taken again on the hosts themselves: what a session on
queue pairs gives beside TCP on the same port, and how far both are from
the port, at #661's head 6c449eb5. Its data path is main's at a65eeba6:
the commits between them change tests only.

- **Hosts:** prism2 (the map service on CPUs 56–57, storage node 0 with
  `hyperstord --cpus 52`, the client on CPU 54) and prism1 (node 1,
  `--cpus 52`). ConnectX-6, InfiniBand HDR 200 Gb/s through one switch,
  `mlx5_1` at both ends; prism2's is a card otherwise passed through to
  guests, bound to `mlx5_core` for the run and given back after. A
  scratch cluster, not the pilot's. The layout of 2026-12-07.
- **Storage:** an 8 GiB file in `/dev/shm` on each node. Pool 1: two
  copies (`min 1`), 64 PGs, 4 MiB chunks, failure domain host. No
  payload region (`HS_PAYLOAD_ARENA_MB` unset, the default).
- **Command:** `HS_BENCH_CPUS=54 HS_BENCH_SECS=10 hyperstor-bench remote
  MAP`, with `network ibnet both trusted transports tcp|tcp,ib subnet
  IB/LEN` in the cluster file, a fresh cluster for every run. **Three
  rounds** of the two, in alternating order; medians.
- **Plain verbs** between the two ports, perftest, once each, before
  the runs (`ib_write_bw` and `ib_read_bw -D 5 -F --report_gbits`; the
  latency tools with `-n 200000 -F`, and `-n 20000` at 1 MiB):

| Plain verbs | Result |
|---|---|
| RDMA write, 64 KiB / 1 MiB, one queue pair | 195.2 / 194.7 Gb/s |
| RDMA read, 64 KiB / 1 MiB, one queue pair | 184.1 / 194.5 Gb/s |
| SEND latency, 2 bytes / 4 KiB | 1.73 / 3.28 µs average (p99 1.81 / 4.53) |
| RDMA write latency, 2 bytes / 4 KiB / 1 MiB | 1.65 / 3.15 / 52.6 µs average (p99 1.79 / 3.96 / 64.0) |
| RDMA read latency, 2 bytes / 4 KiB / 1 MiB | 3.20 / 4.05 / 47.1 µs average (p99 3.22 / 4.11 / 62.1) |

| Test | TCP: ops/s | `tcp,ib`: ops/s | Change | p50 µs | p99 µs | Client CPU µs per op |
|---|---|---|---|---|---|---|
| 4 KiB random writes, QD1 | 4,704 | 8,316 | +77% | 187 → 91 | 441 → 523 | 29.5 → 18.0 |
| 4 KiB random writes, QD32 | 15,970 | 42,895 | +169% | 2,309 → 609 | 3,753 → 1,523 | 29.3 → 9.1 |
| 4 KiB random reads, QD1 | 11,434 | 18,018 | +58% | 74 → 49 | 295 → 443 | 32.2 → 17.7 |
| 4 KiB random reads, QD32 | 38,362 | 96,096 | +150% | 898 → 298 | 1,801 → 1,584 | 23.1 → 8.1 |
| 1 MiB writes, QD4 | 990 | 1,110 | +12% | 3,959 → 3,501 | 7,104 → 6,819 | 454.9 → 309.6 |
| 1 MiB reads, QD1 | 1,224 | 1,749 | +43% | 709 → 510 | 1,226 → 922 | 402.8 → 141.6 |
| 1 MiB reads, QD2 | 1,751 | 2,534 | +45% | 1,100 → 701 | 1,848 → 1,588 | 361.0 → 145.5 |
| 1 MiB reads, QD4 | 2,388 | 3,009 | +26% | 1,596 → 1,236 | 2,897 → 2,845 | 328.8 → 165.8 |

Rounds, ops/s, TCP then `tcp,ib`: 4 KiB writes QD1 4,760 / 4,704 /
4,640 and 8,250 / 8,316 / 8,414; QD32 15,931 / 15,970 / 16,046 and
42,895 / 43,097 / 42,564; 4 KiB reads QD1 11,434 / 11,899 / 11,415 and
18,018 / 18,338 / 17,787; QD32 37,941 / 38,571 / 38,362 and 95,896 /
96,395 / 96,096; 1 MiB writes 990 / 1,003 / 983 and 1,110 / 1,137 /
1,101; 1 MiB reads QD1 1,207 / 1,273 / 1,224 and 1,749 / 1,763 / 1,729;
QD2 1,751 / 1,803 / 1,751 and 2,457 / 2,534 / 2,541; QD4 2,388 / 2,342
/ 2,402 and 2,904 / 3,011 / 3,009.

**Findings.**

1. **The queue pairs carried it.** Queue pairs in RTS during each run
   (`rdma res show qp`): 10 on prism2 and 23 on prism1 with `tcp,ib`,
   5 and 20 with `tcp`, which is the idle count (other work's). Across
   each `tcp,ib` run prism2's port counted 18,620 to 19,203 RDMA reads
   and 71,103 to 73,086 RDMA writes received, prism1's 4,424 to 4,561
   RDMA reads; across each TCP run, none. No out-of-sequence, sequence
   error, receiver-not-ready retry, acknowledgement timeout or
   duplicate request in any run.
2. **Against TCP on the same port:** +58% to +169% at 4 KiB and +12% to
   +45% at 1 MiB, with 38% to 65% less client CPU an operation. The
   guests' direction holds; the 1 MiB writes gain less here (+12%
   against +43%), as on 2026-12-07 (+16%).
3. **QD1 latency against the port.** A 4 KiB read takes 49 µs at the
   median against 4.05 µs for `ib_read_lat` of 4 KiB; a write to two
   copies 91 µs against 3.15 µs for `ib_write_lat`. A 1 MiB read takes
   510 µs against 47 µs on the port. The wire is a tenth of the 1 MiB
   read and less of the 4 KiB ones; the rest is the software path at
   both ends (2026-11-07, finding 1).
4. **Throughput against the port.** 1 MiB reads at QD4 move 3,155 MB/s
   (25 Gb/s) through one client reactor, 1 MiB writes 1,164 MB/s to two
   copies; one queue pair of plain verbs moves 184 to 195 Gb/s. The
   client's one reactor and the copies are the limit, as on 2026-12-07
   (finding 5).
5. **Against 2026-12-07** (#560, `tcp,ib`): 1 MiB reads +28% at QD1
   (1,749 against 1,364), +32% at QD2 and +33% at QD4; 1 MiB writes the
   same (1,110); 4 KiB writes and reads at QD1 3% and 4% lower (8,316
   against 8,553, 18,018 against 18,776), within that day's spread
   between builds (finding 3 there). The 1 MiB reads gained with what
   main took since, among it a read's CRCs verified in the engine's
   buffer (I551); which change gave how much wasn't measured here.
6. **The p99 at QD1 is worse with queue pairs**, as between the guests:
   4 KiB writes 523 against 441 µs, 4 KiB reads 443 against 295 µs, in
   every round. The medians are half TCP's. Not looked into here.

## 2026-12-17: Old versions collected under steady churn, scaled down (32-kv-transactions.md §35.8 G74, I596)

- **Host:** the development host, AMD EPYC 7742 (2 × 64 cores, 256
  CPUs, 1 TiB), shared with other sessions' builds; four in-process
  storage nodes on memory devices, one map service.
- **Command:** `HS_G74_SECS=180 cargo test --release -p hyperstor-daemon
  --test cluster g74 -- --ignored --nocapture` (#680, branch
  `feat/k3-old-versions`): 8 writers, each committing transactions of
  4 puts of 200 bytes to 2,000 keys of one transactional table in 4
  ranges, as fast as they go. The safe point trails the clock by 20 s
  (10 minutes in production), sweeps every 2 s (1 minute), so marks are
  raised every 10 s (5 minutes). Scaled down from G74's hour at the
  filesystem's rate, which the pilot run still has to do.

| Seconds | Commits/s | Table bytes |
|---|---|---|
| 5 | 2,057 | 9.6 MB |
| 15 | 1,547 | 25.0 MB |
| 25 | 1,185 | 36.9 MB |
| 30 | 1,166 | 35.1 MB |
| 60 | 1,214 | 32.1 MB |
| 90 | 1,175 | 29.8 MB |
| 120 | 1,213 | 32.5 MB |
| 150 | 1,209 | 32.0 MB |
| 180 | 1,184 | 30.3 MB |

1. **Bytes stay flat once the collection point passes the first
   writes:** from 25 s on they move between 28 and 37 MB, with no
   trend over 155 s. That is about 30 s of writes (1,200 commits/s ×
   4 versions × some 230 bytes, 1.1 MB/s), the safe point's 20 s plus
   the marks' 10 s (D516).
2. **Collection's cost to a primary:** 84 sweeps, 1.3 ranges each, of
   175 ms on average (330 ms at most), each removing about 9,400
   versions of an 8 MB range: about 18 µs a version removed, through
   the primary's own client. At production's 1-minute sweep and
   10-minute safe point a range is swept a thirtieth as often for the
   same churn.
3. **Commits slowed from 2,057/s to about 1,200/s before collection
   began** (by 25 s, as the table grew from 10 to 37 MB) and held at
   about 1,200/s after it, so the sweeps cost no visible throughput
   here. Why the first 25 s slowed wasn't looked into.

## 2026-12-31: The cost of an encrypted node id (29-hsfs.md §32.13 G82, D594, I666)

- **Host:** a development host, AMD EPYC 7742, Ubuntu 24.04, Linux
  7.0.0-44; other builds ran beside it.
- **Commands:** `cargo test --release -p hyperstor-fuse --lib --
  --ignored --nocapture the_cost`, one run; triple DES in a program of
  its own (`des` 0.9), three runs.

| One id | Time |
|---|---|
| FF1 with AES-256, given out | 5.5 µs |
| FF1 with AES-256, taken in | 6.4 µs |
| Either, remembered | 13 ns (taken in) |
| Triple DES, given out | 0.73–0.78 µs |

What it adds to a guest's requests from end to end wasn't measured.

## 2027-01-01: An index checkpoint's writes, queued at once and a part at a time (#793, I673)

- **Host:** a storage host in use (load average about 5 of 256 CPUs),
  AMD EPYC 7742; a file on ext4 over a md RAID of data-center NVMe,
  written once first, `O_DIRECT`.
- **Command:** a throwaway test in `crates/hyperstor-reactor` (not kept):
  `write_then_sync` of 8,192 scattered writes of 4 KiB, 32 MiB in all,
  its longest poll timed; three rounds a run, one run before and two
  after.

| Writes | Longest poll | In all |
|---|---|---|
| 8,192 of 4 KiB, all queued at once (before) | 49 to 60 ms | 67 to 73 ms |
| The same, at most 256 in flight (after) | 0.2 ms or less | 65 to 72 ms |
| 256 of 128 KiB, all queued at once | under 0.1 ms | 43 to 44 ms |

The engine's part, by D460's test with an attribute change a commit, as
a dedup sweep's marks are (3 million objects, 1 GiB of cache, a memory
device), timed by step:

| | Median | Worst |
|---|---|---|
| Commits that checkpointed, whole | 30 ms | 45 ms |
| Of it, sealing and copying the pages | 19 ms | 23 ms |

1. Queueing the writes was the larger part of a checkpoint's hold, and
   a memory device doesn't show it.
2. A sweep's marks cost a checkpoint what D460's random updates do.
3. Together that is about 80 to 100 ms; the pilot's holds were 200 to
   280 ms. The difference isn't explained here.

## 2027-01-02: What a sweep's check of the members' references costs (#827, D601, I683)

- **Host:** a storage host in use (load average about 30 of 256 CPUs),
  AMD EPYC 7742; four nodes in one process on memory devices, size 3, so
  every index page is cached and the network is loopback.
- **Load:** one PG of 8,400 chunks, about what a PG of the pilot holds,
  each with four references: 33,600 content ids. One sweep, nothing else
  running. A throwaway test with timers (not kept).

| Per PG | Time | Longest poll |
|---|---|---|
| The primary's scan, as before | 78 ms | 18.9 ms |
| A member's answer (one of two for the PG, 804 KiB each) | 23 to 32 ms | 0.7 to 1.5 ms |
| The whole check at the primary, two members | 196 ms | 2.1 ms |
| The check of a PG with no references | under 80 ms | under 0.02 ms |

1. The check adds about 0.2 s a PG and holds no reactor for more than
   about 2 ms. Marking this PG's content took most of the sweep's 20 s.
2. With index pages to read from a device it takes longer: they are read
   through the ring, so the reactor isn't held for them. Not measured.

## 2027-01-02: A rolling upgrade from ee97729a and back (#827, D601)

`HS_BIN_DIR=<ee97729a's binaries> HS_NEW_BIN=<this build's>` and
`dedup::a_rolling_upgrade_heals_copies_and_crashes_no_node -- --ignored`:
three storage nodes and one map service, two volumes of 24 MiB whose
copies on one node sweeps had left unreadable, a third volume written all
the time. The map service, then each node in turn, to this build, with a
deep scrub asked for after each; then the same back to ee97729a. Three
runs: no node crashed, no device failed, no write failed, 7 to 9 copies
replaced, `check-copies` found every copy whole, and the volumes read as
written after the way back. Single-member map service, files in memory:
elections and slow devices aren't shown.

## 2027-01-03: What backfill's comparison of held blocks costs (#833, D602, I685)

- **Host:** a storage host in use (load average about 9 of 256 CPUs),
  AMD EPYC 7742; four nodes in one process on memory devices, size 3, so
  every index page is cached and the network is loopback.
- **Load:** one PG of 8,402 chunks of one block each, and 40 full
  chunks of 1 MiB, each with one block of zeros the returned device
  missed. A throwaway test with timers (not kept).

| | Time |
|---|---|
| Comparing the PG of 8,402 chunks with the target's `Holds` (two backfills) | 4 and 12 ms |
| Settling one chunk of 1 MiB, with three copies | 9 to 10 ms |

1. The comparison is small beside the rest of a backfill.
2. Settling fetches and pushes whole chunks with writes to that chunk
   held, so a chunk of 4 MiB takes longer. Not measured, nor are index
   pages read from a device.
