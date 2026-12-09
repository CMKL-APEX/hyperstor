# Reading the index off the reactor

Part of the hyperstor design. Section numbers are global across the
design documents (see [README.md](README.md)).

**Status: designed; the hybrid chosen (D462–D464, settled 2026-12-07;
05-decision-log.md points 397, 399 and 400; hyperstor#571); R0 built
(I535), R1 built (I539), R2 built (I542), R3 built (I543); usage walks
the same way (I544); R4 next.**
It compares two ways to stop the on-device index's page reads from
holding a reactor, prefetching and resumable operations, and a hybrid
of them.

## 36. Index page reads without blocking a reactor

### 36.1 The problem

On a device with the on-device index (formats 4 to 6, 08-engine.md
§7.6), a page the cache doesn't hold is read in the reactor's own
call (`Pool::get`, `BlockDev::read`), one page at a time. The reactor
has one thread per device, so every request and completion on the
device waits for it: client I/O, peers' pings, heartbeats and the map
lease.

- **Cost:** a cold leaf costs about 0.25 ms on the pilot's NVMe drives.
  That's from 1,000 objects sized in 240 to 290 ms off a CPU (I530).
  The reads go one at a time, at queue depth 1, though the drive could
  serve many at once.
- **What it did on the pilot**, 2026-12-07, after prism2's device 2
  was converted to format 6:
  - one poll held the reactor about 250 ms (I530);
  - answering peers' `Digests` held it up to 3.7 s (I531);
  - pings timed out, the device's endpoint was held down about once a
    minute, and backfill made no progress for over an hour.
- **What is already bounded:** how long one poll (#557, I530) and one
  pass of the reactor (a cap in review) can hold it, and how much a checkpoint
  stages (D460). The reads themselves still run on the reactor, at
  queue depth 1.

### 36.2 What reads the index while a device runs

At run time only the **block-map tree** is read: its leaves, and on
format 4 its checksum table, plus the free-space bitmap's pages, all in
one page cache. Object metadata (attributes, key–value pairs, sizes) is
served from memory. The metadata tree is written through on every
change, and read only when the device opens (`MetaTree::scan`). Its
leaves are read at run time only to change them.

| Path | Index pages it reads | Changes the trees? |
|---|---|---|
| Client reads (`lookup`, `lookup_range`, `all_mapped`), planned before the data I/O (`ReadPlan`) | the object's block-map leaves for the range | no |
| Peers' `Digests` and `Holds`, scrub's comparison, backfill's own digests (`held`, `runs`, `each_mapping`) | every leaf of each object in a PG, in key order | no |
| Leaf sizing (D408), usage walks | every object's leaves, in key order | no |
| Deep scrub of the index (D453) | every page, in order | no (writes back a cached copy, D453) |
| Commit planning (`map`, `unmap`, `replace`, `forget`, `set_crcs`, write-through `put`/`delete`) | the leaves for each list's object and range, their paths (copied, D444), bitmap pages for the blocks it allocates and frees, table pages on format 4, and the metadata leaf for the key | **yes, as it descends** |
| A checkpoint's staging and sealing | pages already in the cache (dirty pages stay cached) | seals only |

Two facts shape the options:
- **Everything but commit planning only reads.** Stopping a read-only
  call partway and starting it again changes nothing.
- **Commit planning changes pages as it goes.** It copies each path and
  marks the bitmap, inside one round that can't be undone partway
  (a failure poisons the shard, I513).

### 36.3 Option A: prefetch, then run

Before an engine call that will touch the index, the daemon asks the
engine which pages the call needs. It reads the missing ones through
the reactor's io_uring, then makes the call, which finds them cached.
That is the shape data reads already have (`ReadPlan`).

- **Finding the pages:** a new engine call descends from the root
  through cached pages and returns the first missing page on each path.
  Inner pages are usually cached, since they are used most, so one round
  of reads usually suffices. An uncached inner page takes one more
  round per level.
- **Reading them:**
  - the daemon submits all the missing pages at once, at the drive's
    queue depth;
  - the pool takes each page in once it is checked against its own
    checksum, and on format 6 against the one its parent records
    (D452);
  - the pages are pinned until the call has run.
- **Fallback:** a page that isn't found, or is evicted before the call,
  is read synchronously as now. Such reads are counted, by path.
- **Walks** read ahead. A block map's leaves are in object-number order,
  so the next N objects' leaves come from one descent.
- **Commits:**
  - each queued list's object, range and key are known before planning,
    so their leaves are prefetched before `commit_begin`;
  - which free-space bitmap pages (and, on format 4, checksum-table
    pages) the round's allocations touch is known only during planning.
    They could be predicted from the allocator's next free extents, or
    left to the fallback.

| Pros | Cons |
|---|---|
| No change to the tree code's descent, splits and copies, or to the crash and model tests: only reads move | Each prefetched call descends twice. The first descent runs over cached pages at about 1 µs a level, which is small beside a 0.25 ms read |
| Reads in batches at the drive's queue depth: a walk's thousand leaves in a few round trips, not a thousand serial reads | It predicts. Pages that depend on what planning decides (allocation's bitmap and table pages, a split's new sibling, a merge's neighbour) are missed, and read by the fallback |
| Built path by path, each measured by its fallback count | A page can be evicted between prefetch and use unless pinned, and pins hold cache under load |
| The fallback keeps every path correct while it is built | Every daemon call site that can touch the index needs the prefetch step |

### 36.4 Option B: resumable operations

Tree operations are restructured so that a missing page suspends them.
Then they continue once the page has been read through io_uring, and no
index read ever blocks. There are two ways to do it.

**B1, restart on a miss.** The call runs with device reads turned off.
A miss returns "needs page N" and the call is abandoned. The daemon
reads N, plus any read-ahead, and makes the call again.
- **Read-only calls:** this is exact and needs no prediction. The
  call's own descent finds what it needs, and there is nothing to undo.
- **Commit planning:** only if planning is split into a phase that
  reads everything a round will touch, then a phase that changes it,
  with nothing changed before the last read. That means rewriting
  `map`, `unmap`, the splits and the bitmap updates in two phases.

**B2, an async engine.** Tree descents `await` page reads, and the
engine's calls become `async`.
- **Atomicity:** today one engine call is atomic on its reactor. With
  calls that await, a commit's planning would interleave with reads,
  walks and checkpoint staging, so the trees would need latches, or a
  rule that only one changing call runs and readers see a consistent
  version.
- **Rewrite:** `RefCell` borrows can't be held across an await, so the
  pool, the trees and `TreeCell` all change shape. That is the 5,700
  lines of tree code and the engine's 37 call sites into it.
- **Tests:** the model and crash tests drive the engine synchronously,
  so they would need an executor.

| Pros | Cons |
|---|---|
| Complete: nothing ever blocks on an index read, whatever the path | B2 rewrites crash-critical code: the trees, the pool, and the shard's rounds |
| Exact: reads only what is needed, when it is needed, with no double descent and no prediction | B2 turns one atomic call into an interleaving, which brings consistency questions the engine doesn't have today |
| B1 for read-only calls is small and exact | B1 for commits needs planning split in two, nearly as large as B2 for that path |
| | Reads still come one miss at a time, unless read-ahead is added as in A |

### 36.5 Side by side

| | A: prefetch | B1: restart on a miss | B2: async engine |
|---|---|---|---|
| Blocking reads left | misses the prediction can't see (allocation, splits, merges), counted | none in read-only calls; commits as A unless planning is split | none |
| I/O pattern | batched, at queue depth | one miss per restart, plus read-ahead | one miss per await, plus read-ahead |
| Change to the tree code | none (a page-plan call, pinning, taking pages read elsewhere) | read-only calls: none beyond a no-read mode. Commits: two-phase planning | descent, insert, split, copy and pool, throughout |
| Change to crash/model tests | none | none for reads; new ones for two-phase commits | an executor, and tests of interleaving |
| Risk | low: reads only, with a fallback | low for reads; medium for commits | high |
| Work | moderate, path by path | small for reads; large for commits | largest |

### 36.6 The choice: B1 for read-only calls, A for commits (D462)

- **Read-only calls (B1):** client reads, `Digests`, `Holds`, scrub's
  comparison, backfill's digests and leaf sizing restart on a miss,
  with read-ahead along the walk. They are where the pilot's stalls
  came from (I530, I531). B1 is exact for them, and they change
  nothing.
- **Commits (A):** each queued list's leaves and paths are prefetched
  before `commit_begin`. Allocation's bitmap and table pages are left
  to the counted fallback at first. They are few per round, and format
  6 has no table.
- **Later, if needed:** if the counters show that commit fallbacks
  matter, prefetch bitmap pages from the allocator's next free extents,
  or split planning in two then. B2 is not proposed. It moves the
  risk into the code whose crash safety the model tests guard, for
  little more than the hybrid gives.

### 36.7 To measure before building

1. **Counters**, which need no decision: synchronous index reads per
   device and path, with their time, exported as metrics and logged
   with "reactor held" lines.
2. **A cold-cache benchmark:**
   - a converted device's `Digests` walk over a PG, and client 4 KiB
     reads, with the cache dropped;
   - today's serial reads against one batch at queue depth 32, read
     through io_uring.
3. The host check below.

- **G76. A 4 KiB read at queue depth 1 against 32 on the pilot's NVMe
  drives.** The latency each read sees, and the reads per second: the
  gain batching can give. To be measured with fio on each pilot host's
  data drives.

### 36.8 Details (D463, D464)

- **Commits' pages (D463):** each queued list's leaves and paths are
  prefetched before `commit_begin`. The free-space bitmap's pages are
  kept cached always (pinned): one page per 127 MiB of device, about
  28,000 pages (112 MiB) for a 3.5 TB drive. So allocation never
  misses one. Format 4's table pages aren't pinned (formats 3 to 5 are
  deprecated, D461). A page missed anyway is read synchronously, and
  counted. Planning is not split in two unless the counters show a need.
- **Pages read ahead of a call (D464):**
  - they are pinned until the call has run, up to a cap per device;
    past it the call goes on, and counts its fallbacks;
  - walks read a fixed, tunable number of leaves ahead, sized from G76;
  - index reads go through the reactor's own io_uring, with a cap on
    the reads one walk has in flight. A separate ring or a priority
    comes only if measurements show index reads delaying client I/O.

### 36.9 Stages

| Stage | What |
|---|---|
| R0 | The counters and the cold-cache benchmark (§36.7) |
| R1 | The pool takes in pages read elsewhere, checked against their own and their parents' checksums. Plus a no-read mode in which a miss returns `NeedsPages`, for read-only calls |
| R2 | `Digests`, `Holds`, backfill's digests and leaf sizing restart on a miss, reading the missing leaves and N ahead in one batch |
| R3 | Client reads: `ReadPlan` planning restarts on a miss, and the data read follows |
| R4 | Commits: each queued list's leaves and paths are prefetched before `commit_begin`, and the fallback is counted |
| R5 | If the counters show a need: bitmap pages prefetched from the allocator's next free extents |
