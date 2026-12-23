# Storage node and local engine

The storage daemon's threads and devices, and the local engine: objects, writes, allocation, the key–value store. Part of the hyperstor design; sections keep their numbers across documents, so `§N` in one document is the same section everywhere (see [README.md](README.md)).

## 6. Storage daemon

### 6.1 Threads and cores

- `hyperstord` runs one reactor thread per reserved core (D7). Cores
  come from host-topology's reserved list, on the NUMA node of the
  NVMe devices and NIC they serve. As built, one reactor per device,
  pinned to the cores `--cpus` names, if any; placing reactors per
  NUMA node is planned (05-decision-log.md point 101).
- A small tokio runtime (two threads) runs the control work: map watch,
  heartbeats, peering, recovery scheduling, the admin socket.
- **PG ownership.** Each PG belongs to one reactor, chosen by
  `hash(pool, pg) mod reactors`. That reactor handles all of the PG's
  requests, so nothing on the I/O path takes a lock.
- **Connections land on the owning reactor** (D39). Each reactor listens
  on its own port, and the map records each device's address, so a
  client connects straight to the reactor that owns the PGs it needs.
  There is no acceptor hand-off between threads.
- A client opens a connection to a reactor only when it first has a
  request for one of that reactor's PGs, and closes connections idle for
  a minute. `hyperstor-vhost` on a busy node ends up connected to most
  reactors in the cluster; an application with `libhyperstor-gpu` only
  to those holding its files.

### 6.2 Devices and queues

- **NVMe back end** (planned; #248, G57). The engine opens each NVMe
  namespace through its generic character device (`/dev/ngXnY`) and
  submits reads, writes and deallocates with `uring_cmd` passthrough, on
  one io_uring per reactor. Polled queues are used where the driver has
  them (`nvme.poll_queues`); otherwise completions come by interrupt.
  The installer suggests the module option and never forces it
  (host-topology H12). Not built: it waits for G57's measurements on a
  namespace the engine can own. Until then NVMe drives use the block
  back end.
- **Block back end** (D29), for every other device:
  - io_uring `O_DIRECT` reads and writes on the block device (`/dev/sdX`,
    by its stable `/dev/disk/by-id` name), on the same per-reactor
    io_uring;
  - durability: a log write is `RWF_DSYNC`, which the kernel sends as FUA
    where the device supports it (`queue/fua`) and as a write plus flush
    otherwise. A device with a volatile write cache and no FUA is
    accepted with a warning, because every log write then costs a flush.
    As built, a commit round's writes are followed by one `fdatasync`
    (§7.3), except a round of one write of one block, which is one
    `RWF_DSYNC` write (D295); there is no warning;
  - discard and write-zeroes through `IORING_OP_FALLOCATE` (punch hole
    and zero range on the block device), which the kernel turns into the
    device's own commands. As built, there is no write-zeroes (a client's
    write-zeroes and discard drop blocks, §7.4), and freed space is discarded with
    `BLKDISCARD` on a block device and a punched hole on a file, from a
    thread of the device's own (§7.4; G58 asks which command a punched
    hole on a block device becomes);
  - queue depth per reactor is capped from the device's
    `queue/nr_requests`, so one reactor can't starve the others on a SATA
    device's single queue. As built, each device has a ring of 256
    entries and one reactor, so there is nothing to share yet; a shard
    has one commit round in flight and a device at most 144 reads
    (below).
- **Completion-driven** (D165): the engine plans an operation in
  memory, submits its I/O on the reactor's io_uring and finishes on the
  completions, so no device wait holds a reactor's thread. As built:
  commits, one in flight per shard (01-implementation-notes.md I199),
  client reads, up to 128 in flight per device (D190, I230), and reads
  for recovery, backfill, repair and deep scrub, up to 16 more of their
  own (I257); and checkpoints and deferred in-place writes, in the
  commit round's writes, the superblock naming a checkpoint after the
  round's flush (I281). A commit that takes longer than the I/O
  timeout (30 s, `hyperstord --io-timeout-secs`) fails its device
  (D166); a read past the read timeout (2 s, `--read-timeout-ms`) is
  served from a member, and three in a row make its node report the
  device slow; the map service fails it if it stays slow alone, and none
  while most devices are slow (D190, D543).
  Extents freed while reads are in flight are held until those reads
  end, and nothing is deferred in place meanwhile.
- **Hard disks** (D29). As built, only deferral: `hyperstord --hdd`
  sends writes under 64 KiB to blocks an object holds through the log
  (§7.3, I14) and applies them in place in runs of consecutive blocks,
  in block order; the log device and 64 KiB allocation units are
  planned:
  - the log and the index go on a partition of a flash **log device**;
    one log device serves up to eight hard disks, each with its own
    partition;
  - allocation is in 64 KiB units, not 4 KiB, to keep extents long;
  - deferred small writes (§7.3) are applied in place in batches sorted
    by offset, so the disk sees mostly sequential writes;
  - losing a log device fails every hard disk that uses it. Placement
    treats them as one failure unit, which the host failure domain
    already covers.
- **Buffers.** Each reactor owns a buffer pool registered once with its
  io_uring (fixed buffers) and with its RDMA protection domain, so data
  moves between disk and network without a copy and without registration
  on the I/O path. Not built: buffers are allocated per request and
  aligned for `O_DIRECT`, and copies are being removed one by one
  (17-milestones.md HS5b, D41).

## 7. Local engine

### 7.1 Layout on a device

| Region | Contents |
|---|---|
| Superblock (two copies at blocks 0 and 1, and a backup in the last block, D271: `COMPAT_BACKUP_SUPER`, on new devices and on those converted whose last block was free) | device id (which names its node), cluster id, format version, feature flags (D157), region offsets; for a hard disk, the log device's id and partition |
| Per shard (one per reactor, I1): superblocks | two slots alternating by sequence number, each naming the checkpoint, the log position it covers and the log's salt (in the second format also the checksum the record there chains to); each mirrored in the last two blocks of the shard's log ring (D267; second format) |
| Per shard: log | circular. Operation records (§7.3), deferred small writes |
| Per shard: data | 4 KiB blocks, allocated in extents (64 KiB units on hard disks); checkpoint pages and their directory live here too |
| Index | by default, in memory, saved as paged checkpoints (§7.3; I33, D105); an on-device copy-on-write B+tree (D43, D44; §7.6, D408–D413, D415–D419) is built as format 6 (D452, D453), opt-in per device; the pilot's devices aren't converted yet (X4, D433) |

On a hard disk, the log and index regions are on its partition of the
log device, which has its own superblock naming the data device (§6.2).

**Feature flags** (D157). The device superblock holds three 64-bit words:
*compatible* flags, which a build that doesn't know them ignores;
*read-only-compatible* ones, which such a build could only read past,
and refuses while no build opens a device read-only; and *incompatible*
ones, which it refuses. Each change to the format from now on takes a
flag. With every flag clear the superblock is written as version 1, as
before D157; with any set, as version 2. The first flag is
`INCOMPAT_SHARD_V2` (incompatible, bit 0; v0.0.8): the second shard
format, with chained log records (D266), superblock mirrors (D267) and
relative block numbers (D270). New devices are formatted with it; a
device of the first format is opened as it is, and converted only when an
operator asks (D274): each shard is checkpointed in the new format, all
its pages under a new salt, then the device superblock gets the flag, so
a crash before that leaves the first format (as built, I309). The
operator runs `hsctl device upgrade --device D|--all`, refused
while any device asked hasn't reported its format (nodes before v0.0.8
don't); the map lists the devices asked (map format 20), and each node
converts its own when it next starts (as built, I319). A build formats a device only
when neither copy holds a hyperstor superblock: a newer version, a
damaged superblock or a shard without one is refused, never formatted
over. When both copies fail, the backup in the last block is read, unless
a copy is of a newer version; and blank copies over a shard's superblocks
(blocks 2 and 3) are a damaged device, never a blank one, so neither
`hyperstord` nor `hyperstor-install format-device` formats over it
(D271; as built, I312). A format writes a marker over both copies first,
flushed, then the shards, then the superblock over the marker: a device
whose copy holds the marker was cut short while formatting, reads as not
formatted, and is formatted again, the backup unread (D541, I616).

**Block numbers** in runs, extents and log records are absolute 64-bit
device blocks. In dense block maps (D43), whose slots hold 32 bits, they
are absolute in the first format, which keeps dense maps to the first
16 TiB of a device, and relative to the shard's data start in the second
(D270), which gives each shard 16 TiB; a map whose blocks don't fit
stays in runs. The on-device index's format carries 64-bit physical
blocks throughout (D413, §7.6).

**Whose device it is** (I203). The superblock names the device (its id
in the map, `node × 1000 + shard`) and the cluster. Before opening a
device, `hyperstord` checks both against its own and the map's: a device
of another device or cluster (a drive moved from elsewhere, two paths
swapped) is refused, with what it holds, and never written. A blank
device is formatted with the cluster's id; a superblock without one
(written before I203) gets it recorded once, copy 1 then copy 0.

### 7.2 Objects

- An **object** (D34) is keyed by `(pool, pg, namespace, name,
  version)` and has:
  - **data**: sparse; its extent map lists the blocks it holds, and each
    extent carries one CRC32C per 4 KiB block;
  - **attributes**: a few small named values;
  - a **key–value table**: ordered keys and values of its own, stored in
    the index under the object's key prefix, so a range scan of them is a
    range scan of the index (as built, an ordered map in memory, §7.1).
- **Namespaces** and their names:

| Namespace | Name | Used by |
|---|---|---|
| `vol` | `(lineage, chunk_index, branch)` | volume chunk versions (below) |
| `ec` | the above plus the shard index | EC fragments (09-replication.md §8.6) |
| `meta` | object kind and id | `.meta` headers, lineages, directories, groups (06-metadata.md §4.2) |
| `kv` | range id | `hyperstor-kv` ranges (§7.5) |
| `s3` | `(bucket id, object id, part, chunk_index)` | S3 object data (14-s3.md §14) |
| `fs` | `(inode, chunk_index)` | file data (00-filesystem.md) |

  The tenant is not part of the key: it is a property of the lineage,
  bucket, filesystem or range the object belongs to (D61, 20-tenants.md
  §24.2).

- **Operations** on one object come as a list applied atomically
  (D22): compare-and-set on the version, read a range, write a range,
  get, put and delete keys, delete a key range, set attributes. The
  primary applies the list in one log record, and replicas apply the
  same record.
- **Block maps switch representation** (D43). A chunk version holds its
  blocks as extent runs while it has few, and as a dense array of
  (physical block, checksum), 8 bytes per block, once a run list would
  cost more; a rewrite that makes it contiguous switches it back. Holes in
  a dense map hold a reserved block number. *Built* (01-implementation-notes.md
  I34).
- **Volume chunk versions.** For `vol`, the version is the volume's
  snapshot epoch (as built, I115: the branch is appended to the chunk's
  name, and branch 0 keeps the bare name):
  - `branch` is a volume within a lineage (D21). A new volume has its own
    lineage and branch 0; a clone gets a new branch in its parent's
    lineage;
  - `epoch` is the head epoch the version was created in (D10).
- **Reading block `b` of a chunk** for volume `(lineage, branch)` at epoch
  `e`: take the newest version of that branch with epoch ≤ `e` that holds
  `b`; if none does, continue in the parent branch at the epoch the clone
  was made from, and so on up the chain. A block nothing holds reads as
  zeros.
- EC fragments are objects too, with the shard index in the key (09-replication.md §8.6).
- The index is cached in memory per PG. The CRC arrays stay on disk in
  the index's pages and are cached by use: inline in packed leaf entries,
  in CRC pages of their own for ranges (D409, §7.6). As built, the whole
  index, CRCs included, is in memory and saved as paged checkpoints
  (§7.1, §7.3); caching by use comes with the on-device index (§7.6).

### 7.3 Writes (D22)

- **Into a version that only the head uses** (no snapshot holds it):
  - a write of 64 KiB or more, or into blocks the object doesn't hold
    yet, goes to a newly allocated extent. A log record then points the
    object's map at the new extent, with the new CRCs, and frees the old
    blocks;
  - on a hard disk only (D38), a smaller overwrite of blocks the object
    holds is written *into* the log record together with its CRCs. It is
    acknowledged when the record is durable and applied in place later,
    in the background. Reads check the not-yet-applied records first. On
    flash, every write goes to a new extent.
- **After a snapshot** (the head epoch is newer than the chunk's newest
  version): the write creates a new version object holding only the
  written blocks. Nothing is copied (D10).
- A write is durable when its log record is: one write with FUA, or a
  flush on devices without power-loss protection. The engine batches the
  records of concurrent writes into one log write. As built, a round's
  data and records are written, then the device flushed with
  `fdatasync`; a round of one block alone is one `RWF_DSYNC` write
  instead, FUA on a drive with a volatile cache (D295). NVMe
  passthrough is to be measured (#248, G57).
- **G57. Commit durability by FUA and NVMe passthrough** (05-decision-log.md
  point 242; #248). On an NVMe drive the engine may own (not a file on a
  filesystem): the commit rate and p50/p99 of one-block rounds with
  write plus `fdatasync`, with `RWF_DSYNC` (FUA where the drive has a
  volatile cache), and with NVMe passthrough over io_uring
  (`IORING_OP_URING_CMD`) with FUA, at queue depths 1 to 32; and on a
  drive with power-loss protection, whether the flush costs anything.
  **Partly answered** (I345; 02-benchmarks.md, 2026-11-10), on a file
  on a consumer drive with a volatile cache: FUA wins for one-block
  rounds (11% at p50) and loses for rounds of 8 and 32 blocks (21% and
  34% fewer rounds); ext4 sends `RWF_DSYNC` on an overwrite as FUA.
  Passthrough, polled queues and a drive with power-loss protection
  remain.
- **Log records** are whole blocks: a header with the record's LSN, its
  commit group and checksums seeded with the shard's salt, then the
  payload. In the second format (48-byte header, version 2) it also
  carries the payload checksum of the record before it, a hash chain
  (D266): a record that passes its checksums but names another is
  refused, and the superblock names the checksum the record at its head
  chains to. The ring's last two blocks hold the superblock mirrors.
- **Recovery** loads the checkpoint, replays the log from `L`, and checks
  the data of the last commit group, dropping that group if its data
  didn't reach the media (none of it was acknowledged). Only the last
  round can be torn (one round in flight, I199), so (D266, D267, D268)
  each of these is damage to acknowledged data, and the shard refuses to
  open (`Corrupt`) for its PGs to be recovered from peers:
  - a bad record followed, anywhere in the rest of the ring, by a valid
    record header of the current salt for its own position;
  - a block of the last group's data that holds a log record of the
    current salt, which only a misdirected write puts there;
  - a superblock copy unreadable and the log where the scan stops
    holding a whole record under another salt: its header checksum gives
    the salt (CRC32C is affine in its seed) and its payload checksum
    confirms it.

  Records of a last group dropped because its data didn't reach the
  media are erased before the shard writes on, so they never pass for
  either. As built (I308); recovering only the affected PGs comes later
  (D268). #241's crash tests with a device that lies show each case
  (I305, I308).
- **Checkpoint** (as built, I33). A *fuzzy* checkpoint: it starts when a
  quarter of the log is used, records the log position `L`, and writes
  the index as a stream of objects, a slice per commit round, while
  commits continue. A directory listing the stream's extents is written
  last, then the superblock names the directory with the log's head at
  `L`. Recovery loads the stream and replays the log from `L`: every
  record sets state absolutely, so objects written to the stream at
  different moments converge. If the log reaches three quarters before
  the checkpoint is done, it is finished at once.
- **Paged** (as built, D105, I148). The stream is cut into pages by key
  range, about 128 KiB each. A change marks its page; a checkpoint
  writes only the pages marked since the last one began, cutting full
  pages and dropping empty ones, then a directory of every page. A page
  nothing changed still holds what replay from `L` needs, so checkpoint
  traffic follows the share of the index that changes.
- **Two directory copies, and pages scrubbed** (as built, D269, I321).
  Every checkpoint writes its directory twice, in blocks of their own;
  the superblock names the copy after its own checksum, with a checksum
  of its own, so builds from before copies read the superblock as
  before. Opening reads the copy when the first fails its checksum or
  can't be read, and the fresh checkpoint every open writes replaces
  both. Each device reads its checkpoint pages, then its directory, once
  per the shortest deep scrub period of its pools (28-scrub.md §31.2),
  one page at a time spread over the period; a damaged one is marked
  changed and a checkpoint written at once, so a restart never meets it.
  A page damaged after scrub last read it still refuses the whole shard
  (D268).
- **Deferred writes in replay** (I149). A deferred write's record names
  its physical blocks. Replayed over a page written after it, a write
  whose object no longer maps the block (a later trim, or an absorb that
  moved it) is kept only if, once replay ends, some object maps the
  block with the write's checksum.

### 7.4 Allocation and space

- Free space is an in-memory tree of free extents, rebuilt at start from
  the extents the index and the checkpoint use, sorted and walked once
  (as built, D417, I467; no bitmap on disk). With the on-device index it is kept as bitmap pages written at
  each checkpoint and read at open (D412, §7.6).
- Discard and write-zeroes from a client drop blocks from the head
  version (as built, D357, D358, I434). The chunk's primary decides per
  block, from the chunk's versions and branches, all in its PG: a block
  the head holds is dropped; for a write-zeroes, a block another
  version or branch holds is written with zeros instead, since dropping
  it would let a read fall through to theirs (§7.2). A discard only
  drops, so such a block reads as theirs. Replicas get the drops and
  writes decided. Blocks no version holds any more are freed. Later: a
  block map entry that reads as zeros, so a write-zeroes never
  allocates, with the on-device index's format (D357, #299).
- **Blocks of zeros in a client's write are dropped the same way** (as
  built, D491, I581; 34-dedup.md §37.4 A). The primary compares each
  block's CRC, which came with the write, with the zero block's, and
  only then the bytes. A block of zeros nothing else in the chunk holds
  is dropped rather than written, and reads as zeros; one a snapshot or
  a clone's parent holds is written, as for a write-zeroes. The rest of
  the write is written. Decided on the chunk as committed, in the write
  path, with no wait and no lock on the chunk.
- **Freed space is discarded** (as built, D275, I322). Freed extents are
  queued, merged into runs, and become ready once a checkpoint that
  began after they were freed is named. The daemon takes them in
  batches (at most 256 MiB, and an eighth of the free space): only the
  parts still free, held out of the allocator while a thread of the
  device's own discards them (`BLKDISCARD`, or a punched hole on a file).
  A block is freed only once the commit that frees it is durable, and
  recovery drops only commits never acknowledged, so a freed block is
  never needed again; reused ones are skipped. Right after a start, the
  whole free space is queued once, unless the superblock says it was
  discarded (D545, I623): once nothing freed before the last checkpoint
  waits, the device writes its superblock again naming that checkpoint,
  then once more marked clean, and a start that finds it clean queues
  only what replaying the log frees. On by default; `hyperstord
  --no-discard` names devices that don't, and a device that answers
  `EOPNOTSUPP` stops after one log line.
- **G58. What a discard costs on the drives Hyperstor runs on** (#245).
  On an NVMe drive the engine owns: sustained random 4 KiB overwrite
  throughput and p99 over several fills of the device, with discards and
  with `--no-discard`; how long `BLKDISCARD` of 256 MiB takes and whether
  it delays reads and writes meanwhile; and whether
  `fallocate(PUNCH_HOLE)` on the block device sends a deallocate or a
  write-zeroes (§6.2).
- **G75. Flexible Data Placement for the log, index pages and data**
  (D105, G23; #501). On each pilot NVMe drive: whether it reports FDP
  (configurations, reclaim unit size, placement handles). On one that
  does, a day of mixed VM writes with the log, the on-device index's
  pages and data extents each under its own placement handle, against
  one handle for all: device write amplification from the drive's FDP
  statistics, and p99 read and commit latency.
- The engine reports used, free and allocated-per-lineage bytes to the
  daemon, which reports them to the metadata service with its heartbeat.
- **A full shard stays up** (as built, I162). Room for a whole checkpoint
  is kept free: a change that would take it is refused (no space), while
  one that only frees is let through. A checkpoint that still finds no
  room is abandoned, not fatal: the shard refuses what takes space until
  the room is back, then checkpoints at once.

### 7.5 The transactional key–value store (D35)

Designed in detail in 32-kv-transactions.md §35 (D425–D432); this is
the outline it refines.

- **Ranges.** The keyspace of each KV store (one per user: the S3
  gateway, each filesystem) is split into ranges. A range is a `kv`
  object in a replicated pool on flash; its key–value table holds the
  range's keys. A range is split in two when it passes 64 MiB or a
  sustained write rate, and adjacent small ranges are merged.
- **Finding a range.** A root range, with a fixed id, maps key
  boundaries to range ids, like Bigtable's root table. Its object is
  in `.meta` (D197). Clients cache it
  and refresh an entry when a range answers `RangeMoved`.
- **Records.** Each key holds versions by commit timestamp, plus a lock
  column during a transaction, as in Percolator.
- **Transactions:**
  1. a transaction reads at a start timestamp from the oracle;
  2. at commit, it writes a lock and the new value to every key it
     changes (prewrite), with one key chosen as the primary lock;
  3. it gets a commit timestamp and commits the primary key; the
     transaction is committed at that moment;
  4. it then commits the other keys, in the background;
  5. a reader that meets a lock checks the primary: committed, it rolls
     the key forward; abandoned past its time-to-live, it rolls it back.

  A transaction whose keys are all in one range commits in one atomic
  operation on that range's object, with no locks. S3 needs only these
  (D191): HS11 builds ranges and one-row changes (D200; 25-kv-ranges.md
  §28), HS11b the transactions and the oracle.
- **Timestamp oracle.** The `hyperstor-meta` leader hands out timestamps
  from memory in batches. It writes a high-water mark through Raft,
  reserving the next three seconds of timestamps, so a new leader starts
  above anything handed out. That is one Raft write per three seconds,
  whatever the transaction rate.
- **Old versions** are removed by a garbage collector once they are
  older than the oldest running transaction, and at most after ten
  minutes.

### 7.6 The on-device index (designed, being built as HS22; D43, D44, D408–D413, D415–D419, D433–D445, D449–D452; #299, #486)

The index moves out of memory into a copy-on-write B+tree in each
shard's data region (D43). Built in stages (D433): X0, the pages and the buffer pool, is in
(I475); X1, the block-map tree on its own, is in (I476); X2a, shards
with their block maps in the tree, opt-in, is in (I477); X2b, free
space from the tree's bitmap and exact replay, is in (I478); X2c,
formatting with the tree and converting to it with `hyperstor-install`,
is in (I479, D438); X3, object metadata in metadata trees, the
index's final layout, is in (I480, D439–D441); X4a, the page cache's
budget, is in (I481, D442); X4b, the trees' pages written with a
commit round, is in (I482, D444); X4c, converting through the cluster
with `hsctl device upgrade --index tree`, is in (I483, D445); format 5,
checksums in the leaves and the conversion from format 4, is in (I496,
D449, D450 and D451); format 6, child checksums in every link, with deep
scrub of the index and the conversion from formats 3 to 5, is in (I520,
D452, D453). What isn't listed (the Bε-tree's buffered nodes, D416)
is designed, not built; the measurements behind each choice are in
02-benchmarks.md (2026-11-27 and 2026-11-28, 2026-12-03) and
05-decision-log.md points 368–373 and 391–393.

- **Nodes** are 4 KiB pages. Inner nodes hold (key, child page) entries,
  a key being an object and a logical block; from format 6, (key, child
  page, child checksum) (D452).
- **Leaves hold range keys** (D408). An entry maps a run of an object's
  logical blocks to a physical extent: first block, count, physical
  block (64-bit, D413). A stretch of logically adjacent runs that would
  cost more as ranges, as a VM disk's chunks after random overwrites,
  is one packed entry instead: first block, count, a 64-bit base, then
  per block a 32-bit offset from the base and its CRC32C.
- **Checksums** (D409, D449, D450): inline in every mapped entry. A
  packed entry carries each block's beside its offset; a range entry
  (at most 496 blocks) carries them after its physical block, so an
  object's checksums come with its leaves, in logical order. Format-4
  devices keep them for ranges in a checksum table by physical block
  (D434, replaced), until converted (D451; to format 6, D452).
  Our CRC32C stays the checksum on every device; where a drive offers
  NVMe protection information (4096+8), the drive inserts and checks it
  as an extra check inside the drive (D418, G40).
- **Zeros:** a range entry can mark its blocks as reading zeros, with
  no physical extent, so a write-zeroes never allocates (D357, #299).
- **References** (format 7, dedup, 34-dedup.md §37.10.2): an entry
  can name blocks of a content object instead of a physical extent:
  its domain, content id, the first block's place in the 64 KiB unit,
  and each block's CRC32C. It is a zeros entry with a flag bit in its
  count; zeros entries count fewer than 2^29 blocks. Only devices with
  format 7's flag hold them (I604).
- **Commit and checkpoint** (D410). Commits go to the log as now
  (§7.3) and change pages only in memory. A checkpoint writes the dirty
  leaves, CRC pages and their ancestors to new places, then the new root
  into the shard superblock's slot, which keeps its mirrors, salt and
  hash chain (D266, D267). Pages and blocks the checkpoint frees are
  reused once its root is durable (as D275's discards).
- **Damage.** A damaged inner node would lose a subtree, and D268 fails
  the shard. Settled with format 6: pages aren't written twice; every
  link carries its page's checksum, and deep scrub reads every page
  against it and writes a damaged one back from the cache where it can
  (D452, D453; below).
- **Child checksums** (D452, format 6). Every page's own checksum is
  seeded with its page number and the shard's salt, so damage and a
  page written to the wrong place fail. An older page of the same shard
  left where a newer write was lost does not: it was sealed for that
  place. So every link to a page also carries the checksum the page was
  sealed with, making the index a Merkle tree, as ZFS's block pointers
  make its trees:

  | Link | Carries |
  |---|---|
  | Block-map inner entry | key, child page, child's CRC32C (28 bytes; 145 a node instead of 170) |
  | Metadata tree's slotted inner record | key, child page, child's CRC32C |
  | Radix page (the free-space bitmap's) | each child's page and CRC32C |
  | Overflow page | the next page and its CRC32C |
  | Shard superblock (`HSSHRD06`) | each tree's top page and its CRC32C |

  - **Reading:** a page read from the device must have been sealed with
    the checksum its parent names, or it is damage (D268). A cached
    page was checked when read, or is the tree's own.
  - **Checkpoint:** the pages changed since the last one are sealed
    from the leaves up, each parent recording its children's checksums
    before it is sealed. Every changed page's parent changed too
    (copy-on-write), so the walk visits changed pages only. Nothing is
    hashed twice: the pool writes a page as sealed unless it changed
    after.
  - **Overflow pages** are written once, last first, so each is sealed
    as it is written and its checksum goes into the page before it and
    the leaf's entry (tag 2).
  - **Scrub:** once per the shortest deep scrub period of the device's
    pools, deep scrub lists every index page with the checksum its
    parent records, then reads each from the device, past the cache,
    one at a time spread over the period. The list is made from inner
    pages alone, which the cache keeps (D411), so making it holds the
    shard without reading the device; a metadata leaf's value chains
    join the list as scrub reads the leaf, and an overflow page's next
    as it reads that page. A page that fails is looked up again, since
    the trees may have moved on: in a map of the current links made
    from inner pages, rebuilt only after a checkpoint, or for a
    value-chain page in the chains of the leaf that named it, if that
    page is still a current metadata leaf. An error from the lookup is
    damage too, and fails the shard. Still named, the page is read
    again. Damage that
    remains is written over from the page cache where it holds the page
    as its parent names it (D453): the same bytes, in the same place, so
    the tree doesn't change. Without such a copy, the shard fails (D268)
    and the other copies rebuild its data. Pages the trees replaced
    since the last checkpoint, which it still names and recovery would
    read after a crash, are read against their own checksums; a damaged
    one is made unneeded by a checkpoint written at once (D453). Each
    step asks the trees which pages those are now, so a page replaced
    after the list was made is checked as one, and a page number reused
    since gets its parent's check.
    Before format 6, a tree shard's index pages weren't scrubbed at all:
    D269's read covers paged checkpoints only.
  - **Conversion:** formats 3, 4 and 5 convert as 4 converted to 5
    (D451): new trees built from the old ones in free space, named by
    one checkpoint, after which the old ones' pages are freed; until
    then the shard opens as it was. The pilot's format-4 devices wait
    for format 6 rather than converting to 5 first.
- **Buffer pool** (D411, D442: 256 MiB a device by default, `hyperstord
  --index-cache-mib`; without the option, sized from the device's data,
  D454). Pages are cached in frames found through a
  page table (page number to frame); inner nodes stay resident and
  leaves and CRC pages are evicted by use, within a memory budget per
  device. A checkpoint starts early when a tree's changed pages fill
  half its share, or number 8,192 (D460), and copies them for writing
  into a staging buffer it keeps for the next one. Opening a shard
  reads its superblock and root; log replay then reads the pages its
  records touch.
- **Free space** (D412): bitmap pages, a bit per 4 KiB block, written
  copy-on-write at each checkpoint. At open they are read and the
  in-memory tree of free extents built from them (§7.4), with no walk
  of the index.
- **Format change:** one incompatible flag for all of it (D157), with
  64-bit physical blocks ending D270's 16 TiB per shard (D413), and a
  conversion an operator asks for, as D274's.
- **Snapshots and clones** (D415): versions stay objects that own their
  blocks (D10), with no reference counts. A chunk with 4 or more
  versions gets a head map, for each block the version holding it,
  derived from the versions and rebuilt from them, so a head read is
  one probe.
- **One tree first** (D416): block maps and metadata both use the
  copy-on-write B+tree. The Bε-tree flavour (D44) is built after G15,
  when a key–value table nears 10 million keys in a PG; a larger log
  for shards heavy in metadata comes first.
- **Nodes ready for it** (D419): every node has a header (kind, level,
  version, flags). Block-map trees keep fixed 16-byte keys; metadata
  trees have slotted inner nodes with variable-length keys and room
  for a message buffer, messages coded as log records. Each tree
  records its flavour, and a device feature bit is set by the first
  buffered node.
- **Checked on real disks** (02-benchmarks.md, 2026-11-29): on the
  pilot's devices (1 TiB mapped, mostly VM disks), D408's leaves and CRC pages take 1.17 GiB
  per TiB, against 5.73 for per-block entries with 64-bit addresses.
  Each device reports these sizes on its admin port
  (`hyperstor_index_leaf_bytes`, I470). Traces (MSR Cambridge,
  Tencent) were not run.
