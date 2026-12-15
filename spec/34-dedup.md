# Deduplication

Part of the hyperstor design. Section numbers are global across the
design documents (see [README.md](README.md)).

**Status: proposed, for the owner's review. A (zeros) is decided and
built (D491, I581). The measuring tool (`hsctl dedup-estimate`, §37.6,
I580, I582, I584) is built; the pilot's numbers are in (§37.7, two
runs on 2026-12-15 with the owner's go). D comes next, before E
(D493); its detailed design is open. Scope is decided (D492): a tenant, or
wider by an explicit grant.**
It looks at where duplicate data comes from on a hyperstor cluster,
what already avoids storing it twice, four ways to go further, what each
would cost, and how to measure the gain before building any of them.

## 37. Deduplication

### 37.1 What it is for, and what it isn't

- **For:** storing a block of data once when several volumes, objects
  or files hold the same bytes. Space is the gain; nothing else gets
  faster.
- **Not for:** making copies cheap. Clones (D21) and, later, shared S3
  copies (D193) do that by reference, without looking at content, and
  are cheaper than any dedup.
- **Not a promise of a ratio.** What dedup saves depends on the data.
  §37.6 measures it on a running cluster, without changing anything,
  before anything is built.

### 37.2 What hyperstor already avoids storing twice

| Mechanism | What it shares | Cost |
|---|---|---|
| Clones (D21, D415) | A clone reads its parent's blocks through the parent's branch, in the same PG. A glidex VM disk is a clone of its image's snapshot, so every VM made from one image shares the image's blocks. | None at write; reads walk the chain. |
| Snapshots (D10) | A snapshot keeps only the versions written after it. | None. |
| Holes | Unwritten blocks take no space. | None. |
| Zero ranges (D357, D358) | Write-zeroes and discard drop the head's blocks, which then read as zeros; a block a snapshot or a clone's parent holds gets zeros written. The on-device index has a zeros entry (#299), not yet used by writes. | None. |

What none of them do:
- **Find zeros a client writes as data.** A guest that writes zeros
  (`dd if=/dev/zero`, a file system zeroing a journal, an installer
  preallocating) stores them as 4 KiB blocks. Only write-zeroes and
  discard avoid that.
- **Find the same bytes written independently.** Two VMs installing the
  same packages after first boot, a model's weights downloaded into ten
  volumes, a dataset copied into a bucket twice: each copy takes space.

### 37.3 Why the engine can't share a block today

Every physical block has exactly one owner, an object version (D415).
`Absorb` (D104) and `Take` (PG splits) move ownership; nothing shares it.
D415 chose this over reference-counted ranges, which measured 4–30 times
larger. Any dedup beyond zeros needs one of:

- a reference count per shared extent, in the engine (§37.4 C); or
- an indirection: an object that holds the data once, and references
  from the objects that use it (§37.4 D).

The second keeps the engine as it is, at the cost of a second object
per unique unit and a hop on reads.

The other facts a design has to fit:
- **Placement.** A chunk's PG is `hash(lineage, chunk)` (D21). Two
  independent copies of the same bytes are, almost always, in different
  PGs on different devices. Within a PG, only a lineage's own branches
  (a volume and its clones) meet.
- **Digests.** Blocks carry CRC32C, 32 bits: fine for checking, useless
  as a dedup key. There is no strong per-block hash; one would have to be
  computed (§37.5).
- **Encryption at rest (D160–D162, designed, not built).** A key per
  branch, and an XTS tweak from the block's place: the same plaintext in
  two branches is different ciphertext. Dedup across branches must run
  on plaintext, at the primary, before encryption, and a shared unit
  must be encrypted under a key both branches can read. That breaks
  erase-by-key (D160): deleting a branch's key would no longer erase
  data it shares.
- **Tenants (20-tenants.md §24.3).** Pools are shared across tenants.
  Dedup across tenants is a side channel: a tenant who writes a guessed
  block and sees it take no space, or come back faster, learns that
  another tenant holds it. Cloud stores confine dedup to one tenant for
  this reason.
- **Accounting (D336).** A block counts to the branch that holds it. A
  shared unit needs a rule: who pays, and what deleting one of its
  users frees.

### 37.4 Options

#### A. Zero detection at the primary

The primary already checks each block's CRC. A block whose CRC is the
zero block's is compared with zeros and, if it is zeros and no other
version or branch of the chunk holds it, dropped from the head version
instead of written, as D357 drops a write-zeroes' (decided, D491; built,
I581). A block of zeros a snapshot or a clone's parent holds is written,
so it reads as zeros and not as theirs; with #299's zeros entry in the
engine, it can take no space either.

- **Saves:** the ZERO column of §37.6, less the zeros written over
  blocks snapshots or parents hold.
- **Write path:** a CRC compare per block, and a 4 KiB compare only for
  blocks whose CRC matches: under 0.1 µs a block (§37.7). Decided in
  the write path on the chunk as committed, with no lock on the chunk.
- **Format:** none.
- **Reads:** faster; a dropped block needs no device read.
- **Risk:** low. D358 (discard shows older data) does not apply: only
  blocks nothing else holds are dropped, and they read as zeros.

#### B. Copies by reference

`copy-volume`, S3 `CopyObject` (D193) and `hsfs` file copies make a
reference instead of a copy: a clone for volumes (exists), shared chunks
with counts for S3 (D193's "later"), reflinks for files.

- **Saves:** exactly the copies made through hyperstor, none made
  inside a guest or by a client re-uploading.
- **Not dedup;** listed because it is often what is wanted, at a
  fraction of the cost.

#### C. Dedup within a PG, in the engine

Each shard keeps a table from a unit's strong hash to the extent that
holds it, and a count per shared extent. A write whose unit is in the
table adds a count instead of a block.

- **Saves:** the PG column of §37.6. Within a PG meet only a lineage's
  own branches, whose shared data clones already share, and chance
  collisions of other lineages' chunks. Expected to be close to zero.
- **Format:** reference counts per extent, which D415 rejected for
  size, and a hash table per shard: §37.7.
- **Recovery and scrub:** unchanged on the wire (D90 digests are over
  logical blocks); every copy dedups on its own.

#### D. A content-addressed pool, deduplicated after the write

Data is written as today. A background pass in each PG hashes units
(64 KiB, aligned), and for each unit seen before moves it to a
**content object** named by its hash, in namespace `cas` of the same
pool, placed by the hash like any named object. The unit in the data
object becomes a reference: an index entry naming the content object.
The content object keeps its references' count and a list of who holds
them, for repair.

- **Saves:** the TENANT column of §37.6 (§37.5 confines it to a tenant),
  minus a reference per unit.
- **Writes:** unchanged; the pass runs later, at a rate like deep
  scrub's.
- **Reads** of a deduplicated unit go to the content object's PG: a
  second hop, about +50–90 µs at QD1 (a 4 KiB read is 46 µs p50 over
  RDMA, §37.7).
- **Overwrites** of a deduplicated unit write a new block in the data
  object and drop a reference: a write to a second PG, after the ack.
- **Format:** a new index entry kind (a reference), a new namespace, and
  counts that must stay right across crashes, splits, recovery and
  deletes. Counts that drift are found by a scrub of references against
  holders, as Ceph's chunk scrub does.
- **Size:** the largest change of the four: comparable to S3's data
  path. A multi-stage milestone.

#### E. Compression (not dedup; for comparison)

The primary compresses each written extent (lz4) and stores it if it
shrinks by at least an eighth. It needs a compressed-extent entry and a
length; reads decompress at the primary.

- **Saves:** the LZ4 column of §37.6, on top of A.
- **CPU:** about 7 µs per 4 KiB of real files to compress, at the
  primary, per write (§37.7); decompression about 4 times faster.
- **Interacts** with every block-level path: partial overwrites of a
  compressed extent, CRCs per block (D449), scrub. Its own design.

### 37.5 Choices any dedup needs

| Choice | Proposed | Why |
|---|---|---|
| Scope | One tenant by default; wider only by an explicit grant (D492) | §37.3: dedup across tenants leaks what others hold, so only tenants who agreed to share a dedup domain may: a realm that turns it on for its tenants (D248), or tenants granted to each other. The tool's TENANT and CLUSTER columns bound what a grant can add. |
| Unit | 64 KiB, aligned | A table entry per 4 KiB unit is about 8 GiB per TiB of unique data (32 B an entry), past the whole index's 1.17 GiB/TiB; per 64 KiB it is 0.5 GiB/TiB. The tool measures what each unit size finds. |
| Hash | BLAKE3, 256 bits, no byte compare | 1.8 µs per 4 KiB on one Zen 2 core, faster than SHA-256 with SHA-NI (2.5 µs). A collision is not a practical concern at 256 bits; a byte compare would need a read of the other unit. xxh3 (0.3 µs) needs the compare. |
| When | After the write | Keeps the write path's latency; inline dedup adds a table lookup that misses to the device when the table doesn't fit in memory. |
| Pools | Chosen per pool, off by default | VM disk pools rewrite in place and gain little; write-once pools (S3, model and dataset file systems, backups) gain most. |
| Encryption | Not with per-branch keys | §37.3: a dedup pool encrypts under the tenant's key, not the branch's, and gives up erase per branch. |

### 37.6 Measuring before building: `hsctl dedup-estimate`

`hsctl dedup-estimate [--pool P] [--id ID] [--sample N] [--rate MIB]`
reads every volume of every pool (or `--pool`'s, or volume `--id`) as
`read-volume` does: without a lease, so attached volumes are read as
they are, and nothing on the cluster changes. Holes are skipped by
asking each 4 MiB piece's block sources first.

- **Physical units.** A block's identity is its lineage, its place and
  the (branch, epoch) it is read from. A clone's blocks read through its
  parent count once, with the parent; the report gives how many such
  blocks clones already share.
- **Sampling by content.** A unit is kept when the low bits of its
  SHA-256 are zero (1 in `--sample`, default 256). Copies of a unit are
  kept together, so the share of duplicates among kept units estimates
  the whole. Memory is the kept units' fingerprints only: about 200 B
  each over the three unit sizes, so 1 TiB of data at the default
  needs about 300 MB.
- **Scopes.** For each unit size (4, 16, 64 KiB) it counts what dedup
  would remove within a volume's branch, within a tenant, within a PG
  (option C) and across the cluster; all-zero units apart (option A);
  and lz4's ratio over distinct units (option E).
- **What leaves the host:** counts and percentages. No data, no hashes,
  no volume names.
- **Load:** `--rate` caps reads (default 200 MiB/s). Reads take the
  primary's normal path, like a VM's.
- **What it doesn't see:** blocks only snapshots hold (overwritten since),
  S3 objects and `hsfs` files. Volumes are where the pilot's data is.

Tested end to end (`dedup::dedup_estimate_counts_copies_across_volumes_once_per_clone_lineage`):
two volumes with the same 8 MiB, one of zeros and a clone show 50%
across the cluster, 0% within a volume, the zeros apart, and the clone's
2,048 blocks counted once.

### 37.7 Estimated impact

**Costs measured here** (prism2, AMD EPYC 7742, one core, data out of
cache, 2026-12-15; `hyperstor-bench fingerprint`, 02-benchmarks.md):

| Per 4 KiB | Time | Rate |
|---|---|---|
| CRC32C (done today) | 0.32 µs | 12.9 GB/s |
| xxh3-128 | 0.33 µs | 12.6 GB/s |
| BLAKE3 | 1.80 µs | 2.3 GB/s |
| SHA-256, aws-lc (SHA-NI) | 2.52 µs | 1.6 GB/s |
| lz4 compress, random data | 0.89 µs | 4.6 GB/s |
| lz4 compress, 512 MiB of `/usr` binaries and libraries | 6.90 µs | 0.59 GB/s; output 53% of input |

Against the pilot's 4 KiB write at QD1 (p50 85–88 µs over RDMA, about
210 µs over TCP; 02-benchmarks.md, 2026-12-07), BLAKE3 inline would add
about 2%; a table lookup that misses to the device adds a device read
(about 80 µs); a reference written to another PG adds a replicated write
(another 85 µs).

| | A. Zeros | B. Copies by reference | C. In the PG | D. Content pool, after the write | E. Compression |
|---|---|---|---|---|---|
| Space saved | ZERO column | Copies made through hyperstor | PG column (expected ≈ 0) | TENANT column, 64K row | LZ4 column |
| Write latency | < 0.1 µs a block | None | +2 µs hash; + a device read on a table miss | None (later pass) | +7 µs per 4 KiB at the primary |
| Read latency | Faster for zeros | Clone chain walk | None | +1 hop for deduplicated units | + decompression |
| Memory | None | None | Table: 0.5 GiB/TiB at 64K | Table: 0.5 GiB/TiB at 64K, in pages like the index | None |
| Format change | None | S3 and `hsfs` references | Counts per extent; D415 reopened | Reference entries, `cas` namespace, counts | Compressed extents |
| Size of work | Small: one PR | Medium, per front end | Large | Largest: a milestone in stages | Large |
| Risk | Low | Low | Medium: counts in the engine | High: counts across PGs, crash and split cases | Medium |

**Pilot measurements: two runs 2026-12-15, each flawed in a different
part; combined, they give the estimate** (02-benchmarks.md,
2026-12-15). The second run, with I582's tool, sampled units of
lineages with clones twice and undercounted their distinct contents
about 256 times, so every scope read about 90% saved (I584). Its unit
counts are right: 17.5 M zero units beside 240.7 M non-zero ones at 4K
(6.8%). The first run's distinct contents are right. Together, at 4K:
38.6% saved within a branch, 43.6% within a tenant, 5.4% within a PG,
52.9% across the cluster; at 64K 26.9%, 31.1%, 1.2% and 40.4%. LZ4
0.68 at 4K, 0.58 at 64K. The volumes are VM disks, most cloned from
images; clones' shared blocks and zeros are already left out of these
shares. A third run with I584's tool would confirm them. To run on one
pilot host, with an administrator's identity, by the session that runs
the pilot:

```
hsctl dedup-estimate --rate 100 > dedup-estimate.txt
```

The choice between the options rests on these rules, each with what
the pilot shows:
- **ZERO** above a few percent: build A.
- **TENANT at 64K** minus what clones and zeros already cover, under
  about 10%: dedup isn't worth D's cost; stop at A, and B where copies
  are made through hyperstor.
- **LZ4** well under 1.0 on the pilot's data: compression (E) is likely
  worth more than dedup, and deserves its own design.

On the pilot: ZERO is 6.8% (A is built); TENANT at 64K is 31%, three
times the bar, with clones and zeros already left out; LZ4 is 0.58–0.68.
Both D and E pass their bars, and PG at 1–5% confirms C finds almost
nothing. The duplication within single branches (27–39%) is more than
expected of VM disks and is worth a look before D is designed: it may
be guest-level copies (package caches, container layers) that a
guest's own tools would remove.

### 37.8 Recommendation

1. **Build A now** (done: D491, I581). It is small, changes no
   format, and its gain is known from the tool.
2. **Run the tool on the pilot** and record the numbers in §37.7 and in
   02-benchmarks.md.
3. **Decide D against E on those numbers**, not before. Decided
   (2026-12-15, D493): D first; this document recommended E. The pilot's
   VM disks hold more duplicates than clones cover (31% within a
   tenant at 64K), so D isn't only for S3 and `hsfs` pools; but E
   saves a similar share (LZ4 0.58 at 64K) on every unit, needs no
   counts across PGs and leaves D415 alone. Measure again once S3 and
   `hsfs` pools hold real data.
4. **Leave C.** It reopens D415 for a scope that finds almost nothing,
   because placement scatters copies across PGs.

### 37.9 For the owner

1. Is dedup across tenants ever wanted (one operator's own tenants, a
   realm), given the side channel? Answered (2026-12-15, D492): a
   tenant by default; across tenants only with an explicit grant, or
   for tenants of one realm that turns it on.
2. Should A (zeros) be built now, before the pilot's numbers?
   Answered: yes (2026-12-15, D491).
3. The pilot measurement reads every volume once, at up to 100 MiB/s,
   with an administrator's identity. Answered: run it once now
   (2026-12-15; run at 50 MiB/s).
4. D or E after A? Answered (2026-12-15, D493): D first, on the
   pilot's numbers (§37.7).
