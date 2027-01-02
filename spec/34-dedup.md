# Deduplication

Part of the hyperstor design. Section numbers are global across the
design documents (see [README.md](README.md)).

**Status: A and most of D built. A (zeros) is decided and
built (D491, I581). The measuring tool (`hsctl dedup-estimate`, §37.6,
I580, I582, I584) is built; the pilot's numbers are in (§37.7, two
runs on 2026-12-15 with the owner's go). D came next, before E
(D493); its design (§37.10) rests on D494–D497 and D503–D506,
settled, and is otherwise open for review. Of its stages (§37.10.9),
DD0 is built (I604–I606), DD1 for volume chunks (I609, I621), DD2
(I614), and most of DD3 (I615, I621, I625, I628, I629). Scope is
decided (D492): a tenant, or wider by an explicit grant.**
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
Content objects keep no counts; a sweep frees those nothing refers to
(D494). The design is §37.10.

- **Saves:** the TENANT column of §37.6 (§37.5 confines it to a tenant),
  minus a reference per unit.
- **Writes:** unchanged; the pass runs later, at a rate like deep
  scrub's.
- **Reads** of a deduplicated unit go to the content object's PG: a
  second hop, about +50–90 µs at QD1 (a 4 KiB read is 46 µs p50 over
  RDMA, §37.7).
- **Overwrites** of a deduplicated unit write a new block in the data
  object and drop the reference locally; nothing goes to the content's
  PG (D494).
- **Format:** a new index entry kind (a reference) and a new namespace.
  With counts, they would have to stay right across crashes, splits,
  recovery and deletes; D494 chose a sweep instead (§37.10.6).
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
5. How are shared units freed, which data is deduplicated, what unit,
   and who is charged? Answered (2026-12-15): a sweep without counts
   (D494), cold data only (D495), 64 KiB (D496), logical usage with
   what dedup saves shown apart (D497). The design is §37.10.

### 37.10 Design of D: a content pool, swept

Proposed, for the owner's review, on D492–D497 and D503–D506. What is settled is
marked with its decision; the rest is proposed here.

#### 37.10.1 Names and domains

- **Dedup domain** (D492): a tenant, or tenants joined by a realm or a
  grant. Each domain has a 256-bit **domain key**, made at random when
  the domain is, kept in `.meta` as volume keys are, and given only to
  the primaries of pools with dedup on. Until encryption at rest is
  built, `.meta`'s roles are its only guard; once D162 is built, domain
  keys are wrapped by the cluster key-encryption key, as branch keys
  are, so a lost drive holding `.meta` doesn't give away a key that
  tests guessed units against content ids.
- **Content id:** keyed BLAKE3 of the unit's 64 KiB under the domain
  key (D496). The same bytes in two domains have different ids, so they
  are never matched (D492), and nobody without the key can test whether
  a guessed unit is held.
- **Content object:** namespace `cas`, name `(domain, content id)`, in
  the same pool as the data it came from, placed by a hash of its name
  like any named object, so content spreads evenly over the pool's PGs.
  It holds the unit's 16 blocks with their CRCs, and attributes: the
  sweep that last marked it and when it was made. It is never written
  again; it is deleted only by a sweep (§37.10.6).

| Why keyed | Plain BLAKE3 would let anyone who reads a reference, or a dump of the `cas` namespace, test for known content, and would match units across domains. |
|---|---|

#### 37.10.2 References in the index

- A new block-map entry, the **reference run** (index format 7): first
  block, count (1–16, inside one unit), the domain (a 64-bit number),
  the content id, the first block's offset in the unit, and each
  block's CRC32C. 48 bytes and 4 a block: 112 for a whole unit, against
  a range entry's 80. Adjacent parts of one unit merge into one entry.
  Built (DD0, I604).
- A reference run reads as the content object's blocks. It owns no
  physical blocks, so D415 holds for the blocks the engine owns: each
  has one owner, a version or a content object.
- A device holding reference runs sets an incompatible feature flag
  (D157). A pool can turn dedup on only when all its devices are on
  format 7. Format 7 is format 6 with the flag: nothing is converted,
  the flag is set before the first reference is written, and older
  builds refuse the device from then on.
- Recovery and scrub compare digests over the entries (D90): a
  reference run's blocks digest as the blocks they read as, by their
  CRCs, so copies compare without reading the content, and a copy
  converted and one not yet converted agree. Deep scrub of the data
  object checks the reference run's CRCs against the content object's
  at the content's PG, in that PG's own deep scrub.
- **No read answers a reference's blocks as zeros.** A read in the
  engine that meets one names it beside the data; a caller that doesn't
  take the references gets an error, not the zeros where they are.

#### 37.10.3 The pass

Built in DD1 (I609) for volume chunks, behind the pool setting (map
format 31, set with `hsctl pool set --dedup on|off`: I615), with these
differences for now: the cold-tracking table and the content PGs'
candidates are in memory, not the PGs' key–value tables, so a restart
starts them again; a candidate isn't sent `convert` when another unit
stores its content, but converts at its own next pass; domains are
tenants (D492's default; realms and grants not yet); passes read at 64
MiB/s a device and run every quarter of `cold-after`, between 1 and 10
seconds apart, so a pool's PGs are walked often (fine for tests and
small pools). Since I621 (D546), a chunk version dealt with whole is
read again at the same revision only once a round, per pool
(`--dedup-every`, default 24 h), passes read at a rate per pool
(`--dedup-rate`, default 64 MiB/s; 1 to 1024 since D566), and `convert` is sent: the lookup
names the unit's chunk version, and the content PG's primary, once
another unit stores the content, asks that chunk's PG to read it again
at its next pass. Since I646 (#763, D572), a pass lists its PGs and
reads its chunk versions' revisions with the index pages it misses read
through the ring a batch at a time, giving the reactor up every 5 ms, and
reads no revision where it needn't: a head seen within `cold-after`, a
version passed this round. Since I648 (#770), the rest of a PG's pass gives the reactor up too: it lists the PG's chunk versions 2048 at a time, tells heads from the sorted list, and forgets only that PG's state, 2048 entries at a time. Since I651 and I652 (#776), a content PG's primary keeps its candidates in memory in two generations of at most 2^19: a lookup records into the young one, a full young one becomes the old one, and the one before is freed by a task of its own, 1024 at a time; the sweep drops stale candidates 1024 at a time. Neither a lookup's answer nor a sweep goes over the whole table at once. S3 objects and `hsfs` files come next.

Each PG's primary runs a **dedup pass** over its chunks on pools with
dedup on, at a rate per device like deep scrub's (28-scrub.md), in its
own budget.

1. **Cold data only** (D495). A snapshot version is cold. A head
   version is cold when its revision hasn't changed for `cold-after`
   (default 24 h, settable per pool, D503): the pass keeps each
   chunk's revision and when it
   first saw it in the PG's key–value table (about 40 bytes a 4 MiB
   chunk, 10 KiB a GiB). It reads the revision again only when the
   chunk would be cold (D572): a head written after it was seen waits
   `cold-after` from when the pass notices, so it turns cold between
   `cold-after` and twice that after its last write; a version written
   after a pass dealt with it is noticed at its next round. S3 objects and `hsfs` files written once are
   cold once their revision has held that long.
2. **Units:** aligned 64 KiB units with all 16 blocks held, not all
   zeros (A drops those), not reference runs already. A unit with holes
   is left as it is.
3. **Hash** each unit: keyed BLAKE3, about 29 µs per unit on one core
   (§37.7), so a pass at 100 MiB/s takes about 5% of a core.
4. **Look up**, batched, at the content id's PG primary:

   | Reply | What the pass does |
   |---|---|
   | `present` | Converts its unit to a reference run (step 5). |
   | `seen` (another unit was recorded as a candidate) | Sends the unit (`store`), which makes the content object, then converts its unit. The content PG asks the candidate's PG to convert its unit too (`convert`, checked there by hashing it again; a lost one is redone by that PG's next pass). |
   | `new` | Nothing. The content PG records a **candidate**: content id → where the unit is, about 80 bytes, in its key–value table (on the device index, not in memory). |

5. **Convert:** an op list on the chunk version, compare-and-set on the
   revision the pass hashed, so a write since aborts it. It replaces
   the unit's runs with one reference run and frees the blocks. It
   replicates as any op list, so every copy holds the same reference.

Candidates cost about 1.2 GiB of table per TiB of unique cold data at
64 KiB, on devices. Each pass refreshes its candidates; the sweep drops
those not refreshed in two sweeps nor in two of the pool's rounds (D563),
since a unit is looked up once a round.

**What is left to read** (D589, built in I687). Passes aren't operations,
as they never end. Each device counts, per pool with dedup on, the bytes
its passes would read now: the chunk versions of the PGs it leads that
are cold and weren't passed within the round. It looks through its PGs at
least every 10 minutes, beside a running pass, and takes off what a pass reads.
It reports them to the map service's leader every few seconds, with the
rate it read at lately. `GetStatus` gives per pool their sum, the time
left of the slowest device, and when there was last nothing to read;
nothing while a device that leads PGs of the pool hasn't reported for a
minute. Heads not yet cold aren't counted. The reports are memory of one
lead, and a follower asks the leader.

#### 37.10.4 Reads, writes and the engine's other paths

Built in DD0 (I604, I605, I606), as below. Every reader but a client's
`Read` and `ReadAt` (recovery's reads, scrub, hsfs, the S3 gateway, a
member reading for its primary, clients before protocol 21) gets the
data from its node, which reads the content objects itself. Recovery
pushes references to members of protocol 21, and the data to older
ones.

- **Reads go to the content object from the client** (D505). The
  primary reads its index as now; for blocks in a reference run it
  answers with the reference (content id, offset, count, CRCs) instead
  of data, in the same reply as the plain blocks around it. The client
  reads those blocks from the content object's PG itself (any copy the
  read policy allows), checks them against the reference's CRCs, and
  fills them in. A first read takes one more round trip than a plain
  one, about +50–90 µs at QD1, only for deduplicated (cold) units.
  - **References cached at the client.** The client library keeps
    references it was given, by object and unit, in a bounded cache, so
    a repeated read of a deduplicated unit goes to the content object
    at once, with no extra round trip. Kept only where nobody else can
    change them: a volume the client holds the lease of (its own writes
    drop the entries they cover), snapshots and a clone's parents (never
    written), and S3 objects (never rewritten). `hsfs` files, which
    other hosts write, are not cached.
  - **A stale reference is harmless.** Content objects never change,
    so a cached reference reads exactly the bytes it was given for. If
    the sweep freed that content (only possible once the volume holds
    no such reference, which for a leased volume its own write caused),
    the read finds no object and asks the primary again.
  - **Who may read content.** A content id is a 256-bit keyed hash,
    which nobody guesses; a storage node serves a `cas` read to a
    client allowed on the pool (realm bindings, D375), as it serves a
    volume read. Knowing the id is what grants the unit, as holding its
    reference does. In a pool that requires capabilities (D371) too:
    content objects are no dataset's chunk, read by any connection the
    pool takes, written only by the cluster's services (I606).
  - **Any copy.** A client reads a content object from a member of its
    PG chosen by the content id, so content many volumes share is read
    from every copy; any member serves it, since it never changes; a
    miss or a wrong CRC goes to the primary (I606).
  - **Recovery** pushes a reference run as a reference to a member of
    protocol 21, so the copy rebuilt refers to the same content, and as
    its blocks to an older member (I606).
  - **One implementation.** ublk, `hyperstor-vhost`, the S3 gateway and
    `hsfs` read through the client library, which does this once.
  - **Older clients.** A client that doesn't offer the feature in
    `Hello` (13-protocol.md §13.1) gets the data: its primary reads the
    content object for it, as a compatibility path only.
- **Writes** over a head's reference run split it: the written blocks
  get physical blocks, the rest stays a reference with its offset.
  Nothing is sent to the content's PG (D494).
- **Snapshots and clones:** a reference in a snapshot is read through
  as any block; a clone reads through its parent's references.
  Deleting a snapshot moves reference runs as it moves block runs
  (D104), index work only.
- **PG splits** (`Take`) move reference runs with the rest: a reference
  names content, not where it is. Content objects split like any named
  object.
- **Deleting** a volume, snapshot, S3 object or file drops its
  reference runs locally. The content stays until a sweep frees it.
- **A referenced block is a held block** wherever that is asked: a
  write of zeros over a snapshot's or a parent's referenced block is
  written, not dropped (D357, D491), and `Holds` counts it (I686).

#### 37.10.5 Accounting (D497)

- A reference run counts its blocks to the branch that holds it, as if
  it held them (D336, logical). Quotas and usage use logical bytes, so
  one tenant's deletes never move another's usage.
- The pool shows **saved by dedup**: bytes referenced minus bytes in
  content objects, from the last sweep (D555, which narrows D497 to the
  pool for now). Built in DD3 (I625): each PG's primary counts, in its
  sweep's scan, the bytes its reference runs name (every version, as
  logical usage counts them) and the bytes of its own content objects,
  and reports them with the PG; when the sweep ends with every PG
  counted, the leader keeps the pool's sums with its sweep numbers.
  `hsctl status` and `hsctl pools` show them, with the sweep that
  measured them, also after dedup is turned off. Per domain can follow
  from the same counts.
- A pool's physical use is what is on its devices; pool-full alarms and
  placement use it. Deleting a volume frees up to what it counted, and
  may free less; usage says so.

#### 37.10.6 The sweep (D494)

Built in DD2 (I614), per pool for every domain in it (D536), with these
differences for now: the leader numbers each pool's sweeps as PGs'
primaries ask (`DedupSweep`), each sweep an operation (D586, below); the pass marks the
content it converts to with the running sweep just before it makes the
reference, rather than the content PG at its lookup, so a node's pass
and its scans take turns and step 2 waits for nothing; a sweep completes
when every PG reported it under the PG epoch and PG count the map has
now, rather than under one map epoch; a PG's primary peers it before
its scan; marks are the content object's attribute `m`, one operation
list per content id and PG rather than a batched `mark`, written only
if lower than the running sweep (a content id another PG named in the
same sweep costs a read, not a write), and each mark and free written
paced at the pool's dedup rate a device, a block on each copy (D568,
#745: unpaced, a sweep's marks came in bursts of about 500 MB on a
16-device test cluster); and a pool
whose dedup is turned off is swept only while it still holds content
objects (D555): while its last sweep found some, or none has measured it
since dedup was on; one measured empty isn't, until dedup is on again.
Such a pool keeps the rate it had for those sweeps (D570, #754; before,
they fell back to 64 MiB/s a device), and `pool set --dedup off
--dedup-rate R` sets another, even while its nodes are down; the map
carries it in format 34, once every storage node that is up reads it
(protocol 30).
Its nodes ask the leader at each pass while it is, and hourly while it
isn't. Sweeps run daily (`HS_DEDUP_SWEEP_MS` in tests). `hsctl pool
dedup sweep --pool P` (`StartDedupSweep`, D571, #759) starts a pool's next
sweep at once: the leader writes its number before it answers, so a new
leader goes on with it, and nodes take it at their next ask, within a
pass; while one runs, it answers that one; refused for a pool with dedup
off that isn't swept, whose nodes don't ask. The next daily sweep
counts its day from the end of this one.
The leader keeps the PGs' reports for one lead term, so a new leader
waits for every PG again; since I655 (#779), a PG's primary sends its
reports for the running sweep again, with what each measured, at most
once a minute, or a PG reported to the old leader would wait for its
next PG epoch and the sweep would not complete.
Every sweep, daily or started, is an operation `dedup-sweep` (D586,
#778): its progress is the PGs reported, and it ends with what the sweep
measured. Cancelled, the sweep is abandoned (D587): the leader puts
`running` back to `complete` and drops its reports, nodes forget theirs,
and the next sweep takes the same number, so that "marked at most
`complete` − 2" still means missed by two complete sweeps.
Freeing after a complete sweep is an operation `dedup-free` (D588, #778),
from a pool's second sweep on: its progress is the PGs freed for that
sweep or a later one, and it is done when all are, or when the pool, with
dedup off, holds no content objects any more. Nodes say which PGs they
freed when they ask for the pool's sweeps (`DedupSweep`'s `freed`,
protocol 33), before each PG they free, and all of them again at most
once a minute, for a new leader. Cancelled, the leader answers those asks
`free_held` until the next sweep completes: each node stops after the PG
it is on. How each pool's freeing ended is a row `dedup/free/…` beside
the sweeps', so a new leader neither starts it again nor lets a cancelled
one go on. The operation starts once every storage node that is up
speaks protocol 33; freeing itself doesn't wait for that.
Since I659 (#792), a device does its part in every pool's sweeps before
its passes, and again every 10 seconds between two chunk versions of a
pass: a pass lasts as long as there is cold data to read, and before, a
pool behind a busy one waited hours for its sweep, and so for its space.

A content object has no count. A **sweep** per pool (D536), run by the
map service's leader, frees those nothing refers to.

1. **Start:** the leader records sweep `s` in `.meta`. From then on,
   content PGs mark every content object they `store` or answer
   `present` for with `s`.
2. **Mark:** each PG primary of the pool scans its index for the
   domain's reference runs and sends their content ids in batches
   (`mark s`) to their PGs, which mark each with `s`. A PG starts its
   scan only when no conversion it looked up before `s` started is
   still pending; conversions are in memory at the primary, so this is
   a wait of at most one batch. The scan reads the PG a slice of keys
   at a time, yielding between slices, and starts again if the engine's
   count of references added or moved into the PG changed meanwhile;
   after three such tries it scans the PG in one call (D576, I649).
3. **Complete:** when every PG of the pool has reported under the same
   map epoch. A PG whose primary changed or that split during the sweep
   scans again.
4. **Free:** content PGs delete content objects marked neither `s` nor
   `s − 1`: two sweeps must miss an object before it goes, against a
   bug in either (D504). Candidates not refreshed in two sweeps nor two
   rounds go too (D563).

- **Cost:** index reads only, about 16 million reference runs per TiB
  deduplicated, plus one small marking write per content object.
  Daily by default, at a set rate.
- **Space** comes back two sweeps after the last reference goes: about
  two days by default.
- **Why safe:** a reference is made only after a `present` or `store`
  (which marks with the running sweep), or before a sweep starts (its
  PG's scan finds it). Content made after `s` started is marked `s`.
- **Every copy, not only the primary's** (D601, #827, I683): the scan
  reads the primary's copy, so a member's may name no content the
  primary's doesn't. Equal digests don't show it, since a digest counts
  a referenced block as its data. So:
  - when a device returns, backfill asks it what its copies refer to
    (`Referring`, protocol 34) and sends the primary's copy of each
    object that names other content;
  - a PG is reported only once the same holds for each acting member. A
    member from before protocol 34 can't say, so no sweep completes until
    every storage node is upgraded;
  - a copy whose content is gone is a damaged copy. The primary checks
    that the content its own copy names exists before it replaces a
    member's with it, and replaces its own from a member where it
    doesn't.

#### 37.10.7 Turning it on and off

- **Per pool, off by default** (§37.5); on needs format 7 on every
  device, and a domain for each tenant whose data the pool holds
  (D492).
- **Off:** passes stop, each within the chunk version it was reading
  (#736, D566: a pass reads the pool's settings before each one, so a
  new rate applies from the next too); references stay and read as before, and sweeps
  go on while the pool holds content, freeing what nothing names any
  more (§37.10.6, D555). `hsctl pool dedup undo --pool P` (`UndoDedup`,
  D555, built in DD3: I625) rewrites references back to blocks, as an
  operation (AD3) for a whole pool, refused while dedup is on: in
  rounds, each PG's primary rewrites what its reference runs name, read
  from the content objects, into blocks of the chunk version's own, at
  the undo's own rate (`--rate MIB`, 1 to 1024, default 64; D566), until a device has done about 64 MiB in the
  round; a version written since its read is left for the next round.
  **Since D567** (#743, #744), `--rate` is the whole pool's budget of
  writes, its copies counted (`size` for replicated, (k + m) / k for
  erasure coding): the leader splits it evenly over the primaries it
  asks, each at least 16 KiB/s of rewrites, so a small budget asks only
  some devices each round, in turn; without `--rate`, each device
  rewrites at 64 MiB/s as before. A node of protocol 28 ends each batch
  after 5 s (`UNDO_LEASE`) and rewrites a chunk version in part when
  the batch's share is smaller, so it writes only while a leader keeps
  asking: a cancel takes effect within a round, and with no stable
  leader the writes stop within about 5 s. A new leader resumes a
  running undo only after leading for 30 s. Reads of the content
  objects and the engine's own commit writes aren't counted in the
  budget.
  Done once every PG says none is left, twice in a row. Before each
  round the pool's fullness is checked: once it is nearfull, the undo
  stops, failed, saying how much is still deduplicated; started again,
  it goes on from there. One that rewrites nothing and leaves no less
  for 10 minutes fails, saying how much is left (I628). The content
  objects go at the next sweeps.
- **Joining or leaving a domain** (D492): content ids are keyed by
  domain, so new data matches only in the new domain; references made
  before stay valid, since they name their domain.
- **Encryption at rest** (D160, not built): a dedup pool encrypts
  content objects under the domain's key, not a branch's; per-branch
  erase isn't available in it (§37.5). Settled in D527: erasing one
  volume there is a delete and then the sweep (§37.10.6), and a purge
  says erased only once the sweep has freed it; erasing a tenant by
  key still works. A per-volume `dedup=off` keeps a volume's own key
  inside a dedup pool (DD3, if asked for).

#### 37.10.8 What it costs and what it saves

| | |
|---|---|
| Saves | About 31% of a VM pool's non-zero data on the pilot's numbers (§37.7, TENANT at 64K), less for hot data the pass leaves |
| Write path | Unchanged |
| Reads | +1 round trip on a first read of a deduplicated unit, all cold; none once its reference is cached |
| Background | Pass: about 5% of a core per 100 MiB/s; sweep: index reads |
| On devices | Reference runs (~104 B per unit), candidates (~80 B per unique cold unit), content objects' metadata |
| Format | Index format 7; `cas` namespace; storage protocol messages `lookup`, `store`, `convert`, `mark`; references in read replies, a `Hello` feature |

#### 37.10.9 Stages

| Stage | Built | Shown by |
|---|---|---|
| DD0 | Reference runs in the index (format 7, built: I604, I605); read replies carrying references, the client library reading content objects and caching references, the primary's path for older clients; an op that converts a unit (test-only caller) | Engine crash test with reference runs; reads through references across PGs, from a new client and an old one; a leased volume's write drops its cached references |
| DD1 | Content objects, `lookup`/`store`/`convert`, the pass with cold detection, behind a pool setting (built for volume chunks: I609) | Cluster test: two volumes' cold copies become one content object; a write in between aborts a conversion |
| DD2 | The sweep, candidates' trim (built: I614) | Randomized test against a model: passes, writes, snapshots, deletes, splits, primary changes and sweeps; no reference ever dangles, unreferenced content goes within two sweeps |
| DD3 | Accounting, `hsctl` and UI, metrics, docs, `undo` (built so far: the pool switch in `hsctl` and its docs, I615; passes paced by rounds and a rate, with `convert`, and their metrics, I621; savings per pool and `undo`, I625; stuck undos end and candidates live two rounds, I628; the web UI's dedup state, savings, settings and `undo`, D564, I629; a pass stops once dedup is off, rates down to 1 MiB/s and `undo --rate`, D566, I633) | End-to-end test; a measurement on the pilot against §37.7 |

#### 37.10.10 Answered

Settled with the owner on 2026-12-16:
- `cold-after`: 24 h by default, settable per pool (D503).
- Two sweeps must miss a content object before it is freed (D504).
- Sweeps are per pool, for every domain in it (D536, settled
  2026-12-20).
- Reads of deduplicated units go from the client to the content
  object, with references cached at the client (D505); this design
  had proposed reads through the primary first.
- Replicated pools first; erasure-coded pools later, with content
  objects in the pool's own EC profile, once the replicated design has
  run on the pilot (D506).

What remains open for review is what §37.10 proposes beyond D492–D506:
keyed content ids, the pass's `lookup`/`store`/`convert` protocol,
format 7's reference run, and `cas` reads granted by the id.
