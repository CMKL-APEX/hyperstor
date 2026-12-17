# Key–value transactions

`hyperstor-kv`'s transactions across rows and ranges (milestone HS11b),
which the filesystem's metadata needs (00-filesystem.md F1, 29-hsfs.md
§32.10, stage H2). They build on the ranges of 25-kv-ranges.md §28 and
the outline of 08-engine.md §7.5 (D35). Part of the hyperstor design;
sections keep their numbers across documents, so `§N` in one document is
the same section everywhere (see [README.md](README.md)).

Status: **design; K1, K2 and K3 built.** D425–D432 are settled with the
owner (05-decision-log.md points 385–389; D425–D428 on 2026-11-28,
D429–D432, taken while drafting, as written on 2026-12-02), D446 (reads
the primary tracks, §35.4; point 390, 2026-12-02) and D466 (how K2's
histories are checked; point 402, 2026-12-07), and D512–D516 (K3's
safe point, holds, refusals and the order of locks before collection;
points 447–451, 2026-12-17) and D517–D518 (hold names, old holds;
points 452–453). I538 (K2 as built) is open for review; I596 (K3 as
built) was reviewed. Host check G73 is to run; G74 ran scaled down in
process (02-benchmarks.md), and runs on the pilot next.

## 35. Key–value transactions

### 35.1 What it is

- **Snapshot isolation, and locks on what a transaction read** (D425).
  A transaction reads a snapshot taken at its start and commits only if
  no other transaction wrote a key it writes since. It can also lock a
  key it only read; such a key then conflicts as if written. Why:
  snapshot isolation (Percolator's) costs nothing for reads, and the
  filesystem's one known write skew, two directory renames that together
  make a cycle (00-filesystem.md §4), is closed by locking the ancestors
  each rename read. Serializable everywhere would track every read for a
  case only renames have.
- **Per table** (D426). A table is made transactional or not, and stays
  so. Transactional tables keep versions of each key by commit
  timestamp; the others keep today's one value per key and one-row
  batches (§28.1). S3 buckets and the dataset name index stay as they
  are. Why: S3 needs nothing wider (D191), and versions cost bytes and
  collection on every write.
- **The client coordinates.** A transaction runs in the library of the
  process that opened it (`hyperstor-fsmeta`'s servers, F1); there is no
  coordinator service. A transaction left half-way by a client that
  stopped is finished, or undone, by the next reader that meets it
  (§35.4). Why: as Percolator; nothing to fail over.
- **Single-range transactions commit in one operation** (D35). Every key
  in one range: one atomic operation list on the range's object, with no
  locks. Others take two phases (§35.4).

### 35.2 Records

A transactional table's range holds, for each user key (row and column,
§28.2):

| Key | Value | What |
|---|---|---|
| `r` + row + column + slot 0 | the lock: primary key, start timestamp, time-to-live, kind (`put`, `delete`, `lock`), the value, and on the primary the other keys | a transaction in flight |
| `r` + row + column + slot `!ts` | start timestamp, kind, the value | a version committed at `ts` |
| `r` + row + column + slot `!ts` | start timestamp, `rollback` | a transaction undone (its start `ts`) |

- **Slots** (D429). A key's lock and versions sit together, after its
  encoded row and column (both encoded as rows are, §28.2), by a slot:
  0 for the lock, then `!ts` (the timestamp's bitwise complement,
  big-endian) for each version, newest first. Why: one `Lookup` from slot
  0 returns the lock, if any, then the newest versions; a split, which
  falls only between rows (D200), never parts a key from its lock or
  versions. The first byte is `r`, as every user key's (§28.2), so
  splits, merges and the range's bounds take them as they are (I495).
- **The value travels in the lock** (D429). A commit, or a reader rolling
  a key forward, makes the version from the lock alone: one operation
  that asserts the lock (`AssertKv`), deletes it and puts the version.
  Values are at most 64 KiB in transactional tables. Why: the reader that
  finishes another client's transaction has only the lock; the
  filesystem's records (inodes, entries, F2) are far smaller.
- **A new assertion, `AssertKvEmpty(from, to)`** (D431): no key of the
  object's table in `[from, to)`. Decided by the primary, as `AssertKv`
  (I6), it never reaches the engine or the replicas. A prewrite asserts
  that a key has no version newer than its start (`[slot 0 + 1, slot
  !start)` empty) and no lock. Why: `AssertKv` names one key, and a
  newer version can have any timestamp. A new message kind, so older
  builds refuse it rather than misread it.
- **The table record says transactional** (D426): a field appended to
  the root's `t` entry (§28.3), which older readers skip. A plain batch
  on a transactional table is refused by the library. Why: a write
  without locks would break isolation.

### 35.3 Timestamps

- **The map service's leader hands them out** (D428, confirming D35's
  oracle). It serves them from memory in increasing order and writes a
  high-water mark through Raft that reserves the next three seconds'
  worth, so a new leader starts above anything handed out. It renews the
  mark when less than a second is left: about one Raft write every two
  seconds while timestamps are asked for, whatever the rate, and none
  while they aren't (I495).
- **A timestamp is microseconds since the Unix epoch**, or one more than
  the last handed out where the leader's clock is behind it (I495). Why:
  the safe point is "ten minutes ago" (§35.6); order never rests on the
  clock.
- **A new leader writes a barrier first**, then reads the last mark:
  the barrier commits only after every entry of the terms before, so the
  mark it reads is the last any leader wrote (I495).
- **Clients batch.** A client asks the leader for timestamps on the map
  service connection it already holds, at most one request in flight,
  and hands the answer to every transaction that waited for one. A
  member that isn't the leader answers with the leader, as other
  leader-only requests do. Why: one round trip to the leader per batch,
  not per transaction.
- **A leader change pauses transactions** for its length (the Raft
  election), as other leader-only work pauses.
  Hybrid logical clocks would avoid it at the cost of trusting clock
  skew bounds and restarting reads near them; not taken.

### 35.4 A transaction

1. **Begin:** take a start timestamp `s`.
2. **Read** at `s`: per key, the lock and the newest version at or before
   `s` (§35.2). A lock with a start at or before `s` must be resolved
   first (below). Scans read each range in turn at the same `s`, so a
   scan across ranges is a snapshot (§28.1 had none).
3. **Write and lock:** puts, deletes and `lock(key)` are kept in the
   client until commit.
4. **Commit, one range:** take a commit timestamp `c`, then one operation
   on the range: assert that no read at `c` or later was served
   (`AssertReadsBefore`, below), and for each key assert no lock and no
   version after `s` (`AssertKvEmpty`), and put its version at `c` (a
   `lock` key gets a version of kind `lock`, which conflicts as a write
   would). Committed when it applies.
5. **Commit, several ranges** (D427): choose a primary key (the first
   written). **Prewrite** every key, the primary first: per range, one
   operation that asserts no lock and no version after `s` and puts the
   lock. Then take `c` and **commit the primary**: assert its lock, delete
   it, put its version at `c`. The transaction is committed at that
   moment. The other keys are committed the same way afterwards, in the
   background, and a reader that gets there first does it instead.
6. **Conflicts:** an assertion that fails at prewrite is a conflict:
   the client removes the locks it put (writing `rollback` versions) and
   the transaction fails with `Conflict`. Callers retry from the start,
   as with one-row batches.

**Reads the primary tracks** (D446). Without a lock, nothing stops a
reader at `s > c` from reading the range after `c` was taken and before
the commit's operation lands: its snapshot would miss a write it should
see. So:

- A read in a transaction carries its start timestamp. The range's
  primary keeps, in memory, the highest it served for each range object
  (the object's *read mark*), and answers such a read only once any
  commit it already decided on that object is applied.
- **`AssertReadsBefore(c, token)`** holds if `c` is above the object's
  read mark and the primary knows its marks. Decided by the primary
  (I6), it never reaches the engine or the replicas.
- A primary knows an object's marks from the first such assertion that
  carries the object's *token*, a random number it draws when it starts
  to track the object (it restarted, or the PG's epoch changed); before
  that, reads the previous primary served are unknown to it. It refuses
  an assertion that fails, with `ReadAfter` and the token. The client
  then takes a new `c`, which is above every read served before the
  refusal, and sends the commit again with that token.
- **A merge forgets** (I495): the step that extends the left range over
  its neighbour's rows (§28.5) carries `ForgetReads`, which makes the
  left range's marks unknown, under a new token: the neighbour's reads
  are not among them. A range a split makes is a new object, unknown
  already. A primary from before `ForgetReads` served no reads in
  transactions, so it is left out for one.
- Why: as TiKV's one-phase commit (its `max_ts`) and CockroachDB's
  timestamp cache. It keeps D35's one operation, and async commit (K4)
  needs the same marks. Two phases for one range would have closed the
  gap too, at one more round trip per write. A commit whose `c` a read
  overtakes costs one more timestamp and operation; G73 measures how
  often.

**A prewrite's span takes in its own `rollback`** (I538): it asserts
`[slot 0, slot !s + 1)` empty, one slot past "no version after `s`", so a
prewrite that lands late, after a reader undid its transaction, fails on
the `rollback` at `!s`. No other transaction commits at `s`: timestamps
are handed out once.

**Resolving a lock** another transaction left on a key, as a reader or a
writer meets it (a writer meets one when its assertion fails):

- the primary has a version with the lock's start: committed; roll the
  key forward (§35.2);
- the primary has a `rollback` with that start, or no lock and no
  version: undone; delete the lock (writing `rollback` on the primary
  first, if it had neither, so a late commit fails its assertion);
- the primary still has its lock, within its time-to-live: a reader
  waits (50 ms steps, as for a split, D201), then looks again; a writer
  conflicts instead (I538), so two writers that each locked a key the
  other wants never wait on each other while both renew;
- past its time-to-live: undo it, as above. Undoing a primary that has
  neither lock nor version asserts it has no lock at all, so a prewrite
  can't land between the look and the `rollback`.

**Time-to-live** (D432): 3 s from the lock's start; a client whose
transaction runs longer renews its primary's every second. The lock
records it as microseconds past the transaction's start, measured on the
client's monotonic clock; a reader judges it against a fresh timestamp
from the oracle, so no two clocks are compared (I538). No
transaction runs past 10 minutes; the library aborts it. Why: a stopped
client's locks stall readers for at most 3 s, and the bound lets old
versions be collected (§35.6).

**Async commit later** (D427): the primary's lock already names the other
keys, so a later stage can count the transaction committed once every
prewrite has landed (about one round trip less, as TiKV's async commit),
when G73's latencies call for it.

### 35.5 Splits and merges

Nothing new. Locks and versions are keys of their row (§35.2), so they
move with it. A prewrite or commit sent under an old epoch fails the
epoch assertion (§28.2) and is sent again to the range that now holds
the row, as a one-row batch is. A transaction's keys are found by row,
so a split between prewrite and commit costs one more hop.

### 35.6 Old versions

- **Safe point** (D430): the leader keeps one in Raft: the timestamp of
  10 minutes ago, held back to the oldest filesystem snapshot that is
  still kept. Why: no transaction lives longer (§35.4); a snapshot reads
  its metadata at its timestamp (00-filesystem.md §4), so its versions
  stay.
- **Collection:** each range's primary, in its background work (§28.6),
  removes, per key, every version older than the newest one at or before
  the safe point, and every `rollback` older than the safe point. A key
  whose newest version is a `delete` at or before the safe point goes
  entirely.
- **Snapshots** name their timestamps in Raft, so the safe point never
  passes one while it exists. Design of filesystem snapshots themselves
  is H3's (29-hsfs.md §32.10).

As built (K3; D512–D516, I596):

- **The leader** keeps the safe point and the holds in its store
  (`kv/safe_point`, `kv/holds/NAME`), changed by one thread in order, a
  new leader's first change after a barrier. It answers `SafePoint` from
  memory for 5 s, then moves the safe point to 10 minutes ago, no later
  than the oldest hold, never back (D512). Why one thread: a hold is
  refused below the safe point and the safe point never passes a hold,
  so neither overtakes the other.
- **Holds** (D513) are names and timestamps, set and released through
  the cluster API (`ListKvHolds`, `SetKvHold`, `ReleaseKvHold`) and
  `hsctl kv holds | hold | release`, and for clients `KvHold` on the map
  protocol; a hold below where the safe point goes now is refused.
  Operators' holds are named `op/…` and the API sets and releases only
  those, clients over the map protocol never those (D517); a hold older
  than a day is a health warning (D518). An
  hsfs snapshot holds `fs/<filesystem>/<epoch>` at its timestamp before
  its row commits (29-hsfs.md §32.7); deleting one will release it.
- **Each range has a safe mark** (`safe`, D514): reads below it are
  refused (`TooOld`, checked against the attributes the read returns, so
  no sweep comes between), and so are writes, by
  `AssertAttrAtMost(safe, start)` in the commit's or prewrite's
  operation. The library aborts the transaction. A mark only rises, and
  is written apart from the range's other attributes, so no job's stale
  copy lowers it.
- **A sweep** of a range, by its primary: raise the mark to the safe
  point, resolve every lock below it (D515; a live one is left, and the
  range not reported), then remove versions below the collection point
  by `txn::collectable`: the newest put or delete at or before it stays
  unless it deletes, everything older goes, `rollback`s too. Each
  storage node sweeps its ranges every minute, but only those written
  since, those whose mark trails the safe point by five sweeps, or those
  a later collection point may thin.
- **The collection point** (D516) is the lowest mark reported for any
  PG of the map: each node's next `SafePoint` names the PGs it swept
  whole, with the lowest mark among their ranges. A PG unreported in
  this lead, split since, or of a splitting pool counts as 0. Why: a
  stray lock asks its primary key what became of its transaction; that
  commit record must not go before every lock below it is resolved.
- **New ranges** don't hold a lock below a report that didn't count them:
  a transactional table's first range is marked at the safe point, and
  before a split or a merge copies rows, the range they come from is
  swept at the safe point, and the range they go to takes the higher
  mark.

### 35.7 Stages

| Stage | What | Shows it |
|---|---|---|
| K1 | Transactional tables, `AssertKvEmpty`, the oracle, single-range transactions with the primary's read marks (D446) | A model of snapshot isolation over one range |
| K2 | Several ranges: prewrite, primary commit, resolution, time-to-live, `lock` | Histories under node and client faults checked against the model of snapshot isolation by timestamps, on both index layouts (D466; 17-milestones.md HS11b) |
| K3 | Old versions: the safe point, collection, snapshots' timestamps | A model with collection running; bytes kept flat under steady churn (G74) |
| K4 | Async commit, if G73 calls for it | The same histories |

### 35.8 Host checks

- **G73. Commit latency on the pilot.** Single-range and two-phase
  commits of 2, 4 and 8 keys over 1, 2 and 4 ranges, at QD1 and QD32,
  against a one-row batch, and the oracle's batches per second: whether
  two-phase commit's extra round trip matters for metadata operations
  (D427).
- **G74. Collection keeps up.** A table rewritten at the filesystem's
  expected metadata rate for an hour: bytes stay flat once the safe
  point passes, and collection's cost to the range's primary.
