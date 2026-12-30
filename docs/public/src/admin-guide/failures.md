# Failures and recovery

## A storage node fails

1. The node stops sending heartbeats to the map service and answering
   its peers' pings. Clients' requests to it fail, and the client
   library retries.
2. After `--down-after-ms` (0.8 s by default) without a heartbeat, or
   once two other nodes report it silent, the map service marks the
   node down. Each placement group the node held goes on with the copies
   left, if at least the pool's `min` remain; a new primary takes over
   where the failed node was primary. Before it serves, the new primary
   makes the other copies match its own, so a write the failed node
   never confirmed to its client is kept by every copy or by none.
3. Writes continue with fewer copies (the PGs are `degraded`). Nothing is
   copied yet: the node keeps its place, so a short reboot moves no data.
4. If the node is still down after `hyperstor-meta --down-out-secs` (10
   minutes by default), its devices are marked **out**. Where the pool's
   failure domain allows, their PGs are placed on other devices, and each
   primary backfills the new copy (copies every object of the PG to it)
   while writes go on. Once full, it counts as a copy. Where no other
   domain is free (three nodes and three copies by `host`), the PGs stay
   degraded until the node returns.

If every copy of a PG is down, the PG stays down, and requests for its
data fail until one of its nodes returns. It is never reset to empty.

### When the last copies won't return

A pool whose `min` is 1 takes writes on one copy. If that copy's node
then fails for good, its PG's other members (in its up set, being
backfilled) hold older copies, and the PG stays down. As a last resort,
`hsctl pg promote` makes one of them the PG's only copy, so it
serves again; the others are backfilled from it.

**It gives up data:** whatever the lost copies acknowledged after the
promoted member last had every write. A volume then holds that PG's data
from earlier than the rest of the volume, which is not the same as a
crash at one moment: check the filesystems on it. Bring the lost node
back instead if you can, and keep its storage node stopped after a
promotion (its copies would be deleted as strays once it rejoins).

```
hsctl pg promote --pool 3 --dry-run       # each PG, what each member holds
hsctl pg promote --pool 3 --force         # promote them
hsctl pg promote --pool 3 --pg 17 --device 3001 --force
```

With nothing named, each PG takes the only member that holds anything,
or the first of those holding the same objects. A PG is refused when its
members hold different copies (nothing records which is newer: name one
with `--device`, usually the one holding most objects), when a member
doesn't answer, and when none holds anything. Promoting needs step-up
through hyperstor-mgmt and is audited.

## A storage node returns

When the node starts again and sends heartbeats, the map service marks it
up, and marks its devices in again if they were marked out while it was
down. Placement wants it back for the PGs it held. For each of them, the
current primary **backfills** it: it compares what the node holds with
its own copy, object by object, and sends only the objects that differ
(deleting those it no longer has), since the node may have missed
writes. Only then does the node count as a full copy again, and any copy
placed elsewhere meanwhile is dropped.

A node marked down stays down for at least 2 s, and longer if it keeps
going down and up (see [A node that flaps](#a-node-that-flaps)).

So a node that was down briefly receives about what was written while it
was away. A new or empty node receives all of its PGs' data: plan for
that traffic when you add or replace one.

A device you took out yourself (`hsctl out`) stays out until you
bring it back in.

## A node that flaps

A node whose thread is held (a stalled device, a host short of CPU or
memory) can miss its peers' pings for long enough to be reported, then
answer again: it goes down and up. Each time is costly, since its PGs
change primaries and are refilled. So the map service holds a node that
went down: 2 s the first time, doubled for each further time within 10
minutes, up to a minute; ten quiet minutes reset it. Health warns
`node N flapping (K transitions in 10 min)`. While it flaps, its copies
stay in their PGs and are still written, but none of them is a PG's
primary where another copy can be: clients go to the other copies, so a
node that stalls again doesn't hold their I/O (D459). Ten quiet minutes
after its last down, it leads its PGs again. Look at that node's log for
what holds it (see [Health](managing.md#health)).

## A drive that stops answering

A PCIe fault can leave an NVMe drive's controller resetting with no end:
the kernel holds every command to it, and its device stalls rather than
fails. Health warns `device D's drive isn't answering (controller
resetting: not read)`, or `(no reading for over 90 s: ...)` when the
drive's readings stopped coming. The device may still be in: take it out
(`hsctl out D`) so its PGs are served from their other copies, then
look at the kernel log (`dmesg`) for the controller and its PCIe port.

## A storage node is cut off from its peers

Storage nodes ping each other several times a second, over UDP (TCP for
a peer that doesn't answer over UDP). A node silent for about 300 ms is
reported to the map service. A node reported by two others is marked
down even while its heartbeats still reach the map service: it can't
serve its PGs' copies if its peers can't reach it. One report alone
marks nothing down, and a node not heard from since the map service
started is not marked down by reports: it may still be opening its
devices.

## A replica is slow or unreachable

A primary that gets no answer from one of a PG's copies within 2 s, or
can't connect to it at all, reports it to the map service. The map
service takes that copy out of that one PG, as long as the pool's `min`
copies remain, and the primary backfills it back once it answers again.
The node itself stays up, and its other PGs are not affected. This also
covers a network cut between two storage nodes only, which the map
service can't see from heartbeats.

The client sees `Unavailable` for the write that timed out, and retries.
A slow *primary* is not handled yet: its clients wait for it.

## A device fails

A device that returns an I/O error is **failed**: its node answers every
request for it with `Unavailable` (clients retry) and reports it to the
map service, which marks it failed and out and places its PGs elsewhere
at once, without waiting for `--down-out-secs`. The node's other devices
go on serving. One I/O error is enough: there is no error-rate threshold
yet. A device that takes more than 30 s (`hyperstord --io-timeout-secs`)
to write and flush a commit is failed the same way, and its node's log says why (`the device took over
30000 ms to write a commit`); before, a hung device held its node's
thread, and the whole node went down. A read that waits more than 2 s
for its device (`--read-timeout-ms`) is served from another copy, and
counted in `hyperstor_read_timeouts_total`. After three in a row the
node reports the device slow every second while it lasts. The map
service's leader fails a device slow for 10 s, unless at least half of
its node's devices in service, or a third of the cluster's, are slow
too (two or more in either case): then it fails none while that lasts,
and status warns, naming them, since the storage underneath is slow.

Any other error that stops a device's commits fails it too, for example
damaged index pages (`Corrupt`). The node logs the first one with its
text and kind (`device D failed: … (Corrupt(…))`). Before December
2026, only I/O errors were logged that way, and other failures showed
only `shard failed earlier and must be reopened`.

If the device is broken, replace it, format the new one (a block device
with `hyperstor-install format-device`; a file is formatted by the node)
and start the node again, then bring it back in with `hsctl in
--device D`: its PGs are backfilled. To retire a device instead, remove
it (see [Removing a device](pools-and-devices.md#removing-a-device)).

## A device fills up

Past the `full` threshold (95 % by default) a device refuses new data,
and its pools are `full`: new volumes, clones and snapshots in them are
refused. Overwrites, deletes and discards still work, so space can
always be freed. A VM's disk holds a write refused for space for up to a
minute before the guest sees an I/O error. A device with the on-device
index also refuses a write when it hasn't the free space for the index
pages the write needs, and goes on serving; it used to fail the whole
device. On such a device, a delete also needs a few index pages, so free
space before the device is completely full. See
[Full devices](pools-and-devices.md#full-devices).

## Cache pools

A cache pool keeps one copy by default and doesn't recover a lost one:
when a device fails, its cache PGs start empty elsewhere, and clients
recompute what they miss. When a node goes down, its cache PGs wait for
it for the pool's grace (60 s by default): back in time, it keeps their
data. Meanwhile reads of them miss (a volume reads zeros there), and a
write to one moves it at once to another device, empty. Health warns
while PGs wait.

## Damaged data

Every 4 KiB block carries a checksum. When a primary reads a block whose
checksum doesn't match, it fetches the object from another copy,
replaces its own copy and answers the read with the good data. A damaged
block is never returned to a client.

## Scrub

Every storage node compares, once a day by default, the copies of each
placement group it leads. Each pool has its own scrub settings, changed
with `hsctl scrub set` (see [Scrub settings](#scrub-settings)). A copy
that differs from the others, when the rest agree, is replaced from the
majority's copy, the primary's own included. Before it decides, scrub
looks again at the objects that differed with their writes held for a
moment, so an object being written isn't taken for one whose copies
differ. Once a week, and the first
time a PG is scrubbed, the scrub is **deep**: every copy is read in
full and each block's checksum checked, at a limited rate, so damage that
no client has read yet is found and replaced from the other copies
(`kind="damaged"`). When no majority agrees, nothing is changed: the
object is counted under `hyperstor_scrub_objects_total{kind="unresolved"}`
and logged, and `hsctl status` warns with the PG
(`PG(s) inconsistent`), for an operator to look at.

To look, list the PG's objects copy by copy: `hsctl pg objects --pool P
--pg N --differing` names each object whose copies differ (for a volume,
the volume, chunk and byte offset) and, per device, its digest and the
blocks it holds, or `missing` or `damaged`. `--deep` has each device
read the PG and check its checksums first. It changes nothing; it is for
administrators only, and each listing goes in the audit log, since
object names include S3 keys and file names. In the web UI, pick the PG
in the pool's PG grid and press **List objects**.

Scrub also checks that copies hold the same blocks. A copy may hold
blocks of zeros where another holds nothing (a hole), with the same
data digest, in two ways:

- **A node was away while blocks of zeros were dropped,** by a discard
  or a write of zeros. The other copies let the blocks go, and its copy
  still has them. A write of zeros drops a block only where no snapshot
  or clone's parent holds it, so both copies read as zeros. What a
  discarded block reads isn't promised. A few of these after a restart
  are expected.
- **Recovery before the fix for issue #158** (November 2026) copied an
  object with zeros in its unwritten blocks. For a clone or a
  snapshotted volume, those zeros hide the parent's or the older
  version's data, which the unwritten blocks should read.

Scrub logs each object
whose copies differ only this way, with the device whose copy keeps its
holes, and counts it under `kind="holes"`, and by default replaces the other
copies with that one, whatever the majority (`kind="holes_repaired"`).
To see first how many objects would change, set the pool's hole repair
to `report`.

A PG whose holes scrub couldn't check is logged (`holes not checked`, with
the reason) and counted under
`hyperstor_scrub_pgs_total{kind="holes_unchecked"}`: a member didn't
answer, runs a version from before the check, or the PG changed while
checking. A pass that found no holes but counted unchecked PGs hasn't
looked at them; they are checked on a later pass.

Every change recovery or repair makes to a copy is logged by the
storage node that makes it (since #546), so a copy that changed can be
traced:

| Log line begins | What changed |
|---|---|
| `peering: pool P PG N` | A copy that differed from the primary's when the PG peered was replaced with the primary's: one line per object, with both digests |
| `backfill: pool P PG N` | A device was brought up to date: one line per pass, with how many objects were sent and deleted |
| `scrub: majority` | Scrub replaced a copy outvoted by the others |
| `scrub: hole repair` | Scrub replaced a copy with zeros where another has holes |
| `read: a block failed its checksum` | The primary replaced its own copy after a read failed |

Each per-object line names the object, its volume chunk, and the device
whose copy was replaced, or says it `failed to replace` it.

### What scrub found, and when

The map service keeps, for each PG, what its last light and its last
deep scrub found and when they ran, replicated like the map, so a new
leader or a restart of the whole map service keeps them. A storage node
starts each pass at the PG scrubbed longest ago, and scrubs a PG deep when
its last deep scrub is a week old (with the defaults), so restarts neither
starve the last PGs nor scrub everything deep.

```
hsctl scrub status [--pool P]
hsctl scrub pgs --pool P [--overdue]
```

`scrub status` shows, per pool, how long since its PG scrubbed longest
ago was last scrubbed (`OLDEST`) and scrubbed deep (`DEEPEST`), the PGs
overdue, unchecked, damaged or inconsistent, and what the last week's
scrubs found. `scrub pgs` lists each PG's last light and deep scrub and
what the newer one found; when an earlier scrub found something the
newer ones didn't (copies that differed, damage, holes), it adds that
one, how long ago, and what it found. The JSON has it as `finding`. Both are up to a minute behind: the leader
writes the records once a minute.

`hsctl status` warns or fails for:

| Reason | Level | When |
|---|---|---|
| `scrub overdue on N PG(s)` | warn | No scrub in twice the pool's interval, or no deep scrub in twice the deep interval (14 days with the defaults). A new PG counts from when it was made |
| `holes unchecked in the last two scrubs of N PG(s)` | warn | The hole check was skipped twice running (see above) |
| `N PG(s) damaged, with no good copy to repair from` | error | The PG's last scrub left damaged objects on the primary that no other copy replaced |
| `scrub reduced` | warn | The pool's settings are weaker than the defaults (below) |
| `PG(s) inconsistent` | warn | Copies differ with no majority (above) |

Each names the pool and up to ten PGs. The next scrub of the PG that
finds it clean clears it. In the web UI, the Overview's reasons link to
the pool's PGs in the grid's Scrub view.

### Scrubbing now, and after recovery

To check a pool without waiting for its turn, after a fix or an
incident:

```
hsctl scrub start --pool 1 --deep --wait 3600
hsctl scrub start --pool 1 --pg 7 --pg 12
```

It is an operation: `op list` shows how many PGs are done, `op cancel`
stops it, and the audit log records who started it. The PGs' primaries
scrub them one at a time, a deep one at the pool's deep rate, while the
regular schedule goes on. A device whose I/O is slow at the time (its
small reads or commits taking over four times their usual) reads
slower than that rate until it is quick again
(`hyperstor_background_scale_permille`).

Only the map service's leader starts operations. Asked of another
member, `scrub start` goes on to the leader's API, with the
certificates of `--tls` or of `hsctl.conf`, and says so. It
finds that API in `member list`: each member records its own when it
begins to lead. When it can't go there (no certificates, over the local
socket, or the leader hasn't recorded its API yet, as with members from
before this), it exits with status 3 and says what to run instead.

In the web UI, a pool's **Scrub** card (Pools, then the pool's PGs)
shows its settings, how long since its PGs were last scrubbed, light and
deep, and the PGs overdue, with **Scrub now** and **Scrub deep now**
buttons and **Change** for the settings. The PG grid's **Scrub** view
shades each PG by the age of its last deep scrub: green when fresh,
amber as it falls due, red once overdue, with a dark centre for a PG
whose last scrubs found something. Click a PG for its last light and
deep scrub, and, for an operator, **List objects** for its objects
compared copy by copy (`hsctl pg objects`), only those that differ by
default when scrub couldn't repair the PG.

After a node comes back, a device is replaced, or anything else changes
which devices hold a PG, the PG is scrubbed light, holes checked, about a
minute after it is clean again: recovery copies data, and a copy made
wrong is best found while the copy it came from is still there. The
leader keeps that list in memory; after a change of leader, PGs already
clean wait for their turn.


### Scrub settings

Each pool has four, in the map, so every node follows the same ones and
a change needs no restart:

| Setting | Default | `scrub set` flag | Meaning |
|---|---|---|---|
| hours | 24 | `--hours` | Every placement group is compared once in this many hours; 0 turns scrub off |
| deep every | 7 | `--deep-every` | A PG is scrubbed deep once every N scrubs, and the first time, reading every block |
| hole repair | `repair` | `--hole-repair` | Replace copies holding zeros where another has holes, or only `report` them |
| deep rate | 64 MiB/s | `--deep-rate` | The most a deep scrub reads per device |

```
hsctl scrub set --pool 1 --hours 12
hsctl scrub set --pool 3 --deep-rate 32
```

Scrub turned off loses nothing at once, which is what makes it
dangerous: damage then goes unseen until a read needs the copy. So a
change that checks less than the defaults (scrub off, more than 168
hours, deep every more than 7 passes, holes only reported, a deep rate
under 32 MiB/s) is refused unless you give `--reason`, which goes in the
audit log; through the web UI or `--mgmt`, it also needs a fresh login.
While a pool's scrub is weaker than the defaults, `hsctl status`
warns (`scrub reduced`), naming the pool and what is weaker.

`hyperstord`'s `--scrub-hours` and `--hole-repair`, from earlier
versions, are ignored with a line in the log.
## A storage node is cut off from the map service

A node that can reach clients but not the map service keeps serving until
its map lease runs out (`--lease-ms`, 0.6 s by default), then stops. The
map service waits longer than the lease before giving its PGs to other
nodes, so no acknowledged write is lost and two nodes never serve the
same PG.

## A client holding a volume fails

A volume is attached by one client at a time, which renews its lease
every second. If that client dies or is cut off, another client takes
the volume over: it waits for the old lease to run out (up to 4 s) and
**blocklists** the old lease, so every storage node refuses the old
client's requests for that volume from then on, even if it comes back.
Each attached volume has a lease of its own, so the old client's other
volumes are not affected. See
[the client library](../user-guide/client-library.md#attaching-a-volume).

The same holds for VM disks: when a VM moves to another host because its
old host failed, that host's `hyperstor-vhost` takes the volume over or
preempts the old one, and only that disk is fenced; the other VMs on the
old host keep theirs. See [VM disks](managing.md#vm-disks).

## The map service fails

See [The map service](map-service.md): with three or five members, the
others elect a new leader within about half a second and I/O pauses for
about one lease. A single member is a single point of failure: the
cluster stops serving within a lease period, and resumes when it is back.

## Not handled yet

- A slow primary.

See [Status](../status.md).
