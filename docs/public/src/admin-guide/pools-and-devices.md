# Pools and devices

How to change a running cluster's devices and pools: take devices out
for service and back in, add and remove them, set their weights and
classes, handle devices that fill, and make, split and delete pools.
Every change is made with `hsctl` or in the web UI, while the
cluster serves; how to plan them is in [Planning a cluster](planning.md).

## Taking a device out for service

```sh
hsctl out --node 2 --wait 600   # or --device D; waits for the PGs to move
...                                    # service the node
hsctl in --node 2 --wait 600    # and for them to come back
```

A device that is **out** gets no placement: its PGs go to other devices,
which are refilled from the remaining copies. With as many storage nodes
as copies, there is nowhere to move them, so the PGs run with one copy
fewer (`degraded`) until the device is back **in**. Writes go on while
each PG keeps at least the pool's `min` copies.

A device deletes its copy of a PG it no longer serves a minute after
the PG is clean on its other devices, so space comes back after
any move: out, drain, a weight change, or a device added. Its log says
`deleted its copy of PG P.G`. A device brought back in is backfilled.

> **Without `--data`, out doesn't survive a map service restart.** A
> map service without a store reads the cluster file when it starts and
> doesn't keep changes made since, so after a restart every device is in
> again. With `--data` (every install does this) the map, out devices
> included, is kept.

## Device weights

Each device gets PGs in proportion to its **weight**. By default the
weight is the device's capacity in TiB, which the map service takes
from the device's own reports: a device twice the size gets twice the
data, and devices of one size get the same. A newly joined host gets
no PGs until its devices have reported, within a second of starting.
`hsctl nodes` shows each weight.

To place less, or more, on a device than its size says, set its weight;
to go back, set it to `auto`:

```sh
hsctl weight --device 2001 --weight 0.5    # kept until set back
hsctl weight --device 2001 --weight auto   # follows its capacity
```

A weight you set is marked `*` in `hsctl nodes`. The device's
PGs move as soon as the weight changes, as for `out` and `in`. Setting
a weight changes the map's format: do it only once every storage node
and map service member runs a build that has `hsctl weight`.

A pool's usable space (`hsctl pools`) counts what it can hold
with each copy on a different host (or rack): with as many hosts as
copies, the smallest host bounds it.

## Full devices

A thin-provisioned cluster can run out of space. Each device is held to
three thresholds, percentages of its data area, the same for every
device:

| Threshold | Default | Past it |
|---|---|---|
| `nearfull` | 85 % | Health warns |
| `backfillfull` | 90 % | Health warns, and no PG is backfilled onto the device; a PG that needs it waits, degraded or remapped, until there is room |
| `full` | 95 % | Health is an error. The device refuses what would grow its used space: new objects and writes to blocks not yet written |

A pool is `nearfull` or `full` while any device it uses is:
`hsctl pools` shows it with the device, `hsctl nodes`
each device's state, and the web UI's **Pools** page the pool's. While a
pool is `full`, new volumes, clones and snapshots in it are refused
(`pool_full`). Each device's change is in the audit log, as operation
`DeviceFullness` by `hyperstor-meta`.

Past `full`, overwrites of written blocks, deletes, discards and
snapshot deletes still work, so you can always free space. A refused
write reaches a host's block device (`hyperstor-ublk`) as `ENOSPC`. A
VM's disk has no such error: `hyperstor-vhost` holds the write instead,
trying it again every second for up to 5 minutes (`--hold-full`), so
space freed in time lets it finish. Meanwhile the guest waits: Linux
logs a task blocked for more than 120 s, nothing worse. Past the hold
the guest sees an I/O error, which may abort its filesystem's journal
(ext4 then needs a remount). The service logs when it
starts and stops holding writes for a volume. Free space by deleting
volumes or snapshots and purging the trash, or add devices. A pool
whose trash is set to `--on-full purge` ([The trash](managing.md#the-trash))
purges its oldest trash by itself.

```sh
hsctl full-ratios                       # the thresholds now
hsctl full-ratios --full 97             # one or more of them
```

Each is between 50 and 99, with `nearfull` below `backfillfull` below
`full`. Setting them to anything but the defaults changes the map's
format: do it only once every storage node and map service member runs
a build that has `hsctl full-ratios`.

## Adding a device to a node

A node can take more devices while the cluster runs. On the
node's host, whether it runs the map service or joined as a storage
host:

```sh
sudo hyperstor-install install --node 1 --device /dev/disk/by-id/nvme-NAME
```

The installer refuses a device that holds anything it recognises (a
partition table, LVM, a Ceph OSD, a filesystem...; `--force-format`
overwrites it), registers it with the map service, formats it, lets
the `hyperstor` user open it (a udev rule for that disk only, in
`/etc/udev/rules.d/61-hyperstor.rules`), records it in `install.conf`
and restarts the node with it. Later runs, the daily renewal included,
keep it. Name devices by `/dev/disk/by-id/`.

A drive's by-id name can change with its connection: a SATA drive
moved behind a SAS controller or into a USB enclosure gets another
(NVMe drives keep theirs). When a device's path is gone, `hyperstord`
finds the drive by its label, `/dev/disk/by-label/device-<id>`, which
udev makes from its superblock, serves it from there and logs
`device D: PATH is gone; serving the drive labelled device-D, now
/dev/sdX`. It still checks the superblock names that device of this
cluster. Run the installer with the drive's new `--device` path to
record it. This needs the patched libblkid (installed by default), and
a rules file written by this release's installer; run the installer
once on each host with added disks.

A map service host registers the device with the administrator's
certificate. A storage host uses its node's own certificate, through
the API it joined with; that certificate may add devices only to its
own node, at an address the node already serves on, and without a
class (set one afterwards with `hsctl device class`).

Installers before this release wrote the rules to
`60-hyperstor.rules`, which udev reads before it makes the by-id links
the rules match, so they didn't apply after a reboot. Running the
installer again on each host with an added disk moves them.

The device is the node's next one, `node × 1000 + i`, and starts at
weight 0: nothing moves until the node runs it. Once it has reported
its capacity, within a second of starting, it gets its weight and PGs
move onto it, as after a weight change.

By hand: `hsctl device
add --node 1 --address 192.0.2.21:9102` (from a host that has the
administrator's certificate), `hyperstor-install format-device --path
PATH --id D` on the node's host, then one more `--shard
192.0.2.21:9102=PATH:0` in the node's options (which a later installer
run rewrites).

## Removing a device

A device leaves once its data has moved:

```sh
hsctl device remove --device 1001 --dry-run   # what would move; nothing changes
hsctl device remove --device 1001 --wait 3600
```

The device is taken out at once, and its PGs move to the other devices
of their pools, under the backfill budget. An operation follows them;
once no PG lists the device, the map service removes it from the map,
and the node with it if it was the node's last device. Neither id is
given again. `hsctl op cancel --id ID` before then brings the
device back in.

It is refused when a pool using the device would be left with fewer
failure domains (hosts, by default) than its copies. `--force` allows
it: the pool keeps fewer copies until a device in another domain is
added, but never fewer than its `min`. It is refused, forced or not,
when a device taking the data would pass 95% full. `--dry-run` shows
the PGs that move, the pools left short and each receiving device's
space after. Through `hyperstor-mgmt` it needs a fresh login (step-up).

Then drop the device from its node, on the node's host:

```sh
sudo hyperstor-install install --node 1 --remove-device 1001
```

The installer checks that the map no longer has the device (on a host
with the administrator's certificate), records it in `install.conf`
so later runs leave its `--shard` out too, and restarts the node
without it. A node started by hand with a removed device's `--shard`
stops, saying so. The device's data is left as it was; wipe it
separately. A node's last device leaves the map with the node:
uninstall the storage role there instead.

## Device classes

Each node reports what its devices are: `nvme`, `ssd`, `hdd`, or `file`
for a device file. A device takes its kind as its class, which
`hsctl nodes` shows in the CLASS column, unless you set one:

```sh
hsctl device class --device 2001 --class archive   # kept, marked +
hsctl device class --device 2001 --class auto      # its kind again
```

A class holds devices of one kind, and a class named after a kind
(`nvme`, `ssd`, `hdd`, `file`) only that kind. Pools that name classes
place their PGs on those devices; the others use every device, so
classes change nothing for them. To limit a pool to some classes, or
let it use every device again:

```sh
hsctl pool set --pool 1 --classes nvme,ssd
hsctl pool set --pool 1 --classes any
```

The same command renames a pool or changes its failure domain, a copy
per device, host or rack; what isn't given stays:

```sh
hsctl pool set --pool 1 --name blocks --domain rack
```

The classes' devices must span at least as many failure domains (hosts,
by default) as the pool keeps copies. A set with hard disks and flash
both is refused unless `--force`: a write waits for its slowest copy.
`.meta` always uses every device but hard disks.

A pool can also use one device beyond its classes, or leave out one of
them, without changing any device's class: other pools keep using it
as before.

```sh
hsctl pool add-device --pool 1 --device 3001
hsctl pool remove-device --pool 1 --device 2000
```

Each is checked as `pool set` is, and its PGs move the same way;
`hsctl pools` shows the classes, then `+3001-2000`. A device's
space is shared by every pool that uses it, so a pool has no size of
its own: its free space is that of its devices.

A pool is made on the classes it names:

```sh
hsctl pool create --name fast --classes nvme --copies 3
```

It gets about 100 PGs per device of its classes per copy, as a power
of two, unless `--pgs` says otherwise; the PG count can't grow yet, so
give more if many devices are to come. Volumes go to it with
`create-volume --pool P`. Kinds appear once every running node
has a build that reports them; a node from before that starts after
that can't read the map, so upgrade it first.

## Converting devices to v0.0.8's format

Devices formatted by v0.0.8 or later use its shard format: log records
chained to the record before, superblock copies mirrored in the log, and
block maps that reach past 16 TiB of device. Devices formatted before
keep the first format and work as before. Convert them once every node
runs v0.0.8:

```sh
hsctl nodes                       # FORMAT: 1 or 2 for each device
hsctl device upgrade --all        # or --device 2001
```

Each node converts its devices the next time it starts, so restart the
storage service on each node in turn, letting the cluster recover
between nodes as for any upgrade. `nodes` shows `1>2` for a device asked
and not yet converted, and `2` once it is; the web UI's **Nodes** page
shows the same in its **Format** column, with "→ 2 at next start" for a
device asked. Converting rewrites the
device's whole index once; a device without room for that stays in the
first format, its data untouched, and its node says so in its log: free
space and restart the node.

**It is one-way.** Builds before v0.0.8 refuse a converted device, so
roll back, if you need to, before converting. The map service refuses
the command while any device asked hasn't reported its format, which
nodes before v0.0.8 never do.

## Converting devices to the on-device index

The on-device index keeps a device's block maps and object metadata in
trees on the device instead of in memory, so the index is no longer
bounded by the host's memory (see
[the on-device index](../developer-guide/data-path.md#the-on-device-index)).
It is opt-in while it is finished. New devices get it with
`hyperstor-install format-device --index tree`; existing ones are
converted through the cluster:

```sh
hsctl nodes                                # FORMAT of each device
hsctl device upgrade --all --index tree    # or --device 2001
```

Each node converts its devices the next time it starts, so restart the
storage service on each node in turn, letting the cluster recover
between nodes. `nodes` shows `2>6` (or `4>6`, `5>6`) for a device asked
and not yet converted, and `6` once it is (on the web UI's **Nodes**
page, "→ 6 at next start" beside the format). Format 6 is the index's final
layout: checksums in its leaves, and in every link between its pages, so
the index checks itself and deep scrub can repair it (see
[deep scrub of the index](../developer-guide/data-path.md#deep-scrub-of-the-index)).
A device of format 3, 4 or 5 is converted again, to 6.

- **The device is out of service while it converts.** Converting
  rewrites the device's whole index into free space, then switches with
  one checkpoint: 155,000 fragmented objects take about 23 s in memory,
  and a pilot drive's conversion to format 4 took about 2.5 minutes, so
  expect minutes per drive. A conversion cut short by a crash is simply run again at the
  next start; until it is written, the device opens as it was.
- **Upgrade every node first.** Builds without format 6 refuse a device
  that has it (`the device uses features this build doesn't have …:
  upgrade hyperstord`), so convert only once every node runs a build
  that has it, and you won't go back.
- **It is one-way.** There is no conversion back to block maps in
  memory.

## Splitting a pool's PGs

A pool's PG count doubles in place: each PG splits into itself and
a new one, with no data copied.

```sh
hsctl pool set --pool 1 --pgs 128 --wait 600
```

The map service splits a few PGs at a time, the clean ones. Each PG's
devices pause its I/O for a moment, move the objects that now belong to
the new PG to its keys, and report; once all have, clients use the new
PG. Volumes stay attached and writes go on, retried over each
pause. `hsctl pools` shows how far it has got. The new PGs start
on their parents' devices; then, whenever every PG of the pool is clean,
the map service places a few more on their own devices, and they move
under the backfill budget, until all are placed. A cache pool keeps its data
through all of it: its new PGs are copied to their devices, not started
empty, and a restart doesn't empty its devices either. A split is refused for
any count but twice the pool's, while one runs, and until the last
one's PGs have moved. A device that was down during the
split catches up when it returns.

A cache pool also waits for a node that goes down: a PG whose
copies are all on down nodes stays there for the pool's grace, 60
seconds unless set with `hsctl pool set --pool P --cache-grace
SECS` (0 to 3600; 0 doesn't wait), so a host that restarts, or comes back
from a short crash, keeps its share of the cache. Meanwhile reads of
those PGs miss (a volume reads zeros there), health warns that they are
waiting, and a write to one moves it at once to another device, empty.
A PG moved that way, or because the grace passed, moves back to the node
when it returns and starts empty there.

The map service also splits on its own: when a pool's devices
call for at least twice its PGs (about 100 per device, counting copies),
typically after devices were added, it doubles the count, one pool at a
time and only while every PG is clean. Its log names each split. To keep
a pool's count as set:

```sh
hsctl pool set --pool 1 --autoscale off
```

`hsctl pools` lists the pools with it off; `pool create` takes
`--autoscale off` too.

## Changing a pool's copies

A replicated pool's copies, and the copies a write needs, can change
while the cluster runs. Look first, then change:

```sh
hsctl pool copies --pool 3 --copies 3 --min 2 --dry-run
hsctl pool copies --pool 3 --copies 3 --min 2
```

More copies add a member to each placement group. Its other members
and its primary stay where they are, so nothing moves: the new copy
fills in the background, under the backfill budget, and the pool shows
as backfilling until it is done. I/O goes on, since `--min` is still
met. Fewer copies drop each group's last-ranked members at once, and
their devices delete those copies.

- Raise the copies before `--min`. A `--min` above the copies a
  placement group has now is refused: that group would stop taking
  writes. Going from 2/1 to 3/2 in one step is fine, since every group
  already has two.
- The pool's devices must span as many failure domains as its copies.
  With exactly as many domains as copies, every domain holds a copy of
  everything, and the pool's usable space is about its smallest
  domain's.
- A change that would take a device past `backfillfull` is refused;
  the dry run shows each device's fill after.
- Cache pools keep their copies, and an erasure-coded pool its layout.
  The `.meta` pool's copies follow the hosts by themselves.
- Through hyperstor-mgmt, it needs step-up, since fewer copies weaken
  what a write survives.

## Deduplication

A replicated pool can keep one copy of volume data that several volumes,
snapshots or clones hold alike: units of a chunk left unchanged for a
while (`--cold-after`, 24 hours by default) are matched by content
within a tenant, and the copies become references to one content object
(see [the dedup design](https://github.com/CMKL-APEX/hyperstor/blob/main/spec/34-dedup.md)).
It is off by default, and in development. Estimate first with `hsctl
dedup-estimate` ([Managing a cluster](managing.md)).

```sh
hsctl device upgrade --all --index tree    # every device of the pool at format 6 first
hsctl pool set --pool 1 --dedup on --cold-after 3600
hsctl status                               # "pool 1: dedup on, cold after 3600 s, saved 1.5 GiB ..."
hsctl pool set --pool 1 --dedup off
hsctl pool dedup undo --pool 1 --wait 3600 # give the blocks back (optional)
```

- **It needs the on-device index** on every device of the pool (format 6,
  [above](#converting-devices-to-the-on-device-index)); otherwise it is
  refused, naming the devices.
- **Devices move to format 7** as the pool's nodes first deduplicate on
  them, and builds before it can't open them. Turn it on only once every
  node and client runs a build that has it.
- **What it saved** shows in `hsctl status` and `hsctl pools` (and
  `--json`, `dedup_referenced_bytes` and `dedup_content_bytes`): the
  bytes volumes, snapshots and clones refer to less the bytes their
  content objects hold, as the pool's last sweep measured them, with
  that sweep's number. Usage and quotas still count each volume's data
  whole.
- **Off stops the passes**, each within the chunk it is reading. Data already deduplicated stays so and
  reads as before. Sweeps go on while the pool holds content objects,
  freeing what no volume refers to any more, at the pool's
  `--dedup-rate`, which it keeps when dedup goes off (`hsctl status`:
  "pool 1: dedup off, sweeps at 1 MiB/s a device"). Set another with
  `hsctl pool set --pool 1 --dedup off --dedup-rate 1`; this works even
  while the pool's storage nodes are down, so the rate holds from the
  moment they start. Turned on again, the pool keeps the rate unless
  given another.
- **`hsctl pool dedup undo --pool P`** gives a pool's deduplicated data
  back blocks of its own, as an operation (`hsctl op watch`, `--wait`),
  refused while dedup is on. It rewrites at up to 64 MiB/s per device;
  `--rate MIB` (1 to 1024) caps instead what the whole pool writes for
  it, every copy counted: on a 3-copy pool, `--rate 3` rewrites about
  1 MiB/s in all, shared by the devices. Use it on shared or capped
  disks. The pool's content objects go at its next two sweeps after it
  is done.
  The pool grows by what dedup saved: once it is nearfull the undo
  stops, failed, saying how much is left. Free space or add devices,
  then run it again; it goes on from there. It can be cancelled
  (`hsctl op cancel`): the devices stop within a few seconds. While
  the map service has no stable leader, nothing is rewritten, and a
  new leader waits 30 s before it carries an undo on.
- **Sweeps** find content that nothing refers to and free it, two
  sweeps after its last reference goes. The map service starts one a
  day for each pool with dedup on, or with dedup off while it still
  holds content objects. Each device writes their marks and frees at
  the pool's `--dedup-rate`, every copy counted. `hsctl pool dedup
  sweep --pool 1` starts the next one now, for instance to see the
  savings after a change or to free space sooner after an undo; space
  comes back after two.
- **Passes read each chunk once when it turns cold**, at up to 64 MiB/s
  per device (`--dedup-rate MIB`, 1 to 1024). Passes, sweeps and undo
  run slower than their rate while the device's I/O is slow (its small
  reads or commits taking over four times their usual), never below 1
  MiB/s, and back at it once the device is quick again. An unchanged chunk is read again only
  once a day (`--dedup-every HOURS`), to find copies written since. A
  pass checks whether a chunk changed only when it would be cold, so a
  chunk written after a pass first saw it turns cold up to twice
  `--cold-after` after that write, and one written after a pass read it
  waits for the next round. A
  chunk whose content a later copy matches is read again at once, so
  both become references. Change them on a pool with dedup on with
  `hsctl pool set --pool 1 --dedup on --dedup-rate 32`: the settings not
  given stay.
- **How far the passes are** shows in `hsctl pools` and `hsctl status`
  (and `--json`, `dedup_backlog_bytes`): `dedup catching up: 1.2 TiB to
  read, about 5 h 20 min left at 64.0 MiB/s, since 2027-01-02 08:00:00`, or
  `dedup caught up`. It counts the cold chunks not read within the
  round, holes included; data still waiting for `--cold-after` isn't
  counted, so a pool just turned on, or whose nodes restarted, may say
  it caught up and then find more. The time left is that of the slowest
  device at the rate it read lately: an estimate. Each device looks
  again at least every 10 minutes. Nothing is shown while a node that leads
  placement groups of the pool hasn't reported, as in the first minutes
  of a start, or runs an earlier build.
- **A restart starts the cold-after wait again.** A storage node keeps
  the wait in memory, so after it restarts, a volume's current data is
  deduplicated only once it has gone unwritten for `--cold-after` from
  then, however old it is. An upgrade restarts every node. Where nodes
  restart about daily, set `--cold-after` well below that. Data already
  deduplicated stays so.
- **In the web UI**, the **Pools** page's *Dedup* column shows each
  pool's dedup (on or off; while on, its cold-after, round and rate;
  while off, the rate its sweeps keep, if not the default) and what it
  saved at the last sweep, or *not measured yet* before one did.
  Storage administrators change it with a pool's **Dedup** button: on
  or off, the cold-after in seconds, the round in hours (1 to 720) and
  the rate in MiB/s (1 to 1024), each with its `hsctl` command. With
  dedup off, the dialog sets the sweep rate alone. **Undo dedup** starts
  the undo once the pool's name is typed, at the rate given (MiB/s for
  the whole pool, as `--rate`) or, left empty, at 64 MiB/s a device; it
  is greyed out while dedup is on. **Sweep now** starts the pool's next
  sweep; it is greyed out for a pool with dedup off that holds no
  content objects. The undo shows on the **Operations**
  page, where it can be cancelled. That page also has a *Dedup
  catch-up* line for each pool whose passes have data left to read;
  passes aren't operations, as they go on while dedup is on.

## Deleting a pool

A pool is deleted once it holds nothing: no volume, no snapshot, and
nothing in the trash. List what it holds, delete and purge
that, then delete it:

```sh
hsctl pool delete --pool 3 --dry-run
hsctl pool delete --pool 3
```

It leaves the map at once, and clients using it get `not_found`. Its
id is never given to another pool. Each device deletes the pool's data
about a minute later; a device that was down does when it returns.
Through `hyperstor-mgmt` it needs a fresh login (step-up).

To delete a pool with what it holds, list it first, then force:

```sh
hsctl pool delete --pool 3 --dry-run
hsctl pool delete --pool 3 --force --wait 600
```

An operation moves each volume to the trash, preempting a client that
has it attached, and purges it with its snapshots, each audited; then
it deletes the pool. Nothing of it can be restored.
