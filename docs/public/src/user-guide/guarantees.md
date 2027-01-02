# Data guarantees and errors

## What a successful write means

When `write` returns `Ok`, every copy of the data that the pool's PGs
currently use has written it to its device and flushed it. Normally that
is `size` copies; while a node is down, it can be as few as the pool's
`min`. A write that returned `Ok` survives a crash or power loss of any
node holding a copy, and the failure of all but one of its copies.

A write that returns an error may have reached some copies and not
others. Write the same data again: writes to a range are idempotent.

## Order and concurrency

- A read that starts after a write returned sees that write.
- Two writes in flight at the same time to overlapping ranges land in an
  order you can't choose. Wait for one before starting the other if the
  order matters.
- A write that spans several chunks is not atomic across them: after a
  failure, some chunks may have the new data and others the old.

## Integrity

Every 4 KiB block carries a CRC32C checksum from the client to the
device and back: a volume's client takes it, and for S3 objects the
gateway does, as it cuts each object into chunks. Every copy checks it
on arrival and stores it as it came. A block that doesn't match its
checksum is never returned as data. When the primary's copy is damaged, the primary reads
another copy, repairs its own and returns the good data. If no copy is
good, the read fails (`Server` with code `Checksum`); `Checksum` on its
own means the data was damaged on the way to the client.

A read that waits too long for a slow device (2 s by default) is served
from another copy instead; if none answers, the client retries it as it
does `Unavailable`.

## Full devices

A device past its `full` threshold (95 % by default, set by the
administrator) refuses writes that would take more of its space: writes
to blocks never written, and new objects. They fail with `Server` and
code `NoSpace`, which the client does not retry. Overwrites of written
blocks, deletes and snapshot deletes still work, so space can always be
freed. A pool is full while any device it uses is, and the cluster API
then refuses new volumes, clones and snapshots in it; the client
library's own calls don't check this.

`hyperstor-ublk` passes `NoSpace` to its block device as `ENOSPC`.
`hyperstor-vhost` holds the write instead and tries it again every second
for up to 5 minutes (its `--hold-full`), so the VM sees no error if space is
freed in time; after that the guest gets an I/O error. See
[Full devices](../admin-guide/pools-and-devices.md#full-devices).

## Volumes and leases

A volume attached through `attach`, `take_over` or `preempt` has one
writer at a time. After a take-over or preemption, the old holder is
refused by every storage node, so no write of its lands after the new
holder's first write. A write that failed with `LeaseLost` may have
landed or not.

## Snapshots

A snapshot holds every write acknowledged before it was cut, and none
issued after. A write in flight while it is cut is in it or not, as
after a power cut. A consistency group gives the same guarantee across
all its volumes at one instant. Writes to a clone never change its
snapshot, and writes to the volume never change its snapshots.

## Errors

The client already retries what is worth retrying, refreshing its map
between attempts:

- Before splitting volume I/O, a client missing the pool in its map
  refreshes the map once before returning `NoPool`. This lets it use
  pools created after it connected.
- A PG that can't serve yet: too few copies reachable (`Unavailable`),
  a primary that moved, or a map the node has and the client hasn't
  yet. These happen while a PG splits or a failed node is replaced, and
  the client keeps trying for 30 s from the first attempt.
- A PG with no reachable primary, or a dropped connection: the client
  gives up after 20 attempts, about two seconds.

A node failure takes a few seconds to detect (see the administrator's
[failures](../admin-guide/failures.md) page), so a program should be
ready to retry an `Exhausted` error itself.

The errors your program sees:

| Error | Meaning | What to do |
|---|---|---|
| `Unaligned` | Offset or length is not a multiple of 4096 | Fix the request |
| `NoPool(p)` | Pool `p` is not in the map | Check the pool number with the administrator |
| `NoPrimary(pool, pg)` | The map has no such PG | Check the pool's configuration with the administrator |
| `Checksum` | Data was corrupted on the way to the client | Retry the read; report it if it persists |
| `NoVolume(id)`, `VolumeExists(id)` | No volume has that id; one already does | Check the id |
| `Shrink { .. }`, `BadVolume(..)` | A smaller size, or a size or name that isn't allowed | Fix the request |
| `LeaseHeld { holder, delegates, remaining_ms, label }` | Another lease holds the volume; `label` says whose | Wait, or `take_over` if its holder is gone |
| `LeaseLost(id)` | This handle's lease was taken over, or this client was blocklisted | Stop using the handle; attach again if that's right |
| `Server { code: Fenced, .. }` | This handle's lease was blocklisted by a take-over or preemption; the handle is now lost | As `LeaseLost` |
| `VolumeAttached(id)` | A delete or rollback of an attached volume | Detach it first, or force the delete |
| `NoSnapshot(epoch)` | The volume has no snapshot at that epoch | Check `volume(id)`'s snapshots |
| `SnapshotInUse(epoch)` | A clone or a rollback still reads from that snapshot | Flatten or delete the clone first |
| `Refused(why)` | The cluster refused a volume or snapshot operation, for example an unknown group, or a purge of something not in the trash | Read `why` |
| `Server { code: NoSpace, .. }` | A device the write needs is past `full` | Free space (delete volumes or snapshots, purge the trash) or ask the administrator for more; overwrites still work |
| `Server { code, .. }` | The storage node refused the request, for example `Io`, `Checksum` when no copy is good, or `Busy` when a snapshot couldn't pause the volume's writer in time | Depends on the code; report `Io` and `Checksum` to the administrator |
| `Exhausted(n, why)` | The client retried `n` times without success, for example while a failed node is being detected | Retry after a few seconds; `why` is the last error |
| `Rpc(..)` | A connection or protocol error the client did not retry, for example while fetching the map | Check that the map service is up and reachable, and that client and cluster run the same version |
