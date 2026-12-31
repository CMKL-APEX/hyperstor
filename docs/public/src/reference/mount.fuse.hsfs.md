# mount.fuse.hsfs

Mounts an hsfs filesystem through FUSE over io_uring. The installer puts
it at `/sbin/mount.fuse.hsfs`, a link to `/usr/local/bin/hyperstor-fuse`,
so `mount -t fuse.hsfs` and `/etc/fstab` lines run it. `hsfs mount`
runs it too, and finds the filesystem by its name. Run with no
arguments, it prints the usage line, on standard error, with status 2.

```text
usage: mount.fuse.hsfs FILESYSTEM MOUNTPOINT [-o OPTIONS] [-f]
```

`FILESYSTEM` is the filesystem's id, as `hsfs list` shows it (32
hexadecimal digits, with or without `fs-` before them). With
`@SNAPSHOT` after it, one of its snapshots is mounted instead, read
only (`rw` is refused): the files as they were when it was taken. Once
the snapshot is deleted, its mount answers `ESTALE`. When the
filesystem is rolled back (`hsfs rollback`), a mount stays: it pauses
until the rollback ends, then shows the tree as it was; files held open
read the snapshot's data, and those it removed answer `ESTALE`. Mounts
made before Hyperstor's protocol 22 are remounted after upgrading. A
clone (`hsfs clone`) mounts as any filesystem, once its metadata is
copied: until then, mounting it answers `EAGAIN`. It
returns once the mount serves, and serves it in the background until it is unmounted
(`umount MOUNTPOINT`); `-f` serves in the foreground.

**Needs:**

- Root. Every mount is for every user of the host (`allow_other`), and
  the metadata server checks each call's permissions with the caller's
  user and groups, so files and directories are reached as their
  modes and owners allow.
- FUSE over io_uring, in Linux 6.14 and later. The installer turns it on
  at every boot (`/etc/modprobe.d/hyperstor-fuse.conf`) and at once;
  `mount.fuse.hsfs` turns it on if it is off. A kernel without it mounts
  no hsfs.
- A metadata server in the cluster (`hyperstor-install --fsmeta`, or a
  host joined with an `fsmeta` token).

Options (`-o`, separated by commas), after those of
`/etc/hyperstor/hsfs.conf`, which the installer writes with the map
service's addresses and the host's certificates:

| Option | Default | Meaning |
|---|---|---|
| `meta=ADDR[+ADDR...]` | `hsfs.conf`'s | The map service's members |
| `identity=DIR` | `hsfs.conf`'s | The host's certificate there, for clusters whose data path authenticates |
| `host=NAME` | the hostname | The host's name, as realms bind hosts |
| `idmap=passthrough` | | The host is the tenant's own, and its users' ids are kept as they are: for a filesystem with `idmap=required`, which refuses a mount that doesn't say. A host whose root is a user's shouldn't mount one |
| `ro`, `rw` | `rw` | Read-only: writes are refused (`EROFS`) |
| `depth=N` | 2 | Requests each CPU's queue holds at once (1–64) |
| `retry=SECONDS` | 60 | How long to keep trying while the map service or a metadata server can't be reached, as at boot, while they start (0–3600; `0` tries once). A refusal, such as no such filesystem, fails at once |

`defaults`, `auto`, `noauto`, `_netdev`, `nofail`, `x-*`, `comment=`,
the access-time options, `suid`, `dev`, `exec`, `async` and `sync` are
accepted and ignored. Every mount is `nosuid` and `nodev`.

```sh
hsfs mount acme/ml/home /home/shared
mount -t fuse.hsfs fs-0f3c… /mnt/scratch -o ro
# /etc/fstab
fs-0f3c…  /home/shared  fuse.hsfs  _netdev,nofail  0  0
```

**At boot.** `_netdev` has systemd mount the line after the network is
up (it is wanted by `remote-fs.target`), but not after Hyperstor's own
services: on a host that runs the map service or the metadata server,
the helper may start before they serve. It keeps trying for `retry=`
seconds, so the line still mounts. `nofail` lets the host boot when the
cluster can't be reached for longer. Checked on Ubuntu 26.04,
Fedora 45, and Debian 13 with its backports kernel. Debian 13's own
kernel, 6.12, has no FUSE over io_uring, so its mounts are refused:
install the kernel from `trixie-backports`
(`apt install -t trixie-backports linux-image-cloud-amd64`, or
`linux-image-amd64`) and reboot.

**What other hosts see.** Writes go to the storage nodes as they are
made. The file's size and modification time are committed at `close`,
`fsync`, or at most 5 seconds after a write not yet committed, while the
file stays open. A file closed on one host is seen whole by an open on
another that follows the close (close-to-open). Between opens, a host
keeps a file's data in its page cache for as long as nothing has been
committed to the file since, and its attributes and names for up to a
second.

**fallocate.** Punching a hole (`fallocate --punch-hole`) frees the
range on the storage nodes; it reads as zeros on every host after. A
zeroed range (`--zero-range`) is a punched hole that may grow the file.
Plain `fallocate` and `posix_fallocate` only set the size: hsfs keeps no
space for a file ahead of its writes, so a later write can still fail
with `ENOSPC`. Collapsing and inserting ranges are refused
(`EOPNOTSUPP`), as is punching a hole while any storage node is of a
release from before punched holes.

**Locks.** `flock` and `fcntl` locks hold across hosts and VMs, as
they do within one host: the metadata servers keep them. They don't
see each other, as on Linux. A process waiting for a lock another host
holds notices its release within half a second; one waiting on a lock
held on the same mount, at once. A signal ends the wait. A process's
close of a file lets go of its `fcntl` locks of it; a host that stops
answering loses its locks once its session expires, and is fenced
first. There is no deadlock detection: two processes waiting for each
other's locks wait until one is interrupted.
