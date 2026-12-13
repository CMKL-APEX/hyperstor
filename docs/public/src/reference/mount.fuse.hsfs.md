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
hexadecimal digits, with or without `fs-` before them). It returns once
the mount serves, and serves it in the background until it is unmounted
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
| `ro`, `rw` | `rw` | Read-only: writes are refused (`EROFS`) |
| `depth=N` | 2 | Requests each CPU's queue holds at once (1–64) |

`defaults`, `auto`, `noauto`, `_netdev`, `nofail`, `x-*`, `comment=`,
the access-time options, `suid`, `dev`, `exec`, `async` and `sync` are
accepted and ignored. Every mount is `nosuid` and `nodev`.

```sh
hsfs mount acme/ml/home /home/shared
mount -t fuse.hsfs fs-0f3c… /mnt/scratch -o ro
# /etc/fstab
fs-0f3c…  /home/shared  fuse.hsfs  _netdev  0  0
```

> **Not yet:** a file changed on one host is seen on another once the
> attributes cached there expire, within a second, not yet as soon as
> it is closed and opened again. Writes reach the storage nodes at a
> `close`, `fsync` or `flush`, or once 1 MiB has gathered.
