# hyperstor-ublk

Serves a volume as a Linux block device, `/dev/ublkbN`, through the
kernel's ublk driver: for testing, `mkfs` and `mount`, and fio. Runs as
root, with the `ublk_drv` module loaded (`modprobe ublk_drv`; Linux 6.0
or later, tested on 6.8).

```text
usage: hyperstor-ublk attach --meta ADDR[,ADDR...] --id ID [--take-over] [--preempt] [--depth N] [--hold-outage SECS] [--host NAME] [--identity DIR] | delete --dev N
```

| Command | Does |
|---|---|
| `attach` | Takes volume `--id`'s read-write lease, serves it as `/dev/ublkbN` and prints that name; on SIGINT or SIGTERM, removes the device and gives the lease up |
| `delete` | Removes device `--dev` left behind by an `attach` that was killed |

| Option | Default | Meaning |
|---|---|---|
| `--meta ADDR[,ADDR...]` | | The map service's members (its `--listen` addresses) |
| `--id ID` | | The volume (32 hexadecimal digits, as `hsctl volumes` shows) |
| `--take-over` | off | The volume's holder died or is cut off: wait until its lease runs out (up to 4 s), then blocklist it and take the lease |
| `--preempt` | off | Take the volume from a holder that is still running: blocklist it first, so its writes are refused |
| `--depth N` | 64 | Requests the device takes at once (1–4096) |
| `--hold-outage SECS` | 300 | How long a read or write the cluster can't serve now (no primary for its PG, storage nodes or the map service unreachable) is held and tried again every second, before it fails with `EIO` (0–86400; 0 fails it at once). A process waiting on the device sleeps uninterruptibly meanwhile, so the default is shorter than `hyperstor-vhost`'s hour |
| `--host NAME` | its hostname | The name it gives storage nodes, by which a host is bound to realms (`hsctl realm host`) |
| `--identity DIR` | none | The host's identity on the storage network: `host.crt` and `host.key` in `DIR` (a host joined with `hyperstor-install --role vhost --join`), else `node.crt` or `api.crt` (a storage or map service host), with `root.crt`. With it, each connection to a storage node or the map service starts TLS where the cluster's mode allows. `hyperstor-install` sets it where the host has an identity |
| `--dev N` | | `delete`: the device's number, as in `/dev/ublkbN` |

A full cluster answers `ENOSPC` at once, and a lost lease, a fence or a
bad checksum answer `EIO` at once: only an outage is held.

Without `--take-over` or `--preempt`, `attach` is refused while another
client has the volume attached. A volume can't be deleted while it is
attached, unless with `hsctl delete-volume --force`.

```sh
id=$(hsctl create-volume --size 10G --name scratch | awk '{print $2}')
sudo hyperstor-ublk attach --meta 192.0.2.10:8849 --id "$id" &
sudo mkfs.ext4 /dev/ublkb0 && sudo mount /dev/ublkb0 /mnt
```

The device has 4 KiB blocks and no volatile write cache: a write is
answered once every copy has it. It grows when the volume is expanded,
within a second, on Linux 6.16 and later; on older kernels it keeps the
size the volume had when it was attached until the next `attach`.
