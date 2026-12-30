---
name: hyperstor-admin
description: Install, operate, diagnose and upgrade a Hyperstor cluster with hsctl, hsfs and hyperstor-install. Use when asked about cluster health, degraded or inactive placement groups, a failed or full device, adding or removing hosts, devices, pools or map service members, drains, upgrades, dedup, tenants, S3 keys, certificates, backups, or why Hyperstor I/O is slow or stopped. Not for writing programs that store data (hyperstor-user) or changing Hyperstor's code (hyperstor-dev).
---

# Running a Hyperstor cluster

A mistake here can lose data for every tenant. Look first, change one
thing at a time, and check health after each change.

## Rules

1. **Start read-only.** `hsctl status`, then the commands under *Look*.
2. **Ask before any change,** naming the cluster, the exact command and
   what it affects. Permission for one change isn't permission for the next.
3. **Name the cluster you are on:** `hsctl status` prints its id. A
   development host may also be part of a live cluster.
4. **One host at a time.** Go on only when `hsctl status --wait 300`
   exits 0. Never take a second host or device out while PGs are
   degraded or backfilling, unless that is the repair.
5. **Never print secrets:** tokens, S3 secrets, keys, claim codes. Tell
   the operator where to read them.
6. **Take options from the installed build,** not memory: `hsctl help
   COMMAND`, and the docs at the installed release's tag.

These can't be undone, or can lose data. Read the page and get an
explicit yes first:

| Command | Why |
|---|---|
| `hsctl pg promote` | Gives up writes that only the lost copies had |
| `hsctl trash purge`, `hsctl pool delete`, `hsfs snapshot-destroy` | The data is gone |
| `hyperstor-install format-device --force-format` | Wipes what the disk holds |
| `hsctl device upgrade`, `hsctl pool set --dedup on` | One-way: older builds can't open the device |
| `hsctl rollback-volume`, `hsfs rollback` | Drops what was written since the snapshot |
| `hsctl member remove --force` | May leave the map service unable to survive a failure |
| `hsctl delete-volume --force` | Cuts off whoever has the volume attached |

## Reaching the cluster

- On a map service host, as root or in the group `hyperstor-admin`:
  `hsctl status`. `permission_denied` on the socket means neither.
- As a person, from anywhere: `hsctl --mgmt https://HOST:8852
  --token-file FILE status`. Roles limit what it may do;
  `(reauth_required)` means the web UI, after a fresh login.
- `--json` for scripts. `status` exits 1 on any warning, though its
  output is complete.

## Look

| Question | Command |
|---|---|
| Is it healthy, and if not, why? | `hsctl status` |
| Which device or node? | `hsctl nodes`, `hsctl perf`, `hsctl advise` |
| Which PGs? | `hsctl pg-grid --pool P`, `hsctl pgs --pool P` |
| What is using space? | `hsctl pools`, `hsctl space`, `hsctl trash list` |
| What is running? | `hsctl op list` |
| Who changed what? | `hsctl audit list --since 1d` |
| Is the map service sound? | `hsctl member list` |
| Has data been checked? | `hsctl scrub status` |
| What does a node say? | `journalctl -u hyperstord@N`, `-u hyperstor-meta` |

`warn`: data is still writable, with less protection. `error`: writes to
some PGs stopped, or a device is full.

## Diagnose

1. Read the reasons in `hsctl status`; they name the node, device or pool.
2. Look the text up in `troubleshooting.md`, which lists symptoms by
   their exact message, then `failures.md` for what the cluster does by
   itself.
3. Check whether it is already repairing. A node that is down keeps its
   place for ten minutes by default, so a reboot moves no data:
   `degraded` with nothing copied is expected until then.
4. Say what you found, what the cluster will do alone, and the smallest
   change that helps.

| Symptom | Look at first |
|---|---|
| All I/O stopped | `hsctl member list` (is there a leader?), then PGs below the pool's minimum |
| A node flaps | `reactor held` and slow commits in its log; the host's load and disks |
| Writes refused, `NoSpace` or `pool_full` | `hsctl nodes` for the full device, then the trash and old snapshots. Raising `full-ratios` only buys time |
| PGs stay degraded | A device past `backfillfull` takes no backfill |
| VM disks turned read-only | A full device, or an outage longer than `--hold-outage` |

## Common changes

```sh
hsctl drain --node N --dry-run      # what would move
hsctl drain --node N --wait 3600    # before servicing a host
hsctl in --node N                   # after it
hsctl map backup --out FILE         # before an upgrade or a risky change
hsctl op watch --id ID              # follow a long operation
```

**Upgrades.** Follow `upgrading.md` at the tag you are going to, the
section for the release you come from. In short: map backup, copy every
binary the build makes, storage-only hosts first, the map service's
leader last. Turn no new feature on until every host runs the release.

## Where to read

`docs/public/src/` in https://github.com/CMKL-APEX/hyperstor:

| Page | For |
|---|---|
| `admin-guide/installation.md` | Requirements, trial cluster, joining hosts, VMs, S3, realms, glidex |
| `admin-guide/managing.md` | Health, logins, volumes, datasets and hsfs, tenants, TLS, metrics |
| `admin-guide/pools-and-devices.md` | Devices in and out, classes, copies, dedup, full devices |
| `admin-guide/failures.md`, `admin-guide/troubleshooting.md` | What happens when things fail; symptoms and fixes |
| `admin-guide/map-service.md` | Members, backups, recovering a lost majority |
| `admin-guide/planning.md`, `admin-guide/upgrading.md` | Sizing and networks; upgrades and going back |
| `reference/hsctl.md`, `reference/hyperstor-install.md` | Every option |

Hyperstor is an early implementation, not for production data; hsfs,
dedup and RDMA are new. `status.md` says what is built.
