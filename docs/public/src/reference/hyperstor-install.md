# hyperstor-install

Checks a host and installs Hyperstor on it. See
[Installation](../admin-guide/installation.md).

```text
usage: hyperstor-install check|install|uninstall|root-backup|root-restore|format-device|convert-device [--all-in-one] [--cluster FILE] [--join API] [--token-file F] [--token T] [--address IP] [--reactors N] [--rack R] [--role R] [--node N] [--map ADDR] [--members LIST] [--member-id N] [--raft-port P] [--force] [--nodes N] [--size-gib G] [--data-dir DIR] [--api-port P] [--map-port P] [--node-port P] [--admin-port P] [--mgmt-port P] [--root DIR] [--no-start] [--json] [--out FILE] [--in FILE] [--passphrase-file F] [--remove-key] [--ui DIR] [--libblkid-deb DIR] [--mgmt-listen all|loopback] [--endpoints auto|off] [--client-networks auto|none|NAME,...] [--web-tls DIR] [--mgmt-hosts NAME,...] [--mgmt-proxy-ca FILE] [--mgmt-trusted-proxies CIDR,...] [--mgmt-proxy-only on|off] [--tailscale-cert] [--no-tailscale-cert] [--vhost] [--no-vhost] [--vhost-user NAME]... [--vhost-cpus auto|LIST] [--vhost-metrics off|IP:PORT] [--index-cache-mib auto|N] [--api-addresses IP,...] [--api IP:PORT,...] [--s3] [--no-s3] [--s3-port P] [--s3-tls DIR] [--s3-realm NAME] [--s3-domain NAME] [--fsmeta] [--no-fsmeta] [--fsmeta-port P] [--device PATH]... [--device-address IP:PORT] [--remove-device ID]... [--path P] [--id D] [--force-format] [--index runs|tree]
```

| Command | Does |
|---|---|
| `check` | Runs the host checks and changes nothing |
| `install` | Installs, or brings an installation up to date: only what differs is changed |
| `uninstall` | Stops and removes the services and binaries, the S3 gateway's among them; keeps `/etc/hyperstor` and the data. Detaches `hyperstor-vhost`'s volumes first |
| `root-backup` | Writes the root CA's certificate and key, and the cluster key (`cluster.key`, which encrypts the secrets the map service keeps), to `--out`, encrypted with the passphrase, checks that it opens, and records the backup; with `--remove-key`, then removes the root's key from this host |
| `root-restore` | Puts the root CA, and the cluster key if the backup holds one, from the backup `--in` back into `/etc/hyperstor/pki`, only onto its own cluster, and not onto a host with another cluster key |
| `format-device` | Formats the block device `--path` (by its `/dev/disk/by-id/` name) as device `--id` for `hyperstord`, which formats only files. It refuses a device that holds anything it recognises (a partition table, LVM, Ceph BlueStore, md RAID, LUKS, a filesystem, swap, or a hyperstor device already), naming it; `--force-format` zeroes the device's first and last 128 KiB and formats it anyway. The cluster's id comes from the installed cluster file, or the node records it at its first start |
| `convert-device` | Moves the formatted device `--path`'s block maps and object metadata into the on-device index (`--index tree`), while its storage node is stopped: refused while a process has the device open. Older builds refuse the device from then on. Each part of the device switches at once when its conversion is written, so one cut short by a crash or power loss is simply run again. A device from before v0.0.8 is converted to v0.0.8's format first |

| Option | Default | Meaning |
|---|---|---|
| `--all-in-one` | off | A trial cluster on this host: the map service and several storage nodes on files |
| `--cluster FILE` | | Install this host's part of the cluster the [cluster file](cluster-file.md) describes; give every host the same file. Needed the first time; later runs use the installed copy |
| `--join API` | | Join this host to a running cluster through its cluster API (`IP:PORT`) with a token (see [Joining hosts](../admin-guide/installation.md#joining-hosts-with-tokens)): with `--role storage`, as a new storage node; with `--role meta`, as a map service member listed in `--members`; with `--role both --node N`, as that member, also running node N of the cluster file it gets; with `--role s3`, as a host that only runs an S3 gateway, with an `s3` token; with `--role vhost`, as a host that only runs VMs, with a `host` token named as the host (it gets the host's certificate and the map service's addresses, so `--map` isn't needed). Later runs need no token |
| `--token-file F` | | The join token, from `hsctl token create`, read from a file. Also `--token T` or `$HYPERSTOR_JOIN_TOKEN`; the token is never saved |
| `--token T` | | The join token itself (it shows in the process list: prefer `--token-file`) |
| `--address IP` | | A joining storage host: the IP its reactors listen on, on the storage network; the metrics port is on it too. A joining gateway: the IP clients reach it at, which its certificate names |
| `--reactors N` | 1 | A joining storage host: how many reactors, each on its own device file and port (`--node-port` + i) |
| `--rack R` | 0 | A joining storage host: its rack, the failure domain pools may spread copies across |
| `--role R` | | With `--cluster`: `meta` (the map service, its API and the CAs), `storage` (one storage node), or `both`. With `--join`: `storage`, `meta`, `both`, `s3` (an S3 gateway alone) or `fsmeta` (an hsfs metadata server alone, from an `fsmeta` token, with `--address`). `vhost`: a host that only runs VMs, with [`hyperstor-vhost`](hyperstor-vhost.md) for the map service at `--map`. On an installed host, another role changes it: `both` on a storage host that joined with a token makes it a map service member too (with a `meta` token), `storage` on a member host that also runs a node makes it storage only (see [the map service](../admin-guide/map-service.md#making-a-storage-host-a-member-and-a-member-storage-only)) |
| `--node N` | | With a `storage` or `both` role: which node of the cluster file this host runs. It gets one reactor per address the file lists for it, each on a file in the data directory |
| `--map ADDR` | | With `--cluster`: `IP:PORT` where the map service listens; the storage nodes connect there. Not needed with `--members`. With `--role vhost`: the map service's members, separated by commas |
| `--members LIST` | | With `--cluster`, for a map service of several members: every member as `N=RAFT_ADDR/MAP_ADDR`, separated by commas, the same on every host (see [the map service](../admin-guide/map-service.md#several-members)). Storage nodes connect to all of them |
| `--member-id N` | | With `--members` and a `meta` or `both` role: which member this host runs |
| `--nodes N` | 3 | All-in-one: storage nodes (1 to 16). The pool keeps `min(N, 3)` copies |
| `--size-gib G` | 4 | Size of each storage node's device file, in GiB (sparse) |
| `--data-dir DIR` | `/var/lib/hyperstor` | Where the device files go |
| `--api-port P` | 8850 | The cluster API: all-in-one on `127.0.0.1`; otherwise on the map service's own address, where joining hosts reach it |
| `--map-port P` | 8849 | The map service, on `127.0.0.1` |
| `--node-port P` | 9100 | All-in-one: storage node `n` listens on `P + n`, on `127.0.0.1`. A joining storage host: its reactors listen on `P`, `P + 1`, … on `--address` |
| `--admin-port P` | 8853 | Metrics port: all-in-one, node `n` on `127.0.0.1:P + n`; with `--cluster`, the node on its first address's IP, port P |
| `--mgmt-port P` | 8852 | The dashboard (`hyperstor-mgmt`), on `127.0.0.1`, on the map service's host |
| `--root DIR` | `/` | Write every file under DIR instead (for packaging and tests); no users or services are touched |
| `--no-start` | off | Install the files but don't enable or start the services |
| `--json` | off | `check`: print the results as one JSON object instead of lines, for provisioning tools: the worst level, then each check's `name`, `level` and `detail` (see [Host checks for tools](../admin-guide/installation.md#host-checks-for-tools)). The exit status is the same |
| `--out FILE` | | `root-backup`: the backup to write (created mode 0600; an existing file is never overwritten) |
| `--in FILE` | | `root-restore`: the backup to read |
| `--passphrase-file F` | | `root-backup`, `root-restore`: the passphrase, at least 12 characters, from a file; or `$HYPERSTOR_BACKUP_PASSPHRASE`. Never on the command line |
| `--ui DIR` | `hyperstor-ui` beside the installer | Where the map service runs: install the [web UI](hyperstor-mgmt.md)'s built files from `DIR` (`crates/hyperstor-mgmt/ui/dist` after `bun run build`) to `/usr/local/share/hyperstor/ui`, replacing what was there, and have `hyperstor-mgmt` serve them. Without it and without `hyperstor-ui`, an installed UI stays; with none, the built-in dashboard is served. Not saved |
| `--libblkid-deb DIR` | | `install`, on Ubuntu: install the [libblkid that knows Hyperstor's devices](../admin-guide/installation.md#other-tools-and-hyperstors-devices) from `DIR`, the file `libblkid1_VERSION+hyperstor1_ARCH.deb` for the host's own libblkid1 version (built by `scripts/build-libblkid-deb.sh`). Checked before anything changes: without the matching file, the install stops. The package isn't installed: its library is, as a copy in `/usr/local/lib/<triplet>/`, so apt and Ubuntu's packages stay as they are. It restarts `systemd-udevd`, which probes disks with the library it loaded at start, and has it probe the host's devices again: then `lsblk`, `blkid`, `wipefs` and `mkfs` name them `hyperstor`. Opt-in, and not saved: an apt hook removes the copy when Ubuntu's next util-linux update changes libblkid1, and `check` then warns. A package an earlier installer put in place is replaced by Ubuntu's |
| `--mgmt-listen all\|loopback` | `all` | Where the map service's host serves `hyperstor-mgmt`: every address over HTTPS (`all`), or `127.0.0.1` over plain HTTP, for an SSH tunnel (`loopback`). Saved |
| `--endpoints auto\|off` | `auto` | A joined storage host, when the cluster has data networks (see [Several networks](../admin-guide/planning.md#several-networks)): on every run, propose each device's endpoints from the host's ports, the two closest to the device on each data network, register them with the map service (the node's certificate may set only its own devices'), and have the node listen on them. `off` leaves the map's endpoints as they are, for endpoints set by hand with `hsctl device endpoints`, and has the node listen on those. A map service host proposes none: its nodes listen on the endpoints the map has for their devices. Saved |
| `--client-networks auto\|none\|NAME,...` | `auto` | The data networks this host's `hyperstor-vhost`, `hyperstor-s3` and `hsctl`'s volume commands (the `networks` line of `hsctl.conf`) reach storage nodes on, in order: `auto`, those this host's storage nodes use; `none`, devices' addresses; or the names given (a host without storage nodes names them). Saved |
| `--web-tls DIR` | the cluster CA's | mgmt's web certificate: `DIR/web.crt` and `DIR/web.key`, yours (an ACME client's, say), re-read when they change. `--web-tls ""` goes back to the cluster CA's. Saved |
| `--mgmt-hosts NAME,...` | none | More names people reach mgmt by, such as a proxy's public name; the names on `--web-tls`'s certificate need none. `""` clears them. Saved |
| `--mgmt-proxy-ca FILE` | none | mgmt takes a client certificate from this CA as a proxy's (Cloudflare's Authenticated Origin Pulls, or your proxies'); see [Behind a proxy](hyperstor-mgmt.md#behind-a-proxy). Saved |
| `--mgmt-trusted-proxies CIDR,...` | none | Proxies by address (`127.0.0.1,::1` for a tunnel on the host); from them mgmt reads the person's address. Saved |
| `--mgmt-proxy-only on\|off` | `off` | `on`: mgmt serves only proxies and loopback. Saved |
| `--tailscale-cert` | off | Also serve the node's Tailscale certificate for its `ts.net` names: grants the `hyperstor` user `TS_PERMIT_CERT_UID` in a `tailscaled` drop-in and restarts `tailscaled` (the tailnet drops for a few seconds). Refused, changing nothing, when `tailscaled` already grants it to someone else (glidex-ui, say). Saved |
| `--no-tailscale-cert` | | Turn it off again: removes that drop-in |
| `--remove-key` | off | `root-backup`: once the backup opens, remove the root's key from this host, keeping the root offline |
| `--vhost` | off | Also run [`hyperstor-vhost`](hyperstor-vhost.md) here, for VMs on this host (glidex's `hyperstor` datastores): the unit `hyperstor-vhost.service`, its sockets in `/run/hyperstor/vhost`. Restarting it keeps the VMs' disks. Saved |
| `--no-vhost` | | Remove it again: its volumes are detached first |
| `--s3` | off; on for `--all-in-one` | Also run the S3 gateway, [`hyperstor-s3`](hyperstor-s3.md), here: the unit `hyperstor-s3.service`, reading access keys from the cluster API with its own `s3` certificate (`/etc/hyperstor/pki/s3.crt`). On a map service host that certificate is signed here; on a joined storage host it needs an `s3` token, given with `--s3` in a run after the host's join. The all-in-one cluster runs one and, once its map service answers, sets the `default` placement to its pool `vol`, once. Saved |
| `--no-s3` | | Remove it again |
| `--s3-port P` | 8848 | Where the gateway listens, on every address. Saved |
| `--fsmeta` | off | Also run an hsfs metadata server, [`hyperstor-fsmeta`](hyperstor-fsmeta.md), here: the unit `hyperstor-fsmeta.service`, with its own `fsmeta` certificate (`/etc/hyperstor/pki/fsmeta.crt`), with which it fetches the sealing keys and serves mounts. On a map service host that certificate is signed here, named `meta-N` after the member, and the server advertises the member's address; on a joined storage host it needs an `fsmeta` token, given with `--fsmeta` in a run after the host's join, and advertises `--address`. Saved |
| `--no-fsmeta` | | Remove it again |
| `--fsmeta-port P` | 8847 | Where the metadata server listens, on every address, and the port it advertises. Saved |
| `--s3-realm NAME` | `default` | The [realm](../admin-guide/installation.md#realms) the gateway serves; empty: `default`. Saved. On a map service host, the installer binds the gateway to it (`realm host`) once the realm exists; a gateway that joined with an `s3` token is told the command to run |
| `--s3-domain NAME[,NAME...]` | | The gateway's domains for virtual-hosted requests (`bucket.NAME`, [`hyperstor-s3 --domain`](hyperstor-s3.md)); empty: path-style only. Saved |
| `--s3-tls DIR` | | The site's certificate for the gateway, `DIR/s3.crt` (the chain) and `DIR/s3.key`, readable by the `hyperstor` user; empty: its own certificate from the cluster CA, which names this host's names and addresses. Saved |
| `--vhost-user NAME` | | A user who may use `hyperstor-vhost` (glidex's, say): attach volumes through its control socket, each volume's socket then theirs. Name every user hypervisors run as. Repeat for more; given at all, it replaces the saved list. Saved |
| `--vhost-cpus auto\|LIST` | `auto` | The CPUs `hyperstor-vhost`'s reactors run on, one reactor per CPU. `auto`: the CPUs glidex reserves for the host (`cluster.node_reserved.cpu_list` in `/etc/glidex/control-plane.json`), the first of each NUMA node; without that list, the first CPU of each node, which is what glidex reserves by default. A list (`0,16,32`) is passed as given. Saved |
| `--vhost-metrics off\|IP:PORT` | `off` | Where `hyperstor-vhost` serves its [metrics](hyperstor-vhost.md#metrics): an address of this host on the management network and a free port (8854, say; a storage host's second node uses 8854 itself). Not `0.0.0.0`: the address is given to Prometheus. Saved |
| `--index-cache-mib auto\|N` | `auto` | A storage host's devices' index cache, in MiB, passed to each node as `hyperstord --index-cache-mib`. `auto`: hyperstord sizes each device's from its data. Kept across runs, like the other settings, until set back to `auto` |
| `--api-addresses IP,...` | none | On a host that runs a map service member: more addresses its cluster API, and its map service at the map port, are served on, besides the member's own, each named in the API's certificate (renewed when the list changes). For clients on another network, such as a storage host on a segment that reaches the member only there. Kept across runs; an empty value removes them |
| `--api IP:PORT,...` | the API it joined through | On a joined storage host: the cluster API addresses its node, `hyperstor-vhost` and gateway use, such as a member's `--api-addresses` on a segment this host reaches. The first is also used for certificate renewals. While it is set, the host keeps `--map` as given instead of following the map service members' advertised addresses. Needs no token. Refused on a member (use `--api-addresses`) and on a host that hasn't joined. Kept across runs; an empty value goes back to following the members |
| `--path P` | | `format-device`: the device to format |
| `--id D` | | `format-device`: its device id (`N × 1000 + i`, as `hsctl device add` gave it) |
| `--force-format` | off | `format-device` and `--device`: format over another system's signature |
| `--index runs\|tree` | `runs` | `format-device`: `tree` keeps the device's block maps and object metadata in the on-device index, its block maps on the device instead of in memory, and reads its free space from a bitmap at start; opt-in while it is being finished. Such a device is format 6: checksums in the index's leaves and in every link between its pages; builds without format 6 refuse it. `convert-device`: `tree`, to format 6 |
| `--raft-port P` | 8851 | A storage host made a member (`--role both`): where its member talks Raft |
| `--force` | off | A role change past its refusals: an even number of voters after a promote, fewer than three after a demote. Refused, with its reason, on a run that changes no role; a first install takes any member count without it, and says when the count is even |
| `--device PATH` | | `install`: add the block device PATH (by `/dev/disk/by-id/`) to this host's node `--node N`, while the cluster runs: checked for another system's data first, registered with the map service, formatted, given to the service user by a udev rule, and kept in `install.conf`, so later runs keep it. Repeatable. Registered with the administrator's certificate on a map service host, or with the node's own on a host joined with `--join`, which may add devices only to its own node, at its own address |
| `--remove-device ID` | | `install`: drop device ID, which `hsctl device remove` has taken out of the map, from this host's node: kept in `install.conf`, so this run and later ones leave out its `--shard`, and the node is restarted without it. Refused while the map still has the device (checked with the administrator's certificate; without it, the installer says it couldn't check), and for a node's last device. The device's data is left as it is. Repeatable |
| `--device-address IP:PORT` | the node's next free port | `--device`: where the device is served (one device at a time) |

Options are saved in `/etc/hyperstor/install.conf` and reused by later
runs, so `sudo hyperstor-install install` alone updates an existing
installation; options given on the command line replace the saved ones.

The binaries are taken from the directory `hyperstor-install` itself is
in, so run it from `target/release` after `cargo build --release`.

**What `install --all-in-one` writes:**

| Path | Contents |
|---|---|
| `/usr/local/bin/` | `hyperstor-meta`, `hyperstord`, `hsctl`, `hyperstor-mgmt`, `hyperstor-authd`, and `hyperstor-install` itself; `hsfs`, a link to `hsctl` |
| `/etc/systemd/system/hyperstor-authd.socket`, `.service`; `/etc/pam.d/hyperstor`; `/etc/hyperstor/authd.json` | The PAM helper for people's logins ([hyperstor-authd](hyperstor-authd.md)), socket-activated, on the map service's host |
| `/etc/hyperstor/cluster.txt` | The [cluster file](cluster-file.md): N nodes; pool 1 (`vol`, replicated) and pool 2 (`cache`, a cache pool with one copy) |
| `/etc/hyperstor/meta.env`, `mgmt.env`, `node-N.env` | Each service's options |
| `/etc/hyperstor/prometheus-targets.json` | Every storage node's metrics address, for Prometheus (`deploy/prometheus/hyperstor.yml`) |
| `/etc/hyperstor/prometheus-vhost-targets.json` | With `--vhost-metrics`: this host's `hyperstor-vhost`, for Prometheus. On every such host, each its own |
| `/etc/hyperstor/hsctl.conf` | The API address for `hsctl` |
| `/sbin/mount.fuse.hsfs`; `/etc/hyperstor/hsfs.conf` | [mount.fuse.hsfs](mount.fuse.hsfs.md), a link to `/usr/local/bin/hyperstor-fuse`, and its defaults: the map service's addresses, and the host's certificates where it has them |
| `/etc/modprobe.d/hyperstor-fuse.conf` | FUSE over io_uring at every boot, for hsfs mounts; turned on at once too (Linux 6.14 and later; an older kernel gets a warning) |
| `/etc/systemd/system/` | `hyperstor-meta.service`, `hyperstor-mgmt.service` and `hyperstord@.service` (one instance per node); `hyperstor-renew.timer`, which runs `hyperstor-install install` daily |
| `/etc/hyperstor/pki/` | The cluster's certificates: `root` and `intermediate` CAs (keys readable by root only), `api` for the map service (key readable by the `hyperstor` group), `admin` for `hsctl` (key readable by the `hyperstor-admin` group), `mgmt` for the dashboard (key readable by the `hyperstor` group) |
| `/etc/hyperstor/pki/web.crt`, `web.key` | mgmt's web certificate from the cluster CA, for this host's names and addresses (unless `--web-tls`) |
| `/etc/systemd/system/tailscaled.service.d/50-hyperstor-cert.conf` | With `--tailscale-cert`: lets mgmt fetch the node's Tailscale certificate (removed by `--no-tailscale-cert` and `uninstall`) |
| `/usr/local/share/hyperstor/ui/` | The web UI's files, when installed with `--ui` (removed by `uninstall`) |
| `/etc/hyperstor/install.conf` | The saved options |

The map service's unit hands it the intermediate CA's key as a systemd
credential (`LoadCredential=`), so the service can sign the certificates
of joining hosts while the key on disk stays readable by root only. Its
`api` certificate carries the root too, so joining hosts can pin it.

**What `install --join` writes**, besides the binaries and units of its
role: `/etc/hyperstor/pki/root.crt`, and the host's own key and
certificate, made from a key that never left the host: `node.crt` and
`node.key` for a storage host (identity `node/N`), `api.crt` and
`api.key` for a map service member (`meta/N`), which also gets the
intermediate CA and the cluster file. The root's key stays on the first
map service host. A storage host's certificate is renewed by later runs
through the cluster API, with the certificate itself.

It also creates the `hyperstor` system user, which the services run as,
the `hyperstor-admin` group, whose members may use `hsctl`, and
the `hyperstor-users` group, whose members may log in to the management
service with their password.
Certificates are made once and renewed by later runs when two thirds of
their life has passed (30 days for the API's and the administrator's,
a year for the intermediate CA). The daily timer is such a run: it
renews what is due, repairs anything that drifted, and otherwise changes
nothing.
Changed binaries, units, options or certificates restart only the services they affect; with `--root` or `--no-start`, the output says what a real run would restart. Every binary is read before any is written, so one missing changes nothing. A running service whose binary was replaced without a restart (by a run that stopped part-way, or by hand) is restarted too. `hyperstor-vhost` is restarted last: once the map service answers and holds this host's storage nodes up, waiting up to 60 s, so it takes its volumes back before the VMs' hypervisors give up on them.

**The root CA's key.** Only the first map service host has it, and it
signs a new intermediate CA every 9 months (the intermediate lasts a
year): losing it without a backup means a new root, and new certificates
everywhere, within a year. Until `root-backup` has run, every install and
`check` says so. The backup is AES-256-GCM, with a key derived from the
passphrase (PBKDF2-HMAC-SHA256, 600,000 iterations); keep it and the
passphrase apart. With `--remove-key` the host no longer holds the root,
and later installs still work; restore it when the intermediate is due.

```sh
sudo hyperstor-install root-backup --out /media/usb/root.bak \
    --passphrase-file pass --remove-key
sudo hyperstor-install root-restore --in /media/usb/root.bak --passphrase-file pass
```

**Checks** (`check`, and first thing in `install`): kernel version,
io_uring, locked-memory limit, CPUs, NVMe generic devices, clock
synchronization, free space, ports, the root CA key's backup, and systemd. Each line is `ok`,
`info`, `warn` or `FAIL`; a `FAIL` stops an install.

| Exit status | Meaning |
|---|---|
| 0 | Done (for `check`, nothing failed) |
| 1 | A check failed, or a step failed (the message says which) |
| 2 | A missing or malformed option |
