# Managing a cluster

`hsctl` talks to the [cluster API](../reference/cluster-api.md).
On a host set up with `hyperstor-install` it finds the API by itself;
elsewhere, give `--api IP:PORT` or set `HYPERSTOR_API`.

## Dashboard

The installer runs the management service (`hyperstor-mgmt`) on the map
service's hosts, on port 8852. Installed with `--ui` (see
[Installation](installation.md#building)), it serves the web UI: an
overview, nodes and devices (take out, bring in, drain, weights), pools
and a grid of their PGs, volumes with their snapshots and clones, the
trash, operations, the map service's members, tenancy (realms, tenants
and projects, glidex directories and offers), security (people and
roles, API tokens, join tokens, certificates) and the audit log. Each
action acts as the person logged in, and shows its `hsctl`
command. Without `--ui`, a built-in dashboard only shows: health with
its reasons, I/O rates, space, pools with their PG states (and each PG's
acting and up sets), and every storage node with its state, last
heartbeat, I/O, write and read p99 latency, space, log use and map
epoch. Both refresh every two seconds.

The web UI's footer names the installed build: its release (`v0.0.9-rc3`,
or `v0.0.9-rc3+12` for a build 12 commits after it), its branch and its
commit, each linked to the code on GitHub.

**Reaching it.** mgmt listens on every address of the map service's host,
over HTTPS: `https://HOST:8852/`. Its certificate comes from the
cluster's own CA, so a browser warns until you import the cluster's root
once (`/etc/hyperstor/pki/root.crt`, as a trusted authority for
websites). To avoid that, give it a certificate browsers already trust:

- your own, kept current by an ACME client:
  `sudo hyperstor-install install --web-tls /etc/hyperstor/web` (see
  [hyperstor-mgmt](../reference/hyperstor-mgmt.md#certificates));
- on Tailscale, the node's own:
  `sudo hyperstor-install install --tailscale-cert`, then
  `https://NODE.TAILNET.ts.net:8852/`.

**Air-gapped sites.** Nothing here needs the internet: the cluster's CA
and mgmt's certificate are made on the map service's host, and renewed
there. To have browsers trust it without a warning, either distribute the
cluster's root (`/etc/hyperstor/pki/root.crt`) to the site's machines once,
with whatever configuration management the site uses, after which every
hyperstor host verifies; or issue mgmt a certificate from the site's own
internal CA and give it with `--web-tls DIR` (mgmt re-reads the files when
they are renewed). mgmt serves no self-signed certificate.

To keep it on loopback instead, `--mgmt-listen loopback`, and reach it
through a tunnel:

```sh
ssh -L 8852:127.0.0.1:8852 the-map-service-host
# then open http://127.0.0.1:8852/
```

## Logins and roles

People log in with their user name and password on the map service's
host, checked by `hyperstor-authd` through PAM; they must be in the
group `hyperstor-users`:

```sh
sudo usermod -aG hyperstor-users ann
```

`hyperstor-mgmt` can also log people in with an OIDC identity provider
(`--oidc FILE`, see
[hyperstor-mgmt](../reference/hyperstor-mgmt.md#identity-providers));
the installer doesn't set that up yet.

The first to log in with the **claim code** becomes the first security
administrator, who then gives people roles. `hyperstor-mgmt` prints one
to its log when it starts, valid for an hour. Once that has expired,
get a new one with the administrator's certificate; it is printed only
to your terminal, and any `hyperstor-mgmt` takes it, none restarted:

```sh
sudo hsctl security claim-code            # valid 60 minutes; --minutes N for less
# or the one from the last start:
journalctl -u hyperstor-mgmt | grep 'claim code'
```

A new code replaces any earlier one. Once someone is a security
administrator, `security claim-code` is refused: ask them for roles.
Restarting `hyperstor-mgmt` (`sudo systemctl restart hyperstor-mgmt`)
also prints a new code, if `hsctl` can't reach the cluster.

Someone who logs in without a role sees nothing until given one. Each
role adds to the one before, except the last:

| Role | May |
|---|---|
| `viewer` | Read: status, PGs, volumes, snapshots, the trash, operations, members |
| `operator` | Also take devices out and in, add and remove devices, set weights, classes and fullness thresholds, drain nodes, cancel operations, take snapshots, restore from the trash |
| `storage-admin` | Also create, change and delete pools, volumes, snapshots and clones, roll volumes back, purge the trash and set its grace, add and remove members |
| `security-admin` | People and their roles, join tokens, certificates, map backups and the audit log; reads realms and tenants, to bind hosts and clients and trust directories; nothing else |

**Roles in a realm.** With [realms](installation.md#realms), give a
realm's administrators their roles in it alone: `storage-admin@acme`,
`security-admin@acme` (on the Security page, "Roles in realms"). They
then see and manage only acme's tenants' volumes, buckets and keys,
its placements, its people's grants and the operations on its volumes,
and nothing of the cluster as a whole; the UI starts them in their
realm. Volumes, the trash and operations show each one's realm. Pools, devices, nodes and
hosts stay yours. To see what they see, pick the realm in the UI's
realm picker, or use `hsctl --mgmt URL --in-realm acme`.

The exact list is in [hyperstor-mgmt](../reference/hyperstor-mgmt.md#logins).
Deleting, rolling back, purging, removing or converting a device, making tokens,
revoking certificates, fetching a backup and changing roles need a
login of the last 10 minutes (step-up), since they are hard to undo:
the UI asks you to log in again. Sessions last 12 hours, or 30 minutes
idle.

**API tokens.** For scripts, each person makes API tokens for
themselves on the UI's Security page (90 days by default, a year at
most). A token acts with its owner's roles, but never counts as a fresh
login. `hsctl` uses one through mgmt with `--mgmt`, so the map
service's audit names the person rather than a certificate:

```sh
# the token in a file only you can read
hsctl --mgmt https://192.0.2.10:8852 --token-file ~/.hyperstor-token status
```

`HYPERSTOR_MGMT` can stand for `--mgmt`. What needs a fresh login is
refused that way with `(reauth_required)`: do it on the UI, or with the
administrator's certificate. See
[hsctl](../reference/hsctl.md).

The web UI does what this page and [Pools and devices](pools-and-devices.md)
do with `hsctl`, each
action on the page of what it changes, showing the command it stands
for: on **Nodes**, adding a device, setting its weight or class, taking
it out or in, removing it (its plan first) and draining a node; on
**Pools**, creating a pool, changing it, choosing the devices it uses and
deleting it (what it holds listed first); on **Volumes**, creating,
expanding, snapshotting, cloning, flattening and deleting volumes; on
**Filesystems**, a tenant's or project's filesystems as a tree, each
child below its parent, with what each uses (with its snapshots and
children, and what its head reads), its snapshots, properties and how to
mount it (the `hsfs mount` command and `/etc/fstab` lines to run on a
host: the page mounts nothing), and creating filesystems (below another
too), snapshotting them (their children too), rolling back, cloning,
flattening, deleting snapshots, destroying (their children too, deepest
first) and setting properties; rolling back, and destroying with
children, wait for the filesystem's name to be typed; on
**Networks**, adding, changing and removing networks, setting a device's
endpoints and a port's role (see [Several
networks](planning.md#several-networks)). It shows only what your roles
allow, and asks you to log in again for what
needs a fresh login.

## The trash

Deleting a volume or a snapshot moves it to the trash: it disappears from
the lists and can't be attached, but its data stays, and its space still
counts against the pool, for the pool's grace period (a day by default).
Then the map service purges it.

```sh
hsctl delete-volume --id ID        # → the trash, purged in a day
hsctl trash list
hsctl trash restore --id ID        # back, under its name
hsctl trash purge --id ID --wait 600   # gone now (a fresh login, through mgmt)
hsctl trash settings --pool 1 --grace 604800   # keep a week
```

A volume or snapshot whose only clones are in the trash can be deleted
too; it is purged after them, and if you restore such a clone, its source
stays in the trash until the clone is flattened or purged.

A restored volume whose name another volume took meanwhile comes back
as `NAME-restored`. `--on-full purge` lets a full pool purge its oldest
trash rather than refuse new data: while a pool is past `full`
([Full devices](pools-and-devices.md#full-devices)), the leader purges its trash oldest
first, one item at a time, and waits for the devices' next reports
before the next, so it stops once the pool is no longer full. Each
purge is an operation of `map-service/purger`.
The default, `keep`, never loses data an operator may still want; the
pool stays full until space is freed. The UI's Trash page does the
same.

## The audit log

Every change, every refused call and every break-glass call is recorded:
when, who (a certificate's identity, `local:uid=N` on the socket, or a
person `user:NAME` through `hyperstor-mgmt`), what, on what, and how it
went. Each record goes to the service's journal at once, and to the
cluster's audit log in `.meta` within a second, kept a year by default:

```sh
hsctl audit list --since 1d --op DeleteVolume
hsctl audit list --principal user:ann --json
hsctl audit settings --retention-days 730
journalctl -u hyperstor-meta -u hyperstor-mgmt | grep '"audit":1'
```

Security administrators read it on the UI's Audit page, and can export
it there as JSON lines.

A client that keeps retrying a refused call doesn't flood the log: of
one principal's calls refused for one reason, the first ten a minute are
recorded, and when the minute ends one `Refused` record says how many
more there were. The journal has every one:

```sh
hsctl audit list --op Refused
```

The map service records its own changes of leader, as `hyperstor-meta`:
the member that takes over records `LeaderElected` with the term and the
leader before it, and a leader that sees another take over, or none,
records `LeaderLost`:

```sh
hsctl audit list --since 7d --op LeaderElected
```

## Health

```sh
hsctl status
```

```text
cluster 7311402, map epoch 4
health  warn
  warn  1 node(s) down: 2
  warn  pool vol: 64 PG(s) degraded
nodes   2 up of 3; devices 3 in of 3
space   171.6G free of 189.0G raw (9% used)
POOL NAME         KIND       SIZE MIN   PGS  CHUNK  CLEAN DEGRADED  BACKFILL INACTIVE
1    vol          replicated    3   2    64  4096K      0       64         0        0
```

| Health | Means | Exit status |
|---|---|---|
| `ok` | Every PG has all its copies | 0 |
| `warn` | Something is down, out, degraded or backfilling, a node flaps, a device is past `nearfull` or `backfillfull`, a device's drive isn't answering, cache PGs wait for a down node, or scrub found PGs whose copies it couldn't repair (`inconsistent`); data is still writable | 1 |
| `error` | Some PG has fewer copies than the pool's minimum, or no primary: writes to it stop. Or a device is past `full`: it refuses new data | 1 |

The exit status makes `hsctl status` usable in scripts and
monitoring checks; `--json` gives the whole answer. `hsctl status
--wait 60` waits up to a minute for health to become `ok`, for example
right after an install or bringing a device back in.

Space: `hsctl pools` shows each pool's usable free and total
space, after its copies or erasure coding, and `hsctl nodes` each
device's raw free and total space. The web UI shows the same as bars on
the Pools and Nodes pages and under each pool on the Overview, amber
from 85 % used and red from 95 %. Devices report their space to the map
service's leader every 5 seconds; until each has, its figures show `-`.
Any member answers with them: one that doesn't lead asks the leader,
so `hsctl` gives the same figures wherever it runs.

`hsctl nodes`, `pools` and `pgs --pool 1` show the details;
`pgs --pool 1 --pg 17` shows one PG. `hsctl pg-grid --pool 1`
prints a character per PG, 64 to a line (`.` clean, `d` degraded, `b`
backfilling, `X` inactive), as the web UI's grid shows them in colour:

```
pool 1, map epoch 412: . clean  d degraded  b backfilling  X inactive
     0  ................................................................
```

The grid costs little to watch: the UI asks every two seconds, and gets
the states again (a byte per PG) only when the cluster map has changed.

The UI also shades each cell by how much data the PG holds: the more,
the more solid its colour. Each PG's primary reports the bytes its copy
holds every 30 seconds, and the shading is its share of the pool's
fullest PG, so pale cells next to solid ones show an uneven pool. Hover over a cell for its state and approximate size. `hsctl
pg-grid --usage` adds a digit per PG, `0` for the least data to `9` for
the most (`?` before the PG's primary has reported):

```
usage as a share of the fullest PG, 86204416 bytes: 0 least to 9 most  ? not reported
     0  5763648597466574836569957465486757646385674659548677366485765947
```

Only the map service's leader has the reports. `--usage` asked of
another member exits with status 3 and names the leader; the web UI
finds the leader by itself.
Click a cell to see that PG's acting and up sets.

A node that goes down is kept down for a while before it can come back:
2 s, doubled each time it goes down again within 10 minutes, up to a
minute. A node that keeps going down and up shows as `warn  node 2
flapping (3 transitions in 10 min)`: look at that node's logs and load
(`journalctl -u hyperstord@2`), since something stalls it for longer than
its peers wait. Each storage node logs:

- `device D open in N ms` when it starts. A node is marked up only once
  every device of it is open, so a slow open delays the node but doesn't
  make it flap: until a node is first heard from, it is down but neither
  held nor counted as flapping.
- `device D: reactor held N ms: ...` when the thread serving a device is
  held 100 ms or more, and `device D: a commit of N list(s) took N ms` when a
  commit is the cause. These count in `hyperstor_reactor_stalls_total`.
  The rest of the line says where the time went: the thread on a CPU,
  waiting for one (the host was running something else), or off one
  (asleep, or blocked in the kernel); then the longest single task poll,
  with the source line that started the task, and the longest call into
  io_uring. A long poll points at that task; a long wait for a CPU, or
  both of a node's devices held at once, points at the host. The line
  ends with what the thread did: CPU time in the program and in the
  kernel, page faults, index pages found in the cache, taken in and
  evicted (and how many it passed to find those), and checkpoints
  started, with their time and pages. They count from the last look, at
  most about 10 ms before the hold.
- `device D: a commit of N list(s) waited N ms for the device` when the
  device took 100 ms or more to write and flush a commit. The thread goes
  on serving meanwhile, so this alone doesn't make a node flap; requests
  for that device's data wait.
- `device D: node P silent for N ms; reporting it` once each time it
  reports a peer to the map service.

### The map service's members

`hsctl member list`, asked of the leader, shows how far each
member is behind the leader's log and its state; the web UI's Members
page shows the same, with the term:

```
MEMBER ROLE     RAFT                   MAP                    BEHIND   STATE     API
1      leader   192.0.2.1:8851         192.0.2.1:8849         0        in step   192.0.2.1:8850
2      voter    192.0.2.2:8851         192.0.2.2:8849         0        in step   -
3      voter    192.0.2.3:8851         192.0.2.3:8849         412      no reply  -
```

- `in step`: it answers the leader and is at most 1000 entries behind.
- `behind`: more than 1000 entries behind, as many as the leader keeps
  in its log, so it catches up from a snapshot; or it has matched none
  yet (a new member).
- `no reply`: it hasn't answered the leader for a second. Look at that
  host's `hyperstor-meta` (`systemctl status hyperstor-meta`).

Another member's list has no state (`-`): only the leader replicates.
The Members page also warns when no majority has answered the leader
for over a second, when map changes can't commit.

Members and storage nodes are numbered apart. The Members page names
the storage nodes on each member's host, and the Nodes page the member
on each node's host, by a shared IP address; a host whose map service
and storage use different networks shows as two.

## Pools and devices

Taking devices out and in, adding and removing them, weights, classes,
full devices, and making, splitting and deleting pools are on their own
page: [Pools and devices](pools-and-devices.md).

## Draining a node

`hsctl drain --node N` takes every device of node N out and
follows its PGs as an operation, until none lives on the node and none
is still moving: then the node can be switched off or serviced.

```sh
hsctl drain --node 3 --dry-run   # what would move; nothing changes
hsctl drain --node 3 --wait 600  # drain and follow it to the end
hsctl op list                    # running and recent operations
hsctl op watch --id ID           # follow one
hsctl op cancel --id ID          # stop; the devices come back in
hsctl in --node 3                # after the service
```

`drain` prints each PG that moves, with its acting set before and where
it goes. Removing a device, deleting a pool with `--force`, flattening
a clone, copying or moving a volume and purging from the trash are operations too, as is each purge
the map service makes when a grace period ends or a full pool purges
its trash. The web UI's Operations page shows them. Operations are kept
in the map service's replicated store, a week after they finish, and a
new leader carries on with those still running. A drain, a device
removal, a copy and a move can be cancelled. `op watch` exits with status 1 if the
operation failed or was cancelled, for scripts.

## Revoking a certificate

A certificate that leaked, or a host that is gone, is revoked by serial:

```sh
hsctl cert list                       # certificates issued through the API
hsctl cert show --file /path/node.crt # a certificate file's serial
hsctl cert revoke --serial SERIAL
```

Every map service member then refuses it, on the cluster API and
between members, until it would have expired anyway (30 days at most).
The local socket on a map service host needs no certificate, so
revoking the administrator's own never locks root out.

Storage nodes refuse it too, where connections authenticate (the
data path's TLS mode is `allow`; `hsctl data-tls status`). The
list travels in the cluster map, and the command answers once every
storage node that is up holds it. From then:

- a new connection that shows the certificate is dropped right after
  its handshake, by storage nodes and by the map service;
- a connection open already is dropped at its next request;
- clients and nodes drop a connection to a peer that shows it.

The command's second line says where the data path stands:

| It says | Meaning |
|---|---|
| storage nodes and clients refuse it too | The cluster map lists it |
| the data path checks no certificates | The mode is `off`: no connection shows a certificate, so there is nothing to refuse |
| storage nodes don't refuse it yet | A storage node runs a release from before revocation lists and couldn't read a map with one. The map service adds the list by itself once every node that is up runs a newer release |

A revoked storage node's certificate cuts the node off: its peers and
the map service drop their connections to it, and it is marked down
when its lease runs out. Each node counts what it dropped in
`hyperstor_revoked_connections_total`.

## Authenticated connections on the storage network

Storage nodes, the map service and clients prove who they are to each
other with the cluster's certificates. The cluster's mode says how far
that goes:

```sh
hsctl data-tls status
hsctl data-tls set --mode allow      # or off, or require
```

| Mode | A connection that shows a certificate | One that shows none |
|---|---|---|
| `off` | Nobody shows one | Served |
| `allow` | Served by what its certificate allows | Served, and counted |
| `require` | Served by what its certificate allows | Gets `Hello`, `Ping` and the start of TLS; everything else is refused |

What a certificate allows:

| Certificate | May send |
|---|---|
| `host`, `s3`, `admin`, `mgmt` | Clients' requests: reads and writes, leases, snapshots, the map. A `host` names itself only as its certificate does, so realm bindings hold for a name the host can't choose |
| `node` | Those, and what storage nodes send each other and report to the map service, as itself: node 3's certificate reports nothing for node 4 or its devices |
| `meta` (a map service member) | Everything |
| `metrics`, `orchestrator` | Nothing: they use the cluster API |

A `mgmt` certificate is served as a client for now, because a
management client such as glidex imports images with its own; a later
release refuses it once such clients show a `host` certificate.

A caller checks who answered too: at a device's address the node the
map has there, elsewhere the map service.

### Encryption

After the handshake, connections carry plaintext frames under CRC32C,
unless the cluster encrypts. To encrypt on every network you haven't
marked trusted:

```sh
hsctl network list                         # mark fast fabrics trusted first
hsctl data-tls set --mode allow --encrypt on
```

| Address | Encrypted once `--encrypt on` |
|---|---|
| On a network marked trusted (`network set --trusted`) | No |
| On a network not marked trusted | Yes |
| On no network | Yes |
| Loopback | Only where a network not marked trusted names it |

- A session that stays encrypted runs in the kernel's TLS (the `tls`
  module, which `hyperstor-install` loads and has loaded at every boot;
  `hyperstor-install check` shows it as `ktls`). `--encrypt on` is
  refused in mode `off`, and while a storage node that is up can't keep
  an encrypted session; the nodes are named. It costs about 0.5 s of CPU per GB on each end: one reactor
  moves roughly half as much large I/O as in plaintext, and 4 KiB
  requests take about 18 µs longer. Mark networks trusted where nobody
  else can reach them.
- Either end can ask for it: a node whose map says the address is
  encrypted encrypts even if the caller didn't ask.
- A client of an older release can't encrypt: in `allow` it is served
  in plaintext; in `require` it is refused where the session should be
  encrypted.
- A new cluster from `hyperstor-install --all-in-one` starts with it on;
  an upgraded cluster starts with it off.
- Connections made in plaintext before are made again as they are next
  used. `hyperstor_encrypted_connections_total` on each node counts the
  encrypted ones it serves.

The pings storage nodes send each other to find dead peers carry a MAC
under the cluster's sealing key, so a forged answer can't make a dead
node look alive. In `require` a ping without one is ignored.

To move a cluster to `require`:

1. Set `allow`, and give every client a certificate (VM hosts join
   with a `host` token; see Installation).
2. Run `hsctl data-tls status`: it lists the addresses storage
   nodes served without a certificate in the last ten minutes, with
   the nodes that served them. `hyperstor_unauthenticated_connections_total`
   on each node counts the same connections; while it rises, something
   still connects without one.
3. `hsctl data-tls set --mode require`. It is refused, with the
   nodes named, while a storage node that is up runs a release from
   before it or holds no certificate: that node would be cut off by
   its peers, or would go on serving anyone. The map service asks
   each node as the command runs; one that is up and doesn't answer
   is named too.

Each node counts the connections it refused a request in
`hyperstor_refused_connections_total` and names the first refusal of
each in its log. `allow` turns it back at any time.

## Volumes and snapshots

```sh
hsctl create-volume --size 10G --name db      # prints its id
hsctl volumes --pool 1
hsctl snapshot create --id ID --name nightly
hsctl snapshot list --id ID
hsctl snapshot group --ids ID1,ID2 --name db  # one instant for both
hsctl clone-volume --id ID --epoch E --name test-copy
hsctl rollback-volume --id ID --epoch E       # the volume must be detached
hsctl flatten-volume --id CLONE --wait 3600  # so its parents can go
hsctl snapshot delete --id ID --epoch E
```

A snapshot of an attached volume pauses its client's writes while it is
cut, at most 2 s. A snapshot that a clone or a rollback still reads from
can't be deleted (reason `in_use`): flatten or delete the clone first.
`hsctl snapshot list` without `--id` lists every volume's.
To test a volume as a block device on a host, serve it with
[`hyperstor-ublk`](../reference/hyperstor-ublk.md). All options are in
the [`hsctl` reference](../reference/hsctl.md).

`hsctl expand-volume --id ID --size 20G` grows a volume (never
shrinks it); a client that has it attached sees the new size once it
attaches again. `write-volume` and `read-volume` copy a file into or
out of a detached volume, such as a disk image.

`hsctl dedup-estimate` estimates how much space deduplication and
compression would save on the cluster's volumes. It reads them without
attaching them and changes nothing, at up to `--rate` MiB/s (200 by
default), and prints only counts and percentages:

```text
hsctl dedup-estimate --rate 100
```

The `TENANT` and `CLUSTER` columns are the share of data a dedup within
one tenant, or across all of them, would remove; `ZERO` counts units of
zeros written as data; `LZ4` is the compressed size over the original.
Blocks clones share with their parents are counted once, since they are
stored once already.

Deleting a volume or a snapshot moves it to [the trash](#the-trash).

### Space

```sh
hsctl space              # every pool: per tenant, per project, per volume
hsctl space --pool 1
```

Each volume's and filesystem's space is counted in bytes of one copy (a
pool keeping 3 copies takes 3 times as much raw space, shown as
`COPIES`); the tenant and project rows count their volumes and
filesystems (`VOLUMES`, `FILESYSTEMS`):

- `HEAD`: the blocks the volume's head reads from its own branches; for
  a filesystem, its `referenced`;
- `SNAPSHOTS`: the blocks only its snapshots hold (overwritten since a
  snapshot), or that only its clones read through a snapshot: a clone's
  shared blocks count to the volume it was cloned from, as `rbd du`
  counts them;
- `TRASH`: every block of a volume in the trash or being deleted, until
  it is freed: deleting doesn't free space before the purge.

The counts are at most 30 s old: each PG's primary counts its chunk
versions every 30 s and tells the map service's leader, which holds
them in memory, so a new leader has them again within a minute.
Reports to a glidex directory send each tenant's volumes' `USED` summed
over the pools as `volume_used_bytes`, filesystems left out. A project moved to another tenant takes
its counts along.

Reports also list each project linked to glidex that holds a volume or
a bucket, with its own counts. Volumes in the trash count here, so the
directory refuses to delete a project that still holds anything on
this cluster, its trash included. A report can be up to 30 s old. If
the directory deletes a project that got its first volume after the
last report, this cluster keeps the project and its data, unlinked from
glidex.

### Copying and moving between pools

```sh
hsctl copy-volume --id ID --epoch E --pool 3 --name db-copy --wait 3600
hsctl move-volume --id ID --pool 3 --wait 3600
```

`copy-volume` makes a new volume in another pool from a volume's
snapshot (`--epoch`), while the volume stays in use, or from its current
data, which needs it detached. The copy is flat: no snapshots, no
parents. `move-volume` moves a detached volume, keeping its id, so
whatever names it (a glidex disk) needs no change; delete and purge its
snapshots first, or copy it instead. Both copy every block that holds
data through the map service's leader, and take the new pool's space
for it; a move then deletes the data in the old pool.

## Object storage

The web UI's **Object storage** page, and `hsctl s3`, manage S3
([installing gateways](installation.md#s3-gateways)):

- **Buckets**, every tenant's, named `tenant/bucket`: two tenants may
  each have a `photos`. Tenants make buckets with their keys (S3's
  CreateBucket); an administrator may delete an empty one. Each shows
  its objects and their bytes (each object's latest version), counted
  exactly as objects are written and deleted; a bucket made by a version
  before 2026-11-07 shows `-` instead. The map service reads them from
  the cluster when asked, so the list needs the storage path up.

  ```bash
  hsctl s3 bucket list                       # or --tenant N
  hsctl s3 bucket delete --tenant 1 --name photos
  ```

- **Access keys**, each for one tenant: the secret is shown once, when
  the key is made; gateways refuse a revoked key within seconds. Keys
  are for security administrators, and making one needs a login of the
  last 10 minutes.
- **Placements**: the pools new buckets go in, `default` unless S3's
  `LocationConstraint` names another. Buckets keep the pools they were
  made in.
- **Realms** are listed; they are made and changed on the
  [Tenancy](#tenancy) page or with `hsctl realm`
  ([Realms](installation.md#realms)).

## Tenancy

The web UI's **Tenancy** page manages what `hsctl realm`,
`tenant`, `project` and `admission` do. It is one of the cluster's
pages: pick *Whole cluster* in the header's realm picker to see it.
Each action shows its command, and what needs a login of the last 10
minutes asks for one.

- **Realms**: each realm with its tenants, the pools that list it, the
  hosts and management clients bound to it. Storage administrators make
  and delete realms (type the realm's name to delete it; `default`
  always exists) and choose the realms that may use each pool (none
  ticked: every realm). Security administrators bind hosts and
  management clients to realms; ticking none unbinds them, as `--realm
  any` does. A host not bound yet is named as it names itself
  (`--host`, its hostname by default).
- **Tenants & projects**: a tree of realms, their tenants and the
  tenants' projects, each with the space its volumes use (one copy:
  what heads read, what only snapshots hold, and what is in the trash;
  see [Space](#space)). Storage administrators make, rename and delete
  tenants and projects (type the name to delete), and move a project to
  another tenant: the move runs as an operation, followed on the page
  until it ends. Security administrators put a tenant in another realm.
  A tenant number used before records shows under its realm, to be
  named.
- **Records from a glidex directory** carry a badge naming the
  directory, with a link to the tenant's or project's page there. Their
  names, realm and which tenant a project belongs to come from the
  directory, so they are changed there: the cluster refuses renaming,
  moving or deleting them, from the page and from `hsctl` alike
  (`from_directory`). Once the trust ends, or the directory unlinks a
  project that still holds volumes, they are local and managed here. A
  project you make here in such a tenant is local too.
- **Directories**, for security administrators: each trusted directory
  with its realm, when its feed last answered and changed, and how long
  it may go unheard before its people are refused (change it; 0 is the
  default, an hour); its tenants, the operator tenant (make one, or
  clear it), and ending the trust in a tenant (its records stay,
  unlinked). A directory trusted as a whole also shows how its
  tenants' opt-ins are admitted and the caps each admitted tenant
  starts with (**Change admission**), each opt-in waiting for approval
  (**Approve** or **Refuse**) or refused, and **End trust in the
  directory**, which ends every admission of it
  ([Trusting a directory as a whole](installation.md#trusting-a-directory-as-a-whole)).
  **Offers**: make one for a directory's tenant, or choose **The whole
  directory** for one its owner redeems, with its opt-in setting and
  default caps (`POOL=SIZE`, comma-separated); revoke an open one. The directory pins the certificate mgmt serves at the
  address it reaches mgmt by (mgmt's own address, not a proxy's): the
  dialog shows the SHA-256 of mgmt's own certificate, which the offer
  takes. Where mgmt serves another one there (its Tailscale
  certificate), choose **Use another** and paste that one's
  (`openssl s_client -connect HOST:PORT </dev/null | openssl x509
  -noout -fingerprint -sha256`). The offer's token is shown once: copy
  it and pass it only to that tenant's administrator, or for a whole
  directory to its owner.

People with only `viewer`, `operator` or `storage-admin` see the
Realms and Tenants tabs with what their role allows; security
administrators see them too, and the Directories tab. Space is shown
to the read roles.

## Datasets and their properties

A dataset is a volume, a filesystem or a bucket, named
`tenant/project/name`. Properties set on a
tenant apply to all its projects and datasets, those set on a project
to its datasets, unless set below. `hsfs`, installed beside
`hsctl`, takes the same commands in the order `zfs` users type
them:

```sh
hsfs list acme                      # hsctl dataset list --under acme
hsfs set pool=fast acme/ml          # hsctl dataset set --dataset acme/ml --property pool=fast
hsfs get all acme/ml/train-disk     # each value and where it comes from
hsfs inherit pool acme/ml           # back to the tenant's
hsfs create acme/ml/home            # a filesystem, its layout inherited
hsfs destroy acme/ml/home           # only while it holds nothing
hsfs mount acme/ml/home /home/shared  # as root, for every user of the host
hsfs snapshot acme/ml/home@monday   # hsctl dataset snapshot --dataset acme/ml/home --name monday
hsfs snapshots acme/ml/home         # oldest first
hsfs mount acme/ml/home@monday /mnt/monday  # read only, as it was
hsfs snapshot-destroy acme/ml/home@monday   # its space freed in the background
hsfs rollback acme/ml/home@tuesday  # back to the newest snapshot, live
hsfs clone acme/ml/home@tuesday acme/dev/home-test  # a new filesystem from it
hsfs flatten acme/dev/home-test     # so it stands alone, live
hsfs create acme/ml/home/alice      # a child filesystem, mounted with its parent
hsfs snapshot -r acme/ml/home@monday  # it and its children, at one point in time
```

- **Filesystems** are made with `hsfs create` (`hsctl dataset create`)
  in a tenant's project (`acme/-/name` for the tenant's default one).
  Their files' layout is fixed when made: `-o pool=`, `-o chunk=` and
  `-o stripe=`, or else the project's or tenant's `pool`, `chunk` and
  `stripe`, else 4 MiB chunks over 16 placement groups. Its metadata
  goes in its index pool: `-o index_pool=`, else the project's or
  tenant's `index_pool`, else its data pool; never `.meta`, nor a cache
  pool. Make that pool require capabilities (`hsctl pool set
  --capabilities on`) and only the cluster's own services reach the
  metadata on storage nodes, while mounts reach their files' data with
  the capabilities their metadata server gives them. `hsfs destroy`
  deletes one only while it holds nothing and has no snapshots
  (`filesystem_not_empty`) nor clones (`has_clones`, naming them). After
  `hsfs snapshot-destroy`, it waits (`in_use`) until a metadata server
  has freed that snapshot's data: with none running, it waits for one.
  `hsfs list` shows what each uses, in bytes of one copy, at most 30 s
  old: `REFER`, what its head reads (its files as they are now), and
  `USED`, that with what only its snapshots keep (files overwritten,
  truncated or removed since) and its children's `USED`. A clone's
  shared data counts to the filesystem it was cloned from. Away from
  the map service's leader, or before every placement group has
  reported, they show `-`. `FILES` is its inodes, directories included,
  as `df -i` counts them, read at most 30 s before; `-` away from the
  leader, or for a filesystem made before files were counted.
  `hsfs mount` mounts one on a host, as root, for all its users:
  [mount.fuse.hsfs](../reference/mount.fuse.hsfs.md) has what it needs
  (FUSE over io_uring, Linux 6.14 and later) and its options.
- **Child filesystems** are made below a filesystem of the same
  project: `hsfs create acme/ml/home/alice` once `acme/ml/home` is there
  (else `no_parent`). Each is a filesystem of its own, with its own
  snapshots and usage. Its layout is its parent's unless `-o` says
  otherwise, and it inherits properties through its parent.
  `hsfs mount acme/ml/home /home/shared` mounts the children too, each
  over its directory (`/home/shared/alice`), made if missing; each is a
  mount of its own, so a rename or link across is refused (`EXDEV`),
  and `umount -R /home/shared` unmounts them all. `hsfs list
  acme/ml/home` lists a filesystem with its children. `hsfs snapshot -r
  acme/ml/home@monday` snapshots it and every child at one point in
  time, or none of them if one is refused. `hsfs destroy` refuses a
  filesystem with children (`has_children`, naming them, and those
  being made); a child isn't made while its parent is being destroyed.
  `hsfs destroy -r` destroys the children first. Rollback, clone and flatten act on
  one filesystem alone. A VM over virtio-fs sees the children too, on
  the filesystem's one device, each a mount of its own in the guest
  ([hyperstor-vhost](../reference/hyperstor-vhost.md#filesystems)).
- **Filesystem snapshots** are crash-consistent: every write
  acknowledged before `hsfs snapshot` is in it, and none after. Taking
  one is constant time; its names are unique in the filesystem. Mount
  one as `NAME@SNAPSHOT`, read only, to read its files as they were.
  `hsfs snapshot-destroy` (`hsctl dataset snapshot-destroy`, a fresh
  login through mgmt) deletes one at once: it is gone from the list,
  and its mounts answer `ESTALE` within seconds. About half a minute
  later the metadata servers start freeing the data only it kept, in
  the background; a big filesystem takes a while, and one snapshot of a
  filesystem is deleted at a time (`in_use` until the last is freed).
  Once the newest snapshot is gone, truncating or deleting files frees
  their old data at once. Snapshots aren't in the trash, and there is
  no `.snapshot/` directory for filesystems yet.
- **Cloning a filesystem** (`hsfs clone FS@SNAP TENANT/PROJECT/NAME`,
  `hsctl dataset clone ... --wait SECS`) makes a new filesystem from a
  snapshot, in any project of the same tenant. An operation copies the
  snapshot's file tree, longer the more files it has; the clone mounts
  once it is done. `hsfs clone` answers then; `hsctl dataset clone`
  answers at once unless given `--wait` (`hsctl op watch` follows it). Its files' data
  isn't copied: it reads through to the snapshot's until written, and
  its writes are its own. A clone can be snapshotted and cloned in
  turn, up to 16 deep. While a clone reads through a snapshot, that
  snapshot isn't deleted, nor its filesystem destroyed (`has_clones`,
  naming the clones): flatten or destroy the clones first. Upgrade
  every storage node first: clones need this version everywhere.
- **Flattening a clone** (`hsfs flatten FS`, `hsctl dataset flatten
  --dataset FS --wait SECS`) makes it stand alone, live: a metadata
  server copies what it still reads through its origin's snapshot into
  its own data, then its origin forgets it, and that snapshot and the
  origin can be deleted. Mounts stay and read the same throughout. It
  copies the snapshot's data that the clone hasn't overwritten, so it
  takes longer, and uses more space, the more of it there is; it ends a
  session's time-to-live after the copy, once every mount has learned.
  Flatten a clone's own clones first (`has_clones`); its snapshots
  aren't deleted while it runs (`in_use`). Not yet: after the first
  filesystem of a clone's family is destroyed, cloning a flattened
  clone of it is refused.
- **Rolling a filesystem back** (`hsfs rollback FS@SNAP`, `hsctl
  dataset rollback`, a fresh login through mgmt) returns it to its
  newest snapshot in place: delete newer ones first (it names them).
  Mounts stay and pause while the metadata servers rewrite the tree,
  a while for a large one, then see it as it was; files held
  open read the snapshot's data, and those made since answer `ESTALE`.
  Writes after the snapshot are gone; their data is freed in the
  background. It answers once done; through mgmt it gives up waiting
  after 2 minutes and the rollback goes on. Upgrade every storage
  device and metadata server first (it is refused until devices speak
  protocol 22), and remount mounts made before the upgrade.

- **Names** are unique in a project: a volume, clone, copy or bucket may
  not take a name another dataset of its project has
  (`dataset_exists`; S3 answers `BucketAlreadyExists`). A copy named by none is `NAME-copy`; a volume
  back from the trash whose name was taken, `NAME-restored`. Volumes in
  no project (glidex's image volumes) are not checked. Two datasets
  that shared a name before are listed as `name@<volume id>`,
  `name@<filesystem id>` and `name@bucket`, and addressed that way, until one is renamed. Several
  creates of one name at once make one dataset; the others are refused.
  A create that stops halfway (its member restarting) holds its name
  for up to 10 minutes. Upgrade every map service member before relying
  on this: one from before the index doesn't claim names.
- **`pool`** acts now: a volume created without a pool goes to the pool
  its project's or tenant's `pool` names, else the first data pool; a
  new bucket's objects go there instead of its placement's data pool.
  Only a pool the tenant's realm may use can be set.
- **`readonly=on`** acts on volumes: their storage nodes refuse writes
  (an attached VM sees write errors), while they still attach and read,
  and expanding, rolling back or flattening one is refused. `hsfs set`
  returns once storage nodes refuse the writes; a volume made, cloned
  or copied into a read-only project takes it within 30 seconds. Its
  snapshots can still be taken and deleted. On a bucket, its gateways
  refuse writes and deletes of objects (`AccessDenied`) and serve
  reads; the bucket itself can still be deleted.
- **`chunk`, `stripe` and `index_pool`** act on filesystems made after
  they are set.
- **`refquota` and `quota`** act on filesystems. `refquota` limits what
  the filesystem's head reads (`REFER`); `quota` limits its `USED`, its
  snapshots and every child included, so a `quota` on `home` also holds
  back `home/alice`. Every 30 seconds the map service compares the
  counts with the limits; a filesystem at or past one is refused
  "Disk quota exceeded" (`EDQUOT`) for new files, directories and
  links to targets, and for writes and `truncate` or `fallocate` that
  make a file longer. Overwrites within a file's length, deletes,
  truncates, renames, hard links and deleting snapshots go on, so space
  can always be freed; once under the limit, files grow again within
  30 seconds. A limit may be passed by up to 30 seconds of writes.
  `df` in a mount shows the filesystem's `REFER` as used and, as its
  size, that plus what its nearest limit or its pool's free space
  leaves; `df -i` shows its files. A `refquota` set on a parent isn't
  its children's, and a tenant's or project's `quota` is kept and shown
  but not enforced yet (it will be the tenant's or project's total).
- **`idmap=required`** acts on filesystems, and is inherited by those
  below: a mount must then say whose its ids are, an owner's or the
  tenant's own (`passthrough`), or it is refused (`EACCES`). Set it on
  a filesystem shared by [VMs that users
  own](../reference/hyperstor-vhost.md#vms-that-users-own), once every
  metadata server runs a build that knows it. Mounts there now stay.
- **The others** (`reservation`, `compression`, `encryption`, `reads`, `weight`,
  `class`, `snapdir`, `nfs`, `s3`, `sync`) are kept and shown, marked
  *not enforced yet*: set a tenant's plan now, and each is applied as
  it is built.

Someone with a role on a tenant sets its properties; on a project, the
project's and its datasets'. Each change is audited.

## VM disks

[`hyperstor-vhost`](../reference/hyperstor-vhost.md) serves volumes to
the VMs on a host over vhost-user-blk: one service per host, a socket
per volume, which Cloud Hypervisor or QEMU opens as the VM's disk.
Install it with `hyperstor-install --vhost` (see
[Installation](installation.md#hosts-that-run-vms)). glidex attaches
volumes through its control socket; by hand:

```sh
sudo hyperstor-vhost ctl attach ID --serial vm-disk --for glidex   # prints the socket's path
sudo hyperstor-vhost ctl list                          # what is attached here
sudo hyperstor-vhost ctl detach ID                     # refused while a VM uses it; --force cuts the VM off
```

- **Whose disk.** A volume's socket is for the user who attached it:
  only they, root and the service connect. As root, `--for USER` names
  the user the VM runs as.
- **Disks.** The guest sees a virtio disk with 512-byte sectors on
  4 KiB physical blocks and no volatile write cache: a write is answered
  once every copy has it. Discard (`fstrim`, `mount -o discard`) gives
  space back: discarded blocks are dropped from the volume, and a block
  a snapshot or the clone's parent also holds reads as theirs again.
  Write-zeroes reads as zeros and drops blocks too, writing zeros only
  over blocks a snapshot or the parent holds.
- **One holder.** A volume is attached on one host at a time. Attaching
  it elsewhere is refused (`held`, naming the holder, such as
  `vhost:NAME` for another host's service) unless `--take-over` (its
  holder died: wait for its lease to run out) or `--preempt` (take it
  from a holder still running). Each attached volume has a lease of its
  own, so preempting one fences that disk alone; the old host's other
  VMs keep theirs. The old host's `ctl list` shows the volume `lost`.
- **Live migration.** glidex moves a running VM with its disks
  attached: a delegate of the disk's lease attaches on the target and
  stands by, then is promoted to holder at the switch, and the source's
  lease is fenced (see [Live
  migration](../reference/hyperstor-vhost.md#live-migration)).
- **Restarts.** Restarting the service (an upgrade, say) keeps its
  volumes attached: the hypervisors reconnect, and the guests carry on
  after a pause of a few seconds. A reboot of the host clears them.
- **Full pools.** A write refused for space is held, and tried again
  every second, for up to 5 minutes (`--hold-full`) before the guest sees an
  I/O error. See [Full devices](pools-and-devices.md#full-devices).

**For glidex.** glidex's `hyperstor` datastore driver keeps a glidex
datastore's disks as volumes in one pool: blank disks, disks filled from
an image, and linked clones of an image's `golden` snapshot, staged on
each node through `hyperstor-vhost`. It uses the cluster API as a
management client. Make it a `mgmt` token, named after the
client, and give it to the client, which enrols with it (it makes its
own key and pins the cluster's root):

```sh
(umask 077; sudo hsctl token create --role mgmt --name glidex > token)
# on the client's side: hsctl enroll --file token --api 192.0.2.10:8850 --out DIR
```

## Testing I/O

```sh
hsctl io-test --mib 64
```

writes 64 MiB of random data to a new volume of the first pool (or
`--pool P`: `--pool 2` tests the installer's cache pool), reads it back
and compares, and prints the throughput of
each phase. A mismatch or an error exits with status 1. It is a quick
end-to-end check; for measurements use
[`hyperstor-bench`](benchmarking.md).

## Load and drives

```sh
hsctl pg-grid --pool 1 --heat read   # a digit per PG: reads per second
hsctl pg-grid --pool 1 --heat write --pg 7   # and that PG's busiest volumes
hsctl top-volumes                    # volumes sending most requests now
hsctl perf                           # each device's last minute
hsctl perf --device 1002             # its drive and 5-s windows
hsctl advise                         # what stands out, and what to do
```

Every 5 s each storage device tells the map service's leader what its
PGs served as primary, with the volumes that sent most of it, how long
the device itself took for reads and commits, and, every 30 s, what its
drive says of itself: temperature, PCIe link, NUMA node and, for NVMe
drives, the SMART health log (wear, spare, media errors, time
throttled). The leader keeps 15 minutes in memory, so these commands
ask it (from another member they fail with `not_leader`); longer history
is in [Prometheus and Grafana](#prometheus-and-grafana).

The web UI shows the same: on the Overview, the cluster's requests per
second with their 75th percentile over the 15 minutes, the slowest
device's p75 and p99, and the requests' own write and read p75 and p99;
the PG grid's **Reads** and **Writes** views
on the Pools page, a sortable matrix of every device and a panel per
device on the Nodes page (charts, a heatmap of service time, and I/Os in
flight against p99, where a drive's knee shows), the busiest volumes
with a **Move to pool** action on the Volumes page, and the **Advisor**
page. The Advisor's findings say what was seen, from which numbers, and
what to do, with the command; it changes nothing itself. Its rules are
in the [design](https://github.com/CMKL-APEX/hyperstor/blob/main/spec/27-performance.md).

`hyperstord` runs unprivileged, so the SMART log, which the kernel lets
only `CAP_SYS_ADMIN` read, comes from
[`hyperstor-smart`](../reference/hyperstor-smart.md), a root helper the
installer sets up on storage hosts. File-backed devices have no drive to
read; they report their service time only.

An NVMe drive whose controller isn't `live` (resetting after a PCIe
fault, for example) isn't asked for its temperature or SMART log, since
the kernel holds those reads until the controller comes back; its note
says `controller resetting: not read`. A drive whose reading stops
coming for 90 s shows no temperature or SMART and the note `the drive
isn't answering`. Either way health warns: `device 2's drive isn't
answering (controller resetting: not read)`. Any member's status shows
it: the leader has the drives' reports, and the others ask it.

## Metrics

Each storage node started with `--admin ADDR` (the installer uses
`127.0.0.1:8853` for node 0, `8854` for node 1, and so on) serves
metrics for Prometheus:

```sh
curl -s http://127.0.0.1:8853/metrics | grep requests_total
```

```text
hyperstor_requests_total{node="0",device="0",kind="write"} 1024
hyperstor_requests_total{node="0",device="0",kind="read"} 1024
hyperstor_requests_total{node="0",device="0",kind="repl"} 2048
hyperstor_requests_total{node="0",device="0",kind="push"} 0
```

| Metric | Meaning |
|---|---|
| `hyperstor_requests_total{kind}` | Requests served: `write` and `read` from clients (as primary), `repl` from primaries (as replica), `push` of whole objects from primaries during backfill, peering and scrub repair |
| `hyperstor_request_bytes_total{kind}` | Data bytes in those requests |
| `hyperstor_request_duration_seconds{kind}` | Histogram of client writes (until every replica has answered) and reads, from arrival to answer |
| `hyperstor_write_errors_total` | Client writes answered with an error |
| `hyperstor_write_zero_blocks_total` | Blocks of zeros in client writes dropped rather than written: they read as zeros and take no space |
| `hyperstor_reactor_stalls_total` | Times a device's reactor was held 100 ms or more (each is logged with its length, and a slow commit with what it committed). Pings wait meanwhile, so stalls near the peer timeout (300 ms) can get a node reported silent |
| `hyperstor_reactor_passes_total`, `hyperstor_reactor_enters_total{kind}` | Passes of a device's reactor loop, and its calls into the kernel: `poll` (no wait) and `sleep` (waits for a completion). Polls per second far above requests per second mean the reactor spends its core polling |
| `hyperstor_reactor_spins_total{kind}`, `hyperstor_reactor_spin_seconds_total`, `hyperstor_reactor_spin_window_seconds` | Times the reactor polled idle instead of sleeping (`hyperstord --spin-us`), by how it ended: `hit` (work came within the window) or `miss` (the window ran out, then it slept), and the time spent polling. Many misses on a slow device mean the window costs CPU for nothing. `spin_window_seconds` is the window now: `--spin-us`, or where an adaptive window stands |
| `hyperstor_read_timeouts_total` | Reads that waited for their device past the read timeout (2 s, `hyperstord --read-timeout-ms`), by `kind`: `abandoned`, and `from_member` for those another copy answered. Three in a row fail the device |
| `hyperstor_push_rereads_total` | Reads of recovery, backfill and repair planned again because their object was written while they waited for the device. A steady rise means hot objects are being recovered |
| `hyperstor_push_holds_total` | Of those, objects written during all three tries: writes to the object are refused, and retried by the client, for one more read. Rare; a rise means an object written without pause is being recovered from a slow device |
| `hyperstor_scrub_objects_total{kind}` | Scrub on the PGs a device leads: objects `compared`, those whose copies differed (`inconsistent`), then `repaired` or `unresolved` (no majority: look at the log). `damaged`: objects of this device whose deep scrub found a bad checksum. `holes`: objects whose copies held zeros where another copy had holes; `holes_repaired`: those made the same, with hole repair on. `peering`: objects a new primary pushed before it served (see [Failures and recovery](failures.md#scrub)) |
| `hyperstor_scrub_pgs_total{kind="holes_unchecked"}` | PGs whose check of holes scrub skipped: a member didn't answer or is from before the check, or the PG changed while checking; the log says which |
| `hyperstor_dedup_chunks_total{kind="read\|skipped\|convert"}` | Pools with dedup on: chunk versions a pass read, those it skipped as already read this round at the same revision, and those read again because another unit stored their content. `read` rising steadily on an unchanging pool means chunks change, or the round (`pool set --dedup-every`) is short |
| `hyperstor_dedup_read_bytes_total` | Bytes dedup passes read from the device, at most the pool's `--dedup-rate` per device |
| `hyperstor_background_scale_permille` | The device's background I/O governor: the share of their configured rates that dedup passes, sweeps, undo and deep scrub run at, in thousandths. 1000 normally; lower while the device's small reads or commits take over four times their quietest in the last hour (and over 2 ms), never below 1 MiB/s. A device that sits low is slow or capped where it runs; the log says when it falls below half and when it is back |
| `hyperstor_background_backoffs_total` | Seconds in which the governor lowered that share |
| `hyperstor_background_latency_microseconds{kind="read_p90\|read_baseline\|commit_p90\|commit_baseline"}` | What the governor saw in its last second: the p90 latency of the device's small reads and commits (128 KiB or less), and each one's baseline, its quietest second's p90 in the last hour |
| `hyperstor_dedup_units_total{kind="converted\|stored"}` | 64 KiB units dedup converted to references, and content objects it stored |
| `hyperstor_dedup_sweep_objects_total{kind="marked\|unchanged\|freed"}` | Dedup's sweeps: content objects this device marked (a small write on each copy, paced at the pool's `--dedup-rate`), found already marked by the same sweep (nothing written), and freed |
| `hyperstor_dedup_sweep_scans_total{kind="sliced\|again\|whole"}` | Dedup's sweeps' scans of a PG on this device: done in slices, started again because a reference moved into the PG during one (a snapshot deleted, a split), and done in one call after three such tries. `whole` growing means a PG's references keep moving during sweeps; each such scan holds the device's reactor for the whole PG |
| `hyperstor_dedup_candidates` | Content ids this device's content PGs remember from dedup lookups, as their primary, to tell a unit seen a second time. At most 2^20 (about 64 MiB); once the newer half fills, the older half is dropped a slice at a time, and sweeps drop those no lookup refreshed in two sweeps or two rounds |
| `hyperstor_device_objects` | Objects on the device |
| `hyperstor_device_free_bytes`, `hyperstor_device_data_bytes` | Free space and data area |
| `hyperstor_log_used_bytes`, `hyperstor_log_bytes` | Log in use since the last checkpoint, and its size |
| `hyperstor_commits_total`, `hyperstor_checkpoints_total` | Engine commit rounds and checkpoints |
| `hyperstor_discarded_bytes_total`, `hyperstor_discard_queued_bytes` | Freed space the device discarded (a deallocate on a drive, holes in a file), and freed space waiting for one: until the next checkpoint, then in batches. Right after a start, a device discards all its free space once, unless its superblock says that was done before it stopped (D545): a device marks it so whenever nothing it freed waits, and then discards only what its log freed since. A device whose drive takes no discards logs `takes no discards` and stops; `hyperstord --no-discard` turns them off |
| `hyperstor_checkpoint_damage_total` | Damaged checkpoint pages and directories the device's checkpoint scrub found and rewrote (see [Troubleshooting](troubleshooting.md)). Any rise means the device's media is failing somewhere |
| `hyperstor_index_damage_total` | On-device index pages (format 6) the device's deep scrub found damaged or older than the page their parent names, by `kind`: `rewritten` from the node's memory, `checkpointed` (a page only the last checkpoint still named, made unneeded by a new one), or `failed`, when the device's shard failed and its data was rebuilt from the other copies (see [Troubleshooting](troubleshooting.md)). Any rise means the device is losing or damaging writes |
| `hyperstor_index_leaf_bytes{kind}` | What the on-device index's leaves would take for the device's block maps, by leaf coding: `per_block`, `per_block64`, `ranges` and `packed` (the one chosen). Each device works it out from its index at start and then hourly, a slice a second, so the first values appear minutes after a start on a large device. Totals only; no map leaves the node |
| `hyperstor_index_mapped{kind}` | From the same pass: `objects`, mapped `blocks` and the `runs` they make (contiguous on the volume and on the device). Runs per block show how fragmented the device's data is |
| `hyperstor_index_cache_bytes{kind}`, `hyperstor_index_cache_total{kind}` | On a device with the on-device index: the bytes its page cache holds (`cached`) and of them changed since the last checkpoint (`dirty`), and pages found in it (`hits`), read from the device (`reads`) and `evictions`. The cache holds `hyperstord --index-cache-mib` at most; when dirty pages reach half of it, a checkpoint starts early. Reads rising with evictions mean the cache is smaller than the index's working set |
| `hyperstor_index_sync_reads_total{kind}`, `hyperstor_index_sync_read_microseconds_total{kind}` | On a device with the on-device index: index pages read from the device in the reactor's own calls, and the time those reads took, each holding everything else on the device meanwhile, by what it was doing: `client` (serving requests: planning client reads, lookups, leases, fences), `background` (recovery, backfill, scrub and splits, key–value ranges' upkeep, and serving a peer's fetches), `commit`, `walk` (listing, digests and holds of a PG's objects, and backfill's comparisons), `leaves` (leaf sizing), `usage`, `open` (opening the device), `strays` (the sweep of copies no longer served), `dedup` (dedup's passes, sweeps and frees, and answers to its lookups) and `other` (none expected). A device whose index outgrew its cache shows it here first; a "reactor held" log line also says how many such reads fell in the hold |
| `hyperstor_index_ring_reads_total` | On a device with the on-device index: index pages read through the reactor's io_uring, many at a time, for leaf sizing and PG walks that run without reading the index in the reactor's own calls (D462). Leaf sizing's and walks' `hyperstor_index_sync_reads_total` stay near 0 while this rises |
| `hyperstor_index_passes_total` | Passes over the device's index that sized its leaves |
| `hyperstor_map_epoch` | The cluster map epoch the node holds; nodes behind the others haven't heard of a change |
| `hyperstor_sealing_keys` | Sealing keys the node holds (one per node, without a `device` label): 1, or 2 after a rotation. 0 means the cluster API hasn't answered the node since it started; absent on a node started without `--api` |
| `hyperstor_encrypted_connections_total` | Connections the device's reactor served whose session stayed encrypted after the handshake, in kernel TLS: those on networks not marked trusted, once the cluster encrypts there (`hsctl data-tls status`) |
| `hyperstor_rdma_connections_total` | Connections the device's reactor served whose session moved to RDMA queue pairs: those on networks whose transports list `ib` or `roce` (`hsctl network list`), where both ends have a port. 0 on a network that lists it means a missing port, address or `libibverbs` at one end, or sessions that stay encrypted |
| `hyperstor_stage_microseconds_total{stage}`, `hyperstor_stage_events_total{stage}` | Only on a node started with `HS_STAGE_TIMES=1` in its environment, for studying where time goes (off otherwise, and nothing is timed): the time spent in each stage of reads and writes of 256 KiB or more and how often it was counted, one series a node (without a `device` label); time over count is a stage's mean. A client's read, `node_read`, is made of `node_plan` (checks, the wait for a read slot, planning), `node_device` (the device's reads) and `node_finish` (checksums); a client's write, `node_write`, of `node_write_verify`, `node_write_commit` (this node's commit) and `node_write_replicas` (the wait for the replicas after it); a replicated write, `node_repl`, of `node_repl_verify` and `node_repl_commit`. An operation's stages are counted together when it succeeds, so the parts have their whole's count and their means add up to at most its mean; a read that a member answers after this node's timed out counts nothing here (the member counts its own). `node_repl` also counts backfill's copies, which no client waits for. The counters are the process's: where several nodes share a process, as in tests, each node reports the same totals. On RDMA sessions also `node_pull` (a write's payload read from its sender's memory), `node_queue`, `node_send` and `node_wire` (a read's answer waiting, being sent, and each RDMA WRITE), `lend_queue` and `lend_send` (the node's own replicated writes waiting and being sent). The `client_` stages are a client's: `hyperstor-bench` prints them |
| `hyperstor_rdma_in_place_total{kind}`, `hyperstor_rdma_copied_total{kind}` | Only on a node started with a payload region (`HS_PAYLOAD_ARENA_MB`), one series a node (without a `device` label): pieces of large payloads (up to 1 MiB each) its sessions on queue pairs moved with no copy of their own, and through a bulk buffer. `read`: a write's payload read from its sender; `write`: a read's answer written to the client; `lend`: the node's own replicated writes. On a node with a region `copied` stays near 0; a steady rise means the region is too small for the payloads in flight, or could not be registered (the node's log says so when it starts) |
| `hyperstor_revoked_connections_total` | Connections the device's reactor dropped because the caller showed a revoked certificate, at the handshake or once it was revoked. A rise after a revocation is the revoked holder still trying |
| `hyperstor_refused_connections_total` | Connections the device's reactor refused a request: their certificate's role may not send it, or they showed none while the mode is `require` |
| `hyperstor_unauthenticated_connections_total` | Connections the device's reactor served a request on without a TLS handshake. While the cluster's mode is `allow` (`hsctl data-tls status`), a rise names a client or node without a certificate: who would be cut off if connections had to authenticate |

Gauges are updated once a second. `GET /health` answers `ok` while the
process runs. The port has no authentication: it only reads, but keep
it on the management network.

### The map service's metrics

Each map service member serves `GET /metrics` on its cluster API's
port (8850), over the API's mutual TLS. Prometheus needs a certificate
of its own, of role `metrics`: it may read `/metrics` and renew itself,
and nothing else. Make it on the Prometheus host:

```sh
# An administrator, anywhere:
hsctl token create --role metrics --name prometheus > metrics.token
# On the Prometheus host, with the token copied there:
hsctl --api MEMBER:8850 enroll --file metrics.token --out /etc/prometheus/hyperstor
```

The certificate lives 30 days. Renew it from a daily timer or cron
job; it renews only in the last third of its life:

```sh
hsctl --api MEMBER:8850 --tls /etc/prometheus/hyperstor cert renew
```

`deploy/prometheus/hyperstor.yml` has the scrape job (`hyperstor-meta`).
Every member answers from its own copy of the records, up to a minute
behind the leader:

| Metric | Meaning |
|---|---|
| `hyperstor_meta_leader` | 1 on the member that leads, 0 on the others |
| `hyperstor_meta_raft_term` | The map service's Raft term, as this member knows it; it goes up with each election |
| `hyperstor_meta_leader_changes_total` | Changes of leader this member saw since it started, to another member or to none |
| `hyperstor_meta_elections_total{result}` | Elections this member would have called since it started, having heard no leader: `called` when a majority agreed, `held_back` when a majority still heard one |
| `hyperstor_meta_election_asks_refused_total` | Other members' asks to call an election this member refused, still hearing a leader |
| `hyperstor_pool_scrub_oldest_seconds{pool,name,kind}` | Seconds since the pool's PG scrubbed longest ago was last scrubbed: `light` (a deep scrub counts) or `deep` |
| `hyperstor_pool_scrub_overdue_pgs{pool,name}` | PGs overdue: no scrub in twice the pool's interval, or no deep scrub in twice the deep interval |

Cache pools aren't scrubbed and aren't listed. As alerts, take the
maximum over the members:

```yaml
- alert: HyperstorScrubOverdue
  expr: max by (pool, name) (hyperstor_pool_scrub_overdue_pgs) > 0
  for: 1h
- alert: HyperstorMapServiceLeaderless
  expr: max(hyperstor_meta_leader) == 0
  for: 5m
- alert: HyperstorMapServiceElections
  expr: max(delta(hyperstor_meta_raft_term[1h])) > 3
```

## Prometheus and Grafana

For history and alerts, scrape the storage nodes with Prometheus and
import the shipped Grafana dashboard:

- `deploy/prometheus/hyperstor.yml`: a scrape job reading its targets
  from `/etc/hyperstor/prometheus-targets.json`, which the installer
  writes on the map service's host, and one for the hosts that run VMs
  (`hyperstor-vhost`): turn their metrics on with `hyperstor-install
  --vhost-metrics IP:PORT` on each. That writes the host's own
  `/etc/hyperstor/prometheus-vhost-targets.json`: copy it to the
  Prometheus host as `prometheus-vhost-targets-HOST.json`. The map
  service's host doesn't know the VM hosts, so it can't list them.
- `deploy/grafana/hyperstor.json`: the dashboard (Grafana 10 or later):
  I/O rates and bytes by kind, write and read latency (p50, p99, and p99
  per device), space (orange at 85 %, red at 95 %), log use, commits and
  checkpoints, map epochs by node, and objects. Pick the Prometheus data
  source and the nodes at the top.

Health warns when a device passes `nearfull` (see
[Full devices](pools-and-devices.md#full-devices)); for history and alerts on space, use the
Grafana dashboard.

To hear of a VM's disk before its user does, alert on
`hyperstor_vhost_held_seconds > 30` (its requests are waiting for the
cluster, or for space) and on any
`increase(hyperstor_vhost_io_errors_total[5m]) > 0`. An error's series
appears with the first error, which `increase` can't see: also alert on
`hyperstor_vhost_io_errors_total unless hyperstor_vhost_io_errors_total
offset 5m`. The metrics are in
[hyperstor-vhost](../reference/hyperstor-vhost.md#metrics).
