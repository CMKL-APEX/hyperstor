# Upgrading

A cluster is upgraded one host at a time while it keeps serving: each
host's services restart on the new build, and the cluster recovers
before the next host. This page covers an upgrade to v0.0.9 from v0.0.8
([From v0.0.8 to v0.0.9](#from-v008-to-v009)), and the one before it,
to v0.0.8 from v0.0.7 ([From v0.0.7 to v0.0.8](#from-v007-to-v008)).
Go one release at a time: an upgrade from v0.0.7 straight to v0.0.9
hasn't been tried.

## Before you start

- **Health is `ok`.** `hsctl status` shows `health ok`, every
  node up and every device in. An upgrade restarts nodes, so don't start
  one while PGs are still degraded or backfilling.
- **A backup of the map service's store.** `hsctl map backup
  --out FILE`, as an administrator, writes the map, join tokens and the
  certificates issued and revoked; see
  [Backups and restoring](map-service.md#backups-and-restoring).
- **The new build.** Build the release binaries and the web UI as in
  [Building](installation.md#building), on a host whose glibc is no newer
  than the target hosts'. Copy the binaries to one directory on each
  host, with the UI's built files beside them as `hyperstor-ui`:
  `hyperstor-install` installs the binaries and the UI it finds next to
  itself, and reads every one before writing any, so a missing file
  changes nothing. v0.0.9's installer needs two more than v0.0.8's,
  `hyperstor-fsmeta` and `hyperstor-fuse`: copy every binary
  `cargo build --workspace --release` makes, not the list you copied
  last time.
- **The previous build kept.** Keep a copy of `/usr/local/bin` from each
  host: going back is installing it the same way (see
  [Going back](#going-back)).

## The order of hosts

Upgrade, in turn:

1. hosts that run only storage nodes, `hyperstor-vhost` or
   `hyperstor-s3`;
2. map service members that don't lead;
3. the leader, last (`hsctl member list` names it).

The leader goes last so that the group changes leader once, at the end,
rather than at each member. New builds read older builds' frames and
send frames older builds read, so nodes and members of both builds work
together while the upgrade goes on.

## On each host

```sh
# in the directory holding the new binaries and hyperstor-ui
sudo ./hyperstor-install install
# then, from any host with hsctl, before the next host:
hsctl status --wait 300
```

`install` with no options reuses the options saved by the host's last
run (`/etc/hyperstor/install.conf`), copies the binaries that changed,
and restarts only the services whose binaries or configuration changed:
the storage node, the map service member, `hyperstor-mgmt`,
`hyperstor-vhost` and `hyperstor-s3`, as the host runs them.

- **Storage nodes.** A node restarting is down for a few seconds. Its
  PGs go on with their other copies and it receives only what it missed
  when it comes back. Data moves only if it stays down past the
  map service's down-out interval.
- **Map service members.** A restarting member rejoins and catches up
  from the leader; while one of three is down the others keep a
  majority. Wait until `member list` on the leader shows it `in step`
  before the next.
- **VM disks.** `hyperstor-vhost` keeps its volumes' leases across a
  restart; hypervisors reconnect and their requests in flight run
  again. VMs see a pause, not an error.
- **The web UI** names the installed build in its footer.

## From v0.0.9 to the next release

Not released yet: this lists what `main` changes since v0.0.9.

- **The installer can give devices endpoints on more interfaces.** On a
  host that joined with a token, a data network matched by a subnet
  where no port has an address may now be reached through another
  interface that is up, such as a VLAN or an Open vSwitch internal
  interface. The next installer run adds such endpoints by itself;
  devices whose own address is on that network, or that have an endpoint
  there from a port, keep what they have. If the address is a virtual one
  that moves between hosts, install with `--endpoints off` and set the
  endpoints with `hsctl device endpoints`.
- **RoCE checks go by the port's GID table.** The host check counts a
  RoCE port as carrying a network only when the port has a RoCE v2 GID
  in its subnet, as the data path does. An address on an Open vSwitch
  internal interface has none, so such a port is no longer listed for
  the network.
- **List `roce` on a network only after every storage node is
  upgraded.** The map service refuses `hsctl network set` with
  `--transports tcp,roce`, naming the node, while a storage node that is
  up still runs v0.0.9 or older, and one with `tcp,ib` while one runs a
  build too old to read it. It doesn't ask clients or its own other
  members: upgrade those first too. A network that already lists the
  transport keeps it and can still be changed.
- **RDMA between ports of different MTUs.** Two upgraded ends use the
  smaller of their ports' MTUs. While one end still runs v0.0.9 or
  older, each uses its own port's, so keep the MTUs the same until every
  host is upgraded.
- **VMs that users own can share a filesystem.** `hsctl fs-owner`
  gives each user a range of ids of their own, and `hyperstor-vhost ctl
  fs-attach --owner` attaches a filesystem for their VM ([VMs that users
  own](../reference/hyperstor-vhost.md#vms-that-users-own)). Attaches
  that name no owner work as before. Before the first owner's attach and
  before setting `idmap=required`, upgrade the map service, every
  metadata server and every `hyperstor-vhost`: an earlier metadata server
  refuses an owner's attach and ignores `idmap=required`, and an earlier
  `hyperstor-vhost` drops owners' mounts when it starts.
- **Dedup's sweeps are operations.** `hsctl op list` shows each sweep
  (`dedup-sweep`) and the freeing after it (`dedup-free`). A map service
  member on v0.0.9 doesn't list them, and doesn't move them on while it
  leads; the sweeps themselves go on. `dedup-free` operations start once
  every storage node is upgraded; content is freed before that too.
- **Dedup: copies that a sweep left unreadable**
  ([#827](https://github.com/CMKL-APEX/hyperstor/issues/827)). In v0.0.9,
  a device that was away while deduplicated data was written again can
  keep a copy that a later sweep makes unreadable. This release stops
  that, and replaces such copies from good ones. On a cluster that has
  used dedup:
  - **before the upgrade, set those pools to `hsctl scrub set --pool P
    --hole-repair report`. Don't skip this.** In v0.0.9 that repair can
    replace a good copy with one that can't be read. And while hosts of
    both builds run, v0.0.9 takes upgraded devices' deduplicated copies
    for ones that differ, so it would rewrite them by the thousand;
  - expect v0.0.9 hosts to log many lines `hold blocks of zeros where
    device D's copy has holes (0 blocks against ...); report only` once
    the first host is upgraded. They stop with the last host;
  - upgrade every storage node soon after the first. Sweeps don't
    complete, and give no space back, until all are upgraded;
  - then check every copy
    ([Checking copies](../reference/hyperstord.md#check-copies)). Only
    upgraded nodes can be checked safely. It reads all the data, which
    can take a day or more; runs on separate ranges of placement groups,
    one a host, go on side by side. Until it lists none, don't restart
    storage hosts, and cancel the pool's `dedup-sweep` operations
    (`hsctl op cancel`);
  - set `--hole-repair repair` again once every storage node is upgraded.
    It needn't wait for the check: this release never repairs from a copy
    that can't be read.
- **Writes lost while a copy is rebuilt, on devices with endpoints**
  ([#845](https://github.com/CMKL-APEX/hyperstor/issues/845)). In v0.0.7
  to v0.0.9, a write made while its data is being copied to a device
  could be undone by the older copy, though it was acknowledged. It then
  reads as zeros or as older data. It takes a device with
  [endpoints](planning.md#several-networks): two of them, or one that
  goes down or comes back meanwhile; scrub's repairs need only one.
  Devices without endpoints aren't affected. If yours have them:
  - before the upgrade, set every replicated pool to `hsctl scrub set
    --pool P --hole-repair report`, and back to `repair` once every
    storage node is upgraded;
  - upgrade one storage host at a time, and wait until `hsctl status`
    shows every placement group clean before the next. An upgraded host
    is safe to rebuild; one still on the old build isn't, so restart
    nothing else meanwhile;
  - a rebuild may take longer than usual until all are upgraded. Upgraded
    nodes log `refused a copy of ... written meanwhile over another
    connection` when they prevent such a loss;
  - writes already lost can't be found from storage: the copies may all
    agree. Check what matters from inside: filesystems, databases'
    own checks, or a comparison with backups.
- **Zeros written while a device was away**
  ([#833](https://github.com/CMKL-APEX/hyperstor/issues/833)). In v0.0.9,
  a device that was away while a guest wrote zeros over data that a
  snapshot or a clone's parent still holds can come back and serve that
  older data, and scrub's hole repair can copy it over the good copies.
  This release settles such blocks as zeros by itself. On a cluster with
  snapshots or clones:
  - if their pool has used dedup, upgrade soon. In v0.0.9, zeros a guest
    writes over a deduplicated block of its snapshot or parent are lost
    at once, and the older data shows, with every device up
    ([#835](https://github.com/CMKL-APEX/hyperstor/issues/835)). Each
    placement group is safe once the storage node that leads it is
    upgraded;
  - before the upgrade, set those pools to `--hole-repair report`, as
    above, whether or not they use dedup;
  - after the last storage node, set `--hole-repair repair` again and
    start a scrub of those pools (`hsctl scrub start`). Until it has run,
    copies that already differed can still serve older data. While hosts
    of both builds run, scrub skips this check (`holes not checked`) and
    health may warn of it. A placement
    group asked for a scrub less than 10 minutes ago, or scrubbed after
    recovery, isn't asked again until then, so the scrub may stand still
    for a while;
  - zeros already lost, in every copy or over deduplicated data, can't
    be brought back or told from blocks never written. Check such
    guests' filesystems, or compare them with a backup. For repairs,
    v0.0.9's log names the objects: `hold blocks of zeros where`, ending
    in `repairing from it`;
  - a cluster first installed before v0.0.7 needs one scrub with
    `--hole-repair repair` on v0.0.7 to v0.0.9 first, if it never had
    one: its oldest clones may hold zeros that hide their parent's data,
    and this release would keep them.
- **The storage protocol goes from version 30 to 34.** Each connection
  uses the older end's version, so upgraded hosts and hosts on v0.0.9
  are meant to serve each other during the upgrade.

## From v0.0.8 to v0.0.9

Follow [the order of hosts](#the-order-of-hosts) and
[On each host](#on-each-host) as for any upgrade. On hosts that still run
v0.0.8, the command line tool is `hyperstorctl`; once upgraded it is
`hsctl` (see below).

### Turn new features on only after every host

While hosts of both builds run, nodes, clients and members work
together: v0.0.9 sends its new messages only to peers that say they
take them, and an old member answers the map service's new pre-vote as
before, so elections work in a group of both builds. Some new features,
though, change the cluster map into a format v0.0.8's nodes and clients
can't read. **Turn none of these on until every host runs v0.0.9:**

- The data path's TLS (`hsctl data-tls set --mode allow`, then
  `require` and `--encrypt on`). The map service refuses it, naming the
  node, while a storage node that is up speaks too old a protocol; it
  doesn't ask clients (`hyperstor-vhost`, `hyperstor-s3`), so upgrade
  them first.
- Networks with RDMA transports (`hsctl network set --transports
  tcp,ib` or `tcp,roce`).
- Read-only volumes and buckets (`readonly=on`), and pools that require
  capabilities.
- hsfs metadata servers (`hyperstor-install --fsmeta`) and filesystems.
- Converting devices to the on-device index
  ([below](#converting-devices-to-the-on-device-index)).
- Deduplication on a pool (`hsctl pool set --dedup on`). **The map
  service doesn't check this one:** confirm every storage node and
  client runs v0.0.9 first. The map then carries the pool's setting in a
  format earlier builds can't read, and devices move to format 7 as they
  are deduplicated, which no earlier build opens. That is one-way; `hsctl
  pool dedup undo` gives the blocks back but leaves the format.
- Filesystem snapshots' rollback and clones (`hsfs rollback`, `hsfs
  clone`). The map service refuses them, naming the node, while a
  storage node that is up speaks too old a protocol.

An upgraded cluster keeps the data path's TLS mode `off` and its
sessions unencrypted; only a new all-in-one cluster starts with them on
(see [Managing](managing.md)).

### From a release candidate of v0.0.9

Clusters on v0.0.9-rc1 or rc2 upgrade the same way: [the order of
hosts](#the-order-of-hosts), then [On each host](#on-each-host), the
leader last. What changed since rc2:

- **The map service's Raft library is openraft 0.10.** Its messages on
  the wire and its log on disk are as before, so members of both builds
  form one group. Upgrade one member at a time and wait until `hsctl
  member list` on the leader shows it `in step` before the next. An
  election that elects no one now waits twice as long before the next,
  up to 10 s, rather than calling one every second.
- **A slowdown of the storage underneath no longer fails devices en
  masse.** The leader decides which devices are slow, and fails none for
  slowness while most of them are slow at once (#701).
- **`hyperstor-ublk` holds requests through outages** for up to 300 s by
  default (`--hold-outage`), as `hyperstor-vhost` does, rather than
  answering EIO after about 25 s.
- **A storage node no longer discards each device's whole free space
  at every start**, only what its log freed since the last clean stop
  (#709). The first start of v0.0.9-rc3 on a device still discards it
  all once.
- **Connections kept from TLS mode `off` authenticate once it is
  `allow`** (#728). On rc2, connections the services opened while the
  mode was `off` stayed bare after `hsctl data-tls set --mode allow`,
  and a pool that then required capabilities refused them until the
  services restarted. rc3 opens them again, authenticated, once idle.
- **A node killed during its device's first format starts again**
  (#700), and the installer no longer restarts a unit it has just
  started.
- **Going back:** rc2 reads what rc3 adds to a device's superblock and
  format marker, so a node can return to rc2 ([Going
  back](#going-back)) unless deduplication, clones or flatten was used.
- New features that wait for every host (above): deduplication (with
  its savings per pool in `hsctl status` and `pools`, counted once every
  storage node runs rc3, and `hsctl pool dedup undo`), and filesystem
  clones and flatten. hsfs also gains child filesystems
  (with `snapshot -r`, `destroy -r` and `get -r`), and the web UI a
  Filesystems page.
- **Dedup undo can be paced for the whole pool:** `--rate MIB` caps its
  writes across the pool, copies counted (1 to 1024 MiB/s; without it,
  64 MiB/s per device). Nodes write in batches of 5 s, so a cancel stops
  the writes within seconds. A storage node from before rc3 isn't asked to undo
  with a rate: upgrade every node first. The web UI shows a pool's dedup
  and turns it on and off.
- **Each filesystem's space** (USED and REFER in `hsctl dataset list`
  and `hsfs list`, a FILESYSTEMS column in `hsctl space`, the
  Filesystems page) is counted by each PG's primary. A PG whose primary
  still runs an earlier build counts no file data, so the numbers read
  low until every storage node runs rc3.
- **hsfs quotas:** a filesystem's `quota` and `refquota` are enforced
  (`EDQUOT` on growth; `df` shows the nearest limit), and its files are
  counted. The map carries the filesystems over their limits only once
  every storage node that is up reads it (map format 33): until every
  storage node runs rc3, limits are kept and shown but not enforced.
- **Dedup sweeps write each mark once and are paced**, with their
  frees, rather than writing every content object again at each sweep
  (#745).
- **A new claim code for the first security administrator** without
  restarting `hyperstor-mgmt`: `hsctl security claim-code`, with the
  administrator's certificate, while no one is a security administrator
  yet. It needs the map service's leader on rc3; against an earlier
  leader the call fails, and restarting `hyperstor-mgmt` still gives a
  new code.
- **VM disks after a live migration:** requests a guest queued on the
  target before the switch are served at once, rather than waiting for
  its next kick (#738). Upgrade `hyperstor-vhost` on both hosts.

#### Since v0.0.9-rc3

No storage protocol or map format changed since rc3 (protocol 30), so
nodes of both builds work together while hosts are upgraded.

- **Background work backs off when a device is slow.** Each device
  scales dedup's passes, sweeps and undo, and deep scrub's reads, by
  one factor, from full speed down to a 64th, after the latency its
  small reads and commits see. The configured rates are ceilings. A
  storage node logs when that work falls below half its rates and when
  it is back; the metrics are `hyperstor_background_scale_permille`,
  `hyperstor_background_backoffs_total` and
  `hyperstor_background_latency_microseconds`. Backfill and recovery
  aren't slowed. Expect deep scrub and dedup to take longer on a busy
  or slow device.
- **`hsctl pool dedup sweep --pool P`** starts a pool's next sweep now
  rather than at its daily time. Only the map service's leader serves
  it: it needs the leader on this release.
- **Dedup no longer holds a device's client I/O for long.** On rc3, its
  passes, sweeps and lookups could each hold a device's reactor for
  hundreds of milliseconds or more on large pools, enough for the device
  to be reported slow. They now read the index through the reactor's
  ring and work in slices.

### While members are still on v0.0.8

- **`hsctl member list` shows `-` for BEHIND and STATE** while a v0.0.8
  member leads: it doesn't report them. Wait instead for `hsctl status
  --wait 300` and for the member to answer, then go on; once the leader
  runs v0.0.9 the columns come back.
- **A write may fail once as the leader restarts** (a test of the
  rolling upgrade saw one request in about 170 fail, retried by the
  client, with no stalled election).

The map service's members go last, so for a while new hosts talk to old
members:

- **New S3 buckets.** A v0.0.9 S3 gateway asks the map service to check
  a new bucket (its name, its pool). While every member is still on
  v0.0.8, none can, and the gateway makes the bucket as v0.0.8's did: in
  its placement's pool, ignoring the project's `pool` property, and
  without claiming its name among the project's datasets. While the
  members themselves are being upgraded, a new bucket may be answered
  `503 ServiceUnavailable` for a while: S3 clients try again. Reads,
  writes and existing buckets are unaffected.
- **Dataset names** are unique within a project only once every member
  runs v0.0.9.
- **Join tokens** for the new roles (`host`, `fsmeta`) need v0.0.9
  members.
- A storage node that can't fetch its sealing keys, or a host that
  can't get a host certificate, from an old member says so as a warning
  and goes on.

### What v0.0.9 changes on a host

The installer takes care of these; nothing needs doing by hand:

- **`hyperstorctl` is now `hsctl`**, and `/etc/hyperstor/hsctl.conf`
  replaces `hyperstorctl.conf`. The installer leaves `hyperstorctl` as a
  link to `hsctl`, so scripts (and glidex) keep working; a later release
  drops the link. It also adds `hsfs`, a link to `hsctl`.
- **For hsfs mounts:** `/sbin/mount.fuse.hsfs` (a link to
  `hyperstor-fuse`), `/etc/hyperstor/hsfs.conf`, and
  `/etc/modprobe.d/hyperstor-fuse.conf`, which turns on FUSE over
  io_uring now and at boot. Kernels before 6.14 get a warning, not an
  error; mounts need 6.14 or later.
- **Kernel TLS:** the installer loads the `tls` module and lists it in
  `/etc/modules-load.d/hyperstor-tls.conf`, for encrypted sessions. If
  it can't, it warns.
- Map service hosts get a certificate for their storage node and their
  host; storage hosts with `--vhost` ask for a host certificate.
- A second udev rule per device matches it by its label, so a drive
  whose by-id path changes is still found.
- `hyperstor-vhost` restarts last on the host, once the cluster
  answers, and its directory and sockets change owner (below).
- New options are saved when given: `--api-addresses`, `--api`,
  `--fsmeta`, `--index-cache-mib` (`auto` by default).

No new packages or ports are needed for what v0.0.8 already ran.
`hyperstor-fsmeta.service` and its port (8847) appear only with
`--fsmeta`.

### What clients and operators notice in v0.0.9

- **VM disks: each volume's socket belongs to the user who attached
  it.** Name every user your hypervisors run as with `--vhost-user`;
  connections from others are refused. In v0.0.8 the first user named
  gave its group to every socket.
- **VM disks hold I/O through outages** for up to an hour by default
  (`hyperstor-vhost --hold-outage`, 3600 s): a guest pauses instead of
  seeing an I/O error after about 30 s.
- **VM disks offer discard and write-zeroes**, which drop blocks
  instead of writing zeros. Blocks of zeros in volume writes are dropped
  at the primary too, so writing zeros frees space rather than using it.
- **Dataset names are unique within a project.** A new volume, clone or
  copy with a name already taken gets `dataset_exists`, and S3 answers
  `BucketAlreadyExists`. Duplicates made before the upgrade stay, listed
  as `name@id`.
- A volume created without a pool goes to the pool its project's or
  tenant's `pool` property names, if set.
- Every TLS connection prefers a post-quantum key exchange (X25519 with
  ML-KEM-768) and falls back to X25519 with older peers.
- Storage nodes, `hyperstor-vhost` and `hyperstor-ublk` pick up renewed
  certificates without a restart.

### Converting devices to the on-device index

Devices can also be converted to the on-device index, format 6
(`hsctl device upgrade --all --index tree`), the same way: once every
node runs a build that has it, then a restart of each node in turn. It is
one-way too. See
[Pools and devices](pools-and-devices.md#converting-devices-to-the-on-device-index).

Nothing is converted on its own: v0.0.9 still formats new devices
without the index unless asked (`--index tree`).

Formats 3, 4 and 5, earlier layouts of the on-device index made by
builds of `main` between the releases (v0.0.8 has none), are
**deprecated** (D461). A device on one still opens and serves, and logs
`format N is deprecated` when it opens. Convert it to format 6 the same
way: format 6 is as fast or faster in what was measured, checks every
link between its pages, and lets deep scrub check and repair the index.
A later release will refuse formats 3 to 5, and its notes will say so.

## From v0.0.7 to v0.0.8

### What v0.0.8 changes on a host

The installer takes care of these; nothing needs doing by hand:

- The udev rules that give the `hyperstor` user its block devices move
  to `/etc/udev/rules.d/61-hyperstor.rules`, after the system's
  `60-persistent-storage` rules, so they still match after a reboot.
  The old `60-hyperstor.rules` is removed.
- A storage-only host keeps the devices added to it with `--device`
  across runs.
- Hosts follow the map service's current members: storage hosts take
  the member list from the cluster API on every run, so a member added
  or removed since they were installed is picked up.
- `hyperstor-vhost` runs a reactor on each NUMA node, on the CPUs
  glidex reserves for the host; where glidex reserves none, on each
  node's first CPU, and the installer says so. `--vhost-cpus` names
  other CPUs, and is kept. The service restarts once; VMs keep their
  disks.
- Keys are written with their final modes from the start, and
  `/etc/hyperstor/pki` is set to `0751`, so other users can't list it.
  Each service reaches its own files by name, as before.

### What clients and operators notice in v0.0.8

- **S3 clients.** As in S3, every `x-amz-*` header a request carries
  must be signed, except `x-amz-content-sha256`; otherwise the answer is
  403 `AccessDenied`. The AWS SDKs and CLI sign theirs. A tool that adds
  `x-amz-*` headers to a presigned URL's request, beyond those the URL
  signs, gets 403.
- **Logins to the web UI.** After 10 failed logins from one address in
  5 minutes, logins from that address are refused for the rest of the
  window (`rate_limited`). Behind a proxy or a tunnel, install mgmt with
  `--mgmt-trusted-proxies` or `--mgmt-proxy-ca` so that it sees each
  person's address; otherwise everyone behind the proxy shares the
  proxy's (see [Behind a proxy](../reference/hyperstor-mgmt.md#behind-a-proxy)).
- **Web UI sessions.** Over HTTPS the session cookie is named
  `__Host-hs_session`, which browsers keep to the exact host. Sessions
  from before the upgrade aren't recognised: everyone logs in once more.
- **Connections to mgmt and the S3 gateway.** Each has 10 s to send a
  request's headers, and a kept connection with no request closes after
  2 minutes. Browsers and SDKs open a new one. mgmt takes request
  bodies up to 256 KiB from anyone and up to 4 MiB with a session or API
  token; larger ones get `413`.
- **VM disks.** Requests of up to 1 GiB are served, 8 MiB at a time, so
  a VM's firmware can load large files (such as a unified kernel image)
  in one request.
- **Volume clients** wait up to 30 s for a PG that can't serve yet (a
  split, a primary moving) instead of failing after about two seconds;
  see [Guarantees](../user-guide/guarantees.md#errors).
- **S3 gateways** get only the keys of their realm. A gateway serves a
  realm other than `default` once bound to it: the installer binds a
  map service host's gateway itself, and a gateway that joined with an
  `s3` token needs `hsctl realm host --host NAME --realm R` once
  (its install prints the command). Gateways of `default` need nothing.
- **Map service members** added with `hsctl member add` vote
  only once they have caught up with the leader's log (see
  [Adding and removing members](map-service.md#adding-and-removing-members)).

### Converting devices to v0.0.8's format

v0.0.8 formats new devices in a new shard format and opens devices of
the old one as they are. Once **every** node runs v0.0.8 and the
cluster is healthy, convert the old ones:

```sh
hsctl nodes                  # FORMAT: 1 for the old format, 2 for the new
hsctl device upgrade --all   # or --device ID
```

Each node converts its devices the next time it starts: restart the
storage nodes one at a time, as for the upgrade. Converting is
**one-way**: builds before v0.0.8 refuse a converted device. Convert
only once you won't go back; the details are in
[Pools and devices](pools-and-devices.md#converting-devices-to-v008s-format).

## Going back

Until devices are converted, going back to the previous build is the
same procedure with the old binaries: install them on each host in the
same order. After converting, a node of an earlier build refuses the
converted devices.

Going back from v0.0.9 to v0.0.8 also needs the cluster map in a format
v0.0.8 reads: none of the features in
[Turn new features on only after every host](#turn-new-features-on-only-after-every-host)
turned on, or turned off again first. Going back from v0.0.9 hasn't
been tried.

## When something goes wrong

- **A node doesn't come back up.** `journalctl -u hyperstord@N` on its
  host says why. Install the previous build on that host to bring it
  back, then look into it before going on.
- **`data-tls set` is refused** with `node N speaks protocol V, before
  8: upgrade it first`: node N still runs v0.0.8. Upgrade its host, then
  try again; a node's answer is remembered for up to a minute.
- **A node refuses a device** with `the device has format version N,
  newer than this build reads`: an older build met a converted device.
  Install v0.0.8 or later on that host.
- **A node refuses a device** with `the device uses features this build
  doesn't have`: an older build met a device converted to, or formatted
  with, the on-device index (format 6 needs a build that has it). Install
  that build on the host.
- **A v0.0.8 node or client stops following the map** after a feature
  was turned on mid-upgrade: it can't read the map's new format. Turn
  the feature off again, then finish the upgrade.
- **Health stays degraded** after a host: wait for recovery to end
  (`hsctl status --wait`) before the next host; with two copies
  down at once, PGs of pools whose `min` is 2 stop taking writes.

A rolling upgrade was rehearsed on a three-host test cluster from a
build made just after v0.0.7, and v0.0.8's changes were rolled out this
way to a four-host pilot; CI doesn't test upgrades between releases
yet. v0.0.9 is to be rolled out to the pilot as a release candidate
before the release.
