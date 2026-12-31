# Planning a cluster

## Nodes and devices

- Use at least as many storage nodes as the largest pool's `size`, in
  distinct failure domains, plus one so that a failed node's data can be
  copied to a stand-in (see [Failures and recovery](failures.md)). Three
  nodes run a three-copy pool; it keeps working with two copies while
  one node is down, but can't restore the third until the node returns.
- Give each node one device per CPU core you want to dedicate to
  storage. Each device has its own thread and its own port.
- Device files grow up to the size given to `hyperstord` as data is
  written. Keep that much room on the filesystem.
- Devices of different sizes are fine: each gets data in proportion to
  its capacity (its **weight**; see
  [Device weights](pools-and-devices.md#device-weights)).
- Nodes, devices and pools can be added and removed later, while the
  cluster runs (see [Managing a cluster](managing.md)): start with what
  you have.

## Node numbers and addresses

Every node has a number, unique in the cluster, and one address per
device. The addresses in the [cluster file](../reference/cluster-file.md)
and the `--shard` options of `hyperstord` must match, in the same order:
the first address listed for node 3 is node 3's first `--shard`.
Devices are numbered `node × 1000 + i`; an address can name its
device's number instead (`1002@192.0.2.21:9102`). Numbers are never
given again once a device is removed. Hosts that join with a token get
their numbers from the map service.

## Failure domains

The `rack` number of each node in the cluster file, and each pool's
`domain`, decide what two copies of a chunk may share:

| `domain` | Copies are on different | Use when |
|---|---|---|
| `device` | devices (possibly on one host) | testing on one machine |
| `host` | storage nodes | the default |
| `rack` | racks | nodes in a rack share power or a switch |

When there are fewer domains than copies, a PG gets fewer copies than
`size`: plan at least `size` domains. Pools made or changed at run time
are refused when their devices span fewer domains than their copies.

## Pools

| Setting | Guidance |
|---|---|
| `size` | 3 for data you care about; 2 halves the space but survives only one failure |
| `min` | `size - 1`: writes go on with one copy missing, and stop rather than run on one copy |
| `pgs` | a power of two; about 100 PGs per device across all pools, counting copies, spreads data evenly. It can be doubled later, and the map service doubles it by itself as devices are added (see [Splitting a pool's PGs](pools-and-devices.md#splitting-a-pools-pgs)); it can't shrink |
| `chunk` | 4 MiB (`4194304`) suits most volumes; it must be a multiple of 4096 |
| `class` | the device classes the pool places on (`nvme,ssd`); without it, every device |

Pools are declared in the cluster file, or made at run time with
`hsctl pool create`.

| Kind | For |
|---|---|
| `replicated` | Volumes and anything you can't recompute |
| `cache` | Data that can be recomputed. One copy by default; the data on a failed device is lost, and its PGs start empty elsewhere. A restart or a PG split keeps it, and a node that comes back within the pool's grace (60 s by default) keeps its PGs and their data. Expiry and eviction aren't built yet: a cache pool fills up like any other |
| `ecK+M` | Erasure coding: accepted by the cluster file but not served yet; use replicated pools |

## Device classes

Each device has a class: its kind (`nvme`, `ssd`, `hdd`, or `file` for a
device file) unless you set another. A pool that names classes places
its PGs only on those devices, so one cluster can hold a fast pool on
NVMe and a large one on hard disks. A pool mixing hard disks and flash
is refused unless forced: a replicated write waits for its slowest
copy. See [Device classes](pools-and-devices.md#device-classes).

## Capacity

- **Usable space.** A pool's usable space is its devices' space divided
  by its copies, counted so that no failure domain holds more than one
  copy of a PG: with as many hosts as copies, the smallest host bounds
  the pool. Pools that share devices share their space.
- **Volumes are thin.** A volume takes space only as it is written, so
  the volumes in a pool can add up to more than the pool holds. Watch
  the space (`hsctl pools`, the web UI) rather than the volumes'
  sizes.
- **Thresholds.** Health warns when a device passes 85 % (`nearfull`),
  devices past 90 % take no backfill (`backfillfull`), and past 95 %
  (`full`) a device refuses new data. See
  [Full devices](pools-and-devices.md#full-devices).
- **Room to recover.** When a host is lost for good, its data is copied
  onto the others. Keep enough free space below `backfillfull` on the
  remaining hosts to hold one host's data, or the copies wait for room.
- **The trash.** Deleted volumes and snapshots keep their space for
  their pool's grace period (a day by default). See
  [The trash](managing.md#the-trash).

## The map service

Run three members on three hosts (five for large clusters), so that the
map survives a lost host; one member is a single point of failure. The
installer runs the management service on the map service's hosts. See
[The map service](map-service.md#several-members).

## Network

Each storage node device needs one port reachable from every client and
every other storage node, for TCP and for UDP: storage nodes ping each
other over UDP at the same port number, and fall back to TCP for a peer
that doesn't answer (a firewall that drops UDP makes failures slower to
notice under load). The map service needs one TCP port reachable from
all of them, and its members one more between themselves. Pick ports
and firewall rules accordingly, and keep the storage network isolated
(see [Running a cluster](index.md)).

### Several networks

A host with several network ports (a management port, and fast storage
or InfiniBand ports) can carry reads, writes and replication on the
fast ones and keep the rest on the management network:

- Declare the networks in the [cluster file](../reference/cluster-file.md#network),
  each `control`, `data` or `both`, or on a running cluster with
  `hsctl network set --name fast --kind data --match "subnet
  192.0.2.0/24"` or the web UI's Networks page, which also shows each
  device's endpoints and the nodes' ports, and sets them.
- Give each device one or more `endpoint` lines on a data network. The
  device's own address (on its `node` line) stays where the map service
  reaches it.
- Install as usual. Each storage node then also listens on its devices'
  endpoints, and reaches the other nodes at their endpoints on the data
  networks it has endpoints on. A host that joined with a token proposes
  its devices' endpoints from its ports on every installer run, or, on a
  network that no port has an address on, from its other interfaces (a
  VLAN, an Open vSwitch internal interface). On a map
  service host, and on a joined host installed with `--endpoints off`,
  set them with `hsctl device endpoints` and run the installer
  again there: its nodes take the endpoints the map has for their
  devices, and restart with them.
- Clients choose too: [`hyperstor-vhost --networks`](../reference/hyperstor-vhost.md)
  for VM disks, `hyperstor-s3 --networks`, and
  [`hsctl --networks`](../reference/hsctl.md) for
  `io-test` and the volume commands. The installer gives all three
  the networks the host's own storage nodes use; on a host without
  storage, or to choose others, install with `--client-networks
  NAME,...` (`none` for devices' addresses). A client on no network uses
  devices' addresses.

#### RDMA on InfiniBand

A data network can carry reads, writes and replication by RDMA instead
of TCP over IPoIB:

- List `ib` in the network's transports: `transports tcp,ib` on its
  `network` line, or on a running cluster `hsctl network set --name fast
  --kind data --match "subnet 192.0.2.0/24" --transports tcp,ib`.
  Upgrade every storage node, client and map service member first: an
  older build can't read a map that lists it. The map service refuses
  the change, naming the node, while a storage node that is up is too
  old; it doesn't ask clients or its own other members.
- Two ends use it when both have an InfiniBand port with an address on
  that network (IPoIB) and `libibverbs` installed. Every session still
  starts on TCP and stays there otherwise, so hosts without such a port
  keep working on the same network.
- A session that stays encrypted stays on TCP; mark the network
  `trusted` where only the cluster reaches it.
- `--service-level N` (0 to 15) puts storage in an InfiniBand service
  level of its own, beside other traffic on the fabric. Use one the
  subnet manager serves.
- Changing the transports or the level makes open sessions again as
  they are next used; requests in flight are retried.
  `hyperstor_rdma_connections_total` on each node counts the sessions it
  served that moved.
- A payload region (off by default) lets sessions on queue pairs move
  large payloads from and into the buffers that hold them, with no copy
  of the transport's own. Set `HS_PAYLOAD_ARENA_MB=512` (the region's
  size in MiB, 16 or more, rounded down to a multiple of 16) in the
  environment of each storage node and client. A value that is no such
  size is said in the log and leaves the region off; 0 is off too. Each
  reactor registers the region with its InfiniBand device when it starts
  and says so in the log: twice on a storage node (once to answer, once
  to call its peers), once in a client. Every registration locks the
  whole region and counts in full against the process's locked-memory
  limit (`ulimit -l`). So allow 2 × reactors × the region on a storage
  node (2 GiB for two reactors and a region of 512 MiB) and reactors ×
  the region in a client, for each InfiniBand device they use. The
  transport's own buffers are locked too, with or without a region:
  about 200 MiB more a reactor on a storage node and about 100 MiB in a
  client (measured on ConnectX-6). The installer's units lift the limit
  (`LimitMEMLOCK=infinity`). A process started by hand under a smaller
  one, and without `CAP_IPC_LOCK`, logs each registration that failed
  and copies those payloads as without a region. `hyperstor_rdma_copied_total` on
  a node counts the payloads that still went through a copy.
- On Ethernet, see [RDMA on Ethernet (RoCE)](#rdma-on-ethernet-roce).

#### RDMA on Ethernet (RoCE)

A data network on Ethernet can carry them by RDMA too, on RoCE v2:

- List `roce` where an InfiniBand network lists `ib`: `transports
  tcp,roce` on the `network` line, or `--transports tcp,roce` with
  `hsctl network set`. The network is matched by a subnet, and it lists
  `ib` or `roce`, not both. Upgrade every storage node, client and map
  service member first, as for `ib`.
- Two ends use it when both have an RDMA device on the Ethernet port
  that has their address on that network, and `libibverbs` installed.
  The port's GID table must hold a RoCE v2 entry for the address; the
  kernel adds one when the address is set (`ibv_devinfo -v` lists the
  entries). Where the address sessions use has none, an end takes the
  first RoCE v2 entry in the network's subnet instead: a separate RoCE
  address beside the host's, as glidex keeps one on a host whose uplink
  is on Open vSwitch. Sessions still start on TCP to the host's address,
  and the installer proposes no endpoint on an address glidex keeps for
  RoCE: those carry RDMA only. An end with neither stays on TCP.
- Sessions that stay encrypted, changes on a running cluster, the
  counters and the payload region are as on InfiniBand. There is no
  service level.
- `--dscp N` (0 to 63) and `--pfc-priority N` (0 to 7) put storage in a
  traffic class of its own: every packet of its queue pairs carries the
  DSCP value and is sent in that priority (`dscp N pfc-priority N` on
  the `network` line). Use the ones the fabric keeps lossless for
  storage, by priority flow control or ECN, and set both: a port takes
  a packet's priority from one or the other, by its trust setting.
  Both are 0 unless set, which is the port's default class.
- Two ends whose ports have different MTUs use the smaller. An end from
  before protocol 32 sends packets as large as its own port takes, so
  until both are newer give their ports the same MTU.
- So far this has run on the kernel's RoCE in software (`rdma_rxe`),
  and briefly between two hosts with ConnectX cards, at a low rate and
  without priority flow control. It hasn't been tried under full load.

Nodes ping each other on every endpoint. When a port fails, its
endpoints are marked down (`hsctl nodes --json` shows `down`),
and traffic moves to the device's other endpoints, then to its other
data networks, while the node stays up: no data moves. A node is down
when it stops sending heartbeats, or when none of its endpoints answers.
Give a device at least two endpoints, on different ports, so one port's
loss leaves it reachable. An endpoint that fails repeatedly stays down
longer each time.

Put each endpoint on a port close to its device: on the same PCIe switch
or, failing that, the same CPU socket. With several ports in one subnet
(InfiniBand ports often are), Linux sends from every address through
one of them unless each address has a routing rule of its own; add
those, or traffic leaves by one port. `hyperstor-install check` warns
about endpoints without one, and fails when the port also filters
reverse paths strictly (`rp_filter` 1), where connections to the
endpoint would fail. On glidex hosts, glidex's network daemon adds them
for the subnets in its configuration (`source_routes`); on another
host, netplan can keep them, a table per port:

```yaml
network:
  version: 2
  ethernets:
    ibp12s0:
      addresses: [192.0.2.10/24]
      routes:
        - to: 192.0.2.0/24
          scope: link
          table: 101
      routing-policy:
        - from: 192.0.2.10
          table: 101
    ibp18s0:
      addresses: [192.0.2.11/24]
      routes:
        - to: 192.0.2.0/24
          scope: link
          table: 102
      routing-policy:
        - from: 192.0.2.11
          table: 102
```

Apply it with `netplan try`, then check again.

**Ports and their roles.** Each node reports its ports every 10 s, and
the map service weights each port that carries endpoints by the
bandwidth other traffic leaves it: senders spread their requests over a
device's endpoints by those weights. A port's role says what storage may
do with it (`hsctl port list` shows them):

| Role | Storage |
|---|---|
| `storage`, `converged` | uses it; the default for a port with endpoints |
| `compute` | uses it only while idle: lent once its other traffic stays under 5% of the link for 60 s, taken back within 30 s when traffic appears |
| `host`, `uplink`, `vm` | doesn't use it; `host` is the default for a port without endpoints |

On a GPU host whose InfiniBand ports are its GPUs' rails, mark them
`compute` (`hsctl port role --node N --name ibp12s0 --role
compute`, or a [`port` line](../reference/cluster-file.md#port)) and
give devices endpoints there: storage then uses the rails while jobs
leave them idle, and its devices' other endpoints, or their addresses,
while jobs run. `hsctl port lending` turns lending `off`, or to
`always`, for the cluster or one port.

**Claims.** A scheduler that knows when its jobs need the rails says so
rather than waiting for their traffic: with an `orchestrator`
certificate (`hsctl token create --role orchestrator --name
NAME`, then `enroll` on its host), it claims a port for a job
(`hsctl claim port`, or the API's `ClaimPort`) and renews the
claim while the job runs. A claimed port is taken back from storage at
once, and an exclusive claim keeps storage off it until the claim is
released or lapses. The orchestrator's certificate may claim, renew,
release and list its own claims, and list ports, and nothing else.
