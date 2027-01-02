# Load and drives

Where a cluster's load is, what its drives say of themselves, and what to
do about either: what storage devices measure and report, what the map
service's leader keeps, the views in the web UI and `hsctl`, and
the Advisor's rules. Part of the hyperstor design; sections keep their
numbers across documents, so `§N` in one document is the same section
everywhere (see [README.md](README.md)).

Status: **built** (2026-11-02, branch `feat/perf-heat`; §30.9, the background I/O governor, 2026-12-26, I647;
01-implementation-notes.md I247–I248, I251). D218–D222 are settled with the
owner (points 181–182 of [05-decision-log.md](05-decision-log.md)). G54
and G55 are the host checks they rest on. It builds on the metrics of
15-operations.md §16 and 19-administration.md §23.3 (D58, D59), the PG
grid (D154, D155) and the device space reports (D156).

## 30. Load and drives (D218–D222)

### 30.1 Goal and scope

An operator should see where the load is (which PGs, which volumes,
which devices) and how each drive is doing (latency as the drive serves
it, temperature, wear, link), and be told what to do about what stands
out, with the numbers behind it.

| In | Out, for now |
|---|---|
| Requests per PG on its primary, with its top volumes | Requests per PG on replicas (replication follows the primary's writes) |
| The device's own time for reads and commits, and I/Os in flight | Per-request tracing |
| What sysfs says of a drive, and its NVMe SMART / health log | Vendor and OCP logs (write amplification), the error and event logs |
| 15 minutes in the leader's memory | History: Prometheus, from each node's metrics port (15-operations.md §16) |
| Findings with a command to run | Acting on them: moving primaries, moving volumes, limits |

Why: the first three answer "where is the hot spot" and "is this drive
the problem", which the per-device request counters of D58 can't tell
apart. History and automation are later steps (§30.8) once the pilot has
shown what findings are worth.

### 30.2 What a device reports (D218, D219, D220)

Every 5 s each device sends the leader one `PerfReport` (protocol kind
80), answered `Noted`. Best effort: a lost report is a lost window.

| Part | What | Why |
|---|---|---|
| PG heat | For each PG it served as primary in the window: reads, writes, and their bytes | Every client request of a PG goes to its primary (09-replication.md §8.2), so the primary sees all of it |
| Top volumes | Per PG, the 5 volumes (lineage, branch) that sent most requests, by a space-saving sketch of 10 slots | A PG holds chunks of many volumes; the sketch keeps the heavy ones in fixed space, a count at least the true one and over it by at most the smallest kept |
| Service time | For the device's reads and commits (a round of writes and its flush): count, bytes, a histogram in 14 buckets (powers of two from 16 µs to 65 ms, then slower), the max | The drive's own time, apart from the network and replication that request latency (D58) mixes in; buckets merge across windows and devices |
| In flight | The most I/Os the device had at once | With the p99, where the drive's knee is |
| Drive | Every 30 s, and when it changes: §30.3 | A new leader has it within 30 s |

**Cost.** Counting is plain additions on the reactor's own thread, with
no atomic, lock or system call: a map entry per PG served, a short scan
of 10 slots per request, two clock reads per device I/O. 02-benchmarks.md
(2026-11-02, "Load reports") has the A/B against the build without them.

### 30.3 The drive (D220, D221)

From sysfs, as `hyperstord`'s own user, on a thread of its own every 30 s
(never a reactor: sysfs and the helper may block):

| Field | From |
|---|---|
| Model, firmware | `/sys/class/block/NAME/device/{model,firmware_rev}` |
| Temperature | The controller's hwmon, `temp1_input` |
| PCIe link: width and speed, now and at most | The controller's PCI function, `{current,max}_link_{width,speed}` |
| NUMA node of the drive, and of the reactor's core | `numa_node`; the core's `node*` link |
| Volatile write cache | `queue/write_cache` |

The NVMe SMART / health log (Get Log Page 02h) needs `CAP_SYS_ADMIN`
(Linux 6.8, `nvme_cmd_allowed`), and `hyperstord` runs as `hyperstor`.
**`hyperstor-smart`** reads it for them:

- systemd's `hyperstor-smart.socket` (`/run/hyperstor-smart/smart.sock`,
  mode 0660, group `hyperstor`, `Accept=yes`) starts one short root
  process per request, with no network, a read-only system and no
  capability but `CAP_SYS_ADMIN`, in the `hyperstor` group to open the
  shard devices (theirs, mode 0660; I251).
- A request is `health PATH`; it answers only for a path a storage node's
  `--shard` names on this host, and only for an NVMe namespace. It
  issues Get Log Page and Identify Controller (for the warning and
  critical temperatures), read commands, on the namespace's block
  device, which the kernel routes to its controller.

Why a helper rather than giving `hyperstord` the capability: the storage
daemon talks to the network and should hold no root power; the helper
does one read-only thing for named devices, and a process per request
holds nothing between them. Files and memory devices have no drive:
their reports carry service time only.

**A drive that isn't answering** (#369, I402, D331). The kernel holds
every command to an NVMe controller that is resetting, a temperature
read included, uninterruptibly, for as long as the controller stays that
way; a PCIe fault can make that hours. So:

- The thread reads the controller's `state` first: the kernel's own,
  answered without the drive. Unless it is `live`, it reads neither the
  temperature nor the SMART log, and the drive's note says `controller
  <state>: not read`.
- Each reading keeps its time. One older than 90 s (three rounds) is
  reported without temperature or SMART, noted `no reading for over 90 s:
  the drive isn't answering`: the thread is stuck in a read that began
  before the controller failed.
- Health warns `device D's drive isn't answering (<note>)`. The leader
  has the reports; a follower asks it with `DriveState`, apart from
  `LeaderState`, so a leader from before it still answers the rest.

### 30.4 The leader's view and the API (D218)

The leader keeps, in memory only: each PG's newest window (for 20 s, then
it reads as idle), and each device's last 180 windows (15 minutes) with
its newest drive reading. A new leader starts empty and fills within a
window; nothing is replicated. Another member answers the calls below
`unavailable` (`not_leader`); `hyperstor-mgmt` moves on to the leader.

| Call | Answers |
|---|---|
| `GetPgHeat` | One pool's reads, writes and bytes per second per PG, with each PG's reporting device; with `pg`, its top volumes |
| `ListDevicePerf` | Each device's samples (requests, bytes, service time with p50, p99 and buckets, in flight) and its drive; or one device's |
| `ListTopVolumes` | Volumes by requests per second, summed over their PGs' top lists (a lower bound) |
| `ListFindings` | The Advisor's findings (§30.5) |

All four are reads (`viewer`). Volumes are named by looking up (lineage,
branch): the lineage's own volume for branch 0, else the branch's
recorded owner.

### 30.5 The Advisor (D222)

Rules over the last minute (12 windows) of every device and its newest
drive reading. Each finding has a rule, a severity, its subject, the
numbers behind it, what to do, and the command if there is one. The
Advisor changes nothing.

| Rule | Severity | When | Suggests |
|---|---|---|---|
| `slow-device` | warn | Reads' or commits' p99 is 4× the median of at least 3 devices of its kind, and over 2 ms, with 20 I/Os or more | Check the drive and its node; take it out if it stays slow |
| `hot-primary` | info | Its PGs serve 2× a fair share of the cluster's requests (at least 200/s in all, over two devices) | Move the hot volumes; moving primaries is planned (§30.8) |
| `hot-volume` | info | A volume sends a quarter of the cluster's requests (at least 200/s), and a pool on NVMe only, not its own, exists | `move-volume` to that pool (D214) |
| `drive-critical` | error | The drive's critical warning bits are set | Plan to take the device out |
| `media-errors` | warn | Media and data integrity errors above zero | Watch; scrub finds what they damaged |
| `wear` | warn | 80 % of rated endurance used, or spare within 10 points of its threshold | Replace; weight 0 meanwhile |
| `thermal` | warn | Any time at a throttle level or above the warning temperature | Airflow, heatsink |
| `pcie-link` | warn | The link is narrower or slower than the drive can do | Reseat or move the drive |
| `numa` | info | The drive hangs off another NUMA node than its reactor's core | Pin the reactor (`hyperstord --cpus`) |

The thresholds are first values, from what drive makers publish and the
pilot's first numbers, to be tuned with more (I248). A finding can be
snoozed for a day in the browser that shows it.

### 30.6 Views

| Where | What |
|---|---|
| Pools → PG grid | State (with data, D155), Reads or Writes, shaded quiet to busiest; a picked PG's rates, device and top volumes |
| Nodes | A matrix of every device's last minute (requests, MiB/s, read and commit p99, in flight, temperature, wear), sortable, each cell shaded within its column; a device's panel with its drive, charts of requests, bytes and p99, a heatmap of service time by bucket over 15 minutes, and in flight against p99 |
| Volumes | The busiest volumes now; **Move to pool**, or copy, with its command |
| Overview | Requests per second over the last minute and 15 minutes, with the 15 minutes' p75; the slowest device's p75 and p99; the top 3 findings. Beside them, write and read p75 and p99 between two scrapes of the nodes' metrics |
| Advisor | Every finding, with its numbers, what to do and its command |
| `hsctl` | `pg-grid --heat read\|write [--pg N]`, `perf [--device D]`, `top-volumes [--limit N]`, `advise` |

Charts are plain SVG in the page's colours; each view polls only while
shown (every 5 s; findings every 10 s).

### 30.7 Host checks

- **G54. Reading the SMART log doesn't stall I/O.** On a drive serving a
  4 KiB random-read load at queue depth 32, read the health log every
  second for ten minutes and compare the read p99 with and without.
  Some drives serve a log page by pausing I/O; if one does, poll it less
  often or not at all for that model. Every 30 s is the default.
  Measured 2026-11-02 on the pilot's Samsung PM1733 drives (02-benchmarks.md):
  read every second for 10 minutes under 50,000 random reads a second, no
  change in p99 or p99.9; other models are open.
- **G55. Service time sees what the drive does.** On an NVMe drive
  filled to 90 % and written sustainedly, the commit p99 and the
  heatmap show garbage collection as the drive's own tools (`nvme
  smart-log`, vendor latency logs) do, and the `slow-device` rule names
  a drive slowed on purpose (a cgroup I/O limit on its node) within a
  minute.
  The rule itself is shown in the test cluster
  (`the_advisor_names_a_device_slowed_on_purpose`, I266): reads on one of
  four devices made 20 ms slower are named within 12 report windows, no
  other device is, and the finding goes once the device is fast again.
  The pilot's drives are still open: the 90 % fill, and a slowdown the
  kernel imposes rather than the test hook.

### 30.8 Later

- **Moving a PG's primary role** to another in-sync copy: a map change
  with fencing, the cheapest fix for a hot device, once the
  `hot-primary` finding has shown how often it is needed.
- **Write amplification** from the OCP datacenter log (C0h) or the FDP
  statistics log, for G23 and G39.
- **Snoozes kept by the cluster**, and findings in health and the audit
  log, once their rules are trusted.
- **Per-volume QoS limits** (10-volumes.md §10.5), the fix when the hot
  spot is one noisy volume.

### 30.9 Background work and the device's latency (D573–D575)

Configured rates (`--dedup-rate`, an undo's `--rate`, the deep scrub
rate) are ceilings a person sets once. A node can't see what makes them
too high on the day: a host's write cap, a VM's `io.max`, a host page
cache absorbing writes until it can't, other tenants of a shared disk.
It sees how long its own I/Os take. So each storage device runs a
**governor** that scales its background work down while its latency is
high, and back up once it is low (#746).

- **What it slows** (D573): dedup's passes, sweeps' marks and frees, and
  undo's rewrites (34-dedup.md §37.10), and deep scrub's reads
  (28-scrub.md). Each divides its rate by the governor's scale, in
  (0, 1]; none goes below 1 MiB/s (D566's floor). Backfill and recovery
  aren't slowed: they restore copies, and slowing them leaves data with
  fewer for longer.
- **What it watches** (D574): every second, the p90 latency of the
  device's small reads and small commits (128 KiB or less: a large I/O
  is slow because it is large), each against four times its
  **baseline**, the lowest such p90 of a second in the last hour, and
  never against less than 2 ms. The worse of the two decides. A second
  with fewer than 16 small I/Os of a kind tells nothing of it; with
  neither, it counts as quiet. No setting: the baseline is the device's
  own, measured where it runs, VM or not.
- **How it moves** (D575): in proportion, by the square root of target
  over measured each second, at most halved and at most a tenth up. A
  device at sixteen times its baseline halves its background rates in a
  second; at the target they hold; under it they come back over tens of
  seconds.
- **What it shows:** `hyperstor_background_scale_permille`,
  `hyperstor_background_backoffs_total` and
  `hyperstor_background_latency_microseconds{kind}` (the p90s and
  baselines) per device, and a log line when background work falls
  below half its rates and when it is back at full.

The governor only slows work down; a configured rate stays the most
work can run at. It reacts to latency it sees, so a cap that holds
latency flat (a host page cache, until it fills) shows late: the
configured rates stay the bound there (G81).

- **G81. Caps outside a VM show as latency inside it.** In a VM whose
  disk is limited by a cgroup `io.max` (write bandwidth, then IOPS) on
  the host, and on a disk whose host page cache absorbs writes, run a
  dedup pass or an undo past the limit and watch the governor's p90s: a
  limit that queues I/O should push small commits past the target within
  seconds and the scale down; a cache should show nothing until it
  fills, then the same. Record how long each took to show, and whether
  the scale held the host's dirty memory and the VM's leases steady.
