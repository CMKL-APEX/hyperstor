# Running a cluster

A Hyperstor cluster today is:

- the **map service** (`hyperstor-meta`): one member, or three or five
  that keep the map together. It holds the cluster map, detects failed
  nodes, grants map leases and serves the cluster API;
- three or more **storage nodes** (`hyperstord`), each with one or more
  devices;
- the **management service** (`hyperstor-mgmt`) on a map service host:
  the web UI, people's logins, and the cluster API on their behalf;
- on hosts that run VMs, **`hyperstor-vhost`**, which serves volumes to
  them as disks;
- where S3 clients reach the cluster, the **S3 gateway**
  (`hyperstor-s3`), one or more per realm;
- **clients**: programs using the client library, `hyperstor-ublk` and
  `hsctl`.

The cluster is described by one text file, the
[cluster file](../reference/cluster-file.md), read by the map service at
start. Hosts can also join a running cluster with a token, a storage
host can become a map service member and a member storage only, and
devices, pools and networks can be added and removed while it runs.

> **Security.** The cluster API needs a client certificate (mutual
> TLS), and the management service a login. The map service's and the
> storage nodes' data ports authenticate by the cluster's certificates
> as far as the cluster's mode says (`hsctl data-tls set --mode
> off|allow|require`), and with `--encrypt on` encrypt sessions in
> kernel TLS on networks not marked trusted. A new all-in-one cluster
> starts in `allow` with encryption; an upgraded cluster, or one whose
> [cluster file](../reference/cluster-file.md#data-tls) has no
> `data-tls` line, starts `off`, where anyone who can reach the ports
> can read and overwrite every volume. Only `require` refuses clients
> without a certificate. See
> [Authenticated connections on the storage network](managing.md#authenticated-connections-on-the-storage-network).

| Page | Covers |
|---|---|
| [Installation](installation.md) | Requirements, building, a trial cluster, joining hosts with tokens, hosts that run VMs, S3 gateways and realms |
| [Upgrading](upgrading.md) | Upgrading a running cluster host by host, what v0.0.9 changes, what waits until every host runs it, going back |
| [Managing a cluster](managing.md) | The web UI and logins, health, volumes and VM disks, object storage, tenancy, the trash, audit, operations, metrics |
| [Pools and devices](pools-and-devices.md) | Taking devices out and in, adding and removing them, weights, classes, full devices, converting devices, splitting pools, changing their copies, deleting them |
| [Planning a cluster](planning.md) | Nodes, devices, failure domains, pools, device classes, capacity, networks |
| [The map service](map-service.md) | Running `hyperstor-meta`, leases, members, making a host a member or storage only, backups and recovery |
| [Storage nodes](storage-nodes.md) | Running `hyperstord`, devices, CPUs, restarts |
| [Kubernetes](kubernetes.md) | Hyperstor volumes for pods: the CSI driver, its Helm chart, upgrades and lost nodes |
| [Failures and recovery](failures.md) | What happens when a node, device or client fails, or a device fills |
| [Measuring performance](benchmarking.md) | `hyperstor-bench` |
| [Troubleshooting](troubleshooting.md) | Common problems |
