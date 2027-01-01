# hyperstor-csi

The Kubernetes CSI driver for hyperstor volumes (stage C1).
`controller` serves CSI's Identity and Controller services on a Unix
socket, for Kubernetes' sidecars (external-provisioner, -attacher and
-resizer), and calls the cluster API as a management client. `node`, on
each Kubernetes node, serves the volumes staged there as ublk devices.
[Kubernetes](../admin-guide/kubernetes.md) installs both with the Helm
chart.

```text
usage: hyperstor-csi controller --endpoint unix:///PATH --api ADDR[,ADDR...] --identity DIR [--identity-secret [NS/]NAME] --cluster-id ID [--node-identities] [--namespace NS] [--driver-name NAME] | node --endpoint unix:///PATH --node-id NAME --meta ADDR[,ADDR...] [--identity DIR [--api ADDR[,ADDR...]] [--namespace NS]] [--hold-outage SECS] [--driver-name NAME]
```

## controller

| Option | Default | Meaning |
|---|---|---|
| `--endpoint unix:///PATH` | | The Unix socket the sidecars call (`CSI_ENDPOINT` in their manifests) |
| `--api ADDR[,ADDR...]` | | The cluster API, `HOST:PORT` of each map service member. A call goes to the one that served the last, and on to the next while one is unreachable or isn't the leader for what only the leader does |
| `--identity DIR` | | The management client's certificate: `admin.crt`, `admin.key` and `root.crt` in `DIR`, from `hsctl token create --role mgmt` and a join. Bind it to the realms the Kubernetes cluster may use (`hsctl realm client`) |
| `--identity-secret [NS/]NAME` | none | The Secret `--identity` is mounted from, in the pod's namespace unless `NS/` is given. The controller then renews its certificate, good for 30 days, once past two thirds of its life, and writes it back there; its service account needs `patch` on that Secret. Without it, renew the certificate yourself (`hsctl cert renew`). Changed files are taken in within a minute either way |
| `--cluster-id ID` | | Names the Kubernetes cluster, such as the UID of its `kube-system` namespace. Volume ids are derived from it and each volume's CSI name, so a retried request finds the volume it made; two Kubernetes clusters sharing one hyperstor cluster need different ids |
| `--node-identities` | off | Gives each Kubernetes Node its own `host` identity (below). The client must be let make host tokens: `hsctl realm client-tokens --client NAME --role host` |
| `--namespace NS` | the pod's | Where the node identities' Secrets are |
| `--driver-name NAME` | `csi.hyperstor.io` | The CSIDriver's name |

### Node identities

With `--node-identities`, the controller looks at the Nodes every 10
seconds. Each node gets its own `host` certificate, bound to the realms
the controller is bound to, with no step by hand:

- For a Node whose host hasn't joined, it makes a single-use host token
  named after the node (valid for an hour) and writes it, with the
  Node's uid, to Secret `hyperstor-csi-host-NODE`. A token about to
  expire is replaced.
- Once the node's plugin has joined with it, the token is taken out of
  the Secret; the Node's uid stays, as a record of which Node the host
  joined as.
- When a Node is deleted, its host's certificates are revoked
  (`hsctl cert revoke --host NODE`) and its Secret deleted. A Node made
  again under the same name, a new uid, gets a new token, and the host
  that joined as the old Node is revoked.

The controller's service account lists Nodes and reads, writes and
deletes Secrets in its namespace. A node name longer than 64 characters
can't name a host, and gets no identity.

If a node's plugin lost the answer to its join (its token is used, and
it has no certificate), revoke the host by hand,
`hsctl cert revoke --host NODE`: the controller then makes it a new
token.

## StorageClass parameters


| Parameter | Meaning |
|---|---|
| `pool` | The pool's id; absent, the project's `pool` property |
| `project` | The hyperstor project's id |
| `directoryProject` | Instead of `project`: the project by its id in a glidex directory |
| `fsType` | `ext4` (default) or `xfs` |

## node

| Option | Default | Meaning |
|---|---|---|
| `--endpoint unix:///PATH` | | The Unix socket the kubelet and node-driver-registrar call |
| `--node-id NAME` | | The Kubernetes node's name. Volumes staged here are attached under a lease labelled `csi:NAME`, and it is the host name storage nodes check realm bindings against |
| `--meta ADDR[,ADDR...]` | | The map service's members |
| `--identity DIR` | none | The node's `host` certificate: `host.crt`, `host.key` and `root.crt` in `DIR`. Renewed certificates are taken in without a restart |
| `--api ADDR[,ADDR...]` | none | The cluster API's members. With it, a plugin with no identity in `--identity` waits for its Secret from the controller (`--node-identities`), joins with the token in it if the Secret is for this Node's uid, and writes the identity to `--identity`, a directory on the host that survives restarts. It renews its certificate through these addresses after, once past two thirds of its life. Its service account reads its Node and the Secrets of its namespace |
| `--namespace NS` | the pod's | Where its Secret is, with `--api` |
| `--hold-outage SECS` | `300` | How long a read or write the cluster can't serve is held before it fails, 0–86400, as `hyperstor-ublk`'s |
| `--driver-name NAME` | `csi.hyperstor.io` | The CSIDriver's name |

The node plugin runs as root, with the host's `/dev`, `/sys` and the
kubelet's directory, and needs the `ublk_drv` module and the filesystem
tools (`blkid`, `mkfs.ext4`, `mkfs.xfs`, `resize2fs`, `xfs_growfs`).
Staging a volume attaches it and serves it as `/dev/ublkbN`; a blank
volume gets the filesystem its StorageClass names. A volume another
node's plugin holds (a lost node's) is taken from it, which fences that
node first; a volume anything else holds (a VM's disk, `hyperstor-ublk`)
is refused, naming the holder. Volumes grow online on Linux 6.16 and
later. Stopping the plugin detaches its volumes: pods using them see I/O
errors until they are staged again, so drain a node before restarting
its plugin.

## Volumes

Volumes are read-write on one node (ReadWriteOnce, ReadWriteOncePod), as
a filesystem or a raw block device. A ReadWriteOncePod volume is
published to one pod at a time. Sizes are rounded up to 4 KiB; a
claim naming no size gets 1 GiB. Deleting a PersistentVolume moves its
volume to the trash, with the pool's grace (`hsctl trash`).

## Snapshots and clones

A VolumeSnapshot is a snapshot of its volume, cut while the volume is in
use. It holds what had reached the device, as after a power cut: a
filesystem replays its journal when a copy is mounted, and a program that
needs more should flush first. A claim whose `dataSource` is a
VolumeSnapshot or another claim is a clone: it is ready at once, shares
its source's blocks, and takes space only for what is written to it. It
may be larger than its source, and its filesystem is grown when it is
first mounted. It stays in its source's pool, so its StorageClass must
name the same one, or none.

- **A PersistentVolume with snapshots isn't deleted** until they are,
  those taken with `hsctl` included; nor is one, or a snapshot, that a
  claim cloned from it still reads. Kubernetes keeps trying, and it goes
  through once the snapshots and clones are deleted. To keep the clone and
  let its source go, flatten it: `hsctl flatten-volume --id VOLUME`, the
  id being the PersistentVolume's `volumeHandle`.
- **Cloning a claim** takes a snapshot named `csi-clone-...`, which
  `hsctl snapshot list` shows and Kubernetes doesn't. The controller
  deletes it within 10 minutes of the clone's purge: leave it alone.
