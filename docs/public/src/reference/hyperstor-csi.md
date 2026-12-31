# hyperstor-csi

The Kubernetes CSI driver for hyperstor volumes (stage C1, in progress).
`controller` serves CSI's Identity and Controller services on a Unix
socket, for Kubernetes' sidecars (external-provisioner, -attacher and
-resizer), and calls the cluster API as a management client. `node`, on
each Kubernetes node, serves the volumes staged there as ublk devices.

```text
usage: hyperstor-csi controller --endpoint unix:///PATH --api HOST:PORT --identity DIR --cluster-id ID [--driver-name NAME] | node --endpoint unix:///PATH --node-id NAME --meta ADDR[,ADDR...] [--identity DIR] [--hold-outage SECS] [--driver-name NAME]
```

## controller

| Option | Default | Meaning |
|---|---|---|
| `--endpoint unix:///PATH` | | The Unix socket the sidecars call (`CSI_ENDPOINT` in their manifests) |
| `--api HOST:PORT` | | The cluster API |
| `--identity DIR` | | The management client's certificate: `admin.crt`, `admin.key` and `root.crt` in `DIR`, from `hsctl token create --role mgmt` and a join. Bind it to the realms the Kubernetes cluster may use (`hsctl realm client`) |
| `--cluster-id ID` | | Names the Kubernetes cluster, such as the UID of its `kube-system` namespace. Volume ids are derived from it and each volume's CSI name, so a retried request finds the volume it made; two Kubernetes clusters sharing one hyperstor cluster need different ids |
| `--driver-name NAME` | `csi.hyperstor.io` | The CSIDriver's name |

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
a filesystem or a raw block device. Sizes are rounded up to 4 KiB; a
claim naming no size gets 1 GiB. Deleting a PersistentVolume moves its
volume to the trash, with the pool's grace (`hsctl trash`). Snapshots
and clones come in a later stage.
