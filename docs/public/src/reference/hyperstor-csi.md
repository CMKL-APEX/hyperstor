# hyperstor-csi

The Kubernetes CSI driver for hyperstor volumes (stage C1, in progress).
`controller` serves CSI's Identity and Controller services on a Unix
socket, for Kubernetes' sidecars (external-provisioner, -attacher and
-resizer), and calls the cluster API as a management client. The node
plugin, which serves volumes as ublk devices on each Kubernetes node,
comes next; until then volumes it makes can't be mounted by pods.

```text
usage: hyperstor-csi controller --endpoint unix:///PATH --api HOST:PORT --identity DIR --cluster-id ID [--driver-name NAME]
```

| Option | Default | Meaning |
|---|---|---|
| `--endpoint unix:///PATH` | | The Unix socket the sidecars call (`CSI_ENDPOINT` in their manifests) |
| `--api HOST:PORT` | | The cluster API |
| `--identity DIR` | | The management client's certificate: `admin.crt`, `admin.key` and `root.crt` in `DIR`, from `hsctl token create --role mgmt` and a join. Bind it to the realms the Kubernetes cluster may use (`hsctl realm client`) |
| `--cluster-id ID` | | Names the Kubernetes cluster, such as the UID of its `kube-system` namespace. Volume ids are derived from it and each volume's CSI name, so a retried request finds the volume it made; two Kubernetes clusters sharing one hyperstor cluster need different ids |
| `--driver-name NAME` | `csi.hyperstor.io` | The CSIDriver's name |

A StorageClass's parameters:

| Parameter | Meaning |
|---|---|
| `pool` | The pool's id; absent, the project's `pool` property |
| `project` | The hyperstor project's id |
| `directoryProject` | Instead of `project`: the project by its id in a glidex directory |
| `fsType` | `ext4` (default) or `xfs` |

Volumes are read-write on one node (ReadWriteOnce, ReadWriteOncePod), as
a filesystem or a raw block device. Sizes are rounded up to 4 KiB; a
claim naming no size gets 1 GiB. Deleting a PersistentVolume moves its
volume to the trash, with the pool's grace (`hsctl trash`). Snapshots
and clones come in a later stage.
