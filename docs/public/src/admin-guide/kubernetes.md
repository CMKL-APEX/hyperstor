# Kubernetes

The [CSI driver](../reference/hyperstor-csi.md) gives Kubernetes pods
Hyperstor volumes: a PersistentVolumeClaim makes one, the node that runs
the pod serves it as a block device (ublk) and mounts it, and it follows
the pod to another node. This page goes from a running cluster to a
first claim.

## Before you start

- **A trusted storage network.** Every Kubernetes node talks to the map
  service and the storage nodes itself, over the storage network, with a
  certificate of its own. Pods' data is encrypted on the way only where
  the cluster encrypts (`hsctl data-tls set --encrypt on`, on networks
  not marked trusted). Don't connect the nodes of a Kubernetes cluster
  you don't trust.
- **Kubernetes 1.33 or later**, on x86-64 nodes running Linux 6.16 or
  later with the `ublk_drv` module (on Ubuntu, in
  `linux-modules-extra`). On older kernels volumes work, but grow only
  after their pod is stopped and started again.
- **Helm**, and an administrator's `hsctl`.

## 1. Let the Kubernetes cluster in

The driver's controller is a management client, bound to a
[realm](installation.md#realms) so that it reaches nothing else. Give
each Kubernetes cluster a name and a client of its own:

```sh
hsctl realm create --name k8s
hsctl tenant create --name apps            # prints its id, here 1
hsctl realm tenant --tenant 1 --realm k8s
hsctl project create --tenant 1 --name web # prints its id, here 2
(umask 077; sudo hsctl token create --role mgmt --name k8s-prod > token)
hsctl enroll --file token --api 192.0.2.10:8850 --out identity
hsctl realm client --client k8s-prod --realm k8s
hsctl realm client-tokens --client k8s-prod --role host
```

The last line lets the controller join the Kubernetes nodes: each gets a
host certificate bound to the same realm.

## 2. Install the driver

```sh
kubectl create namespace hyperstor-csi
kubectl label namespace hyperstor-csi pod-security.kubernetes.io/enforce=privileged
kubectl -n hyperstor-csi create secret generic hyperstor-csi-controller \
    --from-file=identity/admin.crt --from-file=identity/admin.key \
    --from-file=identity/root.crt
rm -r identity token
```

Describe the cluster in `values.yaml`, with every map service member:

```yaml
# kubectl get namespace kube-system -o jsonpath='{.metadata.uid}'
clusterId: 6f1d2c9e-0000-0000-0000-000000000000
cluster:
  api: ["192.0.2.10:8850", "192.0.2.11:8850", "192.0.2.12:8850"]
  meta: ["192.0.2.10:8849", "192.0.2.11:8849", "192.0.2.12:8849"]
storageClasses:
  - name: hyperstor
    pool: 1
    project: 2
```

```sh
helm install csi oci://ghcr.io/cmkl-apex/charts/hyperstor-csi \
    --version VERSION -n hyperstor-csi -f values.yaml --wait
```

`VERSION` is a release's, without the `v`. From a checkout, install
`deploy/helm/hyperstor-csi` instead, with `--set image.tag=vVERSION`. The
chart's `values.yaml` describes every setting.

- **`clusterId` must never change:** volume ids are derived from it.
- **The controller renews its certificate** in the Secret by itself. If
  it was stopped for so long that the certificate expired (up to 30
  days), enrol again and replace the Secret.
- **The nodes' join tokens** are kept in a namespace of their own,
  `hyperstor-csi-nodes`, which the chart makes.

## 3. Claim a volume

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: data
spec:
  storageClassName: hyperstor
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 10Gi
```

A pod that uses the claim gets an ext4 filesystem (`fsType: xfs` in the
StorageClass for xfs), or the raw device with `volumeMode: Block`. Raise
the claim's `storage` to grow it while it is in use. Deleting the claim
moves the volume to the [trash](managing.md), from which `hsctl trash
restore` brings it back while the pool's grace lasts.

## Snapshots and clones

A claim can start as a copy of another, in the same namespace and at
least as large:

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: data-copy
spec:
  storageClassName: hyperstor
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 10Gi
  dataSource:
    kind: PersistentVolumeClaim
    name: data
```

VolumeSnapshots need Kubernetes' snapshot CRDs and its snapshot
controller, once per Kubernetes cluster. Many distributions have them
(`kubectl get crd volumesnapshots.snapshot.storage.k8s.io`); otherwise:

```sh
git clone --depth 1 --branch v8.7.1 https://github.com/kubernetes-csi/external-snapshotter
kubectl apply -k external-snapshotter/client/config/crd
kubectl apply -k external-snapshotter/deploy/kubernetes/snapshot-controller
```

Then turn them on in `values.yaml`, and `helm upgrade`:

```yaml
snapshots:
  enabled: true
  classes:
    - name: hyperstor
```

```yaml
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata:
  name: data-monday
spec:
  volumeSnapshotClassName: hyperstor
  source:
    persistentVolumeClaimName: data
```

To restore it, make a claim whose `dataSource` has `apiGroup:
snapshot.storage.k8s.io`, `kind: VolumeSnapshot` and the snapshot's name.
A snapshot, or a claim that was copied, isn't deleted while a copy still
reads it; see [Snapshots and
clones](../reference/hyperstor-csi.md#snapshots-and-clones).

## Upgrading, and restarting nodes

**Stopping a node's plugin stops the volumes it serves:** pods there see
I/O errors until they are started again. So an upgrade
(`helm upgrade`) replaces the controller at once, and each node's plugin
only when its pod is deleted:

```sh
kubectl drain NODE --ignore-daemonsets --delete-emptydir-data
kubectl -n hyperstor-csi delete pod -l app.kubernetes.io/component=node \
    --field-selector spec.nodeName=NODE
kubectl uncordon NODE
```

## When a node is lost

Kubernetes doesn't move a lost node's volumes until it is told that the
node is really down. Once you are sure, taint it, and its pods start
elsewhere:

```sh
kubectl taint node NODE node.kubernetes.io/out-of-service=nodeshutdown:NoExecute
```

The next node takes the volume over and shuts the lost one out first, so
a node that was only cut off can't write to it any more. Delete the Node
if it isn't coming back: its host certificate is then revoked.

## If something is wrong

| You see | Look at |
|---|---|
| Node plugin pods not ready | `kubectl -n hyperstor-csi logs POD -c hyperstor-csi`: waiting for its token means the controller isn't making them; check its log and `realm client-tokens` |
| A claim stays `Pending` | `kubectl describe pvc`: the pool, the project, or a name the controller's realm doesn't reach (`outside_realm`) |
| A PersistentVolume stays `Released`, or a VolumeSnapshotContent stays | `kubectl describe` it: snapshots or copies that still need it (`hsctl snapshot list --id VOLUME`); delete them first, or flatten the copy |
| A pod stays `ContainerCreating` | `kubectl describe pod`: a volume held by a VM or `hyperstor-ublk` is refused, naming the holder |
| A node joined once and lost its certificate | `hsctl cert revoke --host NODE`; the controller makes it a new token |
