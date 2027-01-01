#!/usr/bin/env bash
# The CSI driver on Kubernetes (spec/31-csi.md §34.8): a hyperstor cluster
# installed on this host, requiring authenticated connections, and a kind
# cluster of three nodes running the driver's image from its Helm chart.
#
# Installs hyperstor on the host (systemd units, /etc/hyperstor) and loads
# ublk_drv, so it is for a machine that is thrown away: CI's. It refuses
# to run elsewhere unless HS_KIND_THROWAWAY=1.
#
# Usage: scripts/csi-kind.sh [BIN_DIR]   (default target/release)
set -euo pipefail

if [[ -z ${GITHUB_ACTIONS:-} && -z ${HS_KIND_THROWAWAY:-} ]]; then
  echo "installs hyperstor on this host: set HS_KIND_THROWAWAY=1 if it may" >&2
  exit 2
fi
BIN=$(realpath "${1:-target/release}")
REPO=$(realpath "$(dirname "$0")/..")
WORK=$(mktemp -d)
NS=hyperstor-csi
IMAGE=ghcr.io/cmkl-apex/hyperstor-csi:kind

step() { printf '\n== %s\n' "$*"; }
die() { echo "FAILED: $*" >&2; exit 1; }
# until_ok WHAT SECONDS COMMAND...: retries the command until it succeeds.
until_ok() {
  local what=$1 end=$((SECONDS + $2)); shift 2
  until "$@" >"$WORK/last" 2>&1; do
    ((SECONDS < end)) || { cat "$WORK/last" >&2; die "timed out: $what"; }
    sleep 2
  done
}
# The id an `hsctl ... create` names: `(id N)`.
id_of() { sed -n 's/.*(id \([0-9]*\).*/\1/p' | head -1; }
hs() { sudo hsctl "$@"; }

diagnose() {
  local rc=$?
  ((rc == 0)) && return
  set +e
  step "what went wrong"
  kubectl get nodes,pods,pvc,pv,volumeattachments -A -o wide
  kubectl get volumesnapshots,volumesnapshotcontents -A -o wide
  kubectl get events -A --sort-by=.lastTimestamp | tail -40
  for c in controller node; do
    kubectl -n $NS logs -l app.kubernetes.io/component=$c --all-containers --prefix --tail=60
  done
  sudo journalctl -u 'hyperstor*' --no-pager -n 60
  hs status
  exit $rc
}
trap diagnose EXIT

step "ublk and the network"
sudo modprobe ublk_drv
docker network inspect kind >/dev/null 2>&1 ||
  docker network create -d bridge --subnet 172.30.0.0/16 --gateway 172.30.0.1 kind >/dev/null
HOST=$(docker network inspect kind -f '{{range .IPAM.Config}}{{.Gateway}} {{end}}' | tr ' ' '\n' | grep -m1 '\.')

step "hyperstor on $HOST"
cat >"$WORK/cluster.txt" <<END
cluster 7
data-tls require
node 0 rack 0 $HOST:9100
pool 1 vol replicated size 1 min 1 pgs 32 chunk 4194304 domain host
END
sudo "$BIN/hyperstor-install" install --cluster "$WORK/cluster.txt" --role both --node 0 \
  --map "$HOST:8849" --size-gib 8 --mgmt-listen loopback
hs status --wait 60
hs data-tls status

step "a realm, a project and the controller's identity"
hs realm create --name k8s
TENANT=$(hs tenant create --name kind | tee /dev/stderr | id_of)
hs realm tenant --tenant "$TENANT" --realm k8s
PROJECT=$(hs project create --tenant "$TENANT" --name apps | tee /dev/stderr | id_of)
(umask 077; sudo hsctl token create --role mgmt --name k8s-kind >"$WORK/token" 2>/dev/null)
"$BIN/hsctl" enroll --file "$WORK/token" --api "$HOST:8850" --out "$WORK/identity"
hs realm client --client k8s-kind --realm k8s
hs realm client-tokens --client k8s-kind --role host

step "Kubernetes"
cat >"$WORK/kind.yaml" <<'END'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
  - &worker
    role: worker
    # ublk devices appear in the host's /dev.
    extraMounts: [{hostPath: /dev, containerPath: /dev}]
  - *worker
END
kind create cluster --name hs --config "$WORK/kind.yaml" --wait 180s
mkdir "$WORK/image" && cp "$BIN/hyperstor-csi" "$WORK/image/"
docker build -q -t $IMAGE -f "$REPO/deploy/images/hyperstor-csi/Dockerfile" "$WORK/image"
kind load docker-image --name hs $IMAGE

step "Kubernetes' snapshot controller"
SNAPSHOTTER=v8.7.1
git clone -q --depth 1 --branch $SNAPSHOTTER \
  https://github.com/kubernetes-csi/external-snapshotter "$WORK/snapshotter"
kubectl apply -k "$WORK/snapshotter/client/config/crd"
kubectl apply -k "$WORK/snapshotter/deploy/kubernetes/snapshot-controller"
# Its manifest names the release before.
kubectl -n kube-system set image deployment/snapshot-controller \
  snapshot-controller=registry.k8s.io/sig-storage/snapshot-controller:$SNAPSHOTTER

step "the chart"
kubectl create namespace $NS
kubectl label namespace $NS pod-security.kubernetes.io/enforce=privileged
kubectl -n $NS create secret generic hyperstor-csi-controller \
  --from-file="$WORK/identity/admin.crt" --from-file="$WORK/identity/admin.key" \
  --from-file="$WORK/identity/root.crt"
cat >"$WORK/values.yaml" <<END
clusterId: $(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}')
cluster:
  api: ["$HOST:8850"]
  meta: ["$HOST:8849"]
image: {tag: kind}
node:
  # The control plane's node has no ublk devices here.
  tolerations: []
snapshots:
  enabled: true
  classes: [{name: hs-snap}]
storageClasses:
  - {name: hs-ext4, pool: 1, project: $PROJECT, default: false}
  - {name: hs-xfs, pool: 1, project: $PROJECT, fsType: xfs}
END
helm install csi "$REPO/deploy/helm/hyperstor-csi" -n $NS -f "$WORK/values.yaml" --wait --timeout 5m
kubectl -n $NS get pods -o wide

step "each worker has an identity of its own, and its token is gone"
for n in hs-worker hs-worker2; do
  docker exec $n test -s /var/lib/hyperstor-csi/identity/host.key || die "$n has no key"
  token_gone() {
    [[ $(kubectl -n $NS-nodes get secret "hyperstor-csi-host-$1" -o json | jq -r '.data | keys | join(",")') == node-uid ]]
  }
  until_ok "$n's token taken out of its Secret" 60 token_gone $n
done

step "who may read and change what"
can() { kubectl auth can-i "$1" "$2" -n "$3" --as="system:serviceaccount:$NS:csi-$4" 2>/dev/null || true; }
[[ $(can patch secret/hyperstor-csi-controller $NS controller) == yes ]] || die "the controller can't renew its certificate"
[[ $(can get secret/hyperstor-csi-controller $NS node) == no ]] || die "node plugins can read the controller's key"
[[ $(can list secrets $NS-nodes node) == no ]] || die "node plugins can list the nodes' tokens"

# claim NAME CLASS SIZE [MODE] [ACCESS] [SOURCE], the source as
# VolumeSnapshot/NAME or PersistentVolumeClaim/NAME
claim() {
  local from=""
  case ${6:-} in
    VolumeSnapshot/*) from="dataSource: {apiGroup: snapshot.storage.k8s.io, kind: VolumeSnapshot, name: ${6#*/}}" ;;
    PersistentVolumeClaim/*) from="dataSource: {kind: PersistentVolumeClaim, name: ${6#*/}}" ;;
  esac
  kubectl apply -f - <<END
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: $1}
spec:
  storageClassName: $2
  volumeMode: ${4:-Filesystem}
  accessModes: [${5:-ReadWriteOnce}]
  resources: {requests: {storage: $3}}
  $from
END
}
# pod NAME CLAIM NODE [block]
pod() {
  local use="volumeMounts: [{name: v, mountPath: /data}]"
  [[ ${4:-} == block ]] && use="volumeDevices: [{name: v, devicePath: /dev/vol}]"
  kubectl apply -f - <<END
apiVersion: v1
kind: Pod
metadata: {name: $1}
spec:
  nodeName: $3
  terminationGracePeriodSeconds: 1
  containers:
    - name: c
      image: $IMAGE
      command: [sleep, infinity]
      $use
  volumes: [{name: v, persistentVolumeClaim: {claimName: $2}}]
END
}
ready() { kubectl wait --for=condition=Ready "pod/$1" --timeout=180s; }
# No spaces: what runs in a pod.
in_pod() { local p=$1; shift; kubectl exec "$p" -- sh -ec "$*"; }

# grown POD MIB: its filesystem is larger than that.
grown() { (($(in_pod "$1" 'df -BM --output=size /data | tail -1 | tr -dc 0-9') > $2)); }

for fs in ext4 xfs; do
  step "$fs: written on one node, read on the other, grown online"
  claim data-$fs hs-$fs 400Mi
  pod a-$fs data-$fs hs-worker; ready a-$fs
  [[ $(in_pod a-$fs 'stat -f -c %T /data') == "${fs/ext4/ext2/ext3}" ]] || die "not $fs"
  in_pod a-$fs 'dd if=/dev/urandom of=/data/f bs=1M count=100 conv=fsync 2>/dev/null; sha256sum /data/f > /data/sum; sync'
  kubectl delete pod a-$fs --wait
  pod b-$fs data-$fs hs-worker2; ready b-$fs
  in_pod b-$fs 'sha256sum -c /data/sum'
  kubectl patch pvc data-$fs -p '{"spec":{"resources":{"requests":{"storage":"800Mi"}}}}'
  until_ok "$fs grown" 180 grown b-$fs 650
  in_pod b-$fs 'sha256sum -c /data/sum'
done

for fs in ext4 xfs; do
  step "$fs: a snapshot restored larger, and a clone beside its source"
  kubectl apply -f - <<END
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata: {name: snap-$fs}
spec:
  volumeSnapshotClassName: hs-snap
  source: {persistentVolumeClaimName: data-$fs}
END
  kubectl wait --for=jsonpath='{.status.readyToUse}'=true volumesnapshot/snap-$fs --timeout=120s
  in_pod b-$fs 'echo later > /data/later; sync'
  claim restored-$fs hs-$fs 1200Mi Filesystem ReadWriteOnce VolumeSnapshot/snap-$fs
  claim cloned-$fs hs-$fs 800Mi Filesystem ReadWriteOnce PersistentVolumeClaim/data-$fs
  pod r-$fs restored-$fs hs-worker; pod k-$fs cloned-$fs hs-worker2
  ready r-$fs; ready k-$fs
  in_pod r-$fs 'sha256sum -c /data/sum; test ! -e /data/later; echo mine > /data/mine; sync'
  grown r-$fs 1000 || die "the restored $fs wasn't grown"
  in_pod k-$fs 'sha256sum -c /data/sum; grep -q later /data/later; test ! -e /data/mine'
done

step "a snapshot goes once what was restored from it is deleted"
kubectl delete volumesnapshot snap-ext4 --wait=false
sleep 10
content=$(kubectl get volumesnapshotcontent -o json |
  jq -r '.items[] | select(.spec.volumeSnapshotRef.name == "snap-ext4") | .metadata.name')
[[ -n $content ]] || die "the snapshot went from under a restored volume"
kubectl delete pod r-ext4 k-ext4 --wait
kubectl delete pvc restored-ext4 cloned-ext4 --wait
until_ok "the snapshot deleted" 300 bash -c "! kubectl get volumesnapshotcontent $content"

step "raw block"
claim raw hs-ext4 64Mi Block
pod raw-a raw hs-worker block; ready raw-a
in_pod raw-a 'test -b /dev/vol; echo hyperstor | dd of=/dev/vol bs=4096 conv=sync,fsync 2>/dev/null'
kubectl delete pod raw-a --wait
pod raw-b raw hs-worker2 block; ready raw-b
[[ $(in_pod raw-b 'head -c 9 /dev/vol') == hyperstor ]] || die "raw data lost"

step "ReadWriteOncePod"
claim one hs-ext4 64Mi Filesystem ReadWriteOncePod
pod one-a one hs-worker; ready one-a

step "a lost node's volume is taken over"
pvname=$(kubectl get pvc data-ext4 -o jsonpath='{.spec.volumeName}')
# Killed, not stopped: nothing there lets go of its volumes.
docker kill hs-worker2
kubectl wait --for=condition=Ready=false node/hs-worker2 --timeout=180s ||
  kubectl wait --for=condition=Ready=unknown node/hs-worker2 --timeout=60s
kubectl taint node hs-worker2 node.kubernetes.io/out-of-service=nodeshutdown:NoExecute
until_ok "the lost node's pods gone" 180 bash -c '! kubectl get pod b-ext4'
pod c-ext4 data-ext4 hs-worker
kubectl wait --for=condition=Ready pod/c-ext4 --timeout=300s
in_pod c-ext4 'sha256sum -c /data/sum; echo more > /data/more; sync'
echo "$pvname moved"

step "a removed Node's host is revoked"
kubectl delete node hs-worker2
no_secret() { ! kubectl -n $NS-nodes get secret hyperstor-csi-host-hs-worker2; }
until_ok "hs-worker2's Secret deleted" 90 no_secret
hs token list --json | jq -e '[.tokens[] | select(.name == "hs-worker2" and .used)] | length > 0 and all(.revoked)' ||
  die "hs-worker2's host isn't revoked"

step "a deleted claim's volume goes to the trash"
kubectl delete pod c-ext4 one-a --wait
kubectl delete pvc data-ext4 one --wait
until_ok "its PersistentVolume deleted" 120 bash -c "! kubectl get pv $pvname"
hs trash list | tee "$WORK/trash"
grep -q "$pvname" "$WORK/trash" || die "$pvname isn't in the trash"

step "all passed"
