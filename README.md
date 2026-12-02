# Raptyra CSI Driver for Kubernetes

A Container Storage Interface (CSI) driver for **[Raptyra](https://github.com/raptyra)** distributed block storage over **NVMe-oF/TCP**. It enables Kubernetes clusters to dynamically provision persistent volumes with synchronous replication, native multipath (`round-robin`), copy-on-write snapshots, volume cloning, online expansion, and per-volume compression.

---

## Features

- **Dynamic provisioning & deletion** via Kubernetes `StorageClass` (`ext4` default, `xfs`, and raw `Block` volumes)
- **Native NVMe/TCP multipath** — automatically discovers cluster targets and configures `iopolicy=round-robin` per subsystem
- **Zero-trust host ACLs** — grants and revokes per-node access using each worker's `/etc/nvme/hostnqn`
- **Online volume expansion** — grows both Raptyra volumes and mounted `ext4`/`xfs` filesystems live
- **Snapshots & clones** — copy-on-write `VolumeSnapshot`, snapshot restore, and direct PVC-from-PVC cloning
- **Per-StorageClass compression** — optional `lz4` or `zstd` (with `1–5` configurable replicas)
- **Cluster-CA HTTPS & JWT auth** — verifies the Raptyra Frontend Admin API (`:9092`) strictly against the cluster's CA certificate

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│ Kubernetes Cluster                                                      │
│                                                                         │
│  ┌────────────────────────────────┐   ┌──────────────────────────────┐  │
│  │ Controller Deployment          │   │ Node DaemonSet (each worker) │  │
│  │  • raptyra-csi                 │   │  • raptyra-csi               │  │
│  │  • csi-provisioner (v4.0.0)    │   │  • node-driver-registrar     │  │
│  │  • csi-attacher    (v4.5.0)    │   │                              │  │
│  │  • csi-resizer     (v1.10.0)   │   │  nvme connect (round-robin)  │  │
│  │  • csi-snapshotter (v7.0.1)    │   │  mkfs + mount / umount       │  │
│  └──────────────┬─────────────────┘   └──────────────┬───────────────┘  │
└─────────────────┼────────────────────────────────────┼──────────────────┘
                  │ HTTPS REST API (:9092, CA + JWT)   │ NVMe/TCP (:4422)
                  ▼                                    ▼
         ┌─────────────────┐                  ┌─────────────────┐
         │ Raptyra         │                  │ Raptyra NVMe    │
         │ Frontends       │                  │ Targets (all)   │
         └────────┬────────┘                  └────────┬────────┘
                  │                                    │
                  ▼                                    ▼
         ┌──────────────────────────────────────────────────────┐
         │                 Raptyra OSDs (Data)                  │
         └──────────────────────────────────────────────────────┘
```

---

## Prerequisites

| Component | Requirement |
|---|---|
| **Kubernetes** | `v1.25+` (tested on K3s `v1.36.5+k3s1` and Ubuntu 24.04 kernel `6.8`) |
| **Worker nodes** | `nvme-cli` installed, Linux kernel `5.0+` with `nvme-tcp` loaded, unique `/etc/nvme/hostnqn` |
| **Raptyra cluster** | Frontends serving HTTPS Admin REST API on `:9092`; NVMe targets reachable from workers on `:4422` |
| **Snapshots (optional)** | Kubernetes `external-snapshotter` CRDs & `snapshot-controller` (`v7.0.1` recommended to match the sidecar) |

---

## Quick Start

### 1. Prepare Kubernetes worker nodes

Run on every worker node:

```bash
# Install nvme-cli
sudo apt-get update && sudo apt-get install -y nvme-cli   # Debian / Ubuntu
# sudo dnf install -y nvme-cli                            # RHEL / Rocky / Fedora

# Load nvme-tcp kernel module and persist across reboots
sudo modprobe nvme-tcp
echo nvme-tcp | sudo tee /etc/modules-load.d/nvme-tcp.conf

# Verify host NQN exists (generated automatically by nvme-cli)
cat /etc/nvme/hostnqn
```

> **Note:** On minimal cloud images or older kernels where `modprobe nvme-tcp` is missing, install `linux-modules-extra-$(uname -r)` first.

### 2. Build (or publish) the driver container image

Build with Docker:

```bash
cd csi/
docker build -t raptyra-csi:latest .
```

If deploying to a registry (e.g., GHCR or private registry), tag and push the image and update `image:` in [deploy/controller.yaml](deploy/controller.yaml) and [deploy/node.yaml](deploy/node.yaml).

For **K3s** single-node or air-gapped clusters, import the image directly into containerd:

```bash
docker save raptyra-csi:latest -o /tmp/raptyra-csi.tar
sudo k3s ctr images import /tmp/raptyra-csi.tar
```

### 3. Install VolumeSnapshot CRDs & controller (if not already present)

Skip this step if your Kubernetes distribution already includes `snapshot.storage.k8s.io/v1`:

```bash
kubectl apply -f https://raw.githubusercontent.com/kubernetes-csi/external-snapshotter/v7.0.1/client/config/crd/snapshot.storage.k8s.io_volumesnapshotclasses.yaml
kubectl apply -f https://raw.githubusercontent.com/kubernetes-csi/external-snapshotter/v7.0.1/client/config/crd/snapshot.storage.k8s.io_volumesnapshotcontents.yaml
kubectl apply -f https://raw.githubusercontent.com/kubernetes-csi/external-snapshotter/v7.0.1/client/config/crd/snapshot.storage.k8s.io_volumesnapshots.yaml
kubectl -n kube-system apply -f https://raw.githubusercontent.com/kubernetes-csi/external-snapshotter/v7.0.1/deploy/kubernetes/snapshot-controller/rbac-snapshot-controller.yaml
kubectl -n kube-system apply -f https://raw.githubusercontent.com/kubernetes-csi/external-snapshotter/v7.0.1/deploy/kubernetes/snapshot-controller/setup-snapshot-controller.yaml
```

### 4. Create the Raptyra credentials Secret

Fetch your cluster's Admin CA certificate from any Raptyra management node (`raptyra admin ca`) and create `raptyra-csi-secret` in `kube-system`:

```bash
raptyra admin ca > /tmp/raptyra-ca.pem

kubectl -n kube-system create secret generic raptyra-csi-secret \
  --from-literal=api-endpoint="https://<RAPTYRA_FRONTEND_IP>:9092" \
  --from-literal=api-username="admin" \
  --from-literal=api-password="<ADMIN_PASSWORD>" \
  --from-file=api-ca=/tmp/raptyra-ca.pem \
  --from-literal=nvme-target-ip="<RAPTYRA_NVME_TARGET_IP>" \
  --from-literal=nvme-target-port="4422"
```

Alternatively, edit [deploy/secret.yaml](deploy/secret.yaml) and apply it instead (keep real credentials out of version control).

> **TLS verification:** When `api-endpoint` uses `https://`, the driver requires `api-ca` and refuses to start without a valid PEM CA certificate.

### 5. Deploy the CSI driver

```bash
kubectl apply -f deploy/rbac.yaml
kubectl apply -f deploy/csi-driver.yaml
kubectl apply -f deploy/controller.yaml
kubectl apply -f deploy/node.yaml
kubectl apply -f deploy/storageclass.yaml
```

Verify both pods and StorageClasses:

```bash
kubectl -n kube-system get pods -l 'app in (raptyra-csi-controller,raptyra-csi-node)'
kubectl get csidriver raptyra.csi.driver
kubectl get sc raptyra-nvme raptyra-nvme-lz4
```

Expected status:
- `raptyra-csi-controller-*`: `5/5 Running`
- `raptyra-csi-node-*`: `2/2 Running` (one per worker node)

---

## Usage Examples

### PersistentVolumeClaim + Pod (`ext4`)

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: my-raptyra-pvc
spec:
  accessModes: [ReadWriteOnce]
  storageClassName: raptyra-nvme
  resources:
    requests:
      storage: 20Gi
---
apiVersion: v1
kind: Pod
metadata:
  name: my-app
spec:
  containers:
    - name: app
      image: nginx:stable-alpine
      volumeMounts:
        - mountPath: /data
          name: vol
  volumes:
    - name: vol
      persistentVolumeClaim:
        claimName: my-raptyra-pvc
```

### Raw Block Volume

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: my-block-pvc
spec:
  accessModes: [ReadWriteOnce]
  storageClassName: raptyra-nvme
  volumeMode: Block
  resources:
    requests:
      storage: 50Gi
---
apiVersion: v1
kind: Pod
metadata:
  name: block-app
spec:
  containers:
    - name: app
      image: alpine:3.19
      command: ["sleep", "infinity"]
      volumeDevices:
        - name: block-vol
          devicePath: /dev/raptyra-vol
  volumes:
    - name: block-vol
      persistentVolumeClaim:
        claimName: my-block-pvc
```

### Online Volume Expansion

```bash
kubectl patch pvc my-raptyra-pvc -p '{"spec":{"resources":{"requests":{"storage":"40Gi"}}}}'
```

`ControllerExpandVolume` grows the volume on Raptyra, and `NodeExpandVolume` waits for the kernel block device rescan before growing `ext4` (`resize2fs`) or `xfs` (`xfs_growfs`) online.

### Snapshots & Clones

Create a `VolumeSnapshotClass` and take a snapshot:

```yaml
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshotClass
metadata:
  name: raptyra-snapshot
driver: raptyra.csi.driver
deletionPolicy: Delete
---
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata:
  name: my-snapshot
spec:
  volumeSnapshotClassName: raptyra-snapshot
  source:
    persistentVolumeClaimName: my-raptyra-pvc
```

Restore into a new PVC using `dataSource`:

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: restored-pvc
spec:
  storageClassName: raptyra-nvme
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 20Gi
  dataSource:
    name: my-snapshot
    kind: VolumeSnapshot
    apiGroup: snapshot.storage.k8s.io
```

Direct PVC-from-PVC cloning (`dataSource: { kind: PersistentVolumeClaim }`) is also supported using an automatic temporary snapshot cleaned up once the clone finishes publishing.

---

## StorageClass Parameters

| Parameter | Values | Default | Description |
|---|---|---|---|
| `replicas` | `"1"`–`"5"` | Cluster default (`3`) | Synchronous replication factor (immutable after creation) |
| `compression` | `"lz4"`, `"zstd"` | None (uncompressed) | Per-volume cold compaction codec (immutable after creation) |

Shipped StorageClasses in [deploy/storageclass.yaml](deploy/storageclass.yaml):
- `raptyra-nvme` (`replicas: "3"`, uncompressed, `allowVolumeExpansion: true`)
- `raptyra-nvme-lz4` (`replicas: "3"`, `compression: "lz4"`, `allowVolumeExpansion: true`)

---

## Supported CSI Capabilities

| Capability | Status | Details |
|---|---|---|
| Dynamic Provisioning & Delete | Yes | `CREATE_DELETE_VOLUME` via Raptyra HTTPS API |
| Attach / Detach (Host ACLs) | Yes | `PUBLISH_UNPUBLISH_VOLUME` with enforced target ACL revocation |
| Stage / Unstage (NVMe/TCP) | Yes | Connects all cluster NVMe targets and sets `iopolicy=round-robin` |
| Filesystem & Raw Block | Yes | `ext4` (default), `xfs`, and raw block bind mounts (idempotent retries) |
| Online Volume Expansion | Yes | `EXPAND_VOLUME` (controller + node resize with device-size rescan wait) |
| Volume Snapshots | Yes | `CREATE_DELETE_SNAPSHOT` with `CreationTime` reporting |
| Snapshot & PVC Clones | Yes | `CLONE_VOLUME` from `VolumeSnapshot` or `PersistentVolumeClaim` |
| Topology | Yes | Target segment (`raptyra.csi.driver/target`) |

---

## How It Works

1. **`CreateVolume`**: Calls `POST /api/v1/volumes` (or clones from a snapshot/PVC and polls until background copy completes). Names volumes `csi-<pvc-uid>`.
2. **`ControllerPublishVolume`**: Queries `/api/v1/cluster/nvme-targets` to discover all cluster portals, grants the worker's `/etc/nvme/hostnqn` (`POST /api/v1/volumes/{id}/acl/allow`), and passes the NQN (`nqn.2024-01.com.raptyra:raptyra.<uuid-no-dashes>`) and target IPs to the node.
3. **`NodeStageVolume`**: Executes `nvme connect` on the host mount namespace (`nsenter --mount=/host/proc/1/ns/mnt`) for all discovered targets, resolves the multipath block head via sysfs (`nvme-subsystem/*/subsysnqn` / `nvme-ns/*/nguid`), and writes `round-robin` to `/sys/class/nvme-subsystem/*/iopolicy`.
4. **`NodePublishVolume`**: Formats new filesystems (`mkfs.ext4 -F -E lazy_itable_init=0,lazy_journal_init=0` or `mkfs.xfs -f`) and mounts into the Pod path (checking `findmnt` first for safe idempotent retries).
5. **`NodeUnpublishVolume` / `NodeUnstageVolume` / `ControllerUnpublishVolume`**: Unmounts the Pod path, disconnects the NVMe subsystem (`nvme disconnect`), and confirms target-wide ACL revocation (`acl/deny` / `acl/close`) before Kubernetes allows reattachment elsewhere.

---

## Repository Layout

```text
csi/
├── main.go                    # CLI flags, hostnqn detection, gRPC server setup
├── driver.go                  # CSI Identity service & gRPC request logging
├── controller.go              # CSI Controller service (volumes, ACLs, clones, expand, snapshots)
├── node.go                    # CSI Node service (nvme connect, round-robin, mount, expand)
├── raptyra_api.go             # Raptyra HTTPS Admin REST client (CA pinning + JWT refresh)
├── controller_test.go         # Controller, snapshot & clone unit tests
├── node_test.go               # Node expand, multipath & idempotency unit tests
├── snapshot_retake_test.go    # Snapshot retry/recovery unit tests
├── admin_tls_test.go          # HTTPS Admin CA verification tests
├── go.mod / go.sum            # Go dependencies
├── Dockerfile                 # Multi-stage Alpine container image
├── deploy/
│   ├── rbac.yaml              # ServiceAccounts, ClusterRoles & Bindings
│   ├── secret.yaml            # Template Secret for API & NVMe settings
│   ├── csi-driver.yaml        # CSIDriver registration
│   ├── controller.yaml        # Controller Deployment + CSI sidecars
│   ├── node.yaml              # Node DaemonSet + registrar
│   └── storageclass.yaml      # raptyra-nvme & raptyra-nvme-lz4
└── README.md
```

---

## Running Unit Tests

```bash
cd csi/
go test -v ./...
```

---

## Troubleshooting

- **Controller fails to start / TLS error:** Check `kubectl -n kube-system logs deploy/raptyra-csi-controller -c raptyra-csi`. Verify `api-endpoint` uses `https://...:9092` and `api-ca` matches `raptyra admin ca`.
- **PVC stays `Pending`:** Inspect `kubectl describe pvc <name>` and `kubectl -n kube-system logs deploy/raptyra-csi-controller -c csi-provisioner`.
- **Pod stuck in `ContainerCreating`:** Check `kubectl -n kube-system logs ds/raptyra-csi-node -c raptyra-csi`. Common causes are `nvme-tcp` not loaded on the worker node or firewall blocking TCP `:4422`.
- **Device discovery timeout (`no device with nguid ... found after 30s`):** Verify connectivity to `:4422` and inspect `nvme list-subsys` and `dmesg | grep nvme` on the target node.
- **VolumeSnapshots stay `READYTOUSE: false`:** Ensure Kubernetes `VolumeSnapshot` CRDs and `snapshot-controller` are installed (Step 3).
