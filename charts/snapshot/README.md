# Snapshot Helm Chart

> Experimental feature. The agent runs as a privileged DaemonSet to perform
> CRIU checkpoint and restore operations.

This chart installs the snapshot infrastructure:

- the operator Deployment that reconciles `SnapshotJob`, `PodSnapshot`, and
  `PodSnapshotContent`
- the agent DaemonSet on eligible GPU nodes
- `snapshot-pvc`, or wiring to an existing PVC
- cluster-scoped agent and operator RBAC
- the seccomp profile CRIU needs

Install one Snapshot release for the cluster. Every node agent mounts the same
shared snapshot volume directly and watches checkpoint and restore pods in all
namespaces. Snapshot does not mount the store into workload pods; a non-target
artifact writer mounts it itself.

## Prerequisites

- Kubernetes cluster with x86_64 or arm64 GPU nodes
- NVIDIA GPU Operator 26.3 or newer
- NVIDIA kernel-mode driver 580 or newer. Some features depend on the user-mode
  driver version; see [Compatibility](../../docs/reference/compatibility.md)
- **containerd** or **CRI-O** (chart defaults to containerd; see below for CRI-O / OpenShift)
- a cluster where a privileged DaemonSet with `hostPID`, `hostIPC`, and `hostNetwork` is acceptable

The snapshot volume must support `ReadWriteMany` because agents on multiple nodes
mount it concurrently. Chart-created claims always request `ReadWriteMany` and
are retained when the Helm release is removed.

An existing `ReadWriteOnce` claim cannot be upgraded in place because PVC access
modes are immutable. When `storage.pvc.create=false`, the chart assumes the named
existing claim supports `ReadWriteMany`; verify its access mode before installing
or upgrading. To migrate, create a new RWX claim, copy the retained checkpoint
data once if it must be preserved, then set `storage.pvc.create=false` and
`storage.pvc.name` to the new claim. The old retained claim remains untouched.

When using AWS EFS, make sure a reused static PV references a real EFS file
system ID and has mount targets reachable from every GPU node. A placeholder
such as `fs-xxxx` can bind a PVC but the snapshot agent will not start because
the node cannot mount it.

## OpenShift installation

OpenShift uses CRI-O. Install with `runtime.type=crio` and
`openshift.enabled=true`. The OpenShift setting creates the SCC-use RBAC and
required-SCC pod annotations for both components: the agent uses the
`privileged` SCC and the operator uses `anyuid`. Keep `rbac.create=true` (the
default); otherwise, create equivalent SCC-use RBAC separately. The agent uses
public GHCR images by default and does not need an image pull secret; configure
`daemonset.imagePullSecrets` only for a private image override. When upgrading a
release that uses a private agent image, set the private registry pull secret in
the same Helm upgrade so the new chart defaults do not remove the required image
access.

Create a snapshot volume through an RWX-capable StorageClass, such as an EFS
StorageClass:

```bash
export RWX_STORAGE_CLASS=efs-rwx

helm upgrade --install snapshot ./charts/snapshot \
  --namespace "${NAMESPACE}" --create-namespace \
  --set storage.pvc.create=true \
  --set storage.pvc.storageClass="${RWX_STORAGE_CLASS}" \
  --set runtime.type=crio \
  --set openshift.enabled=true
```

Or reuse an existing RWX PVC in the installation namespace:

```bash
export EXISTING_RWX_PVC=snapshot-efs-pvc

helm upgrade --install snapshot ./charts/snapshot \
  --namespace "${NAMESPACE}" --create-namespace \
  --set storage.pvc.create=false \
  --set storage.pvc.name="${EXISTING_RWX_PVC}" \
  --set runtime.type=crio \
  --set openshift.enabled=true
```

## RKE2 and k3s

RKE2 and k3s relocate both the CRI socket and containerd's snapshotter storage,
so set both values together:

```bash
helm upgrade --install snapshot ./charts/snapshot \
  --namespace "${NAMESPACE}" --create-namespace \
  --set runtime.socketPath=/run/k3s/containerd/containerd.sock \
  --set runtime.storageDir=/var/lib/rancher/rke2/agent/containerd
```

For k3s use `--set runtime.storageDir=/var/lib/rancher/k3s/agent/containerd`.

`runtime.storageDir` is mounted into the agent container at the identical
absolute path it has on the host. The agent tars the overlay `upperDir` read
verbatim out of containerd's own metadata, so the path must resolve unchanged
inside the agent's mount namespace — it is not a relocatable prefix.

## Minimal install

Create the snapshot volume and the agent:

```bash
helm upgrade --install snapshot ./charts/snapshot \
  --namespace ${NAMESPACE} \
  --create-namespace \
  --set storage.pvc.create=true
```

If your cluster does not use a default storage class, also set
`storage.pvc.storageClass`.

Reuse an existing PVC instead:

```bash
helm upgrade --install snapshot ./charts/snapshot \
  --namespace ${NAMESPACE} \
  --create-namespace \
  --set storage.pvc.create=false \
  --set storage.pvc.name=my-snapshot-pvc
```

## CRD upgrades

Helm creates the CRDs in [crds/](./crds) on a fresh install and then leaves them
alone: `helm upgrade` never updates them. To close that gap the operator
Deployment runs a `crd-installer` init container before the manager starts. It
server-side applies the CRDs embedded in the `api` module — the same manifests
`make generate` mirrors into `crds/` — so every rollout converges the cluster on
definitions the running binary agrees with. Nothing to update means nothing is
written:

```bash
kubectl logs deployment/snapshot-operator -n ${NAMESPACE} -c crd-installer
```

```text
Applied CRD  {"name": "podsnapshots.nvidia.com", "action": "unchanged"}
Applied CRD  {"name": "podsnapshotcontents.nvidia.com", "action": "unchanged"}
Applied CRD  {"name": "snapshotjobs.nvidia.com", "action": "unchanged"}
CRDs already up to date, no changes applied  {"count": 3}
```

The installer runs whenever the operator pod is recreated, which a `helm upgrade`
does as soon as the image tag moves — `image.operator.tag` defaults to the
chart's `appVersion`, so a release that changes the CRDs changes the tag too. If
you pin a mutable tag such as `latest`, rebuilding it does not change the pod
spec and nothing rolls; restart the Deployment yourself to pick up new
definitions.

`rbac.create=true` grants the operator ServiceAccount `get`/`patch` on the three
CRDs in [crds/](./crds) by name, plus an unscoped `create` — RBAC cannot match
`resourceNames` on create, so that verb only ever lets the operator add a CRD,
never modify one it does not own.

Set `crdUpgrade.enabled=false` when CRDs are managed out of band, for example by
GitOps or by a cluster admin who does not want the operator holding
`apiextensions` permissions. That drops the init container and the extra RBAC —
and makes updating the CRDs your responsibility after every chart upgrade:

```bash
kubectl apply --server-side --force-conflicts -f ./charts/snapshot/crds/
```

## Verify

```bash
PVC_NAME="${PVC_NAME:-snapshot-pvc}" # match storage.pvc.name
kubectl get pvc "${PVC_NAME}" -n "${NAMESPACE}"
kubectl rollout status daemonset/snapshot-agent -n ${NAMESPACE}
kubectl get pods -n ${NAMESPACE} -l app.kubernetes.io/name=snapshot -o wide
```

## Important values

| Parameter | Meaning | Default |
|-----------|---------|---------|
| `image.operator.repository` | Operator image repository | `ghcr.io/ai-dynamo/snapshot/operator` |
| `image.agent.repository` | Agent image repository | `ghcr.io/ai-dynamo/snapshot/agent` |
| `image.agent.tag` | Agent and PageBroker image tag (empty = chart appVersion) | `""` |
| `image.pageBroker.repository` | PageBroker sidecar image repository. Always pulled at `image.agent.tag` | `ghcr.io/ai-dynamo/snapshot/pagebroker` |
| `pageBroker.transferBufferCount` | Persistent transfer slots per visible GPU | `32` |
| `pageBroker.transferChunkBytes` | Bytes per transfer slot | `134217728` |
| `pageBroker.maxPinnedBytes` | Total pinned memory limit, including allocation rounding. Zero sets no limit | `0` |
| `daemonset.imagePullSecrets` | Pull secrets for a private agent image override | `[]` |
| `daemonset.affinity` | Affinity for the agent pod. The chart adds `kubernetes.io/arch In (amd64, arm64)` to every non-empty required node selector term, so a term with `example.com/pool DoesNotExist` keeps the agent off those nodes on supported architectures. Empty and null terms still match no nodes | `{}` |
| `daemonset.runtimeClassName` | RuntimeClass for the agent pod. Set `""` to omit it when the NVIDIA runtime is containerd's default and no `nvidia` RuntimeClass exists | `nvidia` |
| `operator.resources` | CPU and memory requests/limits for the operator manager | 50m CPU / 64Mi request, 500m CPU / 256Mi limit |
| `operator.bindNewContents` | Bind new snapshots to the configured store. Enable after all agents have completed the compatible artifact-backend rollout; see [storage activation](../../docs/operations/storage.md#enable-artifact-addressing). Required for `storage.type: s3` | `false` |
| `operator.nodeSelector` | Node selector for the operator pod | `{}` |
| `operator.affinity` | Affinity rules for the operator pod | `{}` |
| `operator.tolerations` | Tolerations for the operator pod | `[]` |
| `operator.serviceAccount.annotations` | Annotations for the operator's service account, for example to bind a workload identity. Applied only with `rbac.create=true`, and a change does not restart the operator | `{}` |
| `storage.type` | Snapshot-owned storage backend | `pvc` |
| `storage.pvc.create` | Create `snapshot-pvc` instead of using an existing shared PVC | `true` |
| `storage.pvc.name` | Shared RWX snapshot volume mounted by every agent | `snapshot-pvc` |
| `storage.pvc.size` | Requested PVC size | `1Ti` |
| `storage.pvc.storageClass` | Storage class name | `""` |
| `storage.pvc.basePath` | Fixed checkpoint mount path enforced by the privileged helper | `/checkpoints` |
| `storage.s3.endpoint` | S3-compatible endpoint, an absolute http(s) URL, with `storage.type=s3` | `""` |
| `storage.s3.region` | Bucket region | `""` |
| `storage.s3.bucket` | Bucket holding the checkpoints | `""` |
| `storage.s3.prefix` | Key prefix inside the bucket; empty is the bucket root | `""` |
| `storage.s3.credentialsSecretRef` | Secret holding a shared-credentials file, mounted into PageBroker and the operator. Empty selects [workload identity](../../docs/operations/storage.md#use-workload-identity-for-s3) | `""` |
| `storage.s3.credentialsSecretKey` | Key in that Secret holding the credentials file | `credentials` |
| `storage.s3.credentialEndpoint.url` | `https` URL of an endpoint that exchanges a service-account token for temporary S3 credentials. The endpoint must implement the container-credentials protocol of the S3 clients. Empty disables it. Cannot be combined with `storage.s3.credentialsSecretRef` | `""` |
| `storage.s3.credentialEndpoint.tokenAudience` | Audience of the token presented to the endpoint. Required with `storage.s3.credentialEndpoint.url` | `""` |
| `storage.s3.credentialEndpoint.tokenExpirationSeconds` | Lifetime of the token; Kubernetes rotates it before it expires. At least 600 | `3600` |
| `storage.s3.addressing` | Bucket addressing PageBroker uses: `virtual` (its default when empty) or `path` | `""` |
| `storage.s3.allowHttp` | Accept a plain-http endpoint | `false` |
| `storage.s3.caBundleConfigMapRef` | ConfigMap holding the CA bundle for the endpoint's TLS certificate, mounted into PageBroker and the operator | `""` |
| `storage.s3.caBundleConfigMapKey` | Key in that ConfigMap holding the bundle | `ca.crt` |
| `pageBroker.staging.sizeLimit` | Cap on the memory-backed staging volume shared by the agent and PageBroker, used for a checkpoint (except GPU CustomStorage) and a staged restore. The chart lowers a value that leaves the writing container no headroom; see [How the cap is chosen](../../docs/operations/storage.md#how-the-cap-is-chosen) | `56Gi` |
| `pageBroker.maxConcurrentRequests` | Concurrent control-socket requests the daemon serves | `16` |
| `pageBroker.artifactAddressing` | Pass store configuration to a compatible PVC artifact backend. Deploy this before enabling `operator.bindNewContents` | `false` |
| `pageBroker.s3.limits` | PageBroker's S3 transfer and transaction limits, passed through as its `limits` object; `stagingBytes` defaults to the staging cap | `{}` |
| `pageBroker.transferEngine.modelStreamer` | Model Streamer reader tuning for S3 restores, passed through as the file behind `--model-streamer-config` | `{}` |
| `pageBroker.transferEngine.modelStreamer.restoreBatchBytes` | S3 restore batch and shared admission budget in bytes; an oversized file runs alone. Does not cap total staging memory | `10000000000` |
| `pageBroker.transferEngine.modelStreamer.restorePreparationSlots` | Retained batches per S3 restore, including preparation in progress; 1–20. Does not increase native download admission limits | `3` |
| `pageBroker.resources` | CPU and memory requests/limits for the PageBroker sidecar. The memory limit bounds restore prefetch into staging | 8 CPU / 32Gi request, 32 CPU / 256Gi limit |
| `daemonset.resources` | CPU and memory requests/limits for the agent. The agent's memory limit also bounds the largest CRIU image, because CRIU writes it into memory-backed PageBroker staging (a direct GPU CustomStorage checkpoint writes to the PVC instead, and is not bound by this) | 2 CPU / 1Gi request, 4 CPU / 64Gi limit |
| `seccomp.deploy` | Deploy the CRIU seccomp profile ConfigMap and init container. Use this field name; `seccomp.enabled` is not a chart value | `true` |
| `runtime.type` | CRI backend: `containerd` or `crio` | `containerd` |
| `runtime.socketPath` | CRI socket (empty = default for `runtime.type`) | `""` |
| `runtime.storageDir` | Host per-container storage dir, mounted at the identical path in the agent (empty = default for `runtime.type`) | `""` |
| `crdUpgrade.enabled` | Install and upgrade the CRDs from an operator init container (see below) | `true` |
| `crdUpgrade.logLevel` | Init container log level | `info` |
| `rbac.create` | Create agent and operator RBAC | `true` |
| `serviceAccount.annotations` | Annotations for the service account that the agent and PageBroker share, for example to bind a workload identity. Applied only with `serviceAccount.create=true`, and a change does not restart the agent | `{}` |
| `openshift.enabled` | Create required-SCC pod annotations and, when `rbac.create=true`, OpenShift SCC-use RBAC | `false` |

`storage.type` supports `pvc` and `s3`. `oci` remains a chart-owned placeholder
for a future backend and is not implemented today. See
[Storage](../../docs/operations/storage.md#other-backends) for the S3 settings
PageBroker reads.

Filesystem checkpoint and restore use POSIX.

PageBroker handles every checkpoint and restore. A GPU checkpoint uses
CustomStorage when the driver supports it, otherwise it uses the
driver-managed format. Restore follows the saved snapshot format.

PageBroker adds an 8 CPU and 32 GiB memory request to each agent pod. A node
must have this capacity plus the agent's own request, or the pod stays Pending.
Set `pageBroker.resources` for the node profile. The default transfer rings reserve 4 GiB per
GPU, or 32 GiB on an eight-GPU node, plus overhead. A lower resource request
does not reduce this allocation. Set the memory limit to cover the rings,
process memory, and CPU staging. See the
[engine design](../../docs/proposals/238-pagebroker-gpu-engine/README.md).

The existing `storage.pvc` values and release namespace also produce the resolved
`storage.yaml` configuration mounted into the operator and PageBroker. The agent
retains its existing `config.yaml` without a PVC identity block. Store identity
uses the claim-relative root `/`, not `storage.pvc.basePath`'s `/checkpoints` mount
path. No new storage-selection values or storage-class CRD are introduced; see
[storage configuration](../../docs/operations/storage.md#configuration).

See [values.yaml](./values.yaml) for the full configuration surface.

## Uninstall

```bash
helm uninstall snapshot -n ${NAMESPACE}
```

The chart does not delete checkpoint data automatically. Remove the PVC yourself
if you want to clear stored checkpoints:

```bash
PVC_NAME="${PVC_NAME:-snapshot-pvc}" # match storage.pvc.name
kubectl delete pvc "${PVC_NAME}" -n "${NAMESPACE}"
```

## Notice and disclaimer

Installing this chart causes your cluster to retrieve container images that are
not distributed with the chart, including the `busybox` image used as a
short-lived init container to write the seccomp profile (overridable via
`daemonset.initContainer.image`).

> **NOTICE AND DISCLAIMER:** This software automatically retrieves, accesses or
> interacts with external materials. Those retrieved materials are not
> distributed with this software and are governed solely by separate terms,
> conditions and licenses. You are solely responsible for finding, reviewing and
> complying with all applicable terms, conditions, and licenses, and for
> verifying the security, integrity and suitability of any retrieved materials
> for your specific use case. This software is provided "AS IS", without
> warranty of any kind. The author makes no representations or warranties
> regarding any retrieved materials, and assumes no liability for any losses,
> damages, liabilities or legal consequences from your use or inability to use
> this software or any retrieved materials. Use this software and the retrieved
> materials at your own risk.

Materials this chart causes to be retrieved:

| Image | Default reference | License | Retrieved from |
|---|---|---|---|
| Snapshot operator | `ghcr.io/ai-dynamo/snapshot/operator` | Apache-2.0 (NVIDIA) | GHCR |
| Snapshot agent | `ghcr.io/ai-dynamo/snapshot/agent` | Apache-2.0 (NVIDIA) | GHCR |
| Snapshot PageBroker | `ghcr.io/ai-dynamo/snapshot/pagebroker` | Apache-2.0 (NVIDIA) | GHCR |
| busybox init container | `busybox:1.37.0` (digest-pinned) | GPL-2.0 | Docker Hub |

Third-party attribution and corresponding source for the NVIDIA images are
shipped inside those images under `/legal/`.
