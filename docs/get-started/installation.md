# Installation

Snapshot installs as a single per-cluster Helm release. Install one release for
the cluster: every node agent watches checkpoint and restore pods in all
namespaces. Install it in its own namespace, and run GPU workloads in separate
namespaces.

Review the [Prerequisites](prerequisites.md) before installing.

## What the Chart Installs

- The operator Deployment, which reconciles `SnapshotJob`, `PodSnapshot`, and
  `PodSnapshotContent`.
- The node agent DaemonSet on eligible GPU nodes. It runs privileged to perform
  checkpoint and restore.
- The snapshot volume claim, `snapshot-pvc`, or the wiring to an existing claim.
- Cluster-scoped RBAC for the agent and the operator.
- The seccomp profile that CRIU needs.
- With `podGroups.enabled` (alpha), the coordinator DaemonSet and its
  ServiceAccount. With `rbac.create`, the chart creates its ClusterRole and
  ClusterRoleBinding. The operator issues the TLS certificate by default.
  See [Pod Groups](../reference/helm-values.md#pod-groups).

## Allow the Privileged Node Agent

The node agent needs elevated privileges to checkpoint and restore processes:

- The `snapshot-agent` DaemonSet runs privileged, with `hostPID`, `hostIPC`, and
  `hostNetwork`, so it can run CRIU and `cuda-checkpoint` against live processes
  on the node. Workloads do not need to be privileged. Only the agent does.
- The agent's namespace must allow privileged pods. On clusters that enforce
  [Pod Security Standards](https://kubernetes.io/docs/concepts/security/pod-security-standards/),
  apply the `privileged` level, or an equivalent exception, to that namespace
  before you install.
- CRIU needs a seccomp profile to checkpoint and restore. The chart installs the
  profile the agent needs.

## Install from a Release

Install the published chart. Replace `<version>` with the release you want from
the [releases page](https://github.com/ai-dynamo/snapshot/releases). Every
command on this page uses the same placeholder.

```bash
helm install snapshot oci://ghcr.io/ai-dynamo/snapshot/snapshot \
  --version <version> \
  --namespace snapshot --create-namespace
```

For every value you can set, see [Helm Chart Values](../reference/helm-values.md).

### Snapshot Volume

- By default, the chart creates a `ReadWriteMany` snapshot volume that every
  snapshot shares.
- If your cluster has no default storage class, add
  `--set storage.pvc.storageClass=<storage-class>`.
- To reuse an existing `ReadWriteMany` claim, add
  `--set storage.pvc.create=false --set storage.pvc.name=<pvc-name>`. The chart
  does not check the claim's access mode, so verify that it is `ReadWriteMany`
  before you install.

See [Configure Storage](../operate/configure-storage.md) for the volume model and
other options.

### Node Agent Resources

- Each agent pod runs two containers: the agent and the PageBroker sidecar.
  PageBroker stages snapshot data in memory and publishes it to the snapshot
  volume.
- By default, the agent pod requests 10 CPU and 33Gi of memory on each GPU node.
- The pod's memory limit sets the largest snapshot it can take.

See [PageBroker Staging](../operate/configure-storage.md#pagebroker-staging) for how to
size it.

### Coordinator Resources

With `podGroups.enabled`, each coordinator Pod requests 100m CPU and 128Mi of
memory by default. Its limits are 1 CPU and 2Gi of memory. See
[Pod Groups](../reference/helm-values.md#pod-groups).

## Built-in Coordinator TLS

The operator issues the coordinator's TLS certificate only when it runs with
all five coordinator TLS flags: `--coordinator-tls-namespace`,
`--coordinator-ca-secret`, `--coordinator-tls-secret`, `--coordinator-ca-bundle`
and `--coordinator-server-name`.
With `podGroups.enabled`, the chart sets these flags unless you bring your
own certificate with `coordinator.tls`. Pod groups are off by default, so a
default installation issues no coordinator certificate.

The issuer identifies its resources with both
`app.kubernetes.io/managed-by: snapshot-operator` and
`app.kubernetes.io/component: coordinator-tls`. It requires type `Opaque` for
the CA Secret and `kubernetes.io/tls` for the serving Secret. If these labels
or the Secret type differ, the issuer leaves the existing resource unchanged
and logs a name collision. Set the flag shown in the error to an unused name,
or ask the resource owner to free the configured name.

The chart derives the issuer's resource names from the release name. If those
names are in use by other resources, install with a different release name or
set `fullnameOverride` to an unused name.

The built-in issuer generates ECDSA P-256 keys. It creates a CA that is valid
for 10 years and replaces it only when it is missing, invalid, or expired.
A serving certificate has a one-year lifetime. Its chain works only while
the CA is valid. The issuer renews the serving certificate 90 days before
its expiry and signs it with the current CA.

The trust bundle holds only the current CA. When the CA changes, each kubelet
refreshes the mounted serving certificate and trust bundle on its own schedule.
Reconnects can fail until both mounts refresh. Wait for both mounts to show
the new certificates, then retry any group attempts that failed.

## Install on OpenShift

OpenShift needs two settings that a standard install does not, for its
container runtime and its security rules. Set these values when you install:

- `runtime.type=crio`. OpenShift uses CRI-O as its container runtime.
- `openshift.enabled=true`. This creates the SCC-use RBAC and the required-SCC
  Pod annotations for the agent and operator. The agent uses the `privileged`
  SCC, and the operator uses `anyuid`. With pod groups enabled, the coordinator
  uses `restricted-v2` and gets its user ID from the namespace's range.

The operator manager runs as UID/GID `65532` with `runAsNonRoot: true`
when `storage.type` is other than `pvc` and `storage.pvc.claimNames` is empty.
It runs as UID/GID `0` when `storage.type` is `pvc` or
`storage.pvc.claimNames` lists one or more claims.
It needs root in those cases to remove root-owned CRIU files.

The `crd-installer` init container omits the seccomp profile for compatibility
with `anyuid` (see [How the CRDs Are Updated](../operate/upgrade.md#how-the-crds-are-updated)).

The chart creates these SCC permissions only while `rbac.create` is `true`, the
default. If you set it to `false`, grant the agent and the operator permission
to use their SCCs yourself.

Create the snapshot volume through a `ReadWriteMany` storage class, such as an
EFS storage class:

```bash
export RWX_STORAGE_CLASS=efs-rwx

helm install snapshot oci://ghcr.io/ai-dynamo/snapshot/snapshot \
  --version <version> \
  --namespace snapshot --create-namespace \
  --set storage.pvc.create=true \
  --set storage.pvc.storageClass="${RWX_STORAGE_CLASS}" \
  --set runtime.type=crio \
  --set openshift.enabled=true
```

Or reuse an existing `ReadWriteMany` claim in the installation namespace:

```bash
export EXISTING_RWX_PVC=snapshot-efs-pvc

helm install snapshot oci://ghcr.io/ai-dynamo/snapshot/snapshot \
  --version <version> \
  --namespace snapshot --create-namespace \
  --set storage.pvc.create=false \
  --set storage.pvc.name="${EXISTING_RWX_PVC}" \
  --set runtime.type=crio \
  --set openshift.enabled=true
```

### Allow the Source Pod Seccomp Profile

A SnapshotJob source Pod gets the `profiles/block-iouring.json` seccomp profile
by default. The `restricted-v2` SCC, which OpenShift gives most workloads,
allows only `runtime/default`. OpenShift then refuses the source Pod, and the
source Job shows a `FailedCreate` event.

To run source Pods under `restricted-v2` on RHCOS 9.6 or newer, set these
values. These kernels already block io_uring, and source Pods get the cluster
default profile instead. A seccomp profile that the SnapshotJob `podTemplate`
sets itself stays, so remove it from the template to get the cluster default.

- `seccomp.deploy=false`
- `seccomp.applyToSourcePods=false`

The values apply only to SnapshotJobs created after the change. The operator
does not change an existing source Job, so a SnapshotJob whose source Pod was
refused stays blocked. Delete that SnapshotJob and create it again.

`snapshotctl checkpoint` and `snapshotctl restore` set the same profile. Pass
`--apply-seccomp-profile=false` to both to run them under `restricted-v2`. See
[`snapshotctl` CLI](../reference/cli.md#checkpoint).

To keep the profile on older nodes, create an SCC that allows it. This command
copies `restricted-v2` and adds the profile:

```bash
oc get scc restricted-v2 --output json \
  | jq '.metadata = {name: "snapshot-workload"}
      | .seccompProfiles += ["localhost/profiles/block-iouring.json"]' \
  | oc apply --filename -
```

Grant it to the service account the SnapshotJob `podTemplate` runs as. That is
`default` unless the template sets `serviceAccountName`:

```bash
export WORKLOAD_NAMESPACE=<namespace>

oc adm policy add-scc-to-user snapshot-workload \
  --serviceaccount default --namespace "${WORKLOAD_NAMESPACE}"
```

The [restore Pod examples](../reference/restore-pod-contract.md) set the same
profile, but Snapshot does not require it on a restore Pod. On RHCOS 9.6 or
newer, leave `seccompProfile` out, and the restore Pod runs under
`restricted-v2`. A restore Pod that keeps the profile
needs the same SCC. The `openshift.io/scc` annotation on a Pod names the SCC it
runs under.

## Install on RKE2 and k3s

RKE2 and k3s are Kubernetes distributions from Rancher. Both run containerd,
but they keep its socket and its storage in their own directories, not in the
standard locations. The node agent needs both paths to reach containerd, so set
both values together:

| Value | RKE2 | k3s |
| --- | --- | --- |
| `runtime.socketPath` | `/run/k3s/containerd/containerd.sock` | `/run/k3s/containerd/containerd.sock` |
| `runtime.storageDir` | `/var/lib/rancher/rke2/agent/containerd` | `/var/lib/rancher/k3s/agent/containerd` |

For example, on RKE2:

```bash
helm install snapshot oci://ghcr.io/ai-dynamo/snapshot/snapshot \
  --version <version> \
  --namespace snapshot --create-namespace \
  --set runtime.socketPath=/run/k3s/containerd/containerd.sock \
  --set runtime.storageDir=/var/lib/rancher/rke2/agent/containerd
```

Set `runtime.storageDir` to the exact host path. The chart mounts it into the
agent at the same path, and the agent reads the container's writable layer at
the path containerd records. It is not a relocatable prefix.

## Images the Chart Pulls

Mirror these images when your cluster pulls from a private or air-gapped
registry:

- **Operator:** `ghcr.io/ai-dynamo/snapshot/operator`
- **Node agent:** `ghcr.io/ai-dynamo/snapshot/agent`
- **PageBroker:** `ghcr.io/ai-dynamo/snapshot/pagebroker`, always pulled at the
  node agent's tag
- **busybox:** `busybox:1.37.0`, digest-pinned, from Docker Hub. A short-lived
  init container uses it to write the seccomp profile. Override it with
  `daemonset.initContainer.image`.

## Use a Private Node Agent Image

- The node agent uses public GHCR images by default and needs no image pull
  secret.
- Set `daemonset.imagePullSecrets` only when you override the agent image with
  a private one.
- When you upgrade, see [Upgrade Snapshot and the CRDs](../operate/upgrade.md#upgrade-snapshot).

## Verify the Installation

```bash
kubectl get pods --namespace snapshot
kubectl get pvc --namespace snapshot
kubectl rollout status daemonset/snapshot-agent --namespace snapshot
```

The operator and the `snapshot-agent` DaemonSet become ready once the node agent
and its PageBroker sidecar are running on each GPU node. Each agent pod reports
`2/2` containers ready. The snapshot volume claim reports `Bound`.

With `podGroups.enabled`, check the coordinator DaemonSet separately:

```bash
kubectl rollout status daemonset/snapshot-coordinator --namespace snapshot
```

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:b7084cdfcd65b5eabf9b0748cf1d4406a738499ec9d32a932355a22e095e1f98 -->

## Uninstall

If you use the built-in coordinator TLS issuer, record the namespace and the
names of its two Secrets and ConfigMap before you uninstall Snapshot or turn
off the issuer. Read the namespace from `--coordinator-tls-namespace` and the
names from `--coordinator-ca-secret`, `--coordinator-tls-secret`, and
`--coordinator-ca-bundle` in the operator Deployment. The
[chart template](../../charts/snapshot/templates/operator-deployment.yaml)
sets these flags from the release namespace and the chart's full name, which
can be set with `fullnameOverride`.

<!-- /coderabbit-ai-generated:v1 -->

```bash
helm uninstall snapshot --namespace snapshot
```

Chart-created snapshot volumes are retained on uninstall, so snapshots survive
removal. See [Retention](../operate/configure-storage.md#retention). To clear the
stored snapshots, delete the claim yourself:

```bash
kubectl delete pvc <pvc-name> --namespace snapshot
```

The operator creates three resources when it issues the coordinator's TLS
certificate: the CA Secret, the serving Secret, and the trust bundle ConfigMap.
Uninstalling Snapshot, turning `podGroups.enabled` off, or switching to your own
certificates leaves these resources, including the CA's private key.

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:3a1608aeed06b773f7225fba7c2f35d03724c6bdcb2c2492f983df96a9948042 -->

Wait for the operator Pods that ran the issuer to stop before you delete the
TLS resources. If an upgrade turned off the issuer, wait for the operator
rollout to finish and confirm that the old Pods have stopped. The
[issuer checks for missing resources again while it runs](../../operator/internal/coordinatortls/issuer.go)
and can recreate them. Look up the three resources in the namespace you
recorded:

<!-- /coderabbit-ai-generated:v1 -->

```bash
kubectl get --namespace <tls-namespace> --show-labels \
  secret/<ca-secret-name> secret/<serving-secret-name> configmap/<trust-bundle-name>
```

Verify both issuer labels on each resource and the expected type on each
Secret. See [Built-in Coordinator TLS](#built-in-coordinator-tls). Delete each
matching resource by name. Leave other resources in place.

```bash
kubectl delete <kind>/<name> --namespace <tls-namespace>
```
