<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Architecture

Snapshot checkpoints a fully initialized GPU pod and restores it on another
compatible node. This page is the map of how that happens: which components
exist, which Kubernetes resources drive them, and what the checkpoint and
restore paths do. It is for integrators building a control loop on top of
Snapshot, and for contributors who need to place a change.

To *use* Snapshot, start with [Using Snapshot](../using-snapshot/README.md); for
field-level detail, see the [API Reference](../reference/api.md).

## Components

Snapshot installs as one Helm release: a control-plane Deployment and a
privileged DaemonSet on GPU nodes. Nothing runs in the workload's own pod except
the restore proxy, which Snapshot injects.

| Component | Runs as | Responsibility |
|---|---|---|
| **Operator** (`manager`) | Deployment, one per cluster | Reconciles the CRDs. Turns a `PodSnapshot` into a node-addressed work order, mirrors results back, cascades deletes, and runs the in-process maintenance queue that removes artifacts from storage. |
| **CRD installer** | Init container of the operator | Applies the bundled CRDs on every rollout (`crdUpgrade.enabled`). |
| **Node agent** | DaemonSet, privileged, GPU nodes | The node-local control loop. Watches this node's work orders and restore pods, and executes CRIU and CUDA checkpoint/restore against containers on the node. |
| **PageBroker** | Container in the agent pod, privileged | Owns the movement of snapshot data between the node and the snapshot store, including the GPU engine that reads and writes GPU payloads. |
| **Pod group coordinator** | DaemonSet on the Pod network with `podGroups.enabled` (alpha) | Holds the coordination sessions of the pod groups whose rank-0 member runs on its node, for the agents of every member. |
| **Restore proxy** | PID 1 of each restore destination container | Injected by the agent's NRI plugin at container creation. Waits for the restore, then follows the restored process and exits with its status. |
| **`nsrestore`** | Short-lived helper, exec'd by the agent | Performs the restore from *inside* the destination container's namespaces. |
| **`snapshotctl`** | CLI | Lower-level checkpoint and restore from a pod manifest, without the CRDs. See [CLI](../reference/cli.md). |

```mermaid
flowchart LR
  caller["Caller<br/>(controller, platform, GitOps)"]
  subgraph cp["Control plane"]
    op["Operator"]
  end
  subgraph node["GPU node"]
    subgraph agentpod["Agent pod (DaemonSet)"]
      agent["Node agent<br/>CRIU · cuda-checkpoint · NRI"]
      pb["PageBroker<br/>+ GPU engine"]
    end
    wl["Workload container<br/>(source or destination)"]
  end
  store[("Snapshot store<br/>RWX PVC or S3")]

  caller -->|"PodSnapshot · SnapshotJob<br/>restore-from annotation"| op
  op -->|"PodSnapshotContent<br/>(work order, node-labelled)"| agent
  agent -->|"dump / restore<br/>in the container's namespaces"| wl
  agent <-->|"control socket"| pb
  pb <--> store
  agent -->|"status, pod condition"| op
```

The agent and the operator never call each other directly. Every handoff is a
Kubernetes object: the operator writes work orders, the agent writes their
results, and both watch what the other wrote.

## Resources

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:51849ed3d8f5082d3cd80f87653a6551005e3ace81ac3b73600b3e8062a32815 -->

The custom resources use the `nvidia.com/v1alpha1` API. See the
[API Reference](../reference/api.md#custom-resources) for spec editability.

<!-- /coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:07d0a813bbca06047313c6013a075149294d8f74ceb7db06866c9db9d0752196 -->

| Resource | Scope | Created by | Role |
|---|---|---|---|
| `PodSnapshot` | Namespaced | Caller | Requests a checkpoint or binds to a shared snapshot. A restore points at it. |
| `PodSnapshotContent` | Cluster | Operator | Records a snapshot and its store binding. For a checkpoint, it is also the node-addressed work order. |
| `SharedSnapshot` | Cluster | Administrator | Makes a snapshot available to allowed namespaces, from a cluster `PodSnapshot` or a store. |
| `SnapshotJob` | Namespaced | Caller | Runs a pod from a template and checkpoints it once ready, producing a `PodSnapshot`. A self-contained checkpoint job. |
| `PodGroupSnapshot` | Namespaced | Caller | Requests a coordinated checkpoint of a group of Pods. |
| `PodGroupSnapshotContent` | Cluster | Operator | Records the member artifacts of a group checkpoint. |
| `PodGroupRestore` | Namespaced | Operator | Tracks the member Pods, claims, and progress of a group restore attempt. |

<!-- /coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:c37a7b25552c59c42872328f36d18deee5be6b141b500bbe25c4628c49b3c82a -->

`PodSnapshotContent` is cluster-scoped so a snapshot can outlive its requesting
namespace. A checkpoint work order carries the `nvidia.com/snapshot-node`
label, which lets a node agent select its own work. A `PodSnapshot` records its
binding in `status.boundSnapshotContentName`. Once bound, the operator reflects
the content readiness on the snapshot. For sharing and imports, see
[Share Snapshots Across Namespaces and Clusters](../operate/share-snapshots.md).

<!-- /coderabbit-ai-generated:v1 -->

For single-Pod restore, the Pod names a `PodSnapshot` in its namespace with
`nvidia.com/restore-from`. See the
[Restore Pod Contract](../reference/restore-pod-contract.md). The agent reports
progress on the `nvidia.com/Restored` Pod condition.

For group restore, the operator creates a
[PodGroupRestore](../reference/api.md#podgrouprestore) when the first
[group restore Pod](../reference/restore-pod-contract.md#group-restore-targets)
declares an existing `PodGroupSnapshot`.

## Checkpoint Flow

From a ready pod to a stored artifact:

1. **Request.** The caller creates a `PodSnapshot` naming a running pod and one
   container. (A `SnapshotJob` instead runs the pod itself and creates the
   `PodSnapshot` once the pod is Ready.)
2. **Bind.** The operator reads the source pod, pins its UID and node name, and
   creates the bound `PodSnapshotContent`, labeled for that node. An
   unscheduled pod is requeued; a same-named replacement fails the snapshot
   rather than checkpointing the wrong process.
3. **Claim.** The agent on that node picks the work order off its checkpoint queue,
   validates the source, and labels the pod checkpoint-eligible so its status
   changes reach the queue.
4. **Quiesce.** The agent waits for the target container to report Ready. That
   readiness probe gates on `ready-for-snapshot`, which the workload writes only
   once no GPU work is in flight. See the
   [Workload Contract](../reference/workload-contract.md). A container with a
   `checkpointReadinessProbe` waits for that probe instead; see
   [Lifecycle hooks](../design/lifecycle-hooks/README.md).
5. **Checkpoint**, in this order, into a PageBroker transaction:
   GPU state first (PageBroker's GPU engine, or `cuda-checkpoint`), then the
   CRIU dump, then the overlay rootfs diff. The dump always terminates the
   source process; there is no resume-after-checkpoint mode.
6. **Commit.** PageBroker publishes the snapshot into the store atomically. The
   agent writes `Ready` on the content, along with what the checkpoint ran on
   (kernel, image digest, driver, GPU models), and the operator mirrors `Ready`
   onto the `PodSnapshot`.

A failure at any step writes `Failed` with a reason, and the agent kills the
CUDA-locked source process rather than leaving it hung. The artifact is never
half-published: a failed transaction is aborted.

```mermaid
sequenceDiagram
    participant U as Caller
    participant O as Operator
    participant A as Node agent
    participant W as Source container
    participant P as PageBroker
    participant S as Snapshot store
    U->>O: Create PodSnapshot (pod, container)
    O->>O: Pin source pod UID and node
    O->>A: PodSnapshotContent, labelled for that node
    A->>A: Validate source, label it checkpoint-eligible
    W-->>A: ready-for-snapshot, container reports Ready
    A->>P: Open checkpoint transaction
    A->>W: Checkpoint GPU state
    A->>W: CRIU dump
    Note over A,W: The dump terminates the source process
    A->>P: Write the overlay rootfs diff
    A->>P: Commit
    P->>S: Publish the artifact
    A->>O: Content Ready, with the recorded source environment
    O->>U: PodSnapshot Ready
```

## Restore Flow

The same four stages the [benchmarks](performance.md) break
restore time into:

1. **Agent setup.** The agent's restore queue picks up a pod on its node
   carrying `restore-from`. It preflights the `PodSnapshot`, the bound content
   and the artifact, runs the [Compatibility Gates](#compatibility-gates),
   resolves the destination container's PID, writes its environment to
   [`refresh-environment`](../reference/workload-contract.md#refreshing-the-environment),
   and mounts the agent's binary bundle and the checkpoint source into that
   container's mount namespace. The destination container is already alive and
   idle: the agent's NRI plugin made the restore proxy its PID 1 at creation
   time, and the proxy is waiting. The
   plugin also reports the container's ID to the restore queue the moment it
   starts, so the restore does not wait for kubelet to publish the container in
   the pod status.
2. **CRIU restore.** The agent execs `nsrestore` inside the destination's
   namespaces. It applies the rootfs diff, prepares the GPU device mounts, and
   runs the CRIU restore that reads the CRIU images and rebuilds the
   process tree. This is a bulk read from the snapshot store and is the
   largest stage for every model measured.
3. **CUDA restore.** Checkpoint-time PIDs are remapped onto the restored ones,
   then GPU memory is restored and the processes unlocked, through PageBroker's
   GPU engine or `cuda-checkpoint` depending on how the snapshot was taken.
4. **Wake / remap.** Temporary mounts are released, the PageBroker transaction
   is committed, and the restored process is validated. The agent then writes
   `restore-complete` into the container's `/tmp/snapshot-status`, which is
   what the restored workload is blocked on; it leaves quiescence and resumes
   serving. A workload
   with a `lifecycle.postRestore` action waits for that action instead, which
   the agent runs next, and the restore succeeds only once it succeeds; see
   [Lifecycle hooks](../design/lifecycle-hooks/README.md).
   The agent sets `nvidia.com/Restored=True`, and the proxy follows the restored
   process from there, forwarding signals and exiting with its code.

With `config.restore.preserveLogs.enabled`, the agent copies the CRIU log of each
attempt to a directory on the node. See
[The Agent Log Has Only Part of the Restore Log](../troubleshooting/restores.md#the-agent-log-has-only-part-of-the-restore-log).

With a retry limit above 0, the agent retries a failed attempt that left the
container untouched, in the same container; see
[Restore Retry](../design/restore-retry/README.md). When the restore fails, the
agent writes `restore-failed`, kills the destination container, and reports
the reason on the pod condition. When the restore ends, the agent records each
destination's container. A destination container that starts again is
restored again in the same pod; see
[Restoring Again](../reference/restore-pod-contract.md#restoring-again).

```mermaid
sequenceDiagram
    participant U as Caller
    participant K as Kubelet / runtime
    participant A as Node agent
    participant P as PageBroker
    participant D as Destination container
    U->>K: Create Pod with nvidia.com/restore-from
    K->>A: NRI CreateContainer
    A-->>K: Command replaced with the restore proxy
    K->>D: Start container
    K->>A: NRI PostStartContainer
    Note over D: The proxy is PID 1 and waits for the restore
    Note over A,D: Agent setup
    A->>A: Preflight snapshot and content, run compatibility gates
    A->>D: Write refresh-environment
    A->>P: Open restore transaction, direct or staged
    A->>D: Mount binary bundle and checkpoint source into its namespaces
    Note over A,D: CRIU restore
    A->>D: exec nsrestore
    D->>D: Apply rootfs diff, prepare GPU device mounts
    P-->>D: CRIU images
    D->>D: CRIU restore rebuilds the process tree
    Note over A,D: CUDA restore
    D->>D: Remap captured PIDs onto the restored ones
    P-->>D: GPU payload
    D->>D: Restore GPU memory, unlock the processes
    Note over A,D: Wake / remap
    A->>P: Commit the transaction
    A->>D: Write restore-complete with the restored PID
    Note over D: The workload leaves quiescence and resumes serving
    A->>U: nvidia.com/Restored = True
```

### Compatibility Gates

A restore only runs on a node that resembles the one the snapshot was taken on,
so the agent compares the snapshot's manifest against the target before it commits
to a restore, at **preflight** (manifest and pod only) and again at **inspect**
(once the node's GPUs and the container's mounts are readable). Checks cover CPU
architecture, kernel version, image digest, CPU and memory limits, mounts, GPU
model and count, and driver version. A mismatch refuses the restore with the
check name, instead of failing unattributably somewhere inside CRIU.
`nvidia.com/snapshot-skip-compat-check` bypasses them; it is a debugging escape
hatch.

## Storage

Every snapshot lives in one store shared by all node agents: by default a
single `ReadWriteMany` PVC, mounted at `/checkpoints` in the agent and in
PageBroker, or an S3-compatible bucket with `storage.type: s3`. Workload pods
never mount the PVC.

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:92734329d4a3ee5af6ff3e493748c65bef7aa5613404baceea717c990937eea8 -->

An artifact from a checkpoint is addressed by the `PodSnapshotContent` UID
and the checkpointed container name. Imported content uses the artifact handle
of the snapshot in the store. Content bound to a store also carries a
backend-neutral `storage.storeID`. See
[SNEP-237: S3-compatible object storage](../design/237-s3-storage/README.md).

<!-- /coderabbit-ai-generated:v1 -->

PageBroker adds a memory-backed staging volume shared with the agent. By default
CRIU dumps into staging and PageBroker publishes to the snapshot store on
success. With a PVC, restore reads the artifact directly
(`pageBroker.restoreMode: direct`); with S3, restore always stages the
artifact from the bucket first. Staging is RAM, so its cap and the agent's memory
limit have to be sized together. See [Configure Storage](../operate/configure-storage.md).

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:9271db01925f2f3f9c1be5058680cee37cf6a709e75a90c710f9da6107b8eea6 -->

The operator deletes a `PodSnapshotContent` when its last `PodSnapshot` and
`SharedSnapshot` user is gone. The reclaim policy determines whether stored
data is removed. See
[Share Snapshots Across Namespaces and Clusters](../operate/share-snapshots.md#what-a-deletion-removes).
The [PodSnapshot controller](../../operator/internal/controller/podsnapshot_reconciler.go)
and [SharedSnapshot controller](../../operator/internal/controller/sharedsnapshot_reconciler.go)
handle these deletions.

<!-- /coderabbit-ai-generated:v1 -->

## Failures and Retries

Terminal states are sticky and specific. A `Failed` condition names its cause
(`SourcePodNotFound`, `StalePodReference`, `ContentConflict`,
`ContainerNotResolved`, a compatibility check name) and is never re-evaluated.
`Ready` deliberately is not terminal on a `PodSnapshot`: it mirrors the content,
and keeps mirroring it.

The system is built so that an interruption is recoverable rather than
ambiguous:

- Checkpoint and restore are both workqueue-driven, so a restarted agent replays
  the work order instead of losing it. A checkpoint that committed before the
  agent died is recognized from the published snapshot and promoted to `Ready`.
- Because the dump kills the source pod, a dead source is not by itself a
  failure. The operator waits for the agent's result, five minutes by default,
  before it fails the `PodSnapshot`. To change the wait, set
  [`operator.checkpointCompletionGrace`](../reference/helm-values.md#operator).
- A restore that already completed is detected from its sentinel rather than
  replayed through CRIU.
- A failed checkpoint is retried against the workload it already suspended,
  rather than ending and charging the caller a full model load to ask again.
  Retry is off by default. The limit is the request's own
  `checkpointRetryLimit`, or `config.checkpoint.defaultRetryLimit` when it sets
  none. [SNEP-394](../design/394-capture-retry/README.md) has the design, and
  [Checkpoint retries](../troubleshooting/checkpoints.md#a-checkpoint-fails-with-retriesexhausted)
  what an exhausted one reports.

## Security Boundaries

The node agent and PageBroker are privileged, run in the host PID namespace, and
mount the container runtime's socket and state: entering another container's
namespaces and driving CRIU requires it. That is the main boundary to be aware
of when deciding where to install Snapshot: the namespace running the agent is
as trusted as the node.

Workloads stay unprivileged, and the agent mediates every read and write of the
snapshot store; only a non-target artifact writer mounts it, and only to write
its own output. Checkpointed containers need a seccomp profile
blocking `io_uring`, which CRIU cannot checkpoint, and the chart ships one.
A snapshot contains the workload's complete memory, so protect the store
accordingly. See [Allow the Privileged Node Agent](../get-started/installation.md#allow-the-privileged-node-agent).

The pod group coordinator listens on its Pod's IP, at `coordinator.port` for
agents and port 4225 for probes.

- Agents connect over TLS. With pod groups enabled and no external TLS settings,
  the operator issues the serving certificate under a private CA. You can bring
  your own serving Secret and
  trust bundle instead, for example from cert-manager and trust-manager. See
  [Pod Groups](../reference/helm-values.md#pod-groups).
- The coordinator admits an agent by its Pod-bound ServiceAccount token.
  For a held session, it checks that the member runs on the agent's node.
  An agent reconnecting to a missing session gets read-only access to learn
  that the session is gone.
- Agents verify the serving certificate for the configured server name against
  the trust bundle. With the built-in issuer, each release has its own private
  CA. Every coordinator of a release serves the same certificate. Agents use
  the coordinator Pod's placement to identify its node.

The coordinator runs as non-root with no capabilities and a read-only root
filesystem. It uses the Pod network and its own process and IPC namespaces.
Its ServiceAccount can read the three pod group kinds and create TokenReviews.

The operator replaces its CA when it is missing, invalid, or expired.
Group attempts can fail while the new certificate and trust bundle propagate. See
[Built-in Coordinator TLS](../get-started/installation.md#built-in-coordinator-tls).

## Multi-GPU

Workloads that share CUDA memory between processes need more than native CUDA
checkpointing: the sharing relationships and the addresses themselves have to
survive. CuInterpose, the opt-in component that provides this, is described in
[Multi-GPU support](../design/multi-gpu/README.md).

## Where This Lives in the Tree

| Path | What |
|---|---|
| `api/v1alpha1` | CRD types; CRDs are generated from here. |
| `api/podcontract` | The pod-side protocol: annotations, control volume, sentinels. |
| `api/compat` | The restore compatibility checks. |
| `operator/internal/controller` | `PodSnapshot`, `PodSnapshotContent` and `SnapshotJob` reconcilers. |
| `operator/internal/maintenance` | Artifact cleanup queue and backends. |
| `agent/internal/controller` | The node-local control loop: capture and restore queues. |
| `agent/internal/lifecyclehooks` | The file and HTTP actions of [lifecycle hooks](../design/lifecycle-hooks/README.md). |
| `agent/internal/executor` | The checkpoint and restore workflows, including `nsrestore`. |
| `agent/internal/group` | A pod group member's part in its attempt's coordination session: admission and barriers. |
| `agent/internal/targetstatus` | The fenced condition writes on a pod group's restore Pods. |
| `agent/internal/criu`, `agent/internal/cuda` | CRIU and CUDA primitives. |
| `agent/internal/nri`, `agent/internal/restoreproxy` | Proxy injection and the proxy itself. |
| `agent/internal/pagebroker` | The PageBroker control protocol client. |

## See Also

- [API Reference](../reference/api.md) - Fields, conditions, annotations, Helm values.
- [Workload Contract](../reference/workload-contract.md) - What a workload must do to be checkpointed and restored.
- [Restore Pod Contract](../reference/restore-pod-contract.md) - The pod shape a restore requires.
- [Configure Storage](../operate/configure-storage.md) and [Allow the Privileged Node Agent](../get-started/installation.md#allow-the-privileged-node-agent).
- [Benchmarks](performance.md) - Where restore time actually goes.
