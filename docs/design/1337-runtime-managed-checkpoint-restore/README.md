<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# SNEP-1337: Optional Runtime-Managed Checkpoint and Restore

[Tracking issue #1337](https://github.com/ai-dynamo/snapshot/issues/1337)

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [User Stories](#user-stories)
  - [Limitations, Risks, and Mitigations](#limitations-risks-and-mitigations)
- [Design Details](#design-details)
  - [API](#api)
    - [Node Operations](#node-operations)
    - [Binding Before Start](#binding-before-start)
  - [Checkpoint Flow](#checkpoint-flow)
  - [Restore Flow](#restore-flow)
    - [Restore the Original Init](#restore-the-original-init)
    - [Finish GPU Restore and Release the Workload](#finish-gpu-restore-and-release-the-workload)
  - [Runtime Integration](#runtime-integration)
    - [Changes in Snapshot](#changes-in-snapshot)
    - [Alignment with Kubernetes Pod Restore](#alignment-with-kubernetes-pod-restore)
  - [Snapshot Compatibility](#snapshot-compatibility)
  - [Failure and Recovery](#failure-and-recovery)
  - [Feature Coverage](#feature-coverage)
  - [Security](#security)
  - [Configuration](#configuration)
  - [Performance and Scalability](#performance-and-scalability)
  - [Monitoring](#monitoring)
  - [Dependencies](#dependencies)
  - [Test Plan](#test-plan)
  - [Graduation Criteria](#graduation-criteria)
- [Alternatives](#alternatives)
<!-- /toc -->

## Summary

Add an optional mode that lets the container runtime checkpoint a workload
and restore its original init as PID 1. The runtime supervises that process,
forwards signals, and reports its exit status to kubelet. The Snapshot agent
coordinates the operation without direct access to host processes or GPUs.
Administrators can enable this mode on selected nodes and keep the existing
restore path elsewhere.

## Motivation

Today the [agent](../../overview/architecture-overview.md) needs a running
destination container. With Node Resource Interface (NRI) injection,
`restore-proxy` occupies PID 1 in that container. It follows the restored
workload, forwards signals, and reports its exit. Without suitable NRI
support, an inert command keeps the container alive. In that case the
container can outlive the workload.

Consider a launcher that starts two inference workers and exits with code
17 if either worker fails. The runtime already knows how to watch its init,
stop the container, and report exit 17 to kubelet. Restoring the launcher
as that init lets the runtime use the same machinery after restore.

The agent also needs access to host processes, namespaces, devices, and
runtime state. Moving just the final restore call would leave most of this
access in place. Checkpoint, inspection, cleanup, and workload notification
must all work through the new boundary.

### Goals

- Preserve the original init, process tree, process groups, and sessions
  inside a private PID namespace. Host PIDs can change.
- Restore CPU memory, GPU weights, and CUDA graphs. Keep the workload
  quiescent until every required process and device is ready.
- Let kubelet observe the real container lifecycle, including an early exit.
- Run the agent on opted-in nodes as a non-root process without privileged
  mode, extra capabilities, host process access, or direct GPU access.
- Reuse Snapshot policy, storage, and workload contracts across both paths.

### Non-Goals

- Require a Kubernetes fork, replace the cluster default handler, or retire
  the [proxy and proxyless paths](../../reference/restore-pod-contract.md).
- Change the application quiescence protocol, implement a new snapshot
  store, or remove privileges from the container runtime itself.
- Restore into a shared or host PID namespace. Its init already exists.
- Guarantee that every runtime can read every existing snapshot.

## Proposal

A workload selects a dedicated containerd handler through its
`RuntimeClass`. For a restore, the handler starts the saved process tree
in a fresh PID namespace. It skips the image entrypoint. The shim
supervises the restored init for the lifetime of the container.

The proposed `snapshot-cli` lets runtimes reuse Snapshot's CPU and GPU
coordination logic. It implements the worker protocol that runc already
uses to call Checkpoint/Restore In Userspace (CRIU). It runs on demand,
calls the real CRIU worker, and coordinates CUDA and PageBroker around
that call. CPU-only workloads skip the CUDA steps.

The operator records the desired state in Kubernetes. The agent requests
a checkpoint or prepares a restore. Kubelet starts the destination container.

```mermaid
flowchart TD
    O[Snapshot operator] -->|Requests and bindings via Kubernetes| A[Snapshot agent]
    A -->|Checkpoint or prepare restore| R[containerd handler and shim]
    K[Kubelet] -->|Create and start container| R
    R -->|Checkpoint or restore| U[runc]
    U -->|CRIU worker protocol| S[snapshot-cli]
    S -->|CPU process tree| C[CRIU]
    S -->|GPU state| G[CUDA checkpoint]
    S -->|Stage and publish artifacts| B[PageBroker]
    G <-->|CustomStorage only| B
    B <--> D[(Snapshot store)]
```

Only the restored workload runs as init. The shim and `snapshot-cli` run
outside the workload's process tree.

```text
Source container        Proxy destination       Runtime-managed destination
launcher (PID 1)        restore-proxy (PID 1)    launcher (PID 1)
  worker A              restored launcher         worker A
  worker B                worker A                worker B
                          worker B
```

In the middle column the proxy follows the workload. The diagram lists
the processes visible in the container and does not imply that the proxy
forked the launcher.

The existing agent path and the new runtime path share policy decisions
and status transitions in the Snapshot reconciliation loop.

| Component | Responsibility in runtime-managed mode |
| --- | --- |
| Operator | Bind requests to content, manage jobs and group attempts, mirror status, and retire artifacts. |
| Agent | Reconcile work on its node, check eligibility, request operations, coordinate barriers and hooks, and report outcomes. |
| Runtime handler | Select the start path and enforce container identity and isolation policy. |
| Shim | Supervise init, deliver signals, collect exit status, and handle stop, wait, and delete. |
| runc | Set up the container and invoke the CRIU worker for checkpoint or restore. |
| `snapshot-cli` | Coordinate CRIU, CUDA, and PageBroker for the bound container. Apply filesystem changes and connect saved resources to the destination. |
| CRIU | Save and restore the CPU process tree and its kernel resources. |
| PageBroker | Stage, read, and publish snapshot data using the existing transaction and storage interfaces. |
| Workload | Quiesce before capture. On release, refresh process-local state and report application readiness. |

### User Stories

- An inference operator restores the same model on another node. The
  launcher sees PID 1. A worker inherits the same session and process
  group. Deleting the Pod stops the launcher through the normal runtime.
- A cluster administrator enables the handler on one node pool. The agent
  there can request a bound restore but cannot read arbitrary host memory
  or start an unrelated container. The other pool keeps its current setup.

### Limitations, Risks, and Mitigations

The runtime needs a private PID namespace so the restored init can
occupy PID 1. It must observe even an immediate exit. CPU restore must
fit the container start deadline. The agent needs a restricted interface
that prevents arbitrary host operations.

Check the requested features before terminating the source or starting
the destination. The [feature matrix](#feature-coverage) describes what
each integration must preserve.

## Design Details

### API

Keep `PodSnapshot`, `PodSnapshotContent`, `SnapshotJob`, the restore
annotations, and the existing conditions. The design needs no new public
custom resource or workload command. It adds a deployment choice, a private
node interface, and a check for snapshot compatibility.

The following fragment shows the change to an existing restore Pod. The
administrator chooses the class name. Keep the control volume, environment,
and probes from the [restore Pod contract](../../reference/restore-pod-contract.md).

```yaml
metadata:
  annotations:
    nvidia.com/restore-from: worker-snapshot
    nvidia.com/restore-container-map: main=engine
spec:
  runtimeClassName: snapshot-runtime
  restartPolicy: Never
```

Use the same class for the source Pod or the `SnapshotJob` Pod template.
The source starts normally. In the example, the runtime restores `main`
into `engine`. An unmapped metrics sidecar starts normally. No destination
entrypoint, proxy, or sleep process runs before the restored init.

#### Node Operations

The runtime manages a small node service.
It can prepare an artifact before a per-container shim exists. It owns
reservations and operation records across executor exits. The shim owns
the live task. The service can be part of a runtime plugin where supported.

The names below describe responsibilities. Keep the wire format private
until a second runtime can implement the same behavior.

| Operation | Inputs from the agent | Result |
| --- | --- | --- |
| Inspect | Pod UID, container name, and optional attempt identity | Supported features, compatibility facts, and current operation state, including the bound container ID when available |
| Checkpoint | Content UID and pinned source identity | Progress, retry information, and the committed artifact reference or failure |
| Prepare restore | Restore Pod UID, destination name, bound content UID, and group attempt UID if applicable | A staged or directly readable artifact reserved for this restore |
| Release | Bound operation identity and any required group decision | Durable record that the runtime wrote the release marker |
| Cancel | Bound operation identity and reason | Cleanup outcome for that operation |

Only kubelet's normal start path can consume the reservation. The agent
cannot launch a process through this interface. The runtime also supplies
narrow file probe and notification operations for configured hooks. HTTP
hooks can stay in the agent.

#### Binding Before Start

A restore cannot wait for a placeholder PID, a running container ID in Pod
status, or an NRI start event. Use the scheduled Pod as the first trigger.

1. Admission validates the restore declaration and protects it against
   changes for the Pod's lifetime. The handler resolves the admitted Pod
   by the Pod UID in sandbox metadata and the assigned node. It determines
   the action for each container from that declaration and its binding.
   An unavailable or ambiguous lookup blocks creation. A missing local
   reservation never implies an ordinary start.
2. The agent watches scheduled Pods. It resolves the ready snapshot and
   requests preparation for the Pod UID and destination name. The runtime
   checks the binding independently. It can start slow downloads now.
3. If kubelet arrives first, the handler defers creation or returns a
   retryable creation error while preparation runs. Measure the effect of
   kubelet backoff on startup time. No request waits indefinitely for the agent.
4. At creation, bind the reservation to the actual sandbox and container
   IDs. Check the final runtime specification and devices. Consume the
   reservation once on start. A replacement Pod with the same name cannot
   reuse it.

For example, `(pod-7, engine)` can reserve `(store-A, content-3, main)`
before the runtime allocates `container-9`. After binding, a release for
`container-8` must fail. Persist this association in runtime-owned state.
Use the group attempt UID as an additional key for group restores.

### Checkpoint Flow

```mermaid
sequenceDiagram
    participant A as Agent
    participant R as Runtime and runc
    participant E as snapshot-cli
    participant W as Source workload
    participant G as CUDA checkpoint
    participant B as PageBroker
    W-->>A: Quiescent and ready for checkpoint
    A->>R: Checkpoint the bound source
    R->>E: Invoke the CRIU worker for this source
    E->>B: Begin transaction
    opt GPU workload
        E->>G: Save CUDA state for each participating process
        opt CustomStorage
            G->>B: Transfer GPU data through CustomStorage
        end
        G-->>E: All participating processes checkpointed
    end
    E->>W: Dump the init tree with CRIU
    Note over E,W: A successful dump terminates the source
    E->>B: Finish rootfs diff and manifest, then commit
    B-->>E: Published artifact
    E-->>R: Return dump result and record publication outcome
    R-->>A: Report identity, compatibility facts and timings
    Note over A: Mark content Ready
```

1. The agent takes the existing work order. It checks readiness or
   `checkpointReadinessProbe`. The runtime pins the exact container
   incarnation and its writable layer before the destructive step.
2. `snapshot-cli` records the init and CUDA process identities relative to
   the source PID namespace. It records external mount, network, device,
   and standard stream bindings. These resources will differ on restore.
3. For GPU workloads, quiesce all ranks and save CUDA state while the
   required driver threads can run. Use the selected driver-managed or
   PageBroker CustomStorage path. Then let CRIU freeze and dump the tree.
   A runtime that freezes too early needs an integration at this boundary.
4. Keep the root filesystem available after init exits, even if kubelet
   requests cleanup. Save the writable layer and finish the manifest in
   the same transaction. Release the layer reference after use. Only a
   successful publish makes the content ready.

Reuse [checkpoint retry policy](../394-capture-retry/README.md). Report
whether the original source is still usable and which staged data remains
valid. Retry only those steps that are safe in that state. After a successful
dump, retry publication only if the complete staged data survives. Never
dump a replacement container. On terminal failure, abort unpublished work
and terminate a source left locked by CUDA.

### Restore Flow

The handler makes a separate decision for each container. An ordinary
sidecar can start from its image while the runtime restores the engine.
If preparation is incomplete, the handler defers the restore.

```mermaid
flowchart TD
    K[Kubelet requests a container] --> D{Restore declared for this container?}
    D -->|No| N[Start the image entrypoint]
    D -->|Yes| B[Bind the snapshot and prepare the destination]
    B --> R[Run runc restore through snapshot-cli]
    R --> I[Restore the original init as PID 1]
    N --> M[Shim supervises init]
    I --> M
```

The following sequence shows a GPU restore with asynchronous completion.
The runtime can report the container as running once it owns the restored
init and can observe its exit. The workload stays at its saved wait point
until the agent authorizes release.

```mermaid
sequenceDiagram
    participant K as Kubelet
    participant A as Agent
    participant R as Runtime and runc
    participant E as snapshot-cli
    participant B as PageBroker
    participant W as Restored workload
    A->>R: Prepare the scheduled destination
    R->>B: Resolve and pin the artifact
    K->>R: Create container
    R->>R: Bind the final spec and prepare the environment
    K->>R: Start container
    R->>E: Invoke the CRIU worker on the restore path
    E->>W: Apply the rootfs diff and restore the tree with CRIU
    Note over W: CPU execution resumes at the saved wait point
    E-->>R: Report the restored init PID and hand off pending GPU work
    R-->>K: Running once the shim owns init and its exit
    R->>E: Supervise completion of this restore
    E->>B: Read GPU data for CustomStorage when enabled
    E->>W: Restore CUDA state and shared mappings
    E->>B: Finish the restore transaction
    E-->>R: Report local completion
    R-->>A: All local restore steps succeeded
    A->>R: Release after any required group barrier
    R->>W: Write restore-complete
    A->>W: Coordinate optional postRestore notification
    Note over A: Set Restored=True after notification succeeds
    Note over W: Application probes determine readiness
```

CPU and GPU completion are internal events. Operators can observe the
container state and Pod conditions through Kubernetes.

| Event or status | Meaning |
| --- | --- |
| CPU restore completes | CRIU has restored the process tree. The workload remains at its saved wait point. |
| Container is `Running` | The shim supervises init and can report its exit. GPU work can still be pending. |
| GPU restore completes | All participating processes have their CUDA state and shared mappings. A group may still be waiting for peers. |
| `nvidia.com/Restored=True` | The agent has confirmed release and completed any configured notification. |
| Pod is `Ready` | Application probes and all other readiness conditions have passed. |

#### Restore the Original Init

Use the destination Open Container Initiative (OCI) specification and
runtime-owned file descriptors wherever the current
[restore executor](../../../agent/internal/executor/restore.go) inspects
a running placeholder. The runtime must provide the following resources.

| Resource | Action before the workload can use it |
| --- | --- |
| Root filesystem and mounts | Apply the saved diff to the destination writable layer. Bind external files and volumes to destination paths. Use private scratch space for image rewrites. |
| Namespaces | Create a fresh private PID namespace with the restored init as its first process. Join the destination sandbox network and use the requested IPC, UTS, and mount setup. Run required runtime hooks exactly once. |
| Resources and isolation | Place the tree in the destination cgroups. Preserve the destination limits, device policy, credentials, seccomp profile, and security labels. Reject incompatible settings. |
| Standard streams | Connect the saved descriptors to the runtime's new I/O endpoints so container logs and EOF follow the restored process. Reject unsupported terminals. |
| Control directory | Check the per-container mount, clear stale attempt signals, and write `refresh-environment` from the final destination environment before resume. |

Start restore with no process occupying PID 1 in the new namespace.
CRIU reconstructs the saved namespace init and its descendants. The
runtime obtains the corresponding host PID through its restore protocol.
Keep setup helpers outside that PID namespace until init exists.

Arm exit observation before CRIU can resume the tree. The shim must record
the restored host PID as the init for the existing container ID and retain
the wait result even if init exits immediately. A transient executor cannot
own the only wait handle. Use the runtime's normal event, signal, exec, and
cleanup paths. A second start must never launch the image entrypoint.

#### Finish GPU Restore and Release the Workload

The workload enters its wait point **before checkpoint**. When CRIU
resumes CPU execution, each restored process continues from its saved
state. GPU work must stay quiescent across this interval. A readiness
probe alone cannot keep a background thread from touching CUDA.

The runtime can finish GPU work after it takes ownership of init.
This keeps the group barrier and application hooks outside the kubelet
start request. The runtime must retain all required descriptors,
mounts, and cancellation state across this handoff. An executor that needs
to finish CUDA synchronously must fit that work inside the start deadline.
If CPU restore alone exceeds the deadline, exclude that workload until
the runtime can prepare more of its state before start.

1. Map saved namespace PIDs to the restored processes. Map source GPU UUIDs
   to the devices allocated to this container. Restore the native device
   paths after any temporary aliases. Never select an unallocated GPU.
2. Restore and unlock CUDA state for every rank. Use the saved storage
   mode. For CustomStorage, PageBroker supplies GPU data to the CUDA
   restore path. Rebuild shared mappings with `cuinterpose` when required.
3. Finish the PageBroker transaction and release temporary mounts. Retain
   mounts needed by later module loads or child processes. Check that init
   is still alive. Report local completion to the agent.
4. The agent waits for any required group release decision. The runtime
   rechecks the bound init and atomically writes `restore-complete` with
   `pid=1` and the attempt UID when required. The agent then delivers
   `lifecycle.postRestore` if configured. A workload using that hook waits
   for the hook as its resume signal.
5. The agent sets `nvidia.com/Restored=True` after successful notification.
   The workload refreshes cached values in each process and performs its
   own readiness checks. Gate startup during restore and keep traffic off
   the Pod until application readiness succeeds.

The runtime writes `refresh-environment` in the
[existing format](../../reference/workload-contract.md#refreshing-the-environment).
Changing an OCI environment cannot update an already initialized Python
worker or a client it constructed before checkpoint.

### Runtime Integration

The integration has two parts. The handler selects the restore path
before the ordinary process starts. On that path, runc invokes
`snapshot-cli` through its existing CRIU worker protocol. Replacing the
CRIU binary alone cannot change how the container starts.

**Select restore on first start.** In containerd, the
[CRI start path](https://github.com/containerd/containerd/blob/main/internal/cri/server/container_start.go)
creates a task and registers a waiter. The
[runc shim](https://github.com/containerd/containerd/blob/main/cmd/containerd-shim-runc-v2/process/init.go)
already distinguishes a task with checkpoint input. Its
[start implementation](https://github.com/containerd/containerd/blob/main/cmd/containerd-shim-runc-v2/process/init_state.go)
can invoke runtime restore. The proposed adapter supplies validated
checkpoint input at task creation and uses this supervision path. Verify
PID publication and event ordering against a pinned runtime version.

A class name selects an installed handler. The handler needs an adapter
and a bound snapshot. If the shim lacks trusted sandbox metadata or cannot
defer creation, the adapter requires a change in the runtime's Container
Runtime Interface (CRI) implementation. Document that requirement before
advertising support for stock installations.

**Invoke `snapshot-cli`.** [runc](https://github.com/opencontainers/runc/blob/main/libcontainer/criu_linux.go)
starts a CRIU service worker with `criu swrk 3`. File descriptor 3 carries
the request and replies. The dedicated handler uses a
private executable named `criu` that resolves to `snapshot-cli`.

```text
runc
  -> /opt/snapshot/bin/criu swrk 3     (snapshot-cli)
       -> /usr/sbin/criu swrk <fd>     (real CRIU worker)
```

These paths are examples. Configure an absolute path to the real CRIU
binary to avoid recursion. Associate the worker with the runtime's bound
operation so it can obtain the artifact and GPU context. Keep this
Snapshot metadata on the runtime side of the interface. The messages that
runc reads and writes must remain valid CRIU messages.

`snapshot-cli` forwards version and feature probes. During dump and restore
it relays requests, inherited descriptors, notifications, acknowledgments,
errors, and the restored PID. It coordinates CUDA work around the CPU
operation and records the Snapshot outcome separately. The CRIU worker
exits when its session ends.

For the asynchronous flow above, the runtime must take ownership of the
pending GPU work and its resources before the worker exits. It can run
the remaining `snapshot-cli` steps as a separate supervised process.
Verify this handoff before enabling asynchronous restore. A CRIU reply alone
cannot authorize workload release.

[containerd removed `CriuPath` in 2.0](https://github.com/containerd/containerd/blob/main/RELEASES.md).
Scope binary resolution to the handler. Changing the node-wide `PATH`
would affect unrelated containers and would still leave first-start
selection unsolved. For [CRI-O](https://github.com/cri-o/cri-o/blob/main/internal/oci/runtime_oci.go),
evaluate the runc integration separately. [crun uses libcriu](https://github.com/containers/crun/blob/main/src/libcrun/criu.c)
and needs its own adapter.

#### Changes in Snapshot

Keep policy in the existing reconciliation loop. Delegate privileged
operations and process supervision to the runtime.

| Code today | Proposed change |
| --- | --- |
| [Node controller](../../../agent/internal/controller/controller.go) | Keep queueing, readiness, retry policy, hooks, and status. Start preparation from scheduling on the new path. Read operation results without waiting for a placeholder. |
| [NRI plugin](../../../agent/internal/nri) | Keep injection and start notifications on legacy nodes. Exclude opted-in destinations before any command rewrite. |
| [Checkpoint executor](../../../agent/internal/executor/checkpoint.go) | Reuse capture ordering, retry decisions, manifest construction, and PageBroker calls. Accept a runtime-pinned source and a retained writable layer. |
| [Restore executor](../../../agent/internal/executor/restore.go) and [namespace helper](../../../agent/internal/executor/nsrestore.go) | Separate artifact preparation, GPU completion, and cleanup from placeholder discovery. Keep namespace entry through the placeholder on the legacy path only. |
| [CRIU](../../../agent/internal/criu) and [CUDA](../../../agent/internal/cuda) helpers | Share image handling, device mapping, and notification logic. Let the runtime supply destination handles and own its CRIU session. Avoid a second independent restore call. |
| [Pod contract](../../../api/podcontract) | Reuse mappings and signal formats. Gate startup without inserting an inert command. |

#### Alignment with Kubernetes Pod Restore

[KEP-5823](https://github.com/kubernetes/enhancements/blob/master/keps/sig-node/5823-pod-level-checkpoint-restore/README.md)
defines Pod-level checkpoint and restore. The
[development CRI API](https://github.com/kubernetes/cri-api/blob/master/pkg/apis/runtime/v1/api.proto)
requires `RestorePod` to return created containers before their restored
processes execute. Kubelet then calls `StartContainer`. Keep preparation
separate from execution so that a future adapter can use this boundary.

Snapshot also maps a single saved container into a different Pod, can
rename it, and can start unrelated sidecars. Whole-Pod template matching
does not cover all these cases. Evaluate the standard API first for matching
Pod templates. Keep selection of a Snapshot artifact, CUDA coordination,
and application release independent of the transport.

### Snapshot Compatibility

Reuse the manifest, overlay, CRIU images, and GPU payloads. Test the same
artifact in both directions before introducing a new format. In particular,
verify that CRIU can restore the saved namespace init as PID 1 and resolve
external namespaces, mounts, stdio descriptors, and any runtime-specific
side files. A directory of CRIU images alone is insufficient evidence.

| Producer and consumer | Admission rule |
| --- | --- |
| Existing agent to existing agent | Preserve current behavior. |
| Runtime to the same supported runtime | Require compatible layout, executor features, and the normal workload checks. |
| Either direction across backends | Enable only tested layouts. Otherwise reject before start and request a compatible snapshot. |

If a different layout proves necessary, identify it in versioned metadata.
Use a distinct artifact location or an admission fence if older readers
would ignore that metadata. Never edit a published snapshot in place.

Reuse [compatibility checks](../../../api/compat) at preparation and
repeat checks that need final mounts, limits, and devices at binding.
A debug compatibility override cannot bypass identity, authorization,
isolation, or the requirement to restore init as PID 1.

### Failure and Recovery

The runtime keeps the operation identity, phase, and terminal result until
the agent acknowledges the result or cleanup retires it. Serialize start,
release, cancellation, and deletion for one destination. After a lost
response, inspect the same operation before retrying.

Record the decision to release before writing the marker. After a crash
between the write and its acknowledgment, reconcile only against the
same container and control directory. A file supplied by the workload
cannot authorize a new attempt. HTTP notification remains at least once.

| Failure | Required behavior |
| --- | --- |
| Missing content, unknown handler, or unsupported feature | Defer transient preparation failures. Reject permanent mismatches with the failing check. Never start the destination command by accident. |
| Agent restarts after publish | Recover the published reference by content identity. Report success once. |
| Start times out or kubelet deletes the Pod | Fence release, cancel the executor, reap any partial tree, and unmount before discarding staging. Reconcile an ambiguous start with the shim before any retry. |
| CUDA fails or init exits before release | Suppress release, preserve exit diagnostics, stop remaining tasks, and report restore failure even if the runtime previously reported `Running`. |
| Agent restarts after release | Reconcile the durable record and the matching sentinel. Retry only outstanding idempotent notifications. Never run CRIU twice. |
| A hook fails after release | Report the hook failure and follow the existing termination policy. The workload may already have observed release. |
| Runtime restarts or loses state | Recover supervision and the matching attempt, or terminate the uncertain operation. Refuse stale releases. Keep one restore per Pod. |

Give preparation, start, and the wait for release separate deadlines.
A runtime watchdog must clean up a parked workload if the agent disappears.
A retry after terminal failure uses a new Pod. Report progress or failure
even when kubelet never publishes a running container ID.

### Feature Coverage

The following table maps the [current architecture](../../overview/architecture-overview.md)
and [roadmap](../../roadmap.md) to this design. Each row describes an
integration requirement. Keep a feature disabled on the new path until
its tests pass. The existing path retains its own support matrix.

| Feature | What the runtime path must preserve |
| --- | --- |
| `PodSnapshot`, `SnapshotJob`, and retries | Keep source UID checks, readiness, termination semantics, retry limits, and publication recovery. Pass the class through the job template. |
| [Lifecycle hooks](../lifecycle-hooks/README.md) and stock engines | Reuse file and HTTP probes, notification order, deadlines, and retry semantics. Test frameworks without a wrapper. |
| [Multi-GPU](../multi-gpu/README.md) and CUDA graphs | Preserve device remapping, IPC mappings, and per-process CUDA state. Block release on a single failed rank. |
| [Storage](../../operate/configure-storage.md) and workload identity | Keep PageBroker transactions for direct reads and staged S3 restores. Scope credentials to the binding. Keep store mounts out of workload Pods. |
| [Shared snapshots](../740-shared-snapshot/README.md), local copies, and pre-warming | Authorize the consumer against the bound content. Validate [local copies](../1001-local-copy-restore/README.md) against that identity. Pin data for all active readers. |
| Multiple destinations and sidecars | Use a separate operation, scratch directory, and control subdirectory per destination. Aggregate Pod success across mappings. Leave other containers alone. |
| [Group restore](../../reference/restore-pod-contract.md#group-restore-targets) and distributed inference | Keep the coordinator and attempt UID. Preserve admission, network freeze, socket coordination where required, and release barriers. Propagate member failure to the group. Reject standalone member restores. |
| Restore retry and [cold start](../../reference/restore-pod-contract.md#cold-start) | The proxy owns the current `cold-start` file. Reject requests that require it on this path. Future policy can choose ordinary start before consuming a reservation, or replace a failed Pod after cleanup. |
| Overlapped reads, lazy loading, and ModelExpress | Permit staging before start and transfers during CPU restore. Track the lifetime of backing data. Require a successful weight transfer before release when the snapshot omits weights. |
| NUMA placement, RDMA, and cross-node GPU sharing | Let the runtime apply destination placement. Require explicit device and transport support plus coordinated reconnection before enabling these workloads. |
| `snapshotctl` and other producers | Keep existing commands working. Add runtime selection only when the caller can supply an equivalently authorized binding without the operator. |

For groups, never wait for remote peers while holding a container start
lock. Exchange admission data before destructive work. Expose intermediate
executor progress to the existing coordinator where network or CUDA steps
must synchronize. After the release barrier, check each init again. A
barrier cannot undo a release already observed by a peer.

### Security

Move privileged execution into the runtime trust boundary. A compromised
agent must not acquire equivalent access through its replacement API.

- Run the agent as a non-root UID with `privileged: false`,
  `allowPrivilegeEscalation: false`, and all capabilities dropped. Remove
  host PID access, host procfs, devices, writable runtime directories,
  raw CRI and NRI sockets, and general container exec permissions.
- Separate PageBroker from the agent Pod on these nodes. Give PageBroker
  its own identity and expose its privileged operations only to trusted
  runtime code. Keep staging, storage credentials, and GPU helpers there
  or in the runtime. A privileged sidecar would still require a privileged
  Pod admission exception.
- Expose only the node operations over TLS. Authenticate
  the agent with a Pod-bound service account token for this service. Check
  the audience, Pod UID, service account, and assigned node. Keep the
  shim connection private to the runtime. For each operation,
  the runtime independently verifies the admitted Pod, node assignment,
  pinned content, and permitted action against trusted records. Limit the
  agent's Kubernetes permissions to the reads and status writes it needs.
  An agent-writable status field alone cannot authorize a restore.
- Accept object identities. Resolve paths, executables, process handles,
  and device allocations inside the runtime. Reject arbitrary commands,
  PIDs, host paths, or CRIU options from callers. Restrict file hooks to
  the configured container and its user. Prevent symlink escapes.
- Treat images and process memory as sensitive executable input. Restrict
  writers and check the bound artifact before opening it. Protect the
  control volume, write environment data as mode `0600` for the destination
  user, and omit values and credentials from logs and operation status.

The agent still controls timing and can interrupt authorized work. The
runtime, its executor, and privileged data services remain trusted. Audit
the caller, binding, action, and result on both sides.

### Configuration

Leave the current installation unchanged by default. To opt in, install
the handler and its pinned executor on a separate node pool. Configure a
[RuntimeClass](https://kubernetes.io/docs/concepts/containers/runtime-class/)
with scheduling constraints for those nodes. The chart's
`daemonset.runtimeClassName` selects the agent Pod's runtime. Workload
templates select their own class.

1. Deploy a separate agent profile and PageBroker on those nodes. Exclude
   them from the legacy agent DaemonSet. Check handler, agent, and storage
   capabilities before advertising a node.
2. Admit only matching workloads on this pool. Ensure the legacy restore
   queue and NRI injection skip runtime-managed destinations. Refuse mixed
   ownership, including during upgrades. Reject lifecycle hooks such as
   `postStart` that would touch the engine before release.
3. To roll back, stop admitting new work, drain active operations, and
   move new Pods to a compatible pool. Keep existing tasks under their
   original shim until they exit. Retain compatible artifacts or take new
   snapshots before switching readers.

### Performance and Scalability

Keep model bytes off the agent connection. Pass references and progress.
Reuse direct reads where available. Bound concurrent staging and restores
by node capacity. Release abandoned reservations.

Compare the same model, snapshot layout, node type, and storage under both
paths. Report cold and warm cache runs separately. Measure scheduling to
first successful inference, start request duration, preparation retries,
GPU transfer time, peak staging memory, and concurrent restore throughput.
Report medians and tail latency. An earlier `Running` timestamp alone says
little about time to serve.

### Monitoring

Keep existing content conditions, Pod conditions, and failure reasons.
Include the backend and failed phase in events. Distinguish preparation,
init supervision, GPU completion, release, and hook delivery. Correlate
logs with Pod UID, content UID, container ID, and attempt. Use only bounded
labels such as backend, phase, and outcome in metrics.

### Dependencies

Use the [existing prerequisites](../../get-started/prerequisites.md) for
each enabled capability. The new path additionally requires a compatible
handler, executor, and node authorization mechanism. Publish exact tested
runtime, CRIU, driver, and architecture combinations for each handler.
NRI injection is optional on this path. Keep other required runtime and
device hooks enabled.

### Test Plan

Track implementation and results in
[#1337](https://github.com/ai-dynamo/snapshot/issues/1337). Run the
[existing end-to-end suites](../../../e2e/tests) against both backends
where applicable. Add these checks.

| Test | Evidence required |
| --- | --- |
| Unit and contract | Cover mapping, missing intent, stale IDs, unsupported layouts, repeated requests, and cancellation. Verify that `snapshot-cli` preserves CRIU probes, descriptors, notifications, errors, and PID reporting. |
| CPU lifecycle | Save a memory nonce and a tree with siblings, a grandchild, and distinct process groups and sessions. Compare namespace PID, PPID, PGID, and SID after restore. Verify PID 1, orphan reaping, logs, exec, signal delivery, exit 17, and forced stop. Trace process starts to exclude a transient proxy or ordinary entrypoint. |
| Isolation | Restore under a new Pod UID, IP, mount source, and device allocation. Check effective cgroups, limits, device denial, and security profiles. Check refreshed environment in each worker. |
| GPU correctness | Compare deterministic inference before and after restore. Verify weight contents and replay a graph captured before checkpoint. Repeat with changed physical GPU IDs and shared memory across ranks. Fail one rank and assert no release. |
| Recovery | Kill the agent, shim helper, or executor at each handoff. Race delete with start and release. Inject a lost commit reply, slow storage, immediate init exit, and failed notification. Check for duplicate execution, orphan processes, leaked mounts, and stale success. |
| Privilege boundary | Run both flows under the reduced agent profile. From its identity, try cross-node, wrong-content, arbitrary-exec, path traversal, and raw socket access. Require denial. |
| Compatibility | Run with NRI disabled on the new path. Repeat existing proxy and inert-command tests unchanged. Exercise mixed versions, both artifact directions, and rollback. |
| Extended features | Exercise file and HTTP hooks, S3 credentials, local-copy fallback, fan-out, and group failure before and after the release barrier. |

### Graduation Criteria

A supported runtime must pass the lifecycle and isolation tests with NRI
injection disabled and the agent running without privileges. GPU support
also requires successful inference and CUDA graph replay after restore.
Document tested versions, snapshot compatibility, start latency, and
rollback behavior. Keep the existing path available and verify it still
passes its regression tests.

## Alternatives

- **Implement GPU coordination inside each runtime.** A runtime could call
  CRIU, CUDA, and PageBroker directly. This avoids forwarding the CRIU
  worker protocol. Each runtime would need to integrate and maintain the
  Snapshot-specific ordering, callbacks, and failure handling. The proposal
  keeps that logic in one reusable tool, `snapshot-cli`.
- **Keep the current agent and proxy everywhere.** This has the lowest
  runtime integration cost. It retains the extra PID 1 process and host
  privileges in the agent.
- **Move CRIU into a privileged helper while keeping the proxy.** This
  can narrow the agent's access independently. It leaves the proxy
  responsible for lifecycle forwarding.
- **Intercept only `StartContainer` in a CRI proxy.** A proxy can route a
  request, but the runtime still needs to register the restored init and
  its wait result. It also adds a service to the kubelet request path.
- **Wait for Pod-level restore everywhere.** This reduces custom
  integration for matching whole Pods. It leaves selective container
  mapping and GPU release coordination unresolved.
- **Finish GPU restore synchronously inside start.** This simplifies
  ownership if all work fits the deadline. Compare it with the proposed
  handoff, especially for large models.
