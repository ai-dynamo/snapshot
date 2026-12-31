<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Troubleshoot Checkpoints

Use this page when a checkpoint does not finish. It starts with a `PodSnapshot`
that never becomes Ready. Then it lists each step a checkpoint can fail at, with
the likely causes and what to check. To find which step failed, see
[Reading a Failure Message](reading-a-failure-message.md).

## A Snapshot Never Becomes Ready

A `PodSnapshot` becomes Ready only after the `snapshot-agent` confirms the
snapshot contents. Writing the snapshot is not enough on its own. Check the
status and the agent logs:

```bash
kubectl get podsnapshot <name> -n <ns>
node=$(kubectl get pod <source-pod> -n <ns> -o jsonpath='{.spec.nodeName}')
agent=$(kubectl get pods -n <snapshot-ns> -l app.kubernetes.io/component=snapshot-agent \
  --field-selector spec.nodeName=$node -o name)
kubectl logs $agent -n <snapshot-ns> --all-containers
```

The agent that handled the checkpoint is the one on the source pod's node;
reading the DaemonSet picks an arbitrary pod. [Reading a failure
message](reading-a-failure-message.md) explains the lookup.

A common cause is a replica manifest that does not follow the [framework
guides](../using-snapshot/README.md) -- missing the control volume, seccomp profile,
or readiness gate Snapshot relies on -- or that omits mounts or secrets the
replica needs to start.

When the container has a `checkpointReadinessProbe`, the agent waits for that
probe, not for Ready, and the source pod has a `WaitingForCheckpointReadiness`
event. The agent logs each failed check at debug level. Check a file probe from
inside the source container. Check an HTTP probe against the pod's IP and port
from another pod or the node, not against `localhost` inside the container: the
agent sends the request from the node to the pod's IP. The wait has no deadline
of its own, so a probe that never passes waits until you delete the
`PodSnapshot`, or until the source Pod ends: it fails, exits or is deleted, or
a `SnapshotJob`'s `activeDeadlineSeconds` stops it. The agent then usually fails
the `PodSnapshot` at once, for example with `SourcePodGone`. If the agent
reports no result for a Pod that failed or is being deleted, the `PodSnapshot`
fails with `CheckpointResultTimeout` after `operator.checkpointCompletionGrace`
(default `5m`). It does not wait if the Pod has no container finish time and no
deletion time (`SourcePodGone`), or if the Pod is removed (`SourcePodNotFound`).

If a `SnapshotJob` reports `DeadlineExceeded` and its message says the source
Pod was last observed waiting to be scheduled, check the Pod's scheduling
events. They can show whether any node met its resource requests and scheduling
constraints before the Job deleted the Pod.

With `nonTargetArtifacts.onFailure: Cleanup`, the operator can give the source
Pod a shorter deadline so that it can confirm all artifact writers stopped
before the Job deadline. If that operator-generated Pod deadline expires first
and its terminal Pod record is still available, the `SnapshotJob` reports
`DeadlineExceeded`. This means the source Pod ran out of time, not that
scheduling necessarily failed. If the Pod record is removed before Snapshot
classifies the generic Job failure, the `SnapshotJob` reports `JobFailed`
because the Pod's deadline reason is no longer available. A deadline set by
the caller in `podTemplate.spec.activeDeadlineSeconds` also reports
`JobFailed`.

## A Checkpoint Fails with `InvalidCheckpointReadinessProbe`

The agent refused the container's `checkpointReadinessProbe` before running it,
because it can never pass: the container has no port with the probe's port
name, or the probe's HTTP path does not parse as a URL path. The source pod also
gets a Warning event with this reason.

The `PodSnapshot`'s spec cannot change, so create a new one with a fixed probe.
If a `SnapshotJob` created it, create a new `SnapshotJob` with the probe fixed
in `podSnapshotTemplate.containers` instead: the `SnapshotJob` copies its
template into the `PodSnapshot` it creates.

## A Pod Group Member Fails Without Reaching a Step

A member of a `PodGroupSnapshot` can fail before its checkpoint reaches a step.
The reason is on the member's `PodSnapshot` and in the group's status:

| Reason | Cause | What to do |
| --- | --- | --- |
| `InvalidPodGroupMember` | The content's `podGroup` membership is invalid, or the agent's group support is disabled | Let `PodGroupSnapshot` create member snapshots and enable pod groups on their agents. See [Pod Group Membership](../reference/api.md#pod-group-membership) |
| `CoordinatorUnreachable` | The agent could not join its coordinator session. The join returned an error while time remained | Check the group resource and the agent log for the member's join error |
| `DeadlineExceeded` | The attempt ran out of time | If the agent was waiting to join, check coordinator connectivity and that the coordinator Pod on the rank-0 member's node is Ready |
| `CheckpointInterrupted` | The agent found a checkpoint that had already started. It tries to stop the recorded container. If it cannot stop it, the source may still be suspended | Check the member's message, then take a new `PodGroupSnapshot` |

A member that fails before it starts is left as Snapshot found it. The
`Started` condition on its `PodSnapshotContent` shows that it started. After an
interruption, check the member's message to see whether the source may still
be running or suspended.

```bash
kubectl get podgroupsnapshot <name> -n <ns> -o jsonpath='{.status.members}'
```

A member also waits for its `PodSnapshot` to bind to its
`PodSnapshotContent` and for the capture store to become usable.
It fails with `DeadlineExceeded` if either is still pending at the group deadline.
Check the member's `status.boundSnapshotContentName` and its content's
`spec.storage`. The agent logs `StoreUnavailable` with the cause each time a
store lookup fails. Run `kubectl get snapshotstore <name>` to check that store.

The `nvidia.com/snapshot-source-cleanup` finalizer protects the source
while a member checkpoints. If the work order is being deleted, or the attempt
failed and the member has no final status, check the agent log on the source
node for pending cleanup.

If the source node cannot return, remove the finalizer manually only after you
verify that the recorded container stopped or permanently fence the node.

If the work order shows `Started` without `startedContainerID`, the agent
keeps the finalizer and later checkpoints of the same Pod wait. Identify the
original container and verify that it stopped before you remove the finalizer
manually.

## A Checkpoint Fails with `RetriesExhausted`

The checkpoint was retried as often as its retry limit allows and failed every
time. The limit comes from the request: `spec.checkpointRetryLimit` on a
`PodSnapshot`, or `spec.podSnapshotTemplate.checkpointRetryLimit` on a
`SnapshotJob`. When neither sets one, `config.checkpoint.defaultRetryLimit`
applies.

Only a failure another attempt could have cleared ends under this reason. One
that settled on its own terms keeps its own reason however many retries ran
first, so the reason does not say how many attempts there were. The message
does: any failure that followed at least one retry names the retries it spent
and the last cause, as `after 2 of 2 retries: <cause>`. Treat the cause as the
failure; the retries only say it did not clear on its own.

```bash
kubectl get podsnapshotcontent <name> -o jsonpath='{.status.conditions[?(@.type=="Failed")].message}'
kubectl get events -n <ns> --field-selector involvedObject.name=<source-pod>
```

Each attempt a retry follows emits a `CheckpointAttemptFailed` event on the
source pod, including the repeats of the dump, so the events show what each
attempt hit rather than only how the checkpoint ended. The attempt that ended
it reports under the terminal reason instead, so the last failure is not one of
them.

Whether the workload is still running is reported separately. See
[After a Failed Checkpoint, Is the Workload Still Running?](#after-a-failed-checkpoint-is-the-workload-still-running).

## A Checkpoint Fails with `CheckpointInterrupted`

The checkpoint started to change the workload and could not finish. Usually
the `snapshot-agent` restarted during the checkpoint. The restarted agent does
not take the checkpoint again. It stops the container in
`status.startedContainerID`, which can still be suspended, and fails the
checkpoint. A container or Pod that replaced it is left alone. The same failure
occurs when the kubelet replaced the source container between two attempts.
The source Pod gets a `CheckpointInterrupted` event, and a
`SourcePodTerminated` event when the agent stopped the container.

If the `PodSnapshotContent` is gone before the agent stops the container, for
example because the agent was down, the container can stay suspended. Delete
the source Pod in that case.

To find the cause, read the condition's message and the previous agent log.
Then create a new `PodSnapshot` or `SnapshotJob`:

```bash
kubectl get podsnapshotcontent <name> -o jsonpath='{.status.conditions[?(@.type=="Failed")].message}'
kubectl logs $agent -n <snapshot-ns> --all-containers --previous
```

## A Checkpoint Fails with `ImageTooLarge`, `StagingUnavailable`, or `StoreExhausted`

Three different shortages, which need different fixes:

| Reason | What ran out | What to do |
| --- | --- | --- |
| `StagingUnavailable` | The node's staging volume was occupied when the checkpoint needed it. An image the size check could not prove too large lands here too, since that check reads a floor rather than the final size. Retried only when the retry limit allows one, which by default it does not | Take the checkpoint again once staging frees. If it keeps happening, stagger the checkpoints sharing that node, or raise the retry limit so the agent waits for them: `spec.checkpointRetryLimit` on the `PodSnapshot` or `SnapshotJob`'s `podSnapshotTemplate`, or `config.checkpoint.defaultRetryLimit` for requests that set none. If it keeps happening against an empty volume, treat it as `ImageTooLarge`: the image does not fit after all |
| `ImageTooLarge` | The image of a checkpoint that uses staging cannot fit the node's staging volume, however empty it is. The message gives the shortfall in bytes | Raise `pageBroker.staging.sizeLimit`. The chart lowers a cap its writers have no room under, to the smaller of `daemonset.resources.limits.memory` and `pageBroker.resources.limits.memory` less a reserve, so raise both of those with it. See [How the Cap Is Chosen](../operate/configure-storage.md#how-the-cap-is-chosen) |
| `StoreExhausted` | The destination store is full. No retry on this node frees room there | Free space in the store, or point the checkpoint at one with room |

`ImageTooLarge` is reported two ways: refused before the dump starts, from a
floor on what the image must write, or after a dump has run out of room
part-written. Both name the same shortfall.

Whether the workload is still running after any of these: see
[After a Failed Checkpoint, Is the Workload Still Running?](#after-a-failed-checkpoint-is-the-workload-still-running).

## A Checkpoint Fails with `StoreUnavailable`

The content is bound to a `SnapshotStore`, and the agent on the source Pod's
node cannot use that store. The agent stops the attempt before it writes
anything, and tries again until the retries of the `PodSnapshot` are used or the
checkpoint deadline passes. The causes and fixes are the ones of a restore: see
[A Restore Fails with `StoreUnavailable`](restores.md#a-restore-fails-with-storeunavailable).
When the retries are used, the checkpoint fails with `RetriesExhausted`; see
[A Checkpoint Fails with `RetriesExhausted`](#a-checkpoint-fails-with-retriesexhausted).
With the default retry limit of `0`, the checkpoint fails at once with
`StoreUnavailable`. Take the snapshot again once the store is usable. If an
earlier attempt of the same checkpoint had suspended the source Pod, this failure
can end it. Check the Pod events for `SourcePodTerminated`, and recreate the
source Pod before you take the snapshot again.

## The Data of a Deleted Snapshot Stays in the Store

After you delete a `PodSnapshot`, its `PodSnapshotContent` can leave the data in
the store. Three Events on the content say why:

| Event | What it means | What to do |
| --- | --- | --- |
| `SnapshotsRetained` | The store has `reclaimPolicy: Retain`, or the directory has a `.retained` file. The operator keeps the directory | Nothing, when you want to keep the snapshot. To free the space, check that no content uses `artifacts/<content UID>/` in the store, then remove it by hand |
| `OtherClusterSnapshotsSkipped` (Warning) | The `.origin` file of the directory names another cluster, so this cluster does not delete it | Check whether the other cluster still exists. If it does not, remove the directory by hand |
| `StoreInactive` (Warning) | No `SnapshotStore` serves the content, so the cleanup waits and the finalizer stays | Run `kubectl get snapshotstore`, and fix or recreate the store of the content. Use the name that the content records and the same location. Cleanup goes on when that store is `Ready`. Content that records no store name goes on when any `Ready` store has its location |

A content that records no artifact does not wait for a store that no
`SnapshotStore` serves. A store that exists but cannot be used, for example
because its claim is not mounted, still blocks the deletion. A sweep removes
the directory of such a content. Sweeps run every
`operator.artifactCleanup.scanInterval`, which is 10 minutes by default, and
each sweep removes a limited number of directories. The removal needs an
accessible store, a `.origin` file that names this cluster, and no `.retained`
file, so it can take several sweeps. See
[Keep Snapshots with Retain](../operate/configure-storage.md#keep-snapshots-with-retain).

## After a Failed Checkpoint, Is the Workload Still Running?

A failure after the workload was suspended terminates the source Pod, unless the
agent resumes it for another attempt. The outcome is reported on that pod:
`SourcePodResumed` when the agent put it back for another attempt,
`SourcePodTerminated` when the checkpoint ended, and `SourcePodTerminationFailed`
when it could not be stopped.

For a group member that recorded `Started`, the agent uses the recorded
container ID when it stops a source after failure. The member stays pending
while the runtime cannot confirm cleanup. If the dump already ended the
source, the checkpoint failure is recorded without a `SourcePodTerminated`
event.

```bash
kubectl get events -n <ns> --field-selector involvedObject.name=<source-pod>
```

## Checkpoint Fails at a Step

### resolving checkpoint artifact path

The agent computes where the artifact will live under the storage base path
from the content UID and container name.

**Likely causes:**

- A `PodSnapshotContent` with an empty or malformed content UID
- A misconfigured storage base path

### inspecting source container

The agent resolves the container's PID and OCI spec through the node runtime,
reads its rootfs, overlay upper directory, mounts and network namespace, and
discovers its CUDA processes and GPUs.

**Likely causes:**

- The container exited before the agent reached it
- The container exited or was replaced after the agent inspected it
- The runtime uses a snapshotter without an overlay upper directory
- CUDA processes sit in nested PID namespaces
- GPU discovery failed inside the container

```bash
kubectl get pod <source-pod> -n <ns> -o jsonpath='{.status.containerStatuses}'
```

If the cause is `unsupported NVIDIA_VISIBLE_DEVICES selection` with
`/var/run/nvidia-container-devices` or `/run/nvidia-container-devices`, the
agent lacks support for the NVIDIA device plugin's `volume-mounts` strategy.
Upgrade the node agent to a release containing the GPU discovery fix; no
workload or device-plugin configuration changes are required.

### preparing PageBroker checkpoint

The agent asks PageBroker to open a transaction and provide the staging or
destination directory. The cause carries PageBroker's failure code, such as
`INSUFFICIENT_STORAGE` or `STORAGE_ERROR`, or a connection error.

**Likely causes:**

- The `pagebroker` container is not ready
- The snapshot volume is full or unavailable

```bash
kubectl logs $agent -n <snapshot-ns> -c pagebroker
kubectl get pvc -n <snapshot-ns>
```

### inspecting cuinterpose

When the workload opted into the cuinterpose shim, every CUDA process must have
loaded it, its delivery mount must be read-only, and the coordinator must
answer before the checkpoint becomes destructive.

**Likely causes:**

- A CUDA process started without the shim
- The delivery mount is writable
- The coordinator is not running

### admitting the pod group

A group reports `Refused` if an unfinished `PodGroupSnapshot` already
holds one of its source Pods. Check the condition's message for the group
and Pod names. Wait for that group to finish or delete it before you retry.


For a member of a pod group, the agent publishes the Pod's IP, then waits for
every other member's and for every member to accept. The cuInterpose coordinator
of every Pod that runs one inspects as its Pod's relay in the group, and the
lowest-ranked relay checks the group's topology. Nothing has changed in any
workload yet, so the attempt ends as `Refused` and every member is left as
Snapshot found it. A member that fails at any step fails the attempt for every
other member. Each of them then fails at the step it was waiting in, with the
reason the first member gave, such as `Refused` or `MemberFailed`.

**Likely causes:**

- The Pod has no IP yet
- Another member refused first
- The attempt's deadline passed before every member arrived
- The cuInterpose relay refused the group's topology, for example memory one Pod imports that no member exported, which its error names
- The agent cannot hold the source container's traffic on its cgroup (`can hold connections`): the node does not use cgroup v2, or the agent lacks the `CAP_BPF` and `CAP_NET_ADMIN` capabilities
- The agent cannot freeze the source container's cgroup (`cannot be frozen`): the node does not use cgroup v2, or its kernel is older than 5.2

### recording that the checkpoint started

The agent sets `Started` on the `PodSnapshotContent` before capture changes the
source. For a pod group member, this happens after all members accept. If the
write fails, the capture stops before CUDA or CRIU starts. A member reports
`MemberFailed` to the group before the attempt deadline. If the deadline has
passed, the coordinator determines the outcome, which can be `DeadlineExceeded`.
If the agent loses the response to the start write, it fails the work order and
leaves the source running. If the agent restarts before it records the failure,
the new agent can find `Started` and stop the exact container recorded there.

**Likely causes:**

- The API server was unreachable or refused the status write
- The `PodSnapshotContent` CRD is older than the agent and rejects `status.startedContainerID`.
  [Apply the chart's CRDs](../operate/upgrade.md#manage-the-crds-yourself).
- The `PodSnapshotContent` was deleted or already failed

```bash
kubectl logs $agent -n <snapshot-ns> -c agent | grep -F 'recording that the checkpoint started'
```

### staging CUDA job file

For a driver-managed GPU checkpoint, the agent copies the CUDA checkpoint job
file out of the container and checks that it lists every GPU.

**Likely causes:**

- The workload has not reached its quiescent point, so the job file is missing or stale
- The GPU count in the file differs from the devices discovered

### configuring CRIU dump and writing checkpoint manifest

The agent builds CRIU's dump options from the inspected container and writes
`manifest.yaml` into the staging directory.

**Likely causes:**

- A mount layout CRIU options cannot express
- A staging directory that is not writable

### checkpointing GPU state

The agent checkpoints GPU memory for each CUDA process, through the driver's
checkpoint tool or through PageBroker for CustomStorage, after preparing
cuinterpose when the shim is in use. A failure here, or in the CRIU dump that
follows, leaves the source process unsafe to resume, so the agent terminates
it.

**Likely causes:**

- A kernel still running or a stream still busy when the lock was taken
- A driver without checkpoint support for this GPU
- Another process holding the device, such as a GPU monitoring agent

### waiting for the pod group's other members

After the GPU checkpoint, group members meet at the `net-freeze` barrier. Each
member that preserves TCP freezes its container and lists its established
sockets. The members compare their lists and hold traffic on the selected
streams. The `net-held` barrier ensures that every hold is active before any
member starts its CRIU dump. A failure on one member ends the group attempt.

**Likely causes:**

- Another member failed, and its agent's log carries the step
- The attempt's deadline passed
- The coordinator was lost (`CoordinatorLost`)

```bash
kubectl logs $agent -n <snapshot-ns> -c agent | grep -i 'pod group'
```

### freezing the source container

The agent waits up to 10 seconds for all tasks in the source container's
cgroup to freeze. This keeps socket ownership stable while members compare
their inventories. If the freeze fails, the agent thaws the cgroup and fails
the attempt. A Pod checkpointed on its own uses CRIU's normal freeze.

**Likely causes:**

- A task of the container is in an uninterruptible sleep, for example in I/O on
  a network file system that does not answer
- The source container ended before the freeze
- The node does not use cgroup v2, or its kernel is older than 5.2

```bash
kubectl logs $agent -n <snapshot-ns> -c agent | grep -i 'freez'
```

### holding the source container's traffic

The chart enables `config.criu.tcpEstablished` by default. Group checkpoints
then require distinct IPv4 Pod addresses. The agent refuses a `hostNetwork`
member even if its application can reconnect. Disabling TCP preservation
affects all new checkpoints on those agents.

An eBPF program on ingress and another on egress hold a stream only when
the frozen inventories contain both socket endpoints. The same rule covers
connections inside a member and connections between members. A connection to a
sidecar that shares a member's Pod IP has no matching peer in the inventory.

The agent disables keepalive on those streams until the source ends. It checks
that each selected socket is still established in the CRIU image and records
its original keepalive setting. It also checks for new eligible sockets. For
example, the kernel can complete a TCP handshake after tasks freeze. If a
member's dump or an image check fails, the group needs a fresh attempt. A member cannot retry its dump independently.

The agent inventories the process tree CRIU will dump. Other processes in the
same container cgroup, such as an exec probe, do not supply peer sockets.
The cgroup filter applies to sockets created in the source container's cgroup
or its descendants. Passing an already-open socket into the container from
another cgroup is outside this mode's supported workload contract.

The checkpoint log reports `network_preparation` for the time the agent
spends freezing tasks, scanning sockets, exchanging lists with peers, and
setting up the hold. A slow peer can increase this time.

**Likely causes:**

- A member's encoded list of TCP candidates exceeds 1 MiB. The agent checks this limit after the source freezes. If a list exceeds the limit, the group fails.
- The checkpoint selected connections that `manageCgroupsMode: ignore` cannot restore. Use `manageCgroupsMode: soft`.
- The agent cannot inspect an inherited ingress or egress filter, or the hold would override a filter with `BPF_F_ALLOW_OVERRIDE`. Keep the node's filter policy stable during the hold.
- The node lacks the kernel features in [Prerequisites](../get-started/prerequisites.md#prerequisites-by-feature)
- The agent lacks the `CAP_BPF` and `CAP_NET_ADMIN` capabilities, which a privileged agent has
- The source container ended before the hold was installed
- The node restricts `pidfd_getfd`, so the agent cannot inspect a source socket or change its keepalive setting

```bash
kubectl logs $agent -n <snapshot-ns> -c agent | grep -i 'hold'
```

### dumping with CRIU

CRIU dumps the process tree into the staging directory. The cause is the error
CRIU logged.

**Likely causes:**

- A file descriptor CRIU cannot dump, such as an io_uring instance when the seccomp profile from the supported frameworks is missing, a socket to a peer outside the container, or an open file on a volume the checkpoint did not record
- A handle on `/dev/nvidiactl` that stays open after the GPU state is checkpointed. CRIU reports it as `Can't dump file <n> of that type [20666] (chr 195:255)`. The GPU metrics of Triton Inference Server, which are on by default, cause this. Start Triton with `--allow-gpu-metrics=false`, as [Prepare a Triton Inference Server Workload](../using-snapshot/supported-frameworks/triton.md#image-and-settings) does
- Missing ptrace permission
- The kubelet restarted the container because its liveness probe failed during the dump. See [Pod Requirements](../reference/workload-contract.md#pod-requirements)

The agent log carries the CRIU error. Check the source pod against the
[supported frameworks](../using-snapshot/README.md).

### reading security labels from the dump

CRIU stopped the source, but the agent could not read the security labels
from the dumped core images. Check the agent log for the image name and
the read or decode error. Check that the agent can read the staging
directory. If an image is incomplete, check the storage for I/O errors.
Correct the problem and take a new checkpoint from a fresh replica.

### updating the checkpoint manifest

After the dump, the agent updates `manifest.yaml` to record whether CRIU
saved security labels. Check the agent log for the underlying error.
For a write failure, check the free space and write permissions in the
staging directory. The dump stopped the source, so take a new checkpoint
from a fresh replica after you correct the problem.

### capturing rootfs diff

After the dump, the agent records the container's upper directory as a rootfs
diff, keeping every file the dump references even when an exclusion pattern
matches it. Other diff problems are logged and the checkpoint goes on without
them; the dump has already stopped the source, so a failure here means
re-taking the checkpoint from a fresh replica.

**Likely causes:**

- The dump's image files cannot be read back from the staging directory
- A file the dump references is missing from the upper directory, for example one deleted or replaced between the dump and the diff

```bash
kubectl logs $agent -n <snapshot-ns> -c agent | grep -i 'rootfs diff'
```

### committing PageBroker checkpoint

PageBroker publishes the staged artifact to its final location. The dump has
already stopped the source process at this point, so a failure here means
re-taking the checkpoint from a fresh replica.

**Likely causes:**

- The final destination ran out of space or became unavailable
- PageBroker restarted (`TRANSACTION_NOT_FOUND`)
- The transaction expired
- The checkpoint's timeout, or its pod group attempt's deadline, passed during the CRIU dump, which runs to the end

```bash
kubectl logs $agent -n <snapshot-ns> -c pagebroker
```
