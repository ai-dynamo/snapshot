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
a `SnapshotJob`'s `activeDeadlineSeconds` stops it. The `PodSnapshot` then
fails at most five minutes after the Pod ended.

## A Checkpoint Fails with `InvalidCheckpointReadinessProbe`

The agent refused the container's `checkpointReadinessProbe` before running it,
because it can never pass: the container has no port with the probe's port
name, or the probe's HTTP path does not parse as a URL path. The source pod also
gets a Warning event with this reason.

The `PodSnapshot`'s spec cannot change, so create a new one with a fixed probe.
If a `SnapshotJob` created it, create a new `SnapshotJob` with the probe fixed
in `podSnapshotTemplate.containers` instead: the `SnapshotJob` copies its
template into the `PodSnapshot` it creates.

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
- The runtime uses a snapshotter without an overlay upper directory
- CUDA processes sit in nested PID namespaces
- GPU discovery failed inside the container

```bash
kubectl get pod <source-pod> -n <ns> -o jsonpath='{.status.containerStatuses}'
```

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

### staging CUDA job file

For a driver-managed GPU checkpoint, the agent copies the CUDA checkpoint job
file out of the container and checks that it lists every GPU.

**Likely causes:**

- The workload has not reached its quiescent point, so the job file is missing or stale
- The GPU count in the file differs from the devices discovered

### configuring CRIU dump and writing checkpoint manifest

The agent builds CRIU's dump options from the inspected container and writes
`manifest.json` into the staging directory.

**Likely causes:**

- A mount layout CRIU options cannot express
- A staging directory that is not writable

### admitting the pod group

For a member of a pod group, the agent publishes the Pod's IP, then waits for
every other member's and for every member to accept. The cuInterpose coordinator
of every Pod that runs one inspects as its Pod's relay in the group, and the
lowest-ranked relay checks the group's topology. Nothing has changed in any
workload yet, so however the attempt ends in this step, every member is left as
Snapshot found it. If a member refuses during admission, the attempt ends as
`Refused`. If the attempt is still open when its deadline expires, it ends as
`DeadlineExceeded`. Either way it ends for every member, and each other member
fails at the step it was waiting in, with the attempt's reason.

**Likely causes:**

- The Pod has no IP yet
- The Pod's IP is not IPv4 (`is not an IPv4 address`), which a pod group needs
- The cuInterpose relay refused the group's topology, for example memory one Pod imports that no member exported. Its error follows `inspect cuinterpose:`
- The agent and its cuInterpose come from different builds, so the relays' leader wrote no `inspect.fabric-peers` record at all (`recorded no inspect.fabric-peers`), or wrote it in a form this agent does not read (`decode inspect.fabric-peers`). A record that lists no peers is valid and does not cause this. Use the agent image's own cuInterpose
- Another member refused first (`Refused`), and its agent's log carries the step
- A member never arrived, for example one whose `checkpointReadinessProbe` never passed, so the attempt's deadline passed (`DeadlineExceeded`)
- The source Pod sets `hostNetwork` while the agent keeps TCP connections (`a pod group does not keep the TCP connections of a hostNetwork Pod`). Run the Pod on the Pod network, without `hostNetwork`

```bash
kubectl get pod <source-pod> -n <ns> -o jsonpath='{.status.podIP}'
```

### recording that the member started

Once every member of a pod group has accepted, the attempt commits, and the
agent sets the `Started` condition on the member's `PodSnapshotContent` before
it changes the source. If it cannot, the member fails the attempt with
`MemberFailed`, and its own source is left as Snapshot found it. Other members
that had already started fail with it.

**Likely causes:**

- The API server was unreachable or refused the status write
- The `PodSnapshotContent` was deleted or already failed

```bash
kubectl logs $agent -n <snapshot-ns> -c agent | grep -i 'pod group'
```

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

Once its GPU state is checkpointed, a member of a pod group waits at the
`net-freeze` barrier until every other member arrives, so no member's network
freezes while another member still needs it. The step fails when the attempt
ends first. CRIU has not started yet, so the source has not been dumped. A
member whose source uses no GPU can still be running, so check the source
container's state before you capture it again. The state shows `running` while
the source still runs. The Pod's phase is not enough, since a Pod can stay
`Running` while one of its containers has stopped.

**Likely causes:**

- Another member failed (`MemberFailed`), and its agent's log carries the step
- The attempt's deadline passed (`DeadlineExceeded`)
- The coordinator was lost (`CoordinatorLost`)

```bash
kubectl logs $agent -n <snapshot-ns> -c agent | grep -i 'pod group'
kubectl get pod <source-pod> -n <ns> \
  -o jsonpath='{.status.containerStatuses[?(@.name=="<container>")].state}{"\n"}'
```

### dumping with CRIU

CRIU dumps the process tree into the staging directory. The cause is the error
CRIU logged.

**Likely causes:**

- A file descriptor CRIU cannot dump, such as an io_uring instance when the seccomp profile from the supported frameworks is missing, a socket to a peer outside the container, or an open file on a volume the checkpoint did not record
- Missing ptrace permission

The agent log carries the CRIU error. Check the source pod against the
[supported frameworks](../using-snapshot/README.md).

A member of a pod group does not repeat a failed dump, whatever the
checkpoint's retry limit. The failure ends the attempt for every member, and
the next capture needs a new `PodGroupSnapshot`.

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

```bash
kubectl logs $agent -n <snapshot-ns> -c pagebroker
```
