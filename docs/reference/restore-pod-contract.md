<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Restore Pod Contract

A Pod requests restore by naming a ready `PodSnapshot` in its namespace. The
Snapshot node agent restores only Pods that implement this contract.

Go integrations should use:

```go
restored, err := podcontract.Build(
    pod,
    podcontract.Request{
        SnapshotName:    snapshotName,
        SourceContainer: checkpointedContainer,
        Mappings:        mappings,
    },
    podcontract.Options{
        SeccompProfile:   podcontract.DefaultSeccompLocalhostProfile,
        EnableStartupGate: true,
    },
)
```

This release intentionally moves the Go Pod-contract API from
`api/restorepod` and `api/v1alpha1` to `api/podcontract` without compatibility
aliases. Consumers must update restore annotations, mappings, status reasons,
`RestoreOutcome`, and `ClassifyRestoreOutcome` references to the new package.
Custom-resource types remain in `api/v1alpha1`.

`podcontract.Build` is a pure, atomic transformation: it returns a deep copy or
an error and never mutates its input. Reapplying it with the same arguments is
idempotent. It emits one canonical representation and validates that exact
output. `podcontract.Validate` checks only Snapshot's minimum restore protocol,
without mutation or Kubernetes API reads. Optional workload policy such as
startup gating and seccomp selection remains producer-owned. Conflicting
annotations, volumes, mounts, environment, and requested security settings are
rejected instead of overwritten.

Consumers can interpret the agent-owned `nvidia.com/Restored` Pod condition
without importing Snapshot's custom-resource API:

```go
outcome := podcontract.ClassifyRestoreOutcome(pod.Status.Conditions)
```

The package also owns the shared control-volume, environment, checkpoint-sentinel,
and CUDA job-file names used by Snapshot-managed source and restore Pods.

The producer supplies `SourceContainer` from the referenced `PodSnapshot`.
Empty mappings restore that source into the same-named destination only. The
builder validates one-source-to-many-destination consistency but deliberately
performs no API read to discover the checkpointed source.

Non-Go producers can implement the declarative form directly. This fan-out
example restores the checkpointed `main` process into two destination containers:

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: restored-worker
  annotations:
    nvidia.com/restore-from: worker-snapshot
    nvidia.com/restore-container-map: main=engine-0,main=engine-1
spec:
  volumes:
    - name: snapshot-control
      emptyDir:
        medium: Memory
  containers:
    - name: engine-0
      image: worker:latest
      securityContext:
        seccompProfile:
          type: Localhost
          localhostProfile: profiles/block-iouring.json
      # The source's command. Snapshot replaces it with its restore proxy.
      command: ["/app/worker"]
      env:
        - name: SNAPSHOT_CONTROL_DIR
          value: /snapshot-control
      volumeMounts:
        - name: snapshot-control
          mountPath: /snapshot-control
          subPath: engine-0
      startupProbe:
        exec:
          command: ["cat", "/tmp/snapshot-status/restore-complete"]
        timeoutSeconds: 1
        periodSeconds: 1
        failureThreshold: 1800
        successThreshold: 1
    - name: engine-1
      image: worker:latest
      securityContext:
        seccompProfile:
          type: Localhost
          localhostProfile: profiles/block-iouring.json
      command: ["/app/worker"]
      env:
        - name: SNAPSHOT_CONTROL_DIR
          value: /snapshot-control
      volumeMounts:
        - name: snapshot-control
          mountPath: /snapshot-control
          subPath: engine-1
      startupProbe:
        exec:
          command: ["cat", "/tmp/snapshot-status/restore-complete"]
        timeoutSeconds: 1
        periodSeconds: 1
        failureThreshold: 1800
        successThreshold: 1
```

The container mapping is optional for a single same-name restore. Every
destination mounts the one shared `snapshot-control` `emptyDir` at
`/snapshot-control` with `subPath` equal to its container name. The canonical
`SNAPSHOT_CONTROL_DIR` environment variable points to that mount. It is a
required part of the minimum contract so every Snapshot-managed workload and
tool can discover the control directory without hard-coding its location. The
builder also injects the deprecated `DYN_SNAPSHOT_CONTROL_DIR` alias during
the migration window; hand-authored Pods may omit the alias.

The builder creates the control volume with `medium: Memory`, because
[`refresh-environment`](workload-contract.md#refreshing-the-environment) can
hold Secret values. Set it on a control volume that you write yourself. Without
it, the agent emits a `ControlVolumeOnDisk` warning event on the Pod. On a node
with swap, a memory-backed volume stays out of swap only on kernels that
support it, as described in
[Security For Linux Nodes](https://kubernetes.io/docs/concepts/security/linux-security/).
The restore proxy binary in the volume, about 10 MB per destination container,
counts against the agent's memory limit.

The `restore-complete` startup probe shown above is optional workload lifecycle
policy, except on a group target (see
[Group Restore Targets](#group-restore-targets)), which always carries it. Set
`Options.EnableStartupGate` when Kubernetes must withhold readiness and
liveness until restore completes. Kubernetes supports only one
startup probe, so the builder then replaces any existing startup probe with the
canonical restore-completion gate while preserving workload liveness and
readiness probes. Its failure threshold allows 1,800 consecutive one-second
failures; if restoration exceeds that budget, kubelet kills the container, and
the restore fails (see [Restoring Again](#restoring-again)). A group target's
budget is longer: see [Group Restore Targets](#group-restore-targets). The node
agent always writes the sentinel but does not require or inspect the optional
probe.

`Options.SeccompProfile` controls the localhost profile on restore destination
containers only. The standard Snapshot Helm installation deploys
`DefaultSeccompLocalhostProfile` to block io_uring for CRIU. Applying it at
container scope preserves the Pod-level policy inherited by unrelated
sidecars. An empty value leaves seccomp unmanaged for environments that provide
the restriction elsewhere. A destination container must not override a
requested profile with a conflicting profile.

Snapshot replaces the command of every destination container with its restore
proxy, `/snapshot-control/snapshot-restore-proxy`. The Pod object is not
changed: the node agent's NRI plugin sets the process arguments when the
container is created. That needs NRI v0.10 or newer, enabled in the container
runtime: containerd 2.2 or newer. The proxy is the container's PID 1. It waits
for the restore, then follows the restored process: it forwards signals to it,
and exits with its exit code, so the container ends when the restored workload
does. If the proxy is not PID 1, the agent fails the restore.

The plugin passes the container's own command and arguments to the proxy, after
a `--`, as
`/snapshot-control/snapshot-restore-proxy -- <command> <args...>`. Keep the
source's command in restore Pods; it does not run unless the agent asks for a
cold start (see [Cold start](#cold-start)). Other containers in the Pod, such as
sidecars, are left alone. Nodes whose runtime cannot run the proxy restore
without it; see [Nodes Without the Restore Proxy](#nodes-without-the-restore-proxy).

The plugin decides which containers get the proxy when each container is
created. Without `restore-container-map`, it reads the PodSnapshot that
`restore-from` names, for the checkpointed container's name. Create the restore Pod
after that PodSnapshot exists; it does not have to be Ready yet. Until it
exists, container creation fails, and kubelet retries with a backoff of up to 5
minutes.

Probes belong to the workload. Kubernetes runs liveness and readiness probes
from container start, while the restore is still running. A liveness probe
that fails during that time kills the container and loses the restore. A
readiness probe on the workload's own API can also pass too early: once CRIU
has restored the process, its HTTP server may answer while the GPU state is
still being restored, and requests then wait until the restore completes
(about 3 seconds for a vLLM restore on DGX Spark). Either set
`Options.EnableStartupGate`, which holds liveness and readiness back until
`restore-complete` exists, or, for Pods built without the builder, gate
readiness on the condition the node agent sets:

```yaml
spec:
  readinessGates:
    - conditionType: nvidia.com/Restored
```

The readiness gate holds only readiness, not liveness. A Pod that uses it, or
neither option, still needs liveness probes with an `initialDelaySeconds` or
`failureThreshold` that covers the longest restore you expect. Only
`Options.EnableStartupGate` holds back both.

With a `lifecycle.postRestore` action (see
[Workload Contract](workload-contract.md#lifecycle-hooks)), the startup gate
opens before the workload can serve. The node agent writes `restore-complete`
when the processes and their GPU state are restored, and then runs the action.
It sets `nvidia.com/Restored` to `True` only after the action succeeds. For
such a workload, keep the startup gate, which holds liveness back until
`restore-complete`. Liveness probes run while the action runs: give them a
`failureThreshold` that covers it, or a check that passes before the workload
resumes. Hold readiness back with a readiness probe that passes only when the
workload serves. The readiness gate opens when the action succeeds, which can
be before the workload serves. A file action succeeds when the agent creates
the file.

## Restoring Again

This section applies to Pods with `nvidia.com/restore-from`. A group restore
target is not restored again; see
[Group Restore Targets](#group-restore-targets).

A destination container that starts again after the Pod's restore ended is
restored again from the same `PodSnapshot`, in the same Pod. This happens when
the restored process exits under `restartPolicy: Always`, or exits with an error
under `OnFailure`. It also happens under both when a restore fails and its
container ends. Each start gets a new restore, with no limit, except in the
cases that follow. To give a Pod one restore only, use `restartPolicy: Never`.

The agent sets the `nvidia.com/Restored` condition back to `RestoreInProgress`,
with a `RestoreRepeated` event that names the containers that started again.
Other destinations keep their restored processes, and their
`lifecycle.postRestore` action runs again.

When a restore ends, the agent records the container that each destination was
restored in, in the `nvidia.com/restore-container-ids` annotation. After an
agent restart, the agent reads it to find the containers that started again.
Do not set or change it.

A restore again reads the same `PodSnapshot` and its `PodSnapshotContent`. A
restore that fails before it reaches a destination container, for example
because one of them was deleted, records no container and is not tried again.
To restore that Pod, first correct the cause: the `PodSnapshot` that
`nvidia.com/restore-from` names and its `PodSnapshotContent` must both exist.
Then delete the Pod and create it again.

A destination container is not restored again when a volume kept a file from
the earlier container: its `lifecycle.postRestore` file, or, when a volume is
mounted at `/tmp`, `restore-complete` or `restore-failed` in
`/tmp/snapshot-status`. With the `postRestore` file, the restored process would
resume before its restore ends. Before the agent restores a destination again,
it looks for these files in the new container, for the `postRestore` file as
the container's user. When a file is there, or when the agent cannot look for
the `postRestore` file, the agent writes `restore-failed` in the container and
sets `nvidia.com/Restored` to `False`. With the restore proxy, the container
exits with code 112. Without the proxy, it keeps its own command. After a
failed restore, the `postRestore` file does not stop the restore of the next
container, unless a volume still keeps it from an earlier container. To restore
such a Pod again, see
[A Restarted Container Exits with Code 112 and `Restored` Turns `False`](../troubleshooting/restores.md#a-restarted-container-exits-with-code-112-and-restored-turns-false).

## Restore Keys

To find the Pod templates that can restore from the same `PodSnapshot`, call
`compat.RestoreKey` for each template and for the target it will run on:

```go
key, err := compat.RestoreKey(&template.Spec, container, compat.Target{
    CPUArch:       "amd64",
    KernelVersion: kernelVersion,
    CPUFeatures:   cpuFlags,
    GPU:           compat.GPUInfo{DriverVersion: driverVersion, Devices: gpus},
})
```

Two templates with the same key give two promises:

- A snapshot of one template passes, for the other, the compatibility checks on
  the CPU architecture, instruction sets, kernel, pinned image digest, CPU and
  memory limits, mount paths, GPU model and count, and driver.
- The two templates run the same workload. The key also reads the container's
  command, arguments, working directory, environment as written, resources,
  resource claims, AppArmor profile, and SELinux options.

The key does not read metadata, other containers, probes, scheduling, the
volume sources behind mounts, security context fields other than AppArmor and
SELinux (such as `runAsUser` and `capabilities`), or the changes that
`podcontract.Build` makes. Compare keys of the same kind of
object, for example two templates. The API server sets defaults on a Pod that
it does not set on a template, such as requests from limits.

Set `CPUArch` as Go spells it, for example `amd64`. This field is required.
Set `CPUFeatures` to the flags in `/proc/cpuinfo`, for example `avx2`. Node
labels do not give these flags, and Node Feature Discovery labels, such as
`AVX512F`, are not accepted. Read `/proc/cpuinfo` on the node, for example from
a DaemonSet, or use `status.source.node.cpuFeatures` from a
`PodSnapshotContent` captured on the same node pool.

Set `GPU` to the GPUs allocated to the container, not to all GPUs on the node.
The number of devices is the container's allocation, for example
`nvidia.com/gpu: 1` or its DRA claim, not `nvidia.com/gpu.count`. Set each
`ProductName` from the `nvidia.com/gpu.product` label. Either spelling works:
`NVIDIA-L4` from the label and `NVIDIA L4` from the agent give the same key.

An empty field groups targets that differ in it, and the agent then refuses the
restores that do not match.

`RestoreKey` returns an error when no snapshot can restore into the template on
the target: a kernel or driver below the
[baseline](../get-started/prerequisites.md#baseline-prerequisites), a Pod
with `hostUsers: false`, or a control variable that `podcontract.Build`
refuses.

The key cannot see these values, so the node agent still runs the checks at
restore. See [Runtime Compatibility](workload-contract.md#runtime-compatibility).

- The image digest when the image reference is a tag.
- Mounts that the snapshot recorded outside the template.
- A `Target` field that you leave empty.
- MIG slices, and process security labels that the snapshot did not record.
- Environment values that resolve outside the template. The key reads these
  sources by reference only:
  - ConfigMap and Secret contents, from `valueFrom` and `envFrom`.
  - File contents, from `fileKeyRef`.
  - Metadata and status fields, and `spec.nodeName`, from `fieldRef`.

  The agent does not compare these values, because the restored process keeps
  the environment of the source. The key reads the value of
  `spec.serviceAccountName` and of the container resource that a
  `resourceFieldRef` selects.

Each key starts with a version, such as `v1-`. Keys with the same version can
be compared. A Snapshot release that changes the key of a template changes the
version.

## Cold start

The agent can ask the proxy to give up on the restore and run the container's
own command in its place, by writing an empty `cold-start` file in the
container's `/tmp/snapshot-status` directory. The proxy checks for it
before `restore-complete` and `restore-failed`, so it wins over both. It removes
the file, so a restarted container does not find it, then replaces itself with
the command that follows the `--`, looked up in the container's `PATH`. That
command is PID 1, with the environment and user the Pod spec gives.

A cold start runs exactly the command in the Pod spec, so on a node with the
proxy it must be the real workload command. An inert placeholder such as
`["sleep", "infinity"]` would leave the Pod Running and healthy while it serves
nothing.

## Exit codes

The proxy reserves these exit codes:

- 112 (`RestoreNotRepeatableExitCode`): the restore failed, the agent did not
  restore the container again ([Restoring Again](#restoring-again)), or the
  proxy found a restore sentinel in `/tmp/snapshot-status` when it started. A
  sentinel is there at start only when a volume mounted at `/tmp` kept it from
  an earlier container.
- 113 (`RestoreProxyErrorExitCode`): the proxy could not follow the restored
  process. On a cold start: there was no command after the `--`, or the proxy
  could not remove the `cold-start` file.
- 126 (`ColdStartExecFailedExitCode`): on a cold start, the command was found
  but could not be run.
- 127 (`ColdStartCommandNotFoundExitCode`): on a cold start, the command was not
  found.

Every other exit code is the restored workload's own, or, after a cold start,
the command's own, or 128 plus the number of the signal that ended it.

## Restore Retries

With a retry limit above 0, the agent can retry a failed attempt in the same
container. The startup gate's budget, and any liveness probe delay, must cover
every attempt and the waits between them. A container that stops during an
attempt ends the restore. How retries work is in
[Restore Retry](../design/restore-retry/README.md).

## Nodes Without the Restore Proxy

On a node whose container runtime has no NRI, or NRI older than v0.10
(containerd older than 2.2, or NRI disabled), the agent restores without the
proxy. Its log says so when it starts. The container's own command stays PID 1,
and the agent restores the workload beside it. On such nodes:

- Give every destination container an inert, long-running command, such as
  `["sleep", "infinity"]`. The source's command would start the workload from
  scratch next to the restored one. Use this only for Pods that can land on
  such nodes: on a node with the proxy the command is what a cold start runs
  (see [Cold start](#cold-start)).
- Add a liveness probe that checks the workload itself, such as its API.

Without the proxy:

- The container does not end when the restored workload exits, and the
  workload's exit code is lost. The Pod can stay Running and Ready with no
  workload; the liveness probe is what notices.
- Signals reach the inert command, not the workload. When the Pod is deleted,
  the workload gets no `SIGTERM`; it is killed at the end of the grace period.
- After a failed restore, the agent kills the container. A container that
  starts again is restored again, as described in
  [Restoring Again](#restoring-again). A container that is not restored again
  keeps its inert command until its liveness probe ends it.
- The proxy's exit codes, 112, 113, 126 and 127, do not apply, and there is no
  cold start.

## Group Restore Targets

> [!NOTE]
> Group restore is alpha. See
> [SNEP-324: Coordinated multi-Pod snapshot and restore](https://github.com/ai-dynamo/snapshot/pull/325).

A group restore Pod declares its snapshot and membership at creation. The
workload controller supplies the labels that identify the group and member.

| Annotation                       | Value |
|----------------------------------|-------|
| `nvidia.com/restore-from-group`   | The `PodGroupSnapshot` name in the Pod's namespace. |
| `nvidia.com/restore-group-labels` | Comma-separated keys of the labels whose values identify the group. |
| `nvidia.com/restore-member-label` | Key of the label whose value is the member ID. |
| `nvidia.com/restore-container-map` | Optional `source=destination` pair when the destination container has a different name. |

On Pods with `nvidia.com/restore-from-group`, the agent reports
`Restored=False` with reason `RestoreIncompatible` for a malformed group
restore declaration. The operator creates no attempt for that Pod.
The declaration is malformed when:

- The Pod also carries `nvidia.com/restore-from`.
- `nvidia.com/restore-from-group` is empty or gives an invalid object name.
- `nvidia.com/restore-group-labels` is empty, contains an invalid label key,
  or includes the reserved `nvidia.com/podgroupsnapshot` label.
- A label named in `nvidia.com/restore-group-labels` is missing from the Pod or
  has an empty value.
- `nvidia.com/restore-member-label` is missing or names an invalid or missing
  label, its value is not a DNS label, or it also appears in
  `nvidia.com/restore-group-labels`.

A Pod that names a valid snapshot that does not exist waits for that snapshot,
just as a single-Pod restore does.

Use `podcontract.BuildGroupTarget` to set the annotations and shape the
destination. It adds the control volume, mount, environment, and
`restore-complete` startup probe.

```go
target, err := podcontract.BuildGroupTarget(
    pod,
    podcontract.GroupTargetRequest{
        SnapshotName:         "prepared-model",
        GroupLabelKeys:       []string{"workload.example.com/replica"},
        MemberLabelKey:       "workload.example.com/member",
        SourceContainer:      "main",
        DestinationContainer: "server",
    },
    podcontract.Options{SeccompProfile: podcontract.DefaultSeccompLocalhostProfile},
)
```

The startup probe checks every second with `failureThreshold: 2147483647`, so
it does not expire in practice. The formation timeout starts when the operator
first sees a recorded Pod on a node. The restore deadline starts at formation.
The workload owner bounds the wait before the formation timeout starts. If
that wait expires, the owner deletes the Pods. While the named
`PodGroupSnapshot` is missing or being deleted, the Pod waits and the operator
reports a Normal `SnapshotPending` Event that names the snapshot. The
operator rechecks after 10 minutes and tries to refresh the Event if the
snapshot is still unavailable.

The operator validates each Pod before it claims it. The claim writes only
`nvidia.com/restore-group-uid` in a patch conditional on the Pod's
`resourceVersion`. A claimed Pod serves one restore attempt.

On nodes with the restore proxy, the runtime callback uses the Pod's
declaration to choose the destination and makes the proxy its PID 1. This
can happen before the operator claims the Pod. If the callback cannot resolve
the destination, kubelet retries container creation.

The agent reports `Restored=False` with `GroupPending` while the Pod waits
for its claim, formation, or pins. It restores a formed member only into
the pinned Pod and destination container, on the pinned node and primary IP.
Before it changes the workload, the agent sets `nvidia.com/RestoreStarted`.
On release it writes the attempt UID and destination container ID in
`restore-complete` under `attempt` and `containerID`. A proxy waiting for that
file checks the container ID before following the restored process. If the ID
differs, the proxy exits with code 112. Old files without a container ID retain
their existing behavior.

If the agent reports a group-level failure, it writes
`nvidia.com/GroupRestoreFailed=True` and `nvidia.com/Restored=False` in the same
Pod status update. The group reason can appear with `PostRestoreCleanupPending`
while the agent stops the destination. Only `Restored` reports the terminal
outcome. The operator uses the group reason if it meets the member
reason format and length limits. Otherwise, it uses the `Restored` reason
and includes the group failure details in the member message.
See [Pod Group Conditions](api.md#pod-group-conditions).

If the attempt failed or the API server confirms it is gone, the agent ends
each unreleased destination it can identify on its node that still carries the
attempt's claim. The same cleanup applies to a claimed Pod outside the formed
membership. The agent leaves a destination with a matching release marker
alone during attempt cleanup. If the member's own post-restore action fails,
the agent records `PostRestoreCleanupPending`, stops only the pinned container,
then reports `RestoreFailed`. After a restart, the agent resumes the stop if it
can confirm the original container from the attempt pin or a verified
completion marker. Otherwise, cleanup stays pending. The workload controller
retires the replica and creates new Pods to retry.

- Give the destination an inert command. It runs on nodes without the restore
  proxy, as described in [Nodes Without the Restore Proxy](#nodes-without-the-restore-proxy).
- Let each destination start independently. An init container that waits for
  peers can prevent the group from forming.
- Restore a member only with its group. Agents with group support refuse a
  standalone restore of a `PodSnapshot` or content with `spec.podGroup` with
  reason `RestoreIncompatible`. Standalone restore of a member is unsupported
  on older agents.
- Use `podcontract.ClassifyRestoreOutcome` to read progress. `GroupPending`,
  `SnapshotPending`, `ContentPending`, and `PostRestoreCleanupPending` classify
  as `Pending`.
