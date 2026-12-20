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

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:0732eec4e315d577608015c61a6c654abd92f1bc8e522f2c5815ef47b5fa88c5 -->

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

<!-- /coderabbit-ai-generated:v1 -->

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

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:a109ac48e895cd18c24d67daff34e6189b3bd5439093263828c8e0f10ff9cb8e -->

The startup probe reads `/tmp/snapshot-status/restore-complete` in the
destination container. The probe is optional, except on a group target (see
[Group Restore Targets](#group-restore-targets)), which always carries it. Set
`Options.EnableStartupGate` when Kubernetes must withhold readiness and
liveness until restore completes. Kubernetes supports only one
startup probe, so the builder then replaces any existing startup probe with the
canonical restore-completion gate while preserving workload liveness and
readiness probes. Its failure threshold allows 1,800 consecutive one-second
failures; if restoration exceeds that budget, kubelet kills the container, and
the restore attempt ends. A group target's budget is
longer: see [Group Restore Targets](#group-restore-targets). The node agent
writes the completion file even when the optional probe is absent. See the
[restore Pod builder](../../api/podcontract/restore_pod.go).

<!-- /coderabbit-ai-generated:v1 -->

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

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:6d04354db32cbec958a66dab5ae0efca44144927901d016510928af81dcf8947 -->

### Container Restarts

When kubelet starts a new destination container in a standalone restore Pod,
Snapshot can restore it again from the same snapshot. Snapshot skips the new
container if it already has a restore result or the configured `postRestore`
file. Keep `/tmp/snapshot-status` in the container's root filesystem so the
result does not persist across restarts. Use real directories for `/tmp`
and `/tmp/snapshot-status`; the agent rejects symbolic links on this path.
See the [marker writer](../../agent/internal/runtime/restore_sentinel.go) and the
[restart checks](../../agent/internal/controller/restore_again.go).

A group restore still runs once per claimed Pod. See
[Group Restore Targets](#group-restore-targets).

<!-- /coderabbit-ai-generated:v1 -->

## Cold start

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:52b412673118d12da3be37dd8bcd157a64e45285744fc42ac8e242991fe7b9e7 -->

The agent can ask the proxy to give up on the restore and run the container's
own command in its place, by writing an empty `cold-start` file in the
destination container's `/tmp/snapshot-status` directory. The proxy checks
for it before `restore-complete` and `restore-failed`, so it wins over both. It removes
the file, so a restarted container does not find it, then replaces itself with
the command that follows the `--`, looked up in the container's `PATH`. That
command is PID 1, with the environment and user the Pod spec gives.

<!-- /coderabbit-ai-generated:v1 -->

A cold start runs exactly the command in the Pod spec, so on a node with the
proxy it must be the real workload command. An inert placeholder such as
`["sleep", "infinity"]` would leave the Pod Running and healthy while it serves
nothing.

## Exit codes

The proxy reserves these exit codes:

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:2259c6b4bc0e9b3010b43c9d2acfb5144258cf29a56d50274786b7d7141e4dd1 -->

- 112 (`RestoreNotRepeatableExitCode`): the proxy found an existing restore
  result at startup, received `restore-failed` while waiting, or found a
  completion record for a different container.
- 113 (`RestoreProxyErrorExitCode`): the proxy could not follow the restored
  process. On a cold start: there was no command after the `--`, or the proxy
  could not remove the `cold-start` file.
- 126 (`ColdStartExecFailedExitCode`): on a cold start, the command was found
  but could not be run.
- 127 (`ColdStartCommandNotFoundExitCode`): on a cold start, the command was not
  found.

<!-- /coderabbit-ai-generated:v1 -->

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

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:18210091e6c93aba326879b6b84847c34c52b75eebb8890ed519f71ebac98e20 -->

Without the proxy:

- The container does not end when the restored workload exits, and the
  workload's exit code is lost. The Pod can stay Running and Ready with no
  workload; the liveness probe is what notices.
- Signals reach the inert command, not the workload. When the Pod is deleted,
  the workload gets no `SIGTERM`; it is killed at the end of the grace period.
- After a failed restore, the agent kills the container. See
  [Container Restarts](#container-restarts) for when Snapshot restores a new
  container in the same Pod.
- The proxy's exit codes, 112, 113, 126 and 127, do not apply, and there is no
  cold start.

<!-- /coderabbit-ai-generated:v1 -->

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

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:a9a5d9a5a019ca2934a121bda2098117478075c80c44e4c29046fa9c9e04fd20 -->

The agent reports `Restored=False` with `GroupPending` while the Pod waits
for its claim, formation, or pins. It restores a formed member only into
the pinned Pod and destination container, on the pinned node and primary IP.
Before it changes the workload, the agent sets `nvidia.com/RestoreStarted`.
On release the agent writes `restore-complete` in the destination container's
`/tmp/snapshot-status`. The file records the attempt UID and container ID in
`attempt` and `containerID`. The proxy checks the ID before following the
restored process. The agent keeps a copy on the control volume as proof of
release. If a destination container starts after the attempt ends and has no
result, the agent writes `restore-failed` in it. Its proxy exits with code 112.
See the [release code](../../agent/internal/controller/group_restore_destination.go)
and [cleanup code](../../agent/internal/controller/group_restore_cleanup.go).

<!-- /coderabbit-ai-generated:v1 -->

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
