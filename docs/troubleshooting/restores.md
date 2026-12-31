<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Troubleshoot Restores

Use this page when a restore is slow, is refused, or fails. It starts with a
restore that is slower than expected, a restore that is refused because a
mount is missing, and restore attempts that fail and retry. Then it lists each
step a restore can fail at, with the likely causes and what to check. To find
which step failed, see [Reading a Failure Message](reading-a-failure-message.md).

## A Restore Is Slower Than Expected

Read the `Restore timing summary` from the node agent on the restore Pod's node.
Check whether CPU restore, CUDA restore, or staging takes the most time. Follow
[Troubleshoot Slow Restores](slow-restores.md) for the next check and
storage-specific tuning.

## A Restore Is Refused with `mount: source <path>, target missing`

The checkpoint recorded a volume mounted at that path in the source Pod, and
the restore Pod has nothing there. The agent refuses the restore before CRIU
runs, with reason `RestoreIncompatible`; nothing was restored and the Pod can
be recreated. Every missing path is listed, so a restore Pod that dropped
several volumes shows them all in one message.

```bash
kubectl get pod <restore-pod> -n <ns> -o jsonpath='{.status.conditions[?(@.type=="nvidia.com/Restored")].message}'
```

Add the volume to the restore Pod at the same `mountPath`. The volume's
backing store can differ; only the path inside the container has to match.

## Restore Attempts Fail with `RestoreAttemptFailed`

With a retry limit above 0, each failed attempt gets a `RestoreAttemptFailed`
warning event. It names the attempt, the destination container, the failure,
and what follows:

- `retrying in place in <backoff>`: the failure left the container untouched,
  and the same container gets the next attempt.
- `not retried: another attempt needs a new container`: the failure changed
  the container, or the container stopped. The restore ends.
- `no retries left` or another `not retried: <reason>`: the restore ends.

To see each failed attempt and the last failure, read the events and the
`nvidia.com/restore-retry-status` annotation:

```bash
kubectl get events -n <ns> --field-selector involvedObject.name=<restore-pod>,reason=RestoreAttemptFailed
kubectl get pod <restore-pod> -n <ns> -o jsonpath='{.metadata.annotations.nvidia\.com/restore-retry-status}'
```

A retry needs no action. When every attempt fails at one step, look up that
step under [Restore Fails at a Step](#restore-fails-at-a-step). When
`lastFailure.snapshotUnusable` is `true`, the snapshot is missing, corrupt, or
unsupported. Restore from another `PodSnapshot`.

## A Restore Ends with `RestoreRetriesExhausted`

The restore used all of its attempts, or `config.restore.timeoutSeconds` ran
out before the next one. The event says which. The `nvidia.com/Restored`
condition then ends with `RestoreFailed` and the last attempt's failure.

Look up the last failure's step under
[Restore Fails at a Step](#restore-fails-at-a-step). Delete the Pod to restore
again.

## A Restore Stops Waiting for Its Snapshot

The `config.restore.snapshotWaitSeconds` limit expired while the restore waited
for its `PodSnapshot` or bound `PodSnapshotContent` to exist and become `Ready`,
measured from when the earliest waiting destination container started. The agent
wrote `restore-failed`, stopped the waiting destination containers, left any
already-restored sibling containers running, and set `nvidia.com/Restored` to
`False` with reason `RestoreFailed` (or `RestorePartiallySucceeded` when another
destination container was already restored).

```bash
kubectl get pod <restore-pod> -n <ns> -o jsonpath='{.status.conditions[?(@.type=="nvidia.com/Restored")].message}'
kubectl get podsnapshot <name> -n <ns>
kubectl get podsnapshotcontent
```

Check why the `PodSnapshot` or its bound `PodSnapshotContent` is missing or not
`Ready`, or raise `config.restore.snapshotWaitSeconds` (set `0` to wait
indefinitely). On a first wait without `nvidia.com/restore-container-map`, the
agent cannot identify the destination containers when the `PodSnapshot` is
missing. The same applies when a `PodSnapshot` from a `SharedSnapshot` has no
bound `PodSnapshotContent` yet. In those cases, the limit cannot apply. During
an in-progress restore after a container restart, the agent falls back to
`nvidia.com/restore-container-ids` to identify the destination containers. If
kubelet restarts a stopped destination container while no running destination
container is already restored, the agent waits up to
`config.restore.snapshotWaitSeconds` again from that container's start time and
restores it once the snapshot exists and becomes `Ready`.

## A Restore Fails with `StoreUnavailable`

The snapshot is bound to a `SnapshotStore`, and the agent on the restore Pod's
node cannot use that store. For a restore that has not started, the agent fails
it before it reads anything, so nothing was restored. A restore that finds a
usable copy in the node cache does not need the store, so it does not fail with
this reason. A restore that is already in progress is handled at the end of this
section. The message names the cause:

| Message | Cause | What to do |
| --- | --- | --- |
| `the SnapshotStore objects are not read from the cluster` | The agent has not listed the stores, for example right after it started or because the `SnapshotStore` CRD is not installed | Check the agent log for the store watch, and install the CRDs of this release |
| `SnapshotStore "<name>" does not exist`, `no SnapshotStore has store ID <id>` | The store of the snapshot was deleted, or the snapshot comes from another cluster | Create a store at the location of the snapshot. When the content names a store in `spec.storage.snapshotStoreName`, the new store must have that name |
| `SnapshotStore "<name>" has store ID <a>, and the content is bound to <b>` | The store the content names is at another location | That store cannot serve the snapshot, and no second store can have its name. Take the snapshot again |
| `claim "<claim>" is not mounted by the agent on this node` | The store is on a claim that is not in `storage.pvc.claimNames` | Add the claim to `storage.pvc.claimNames` and wait for the agent rollout |
| `claim "<claim>" is not mounted at <path> on this node` | The store is on the snapshot volume or on a listed claim, and the agent pod on this node has no mount at that path | Check the volumes and mounts of the agent pod on the node, and restart the pod when the volume of the claim is missing |
| `SnapshotStore "<name>" has no store ID` | The operator has not checked the store | Wait until the store has a `status.storeID` |
| `the agent may not read Secret "<name>"`, `the agent may not read ConfigMap "<name>"` | The Role of the agent has no rule for an object that the S3 store names | Check that the operator runs: it adds the rule. With `rbac.create: false`, add the rule yourself; see [Install with `rbac.create: false`](../operate/configure-storage.md#install-with-rbaccreate-false) |
| `Secret "<name>" does not exist`, `ConfigMap "<name>" does not exist` | The S3 store names an object that is not in the Snapshot namespace | Create the object in the Snapshot namespace, or correct the name in the `SnapshotStore` |
| `Secret "<name>" has no value under key "<key>"`, `ConfigMap "<name>" has no value under key "<key>"` | The object has no such key, or the value is empty | Add the key to the object, or set `key` in `credentialsSecretRef` or `caBundleConfigMapRef` of the store |
| `the credentials and the CA bundle of the store are <n> bytes, and the limit is <m> bytes` | The Secret value and the CA bundle of the S3 store are too large together | Remove the certificates that the endpoint does not need from the CA bundle |

```bash
kubectl get snapshotstore
kubectl get podsnapshotcontent <name> -o jsonpath='{.spec.storage}'
```

The failure is final for that Pod. Recreate the restore Pod once the store is
usable. A restore that is already in progress when the store becomes unusable
is not failed at once: the agent retries it for five minutes, and fails it with
`StoreUnavailable` when the store is still unusable after that. Some containers
can already be restored when that happens, so check the restored state before
you recreate the Pod.

For a pod group restore, a member that cannot use its store fails before it
joins the attempt. Its Pod reports `StoreUnavailable`. A member that has
already released can finish its post-restore action without the store.

## A Restarted Container Exits with Code 112 and `Restored` Turns `False`

A destination container started again after its restore ended, and the agent
did not restore it again. Without the restore proxy, the container keeps its
own command. A volume kept a file from the earlier container: the
`lifecycle.postRestore` file, or, when a volume is mounted at `/tmp`,
`restore-complete` or `restore-failed` in `/tmp/snapshot-status`. The reason is
`RestoreFailed`, or `RestorePartiallySucceeded` when another destination of the
Pod is restored again. The message names each container and what it found:

```bash
kubectl get pod <restore-pod> -n <ns> -o jsonpath='{.status.conditions[?(@.type=="nvidia.com/Restored")].message}'
```

Put the `postRestore` file in the container's own filesystem, or delete it
after the application reads it, and do not mount a volume at `/tmp`. Then
delete the Pod and create it again, which also deletes its `emptyDir`. When the
volume outlives the Pod, such as a `PersistentVolumeClaim`, do these steps in
this order: delete the Pod, remove the file from the volume, and, when the
volume is mounted at `/tmp`, the `/tmp/snapshot-status` directory, then create
the Pod again. A Pod that starts before you remove them is not restored. See
[Restoring Again](../reference/restore-pod-contract.md#restoring-again).

## A Group Restore Pod Stays at `GroupPending`

Check that the Pod names a `PodGroupSnapshot` in its namespace and carries the
group and member labels that its declaration names. Once the operator creates
a `PodGroupRestore`, its `Formed` condition says what the group is waiting for.

```bash
kubectl get podgrouprestore <name> -n <ns> -o jsonpath='{.status.conditions}'
```

A formed group can still wait for the operator to pin its destinations.
Check the attempt's `status.members[].nodeName`, which is empty until the
operator pins the member. The Pod's `nvidia.com/Restored` condition reports
this wait as “Waiting for PodGroupRestore … to pin this Pod”.

## A Group Restore Pod Fails Before It Restores

A target of a `PodGroupRestore` can fail before the restore commits. The
reason is in the Pod's `nvidia.com/GroupRestoreFailed` condition, or in the
message of `nvidia.com/Restored` for a reason of the member's own:

| Reason | Cause | What to do |
| --- | --- | --- |
| `PodIPChanged` | The Pod, its destination container, or its IP is not the one the operator pinned, for example after a container restart | Retire the replica and create new restore Pods |
| `CoordinatorUnreachable` | The agent could not join its coordinator session. The join returned an error while time remained | Check the group resource and the agent log for the member's join error |
| `DeadlineExceeded` | The attempt ran out of time | If the agent was waiting to join, check coordinator connectivity and that the coordinator Pod on the rank-0 member's node is Ready |

The agent ends the failed attempt's claimed destinations that have yet to
be released. If the Pod is running and the agent cannot verify its control
volume, it retries without stopping that container. If the attempt is gone
and the Pod records `RestoreStarted`, the agent marks the verified unreleased
destination failed. The restore proxy exits on the marker. Without the
proxy, the agent writes the marker and stops the inert container.

Retire the whole replica before retrying, including any released members that
are still running.

## A Group Restore Pod Fails After the Agent Restarted

Check the `nvidia.com/Restored` message. If the agent restarted before it
wrote `restore-complete`, the restore may have run partway. The agent fails the
member without restoring into the Pod again. If the marker is present, the
message can identify a failure in the member's own post-restore action.
Retire the replica and create new restore Pods. The operator creates the next
attempt.

## A Standalone Restore of a Group Member Is Refused

A standalone restore of a group member is refused before CRIU with
`RestoreIncompatible`. The `nvidia.com/Restored` message identifies the group
content and member. Restore it with its group.

## A Group Restore Pod Stays at `PostRestoreCleanupPending`

The post-restore action failed, or the agent did not record its success by the
deadline. In the second case, the application may have received the notification.
Check the Pod's `nvidia.com/Restored` message and the agent log for the cause and
any container runtime errors.
The agent retries cleanup of the pinned container. It reports `RestoreFailed`
after the container stops or is confirmed gone. If the attempt is gone, the
agent can resume this cleanup using the container ID in a verified
`restore-complete` file. It waits if it cannot verify that file.

## A Released Group Member Stays at `RestoreInProgress`

If the original attempt or snapshot content is gone, the agent leaves the
released container running. Check the `nvidia.com/Restored` condition for the
message about unavailable post-restore settings. The agent can also emit a
Warning event when it records this condition. A recorded `PostRestoreCleanupPending`
still resumes cleanup after a restart.

When the original settings require a post-restore notification, the agent
uses the original restore deadline even after a restart. If success is still
unrecorded at the deadline, the agent records `PostRestoreCleanupPending`
and cleans up the pinned container. This can happen even if the application
received the notification. Before the deadline, the application can receive
the same notification again. It must accept repeated notifications safely.
The agent preserves success if a status write sent before the deadline lands
as the deadline passes.

## A Restore Fails with `mnt-v2: Failed to copy sharing`

CRIU could not restore the mount sharing of a GPU device bind mount, such as
`/dev/nvidia0`. This was seen on RKE2 nodes where the source Pod and the
restore Pod use `runtimeClassName: nvidia`. The restore fails at the
[restoring with CRIU](#restoring-with-criu) step. To confirm, read the agent
log on the restore Pod's node:

```bash
node=$(kubectl get pod <restore-pod> -n <ns> -o jsonpath='{.spec.nodeName}')
agent=$(kubectl get pods -n <snapshot-ns> -l app.kubernetes.io/component=snapshot-agent \
  --field-selector spec.nodeName=$node -o name)
kubectl logs $agent -n <snapshot-ns> -c agent | grep -F 'mnt-v2: Failed to copy sharing'
```

Set `config.criu.mntnsCompatMode` to `true`, wait for the agent pods to
restart, then checkpoint the source Pod again and restore from the new
snapshot. A snapshot keeps the `mntnsCompatMode` value that was set when it was
checkpointed, and a restore uses that value. Changing the Helm value does not
change how an existing snapshot restores, so a restore of an older snapshot
fails in the same way. To keep the values of your current install, see
[Upgrade Snapshot](../operate/upgrade.md):

```bash
helm upgrade snapshot oci://ghcr.io/ai-dynamo/snapshot/snapshot \
  --version <installed-version> \
  --namespace <snapshot-ns> \
  --reset-then-reuse-values \
  --set config.criu.mntnsCompatMode=true
```

## A Restore from an Imported Snapshot Logs Another `content_uid`

For a snapshot that a `SharedSnapshot` imported, the node agent logs the UID
from the artifact handle as `content_uid`. The handle has the form
`artifacts/<uid>/containers/<container>`. This UID belongs to the content in
the cluster that took the snapshot. It is not the UID of the
`PodSnapshotContent` in this cluster. The agent also compares the manifest of
the snapshot with this UID.

To find the log lines of such a restore, read the handle of the content:

```bash
kubectl get podsnapshotcontent <name> -o jsonpath='{.status.storage.artifacts[0].artifactHandle}'
```

See [Share Snapshots Across Namespaces and Clusters](../operate/share-snapshots.md).

## The Agent Log Has Only Part of the Restore Log

The agent log shows only some lines of the restore log. The full log is in the
restore Pod's container, and it goes when the container is removed.

To keep a copy of each restore log, set `config.restore.preserveLogs.enabled`
to `true`. See [Helm Chart Values](../reference/helm-values.md#agent-config-config)
for the directory and the limits. The agent keeps the copies on the restore
Pod's node, also for a successful restore, and for each member of a pod group.
The agent copies one log at a time in the background, so the restore does not
wait for the copy.

The agent does not keep the log in these cases, and says so in its own log. Most
of these messages are at the `info` level:

- The attempt fails before CRIU starts, so there is no log.
- The log is larger than `maxTotalBytes`.
- 32 logs already wait for their copy, for example because a file system does
  not respond.
- The agent stops before the restore or the copy ends. It waits up to 10 seconds
  after it is asked to stop. It does not wait while another agent uses the
  directory.
- The snapshot was taken with an empty `config.criu.workDir`. CRIU then writes
  the log next to the checkpoint images, where the agent does not read it. Set a
  work directory before you take the snapshot.
- nsrestore cannot give the log file to the agent. CRIU then writes to
  `restore.log`, as it does without this setting. Restores that share a work
  directory can overwrite each other's `restore.log`.

The agent log gives the path of each copy. Copy the file from the agent on the
restore Pod's node:

```bash
node=$(kubectl get pod <restore-pod> -n <ns> -o jsonpath='{.spec.nodeName}')
agent=$(kubectl get pods -n <snapshot-ns> -l app.kubernetes.io/component=snapshot-agent \
  --field-selector spec.nodeName=$node -o name)
kubectl logs $agent -n <snapshot-ns> -c agent | grep 'Kept the restore log'
kubectl cp <snapshot-ns>/${agent#pod/}:<path> ./restore.log -c agent
```

The path is
`/restore-logs/<content-uid>/<namespace>/<pod>/<container>-<id>-<outcome>.log`.
`<outcome>` is `succeeded` when the agent released the restored container, and
`failed` in all other cases. A pod group member is released only when every
member is restored. A post-restore action that fails later does not change the
outcome.

When nsrestore gives the log file to the agent, CRIU writes its log to
`restore-<number>.log` in the container, and not to `restore.log`. Each of these
restores has its own file, also when they share a work directory. The agent does
not remove these files. They go with the container, but if `config.criu.workDir`
is on a shared volume, they stay there until you delete them.

At each checkpoint, the agent excludes the regular files named
`restore-<number>.log` in the work directory. The number has exactly ten digits,
so a file named `restore-123.log` stays in the checkpoint. If the work directory
is a symbolic link, the agent excludes these files at its target. The agent
excludes these files also when this setting is off. Directories and symbolic
links with these names stay in the checkpoint. Do not give other files in the
work directory these names. If the work directory has more than 100 of these
files, the agent excludes none of them. As with other exclusions, the agent
keeps files that the processes hold open or map into memory. If you change
`config.criu.workDir`, add the files in the old directory to
`config.overlay.exclusions`.

When the Pod or the agent log is gone, find the copies on each agent. Each line
is a source for `kubectl cp`:

```bash
for agent in $(kubectl get pods -n <snapshot-ns> -l app.kubernetes.io/component=snapshot-agent -o name); do
  kubectl exec $agent -n <snapshot-ns> -c agent -- find /restore-logs -path '*/<ns>/<restore-pod>/*.log' \
    -printf "<snapshot-ns>/${agent#pod/}:%p\n"
done
```

## Restore Fails at a Step

### resolving checkpoint artifact

The agent locates the snapshot directory for the referenced `PodSnapshot` on
this node's snapshot store mount and refuses a path that passes through a
symlink.

**Likely causes:**

- The snapshot store is not mounted on this node's agent
- The `PodSnapshot` is not Ready yet or its content was deleted
- The storage backing the snapshot is not reachable from this node

```bash
kubectl get podsnapshot <name> -n <ns>
kubectl get podsnapshotcontent
kubectl rollout status daemonset/snapshot-agent -n <ns>
kubectl get pvc -n <ns>
```

### reading checkpoint manifest

The agent reads `manifest.json` from the artifact directory.

**Likely causes:**

- A partial or corrupt artifact
- An artifact written by an agent version this agent cannot read

Re-take the checkpoint with the agent version that will restore it.

### validating checkpoint manifest against the restore request

The artifact's content UID and container name must match what the restore
annotation asked for, and a GPU checkpoint taken through PageBroker
CustomStorage can only be restored on a node whose agent has CustomStorage
available. A checkpoint of a pod group's member restores only with its group.

**Likely causes:**

- The restore mapping names a container that was not the one checkpointed
- The restore pod landed on a node without CustomStorage support
- The checkpoint was captured as a member of a pod group, and the restore pod restores it on its own

Check the container mapping on the restore pod against the `PodSnapshot`, and
the node's agent configuration.

### verifying cuinterpose library identity

For a checkpoint taken with the cuinterpose shim, the libraries bundled in this
agent must be byte-identical to the ones the checkpointed process had loaded.

Likely cause: the agent was upgraded between checkpoint and restore.

Restore with the agent version that took the checkpoint, or re-checkpoint.

### inspecting placeholder container

The agent resolves the placeholder container through the node runtime, reads
its mounts, cgroup root, image and security profile, and maps the checkpoint's
GPUs onto the GPUs visible in the placeholder. Mismatches that make the node
unable to run the checkpoint are refused with reason `RestoreIncompatible`
rather than failed here. That includes a placeholder with an AppArmor or SELinux
profile when the checkpoint manifest does not confirm a security label for every
process (check `lsm-labels`). Agents that predate this check write no such
record, so their checkpoints are refused even when the dumped processes carry
labels. Re-checkpoint with an agent that records them. On an SELinux node, an
agent that logged `Failed to make SELinux visible to CRIU` at startup records
no labels either. Fix that error before you re-checkpoint.

A placeholder with a user namespace of its own, as with `hostUsers: false`, is
also refused (check `user-namespace`). Snapshot supports the node's user
namespace only. Remove `hostUsers: false` from the restore Pod and create it
again. A snapshot of a source Pod that set `hostUsers: false` cannot be
restored. Take a new snapshot of a Pod without it.

**Likely causes:**

- The placeholder container exited or restarted before the agent reached it
- The runtime did not answer
- The placeholder has fewer GPUs allocated than the checkpoint used, or none

```bash
kubectl describe pod <restore-pod> -n <ns>
kubectl exec <restore-pod> -n <ns> -c <container> -- nvidia-smi -L
```

### admitting the pod group

For a member of a pod group, the agent checks that the checkpoint is the
member's own part of a group capture. It publishes the restore Pod's IP and the
capture it restores, then waits for every other member's and for every member
to accept. Nothing has been restored yet, so the attempt ends as `Refused`. A
member that fails at any step fails the attempt for every other member. Each of
them then fails at the step it was waiting in, with the reason the first member
gave, such as `Refused` or `MemberFailed`.

**Likely causes:**

- The checkpoint was captured on its own, or by another member of the group
- The members restore different captures
- Another member refused first
- The attempt's deadline passed before every member arrived

### recording that the member started

After all members accept, the agent sets `nvidia.com/RestoreStarted` on the restore
Pod before it changes the placeholder. If the write fails, this member stops
and reports `MemberFailed` to the group before the attempt deadline. If the
deadline has passed, the coordinator determines the outcome, which can be
`DeadlineExceeded`.

**Likely causes:**

- The API server was unreachable or refused the status write
- The restore Pod was deleted or replaced after the operator pinned it
- The agent could not confirm the destination with the container runtime

```bash
kubectl get pod <restore-pod> -n <ns> -o jsonpath='{.status.conditions}'
```

### building GPU context

The agent builds the mapping PageBroker uses to place checkpointed GPU memory
on the placeholder's GPUs.

**Likely causes:**

- The placeholder has no visible GPUs
- The device mapping recorded at checkpoint does not match the devices allocated now

Check `NVIDIA_VISIBLE_DEVICES` and the GPU resource request on the restore pod.

A checkpoint reports the same step when the agent builds the context from the
source container's CUDA processes and GPUs. Check that the source pod still
holds its GPU allocation and that its CUDA processes are running; a process
that exited between the checkpoint request and the dump leaves nothing to map.

### writing the refresh environment

Before it changes the destination container, the agent writes the container's
environment, from the container's runtime spec, to `refresh-environment` in the
container's control directory. It gives the file to the user the container's
process starts as.

**Likely causes:**

- The placeholder container exited or restarted before the agent reached it
- The destination container does not mount the `snapshot-control` volume at
  `/snapshot-control`

Check the container's mounts and the agent's error, then fix the restore Pod
and create it again:

```bash
kubectl describe pod <restore-pod> -n <ns>
kubectl logs $agent -n <snapshot-ns> -c agent | grep "writing the refresh environment"
```

### mounting agent bundle into placeholder

The agent bind-mounts its binaries into the placeholder's mount namespace so
nsrestore, CRIU and the CUDA tools run inside it.

**Likely causes:**

- The placeholder's mount namespace went away because the container restarted
- The agent lacks the privileges to mount into it

Look for container restarts on the restore pod and for the mount error in the
agent log.

### mounting cuinterpose into placeholder

Same as the bundle mount, for the cuinterpose libraries. Only runs for a
checkpoint taken with the shim.

### preparing PageBroker restore

The agent asks PageBroker to stage the artifact, or to map it directly, for
this restore. The cause carries PageBroker's failure code, such as
`ARTIFACT_NOT_FOUND`, `STORAGE_UNAVAILABLE` or `ACCESS_DENIED`, or a connection
error when PageBroker was not reachable at all.

**Likely causes:**

- The `pagebroker` container is not ready
- The control socket path in the agent configuration does not match
- The storage that holds the artifact is unavailable or rejects the credentials

```bash
kubectl logs $agent -n <snapshot-ns> -c pagebroker
```

### mounting PageBroker restore source

The agent bind-mounts the staged or directly mapped checkpoint into the
placeholder for nsrestore to read. Causes are the same as for the bundle mount.

### keeping the connections to the pod group's other members

A member of a pod group keeps its TCP connections to the other members. Before
CRIU runs, the agent drops the packets of those connections with a filter on
the restore container's cgroup. CRIU restores the member and waits until
every member has restored its sockets
(`sockets-restored`). The agent then lifts the hold, turns `SO_KEEPALIVE` back
on for the connections that had it, and lets CRIU continue.

This wait uses the Snapshot coordinator session. It has the same members and
deadline as GPU preparation, so a peer failure can abort CRIU while it waits
at its post-restore hook.

With `tcpEstablished` enabled, admission checks that the source and restore
Pod IPs map one to one. Run the source and restore Pods on the Pod network
with `hostNetwork` disabled.

Admission also checks that the agent can attach a filter to the destination
container's cgroup, unless the snapshot uses `manageCgroupsMode: ignore`.
In that mode, the restore fails after staging if the member must keep a TCP
connection, including one inside the same container. To keep these connections,
take a new snapshot with `manageCgroupsMode: soft`.

The agent protects an established IPv4 TCP connection when both socket ends
belong to target containers. For a connection between Pods, each member
publishes its image's endpoint tuples. Both members must report the same two
addresses and ports in opposite directions. A sidecar can share a source
Pod's IP. Its connection is excluded when the target container's image has
no matching socket. For a pair inside one image, nsrestore reports both final
tuples after reserving any replacement ports and before it starts CRIU.

To keep a connection between members, connect to the other member's Pod IP.
An ordinary Kubernetes Service uses a virtual IP that does not match the
peer's socket address. A headless Service gives clients the Pod IPs directly.

**Likely causes:**

- Another member failed (`MemberFailed`), or the attempt's deadline passed before every member restored its sockets (`DeadlineExceeded`)
- Another member failed before it told the group of its connections (`read the connections of rank`), and its agent's log carries the step
- The member's encoded TCP inventory exceeds the 1 MiB per-member limit (`over the limit`). The number of connections that fit depends on the encoded addresses and ports
- The agent cannot inspect the inherited ingress or egress filter, or attaching the hold would override a filter with `BPF_F_ALLOW_OVERRIDE`. Keep the node's filter policy stable during the hold.
- The agent could not attach the hold's filter to the restore container's cgroup. The node needs cgroup v2 and Linux 5.9 or newer, and the agent needs `CAP_BPF` and `CAP_NET_ADMIN`
- nsrestore exited before CRIU restored the sockets, and then the agent log also names the step nsrestore failed at

```bash
kubectl logs $agent -n <snapshot-ns> -c agent | grep -i 'pod group'
```

### running nsrestore

The agent uses nsenter to start nsrestore inside the placeholder's namespaces.
A failure that nsrestore itself reports arrives under one of the six steps
that follow this one; this step is left for a run that never got that far or
ended from outside:

- `nsenter could not start nsrestore inside the placeholder (exit 127, ...)`,
  or `(exit 126, not executable)`: the placeholder's root filesystem could not
  run the binary handed to it.
  nsrestore comes from the agent image, not the workload image, so this is
  usually a placeholder without `/proc` mounted or an unusual root filesystem,
  not a missing binary. nsenter's own message follows the colon.
- `agent binary: open /snapshot-binaries/nsrestore: no such file or directory`:
  the agent image itself is missing the binary. Check the agent image tag.
- `nsrestore was killed (signal: killed)`: nsrestore ended by signal before it
  could report. The agent log holds its last lines.
- `...; the restore timeout expired`: the restore ran past
  `config.restore.timeoutSeconds`. The cause before the semicolon is
  what was running when time ran out, and it may carry one of the steps
  below. Raise the timeout, or find what stalled in the agent log.
- `...; the restore was cancelled`: the restore was withdrawn before nsrestore
  finished. An agent that shuts down leaves the attempt to the next agent,
  which runs it again; see
  [Agent Restarts](../design/restore-retry/README.md#agent-restarts).

During an upgrade, a node whose agent pod has not rolled yet still reports
every nsrestore failure under this step. `kubectl rollout status
daemonset/snapshot-agent -n <snapshot-ns>` shows whether the rollout is
complete.

### checking the staged checkpoint

nsrestore re-reads the manifest from the checkpoint as staged inside the
placeholder and checks that the PageBroker execution handed to it matches what
the checkpoint needs.

**Likely causes:**

- The staged checkpoint is not the one the agent validated, usually a storage mount that changed under it
- An agent and nsrestore from different builds

Compare the snapshot directory on the node with the artifact PageBroker
reports, and check that the agent and nsrestore come from the same image.

### preparing CRIU restore

nsrestore builds CRIU's restore options from the manifest and the placeholder's
security profile.

Likely cause: the manifest records a mount or cgroup layout the restore options
cannot express.

Compare the restore pod's volumes with the source pod's.

### applying rootfs diff

nsrestore extracts the rootfs diff saved at checkpoint over the
placeholder's root filesystem, so files the workload wrote or changed are back
before CRIU recreates the process. The cause carries tar's first message.

**Likely causes:**

- The placeholder image differs from the source image, so a path in the diff cannot be created
- A read-only root filesystem on the restore pod
- A diff entry the placeholder lacks permission to write

Check that the restore pod uses the same image as the checkpointed pod and
that its root filesystem is writable.

### preparing GPU restore

For a GPU checkpoint, nsrestore prepares the CUDA job file and the GPU device
mounts, and opens the CUDA tools it will need after CRIU replaces the mount
namespace.

**Likely causes:**

- A multi-GPU checkpoint with no CUDA job file. The message names it
- GPU device paths that the placeholder cannot see
- A bundle mount that went away because the placeholder restarted

For the first cause, take the checkpoint again with the source launched under
`cuda-checkpoint --launch-job`.

```bash
kubectl exec <restore-pod> -n <ns> -c <container> -- nvidia-smi -L
```

### restoring with CRIU

nsrestore prepares the placeholder's mounts for CRIU, runs the
CRIU restore, and reads the restored process table. For a CRIU failure the
cause is the last error CRIU logged and the agent log holds the key lines of
`restore.log`. The other causes name the operation that failed, such as
`failed to unmount /dev/shm before restore`, and `restore.log` has nothing on
them. When the unmount fails because `/dev/shm` is busy, the error lists
possible holders found through `/proc`, for example
`pid 42 "tritonserver" (fd, mmap)`. This inspection is best effort: no listed
holder does not prove the mount is unused. On a node without the restore proxy,
recreate the restore Pod with an inert destination command as required by the
[Restore Pod Contract](../reference/restore-pod-contract.md#nodes-without-the-restore-proxy).
Otherwise investigate the listed processes or a nested mount before retrying.

**Likely causes:**

- A file, socket or mount the process had open at checkpoint is not present in the placeholder
- A listening port already taken
- A kernel or CRIU version that cannot recreate a resource the dump recorded
- An AppArmor profile CRIU cannot apply

Look past CRIU's nonfatal probes, such as the TUN message above, to the final
errors in the agent log. For `mnt-v2: Failed to copy sharing`, see
[A Restore Fails with `mnt-v2: Failed to copy sharing`](#a-restore-fails-with-mnt-v2-failed-to-copy-sharing). Check the restore pod against the
[supported frameworks](../using-snapshot/README.md).

### restoring CUDA state

After CRIU, nsrestore maps the checkpointed CUDA PIDs onto the restored ones,
restores GPU device mounts and GPU memory, through the driver's checkpoint tool
or through PageBroker for CustomStorage, and for a multi-GPU workload runs the
cuinterpose restore that rebuilds shared GPU memory.

**Likely causes:**

- The restored process tree does not contain the PIDs the checkpoint recorded
- The restore pod's GPUs do not match the checkpoint's device map
- The driver refused the restore
- PageBroker could not serve the GPU memory
- The cuinterpose restore failed, multi-GPU workloads only, with the coordinator's output in the message after `cuinterpose coordinator:`

The agent log carries the CUDA restore output and, for CustomStorage, the
PageBroker result. Check the restore pod's GPU allocation against the
checkpoint's.

### committing PageBroker restore

After the process is running, the agent tells PageBroker the transaction is
complete so it can release what it staged. A failure here does not undo the
restore: the pod is marked restored, and the failure is reported on a
`RestoreCleanupFailed` warning event and in the agent log.

**Likely causes:**

- PageBroker restarted during the restore (`TRANSACTION_NOT_FOUND`)
- The restore outlived the transaction (`TRANSACTION_EXPIRED`)
- A connection error

Check the `pagebroker` container's logs and restarts. Staged data is released
by PageBroker's own expiry.

### validating restored process

The agent checks that the restored PID is alive and not a zombie inside the
placeholder.

Likely cause: the restored process exited as soon as CRIU resumed it, typically
because something it had open at checkpoint is not there now: a file, a
listening port, a peer, or GPU state.

The agent log carries the process diagnostics and the `restore.log` lines
recorded at the failure. The workload's own output is in the restore pod's
container logs.

### waiting for the pod group's other members

Once its processes are restored, a member of a pod group waits at the `release`
barrier until every other member arrives. The step fails when the attempt ends
first, and the agent then terminates the restored processes.

**Likely causes:**

- Another member failed, and its agent's log carries the step
- The attempt's deadline passed
- The coordinator was lost (`CoordinatorLost`)

```bash
kubectl logs $agent -n <snapshot-ns> -c agent | grep -i 'pod group'
```

### checking the post-restore action

When the checkpoint's container has a `lifecycle.postRestore` action, the agent
checks its settings against the restore Pod's spec before restoring anything.
The Pod's `nvidia.com/Restored` condition becomes `False` with reason
`RestoreFailed`, and nothing is restored.

Likely causes:
- **The path is one of Snapshot's own files** in the snapshot-control volume or
  in `/tmp/snapshot-status`.
- **The port name is not one of the destination container's ports.**
- **The HTTP path does not parse** as a URL path.

### running the post-restore action

After writing `restore-complete`, the agent notifies the restored application:
it creates the file, or sends the HTTP POST, every `periodSeconds` until it
succeeds or the restore deadline (`config.restore.timeoutSeconds`) passes. The
restore fails, and the restored container is stopped, when no attempt
succeeded.

Likely causes:
- **The file cannot be created.** Its directory does not exist in the restore
  container, or the container's user cannot write it, for example on a
  read-only mount or with `readOnlyRootFilesystem`. File actions run as the
  container's user.
- **The image has no shell.** File actions run a shell command in the
  container, so the image needs one of the shells the
  [Workload Contract](../reference/workload-contract.md#lifecycle-hooks)
  lists.
- **The application does not listen on the port at the restore Pod's IP**, for
  example because it bound only to the source Pod's IP.
- **The endpoint returns a status other than 2xx**, including a redirect, which
  the agent does not follow.
- **A NetworkPolicy blocks the agent.**

When the first attempt fails, the restore Pod gets a `PostRestoreActionFailed`
warning event with the error of that attempt. If the application was still
starting, a later attempt can succeed, and the event needs no action. If the
restore stays in progress, a later attempt can fail for another reason: read
the agent log at debug level. To see the event, run:

```bash
kubectl get events -n <ns> --field-selector involvedObject.name=<restore-pod>,reason=PostRestoreActionFailed
```

The message of the failed restore carries the last attempt's error. The agent
log shows every attempt at debug level.

A file that already exists before the restore does not fail it: the agent takes
it as the notification, so the restore succeeds and the application is never
notified. Put the file in the container's own filesystem, such as under `/tmp`,
or delete it after the application reads it. A file on a volume stays there
after the restore. A container that starts again and finds it is not restored
again. On a volume that outlives the Pod, such as a `PersistentVolumeClaim`,
the file also stays for the next Pod. See
[Lifecycle Hooks](../reference/workload-contract.md#lifecycle-hooks) and
[Restoring Again](../reference/restore-pod-contract.md#restoring-again).
