<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# SNEP-1048: Node Cache Preheat from the Snapshot Store

Tracking issue: [#1048](https://github.com/ai-dynamo/snapshot/issues/1048).

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [How It Works](#how-it-works)
  - [Limitations, Risks, and Mitigations](#limitations-risks-and-mitigations)
- [Design Details](#design-details)
  - [Changes by Component](#changes-by-component)
  - [Selecting Copies](#selecting-copies)
  - [Fill Queue](#fill-queue)
  - [Fill](#fill)
  - [Removal](#removal)
  - [Failure and Recovery](#failure-and-recovery)
  - [API](#api)
  - [Security](#security)
  - [Performance and Scalability](#performance-and-scalability)
  - [Monitoring](#monitoring)
  - [Dependencies](#dependencies)
  - [Test Plan](#test-plan)
  - [Graduation Criteria](#graduation-criteria)
- [Alternatives](#alternatives)
<!-- /toc -->

## Summary

An administrator writes a policy that names snapshots and nodes. Snapshot
then copies each named snapshot from the snapshot store to the local disk of
each selected node, before a restore needs it. Restores on those nodes read
the local copy, as
[SNEP-1001](../1001-local-copy-restore/README.md) describes. Each node
reports its copies and their state. Snapshot limits the disk space that the
copies use, limits how many nodes read the snapshot store at the same time,
and removes a copy that is no longer wanted.

## Motivation

SNEP-1001 lets a restore read a copy of a snapshot from the node's local
disk. In one measurement, a 157 GB snapshot restored in 52.6 s from S3 and in
6.6 s from a local copy
([Performance and Scalability](#performance-and-scalability)).

Today an administrator places and removes every copy with their own tools.
When many replicas scale up together, that work is slow. Many nodes that read
the snapshot store at the same time can also overload it.

### Goals

This proposal has six goals:

- **Preheat:** copy chosen snapshots to chosen nodes before restores start,
  without a restore Pod.
- **Selection:** let an administrator choose the snapshots and the nodes,
  including snapshots and nodes that are added later.
- **Store protection:** limit the number of nodes that read the snapshot
  store at the same time.
- **Status:** show, for each node, which copies it holds and why a copy
  failed.
- **Size limit:** keep the copies on a node within a configured size.
- **Removal:** remove a copy when its snapshot is deleted or when no policy
  selects it for the node, without breaking a restore that reads it.

### Non-Goals

This proposal excludes these features:

- Copying a snapshot from one node to another. A later proposal adds it.
- Removing copies automatically to make room for new ones.
- Saving a copy during a checkpoint or a restore.
- Preferring nodes that hold a copy when scheduling restore Pods.
- Checksums of file contents.
- Requests from users who are not administrators.
- Snapshot stores that are local to a node
  ([#1007](https://github.com/ai-dynamo/snapshot/issues/1007)).

## Proposal

The proposal uses five terms:

- **Node cache:** the directory on a node's local disk that holds copies, as
  SNEP-1001 defines it.
- **Copy:** one snapshot, stored in the node cache.
- **Fill:** the work that places one copy on one node.
- **Policy:** an object in which an administrator names snapshots and nodes.
- **Task:** an object in which the coordinator asks one node to fill or
  remove one copy.

### How It Works

The following steps show one copy, from the policy to a restore. Each
component is described in detail in [Design Details](#design-details).

1. The administrator creates a policy that selects a snapshot and a group of
   nodes.
2. The coordinator, a controller in the Snapshot operator, works out which
   copies each node should hold. It writes that list into the cache status
   object of each node, and lists each copy as `Pending`.
3. The coordinator lets a limited number of nodes fill at the same time. For
   each of them, it creates a task that names the node and the copy.
4. The agent on the node sees the task and asks PageBroker to fill the copy.
5. PageBroker downloads the snapshot from the snapshot store into a temporary
   directory, checks the files, and moves the directory into the node cache.
6. The agent sets the task to `Succeeded`. The coordinator lists the copy as
   `Ready`, deletes the task, and lets the next node fill.
7. A restore on the node reads the copy. A restore that starts before step 6
   reads the snapshot store and does not wait.

Illustration I1 shows steps 1 to 6.

```mermaid
sequenceDiagram
    actor Admin as Administrator
    participant Coord as Coordinator (in the operator)
    box On each selected node
    participant Agent
    participant PB as PageBroker
    end
    participant Store as Snapshot store
    Admin->>Coord: 1. Policy selects the snapshot and the nodes
    Note over Coord: 2. Cache status: the copy is Pending
    Coord->>Agent: 3. Task: fill the copy from the store
    Agent->>PB: 4. Fill the copy
    Store->>PB: 5. Snapshot files
    PB->>Agent: 5. Copy is in the node cache
    Agent->>Coord: 6. Task: Succeeded
    Note over Coord: 6. Cache status: the copy is Ready
```

*I1: One copy, from the policy to `Ready`.*

The administrator, the agent, and the coordinator do not call each other.
They read and write the policy, the cache status objects, and the tasks. The
coordinator reads the policy and writes the cache status objects. The agent
reads only the tasks of its node, and writes their state.

Later, the coordinator takes the copy off the list when the snapshot is
deleted or when no policy selects it for the node, and creates a task to
remove it. The agent then removes the copy. It first waits for the restores
that read it.

The node cache stays optional. Without a policy, no node fills a copy, and
restores behave as SNEP-1001 describes.

### Limitations, Risks, and Mitigations

This proposal has these limitations:

- **No automatic room:** A fill that does not fit within the size limit is
  refused. The administrator removes copies, by a policy change, to make
  room.
- **No content check:** A fill checks that every file is present with the
  expected size. It does not check file contents. A damaged copy can fail a
  restore.
- **Copy deleted by hand:** Deleting a managed copy by hand is not
  supported. Nothing scans the disk, so the cache status keeps the copy as
  `Ready`. A restore that finds no copy reads the snapshot store, and the
  agent emits a warning event. To fill the copy again, the administrator
  deletes the cache status object of the node.
- **Node that cannot restore the snapshot:** A policy can select a node whose
  hardware does not fit the snapshot. Snapshot fills the copy, and the
  existing compatibility checks refuse the restore. Select nodes by a label
  that describes the hardware.
- **Load on the node:** A fill uses the disk, the network, and PageBroker on
  a node that can also run restores. One fill runs on a node at a time. The
  effect on restores is not measured yet
  ([Graduation Criteria](#graduation-criteria)).

## Design Details

Each node runs the agent and PageBroker in one Pod. A copy serves restore
Pods on its own node only.

### Changes by Component

Four components change:

- **Node agent:** gains a node cache controller, separate from the
  controller that runs checkpoints and restores, in the same binary and Pod.
  It runs the tasks that the coordinator creates for its node, asks
  PageBroker to fill and delete copies, and writes the state of each task.
  It starts only when the node cache has a size limit. The restore path no
  longer selects a copy that is being removed. Below, "the agent" does the
  work of this controller.
- **PageBroker:** fills and deletes copies. Today it only reads them.
- **Operator:** gains the coordinator, which decides which copies each node
  holds, creates the tasks, and writes the cache status objects.
- **Snapshot API and Helm chart:** add three kinds, three Helm values, and
  permissions ([API](#api)).

The existing kinds, the checkpoint path, and the way a restore reads a copy
do not change.

### Selecting Copies

A node needs a copy of a snapshot when at least one policy selects both the
node and the snapshot. The coordinator decides this for every node, and
writes the result into `spec.snapshots` of the cache status object of each
node.

A policy selects a `PodSnapshot` by name or by labels. The copy is a copy of the
`PodSnapshotContent` that `status.boundSnapshotContentName` of that
`PodSnapshot` names. The coordinator lists the copy only when that
`PodSnapshotContent` has a `Ready` condition with status `"True"` and no
deletion timestamp.

The coordinator watches the policies, the Nodes, the `PodSnapshot` objects,
and the `PodSnapshotContent` objects. It decides again when one of them
changes and when it starts. A snapshot or a node that is added later is
therefore selected without a policy change.

The coordinator creates the cache status object of a node when a policy
first selects that node. It deletes the object when the Node is gone, or
when no policy selects the node and its copies are removed.

The agent watches only the tasks of its own node. A selected node that runs
no agent gets the object, and its tasks fail as [Fill Queue](#fill-queue)
describes.

The coordinator changes the list of a node only after it has read all
policies, snapshots, and Nodes. If it cannot, it changes nothing. While the
operator is down, no copy is added or removed. Existing copies and restores
are not affected.

A copy on a node is managed or manual, never both:

- **Managed:** a policy selects the copy for the node. Snapshot fills it,
  counts it, and removes it. The administrator does not change its files.
- **Manual:** no policy selects the copy for the node. The administrator
  places and removes it, as in SNEP-1001. Snapshot does not list, count, or
  remove it.

To move a copy from one kind to the other, the administrator changes the
policy first. A fill never replaces an existing copy. If a complete copy is
already on the node when a policy selects it, the fill takes it over without
a download.

### Fill Queue

The tasks are the queue. The coordinator keeps no state outside the API
objects.

1. The coordinator lists a copy from `spec.snapshots` as `Pending` in the
   status.
2. The coordinator counts the Fill tasks. While the count is below the limit,
   it creates a Fill task for one `Pending` copy, on a node that has no Fill
   task and is `Ready` in Kubernetes. The order between waiting nodes is not
   defined.
3. The agent sets the task to `Running` and starts the fill.
4. When the fill ends, the agent sets the task to `Succeeded`, with the size
   of the copy, or to `Failed`, with the reason.
5. The coordinator writes the result into the cache status and deletes the
   task. Another node can then fill.

A task is one attempt. A node has at most one Fill task, so it runs one fill
at a time. The limit does not apply to restores that read the snapshot
store. The coordinator records the name of the task with its result, so a
task is counted once.

While a task is `Running`, the agent writes the task status at least once a
minute. The coordinator deletes a Fill task that is not `Running` five
minutes after it was created, and a `Running` Fill task whose status is
older than five minutes. Each counts as a failed attempt. Deleting a task
cancels it. Before the agent moves a copy into the node cache, it checks
that the task still exists. If the task is gone, or the agent cannot read
it, the agent cancels the fill.

Illustration I2 shows the states of one copy.

```mermaid
stateDiagram-v2
    [*] --> Pending: the coordinator lists the copy
    Pending --> Ready: a Fill task succeeded
    Pending --> Failed: size limit, or three failed attempts
    Failed --> Pending: room was freed (size limit only)
    Ready --> [*]: a Remove task succeeded
    Failed --> [*]: a Remove task succeeded
```

*I2: The states of one copy.*

### Fill

One fill follows these steps:

1. The agent reads the `PodSnapshotContent` that the task names, and asks
   PageBroker to fill the copy. The request names the `PodSnapshotContent`
   UID and its storage binding, and no path.
2. PageBroker reads the list of files and their sizes. With an S3 store, the
   list is the `index.json` of the snapshot. With a PVC store, PageBroker
   lists the snapshot directory.
3. PageBroker refuses the fill if the snapshot is larger than
   `spec.maxBytes` of the task.
4. PageBroker copies the files, for all containers of the snapshot, into one
   temporary directory, `.fill/`, beside `artifacts/` in the node cache. It
   writes with direct I/O from a fixed set of buffers, so the memory of a
   fill does not grow with the size of the copy.
5. PageBroker checks that every listed file is present with the listed size,
   and writes the data to the disk.
6. The agent checks that the task still exists.
7. PageBroker renames the directory to its path under `artifacts/`. It never
   replaces an existing copy.
8. The agent sets the task to `Succeeded`, with the size of the copy. The
   coordinator then lists the copy as `Ready`.

A restore never sees a partial copy, because the copy appears under
`artifacts/` in one step. A failed or cancelled fill deletes its temporary
directory. If a complete copy is already under `artifacts/`, the task
succeeds without a download.

**Size limit.** The size in use is the total size of the listed `Ready`
copies. The agent reports the size of a copy when its fill ends, and the
cache status holds that size. Nothing measures the disk. The coordinator
writes the free room, the limit minus the size in use, into `spec.maxBytes`
of a Fill task. A refused fill ends its task with the reason `SizeLimit`,
and the coordinator sets the copy to `Failed` with the same reason. It sets
the copy back to `Pending` when a Remove task succeeds on that node. The
limit is not a filesystem quota: other files on the same disk are not
counted. A limit below the size in use stops new fills and keeps the
existing copies.

**Timeout.** The timeout starts when the copy starts, in step 4. When it
ends, PageBroker stops the fill.

**Retries.** A copy gets three attempts, and each attempt is one task. The
coordinator creates the next task one minute after the first failure and
five minutes after the second. These rules apply:

- A task that fails or reaches the timeout counts as an attempt. So does a
  task that the coordinator deletes because it did not start or stopped
  updating.
- A task that is refused for the size limit, cancelled, or interrupted by a
  restart does not count.
- The cache status holds the count and the time of the last failure, so a
  restart of the operator keeps them.
- After the third failure the coordinator sets the copy to `Failed` with the
  reason `RetriesExhausted`, and creates no more tasks for it.
- To try again, the administrator deletes the cache status object of the
  node. Its tasks are deleted with it. The coordinator creates the object
  again, and every count starts at zero. A copy that is already on the node
  is taken over without a download.

### Removal

The coordinator takes a copy off `spec.snapshots` in two cases:

- The `PodSnapshotContent` of the copy no longer exists.
- No policy selects the snapshot for the node.

The coordinator then creates a Remove task for the copy, if the cache status
still lists it. It first deletes a Fill task for that copy.

One removal follows these steps:

1. The agent sees the Remove task and sets it to `Running`. From now on, the
   agent does not select the copy for a new restore. New restores read the
   snapshot store.
2. The agent waits for the restores that already selected the copy. The
   restore path and the node cache controller share one list in memory. A
   restore is in it from the choice of the source until the restore ends.
3. PageBroker deletes the directory of the copy.
4. The agent sets the task to `Succeeded`. The coordinator takes the copy
   off the cache status and deletes the task.

Illustration I3 shows the decision and the steps.

```mermaid
flowchart TD
    A{"A Remove task<br/>names the copy?"} -->|No| K["Keep the copy"]
    A -->|Yes| R["New restores read<br/>the snapshot store"]
    R --> U{"A restore on the node<br/>still reads the copy?"}
    U -->|Yes| W["Wait"]
    W --> U
    U -->|No| D["PageBroker deletes the copy"]
```

*I3: The removal of one copy.*

The agent removes a copy only for a Remove task. The coordinator's rule in
[Selecting Copies](#selecting-copies) keeps a list from being emptied by
mistake.

A removal has no timeout, and Remove tasks are not counted in the limit. If
a policy selects the copy again while it is being removed, the coordinator
waits for the Remove task to end, and then creates a Fill task.

To remove a copy from one node only, the administrator changes the labels of
that node, or changes the policy, so that no policy selects the copy for
that node. A copy that a policy still selects is not removed.

### Failure and Recovery

The agent and PageBroker check the disk only at a restore, and for the one
copy that a fill or a removal handles. Nothing scans the disk at other
times.

- **Agent restart:** The agent asks PageBroker to delete what is left in
  `.fill/`. A Fill task that was running ends as `Failed` with the reason
  `Interrupted`, and the coordinator creates a new one. The list of restores
  in [Removal](#removal) is in memory only. An agent restart stops the
  restores that read a copy. A restore that the new agent continues chooses
  its source again. A Remove task that was running continues.
- **PageBroker restart:** A Fill task that was running ends in the same way.
- **Coordinator restart:** The coordinator reads the policies, snapshots,
  Nodes, cache status objects, and tasks again and continues. Until then,
  no task is created or deleted, and a running task continues.
- **Node offline:** The coordinator deletes the Fill task of the node, as
  described in [Fill Queue](#fill-queue). The cache status object keeps its
  last content. The coordinator deletes the object, and its tasks with it,
  when the Node object is deleted.
- **Full disk:** A fill that cannot write fails and counts as an attempt.
- **Copy deleted by hand:** The copy stays listed as `Ready`. A restore on
  the node that finds no copy reads the snapshot store, and the agent emits
  a `CopyMissing` event. To fill the copy again, the administrator deletes
  the cache status object of the node. Deleting a copy by hand is not a
  supported way to remove it. Change the policy or the node labels.

### API

The public additions are three kinds, three Helm values, permissions, and
four events. All three kinds are in `nvidia.com/v1alpha1` and are
cluster-scoped. Existing kinds do not change.

**`SnapshotCachePolicy`.** Administrators write it. Short name:
`snapcachepolicy`. It has no status. The following policy selects every
snapshot of `team-a`, one snapshot of `team-b`, and the labeled snapshots of
`team-c`, for the nodes of one pool:

```yaml
apiVersion: nvidia.com/v1alpha1
kind: SnapshotCachePolicy
metadata:
  name: gpu-pool-a
spec:
  nodeSelector:
    example.com/node-pool: gpu-pool-a
  snapshots:
    - namespace: team-a
    - namespace: team-b
      name: llm-warm
    - namespace: team-c
      selector:
        example.com/preheat: "true"
```

| Field | Type | Required | Meaning |
| --- | --- | --- | --- |
| `spec.nodeSelector` | map of string to string | No | Node labels. A node must have every label. Without it, the policy selects every node. |
| `spec.snapshots` | list, 1 entry or more | Yes | The selected `PodSnapshot` objects. |
| `spec.snapshots[].namespace` | string | Yes | Namespace of the `PodSnapshot`. |
| `spec.snapshots[].name` | string | No | Name of the `PodSnapshot`. |
| `spec.snapshots[].selector` | map of string to string | No | Labels of the `PodSnapshot`. The entry selects the snapshots in the namespace that have every label, including later ones. Not allowed together with `name`. |

An entry with only a namespace selects every `PodSnapshot` in that namespace,
including later ones.

Policies add up and never conflict. The label `kubernetes.io/hostname`
selects one node. A policy can change after it is created.

**`SnapshotNodeCache`.** This is the cache status object. Short name:
`snapnodecache`. The coordinator creates one for each node that a policy
selects, with the name of the Node, and writes both `spec` and `status`.
Agents and administrators read it.

```yaml
apiVersion: nvidia.com/v1alpha1
kind: SnapshotNodeCache
metadata:
  name: node-17
spec:
  snapshots:
    - namespace: team-a
      name: llm-base
      contentUID: 5f0c0f8e-3b0a-4c58-9d55-7f1d2a9e1c11
      contentName: snapcontent-5f0c0f8e
    - namespace: team-a
      name: llm-large
      contentUID: 3c9e2b74-1d5a-4f0e-9b68-2a7c4e1f8d03
      contentName: snapcontent-3c9e2b74
    - namespace: team-b
      name: llm-warm
      contentUID: 9a1d7c42-6e2f-4d0b-8a37-0c5b6e4f2d90
      contentName: snapcontent-9a1d7c42
status:
  used: 157Gi
  maxSize: 300Gi
  snapshots:
    - namespace: team-a
      name: llm-base
      contentUID: 5f0c0f8e-3b0a-4c58-9d55-7f1d2a9e1c11
      state: Ready
      size: 157Gi
      lastTask: node-17-b4q9z
    - namespace: team-a
      name: llm-large
      contentUID: 3c9e2b74-1d5a-4f0e-9b68-2a7c4e1f8d03
      state: Pending
      attempts: 1
      lastFailureTime: "2026-11-29T13:58:00Z"
      lastTask: node-17-m2c8d
      message: "attempt 1 failed: the snapshot store did not answer"
    - namespace: team-b
      name: llm-warm
      contentUID: 9a1d7c42-6e2f-4d0b-8a37-0c5b6e4f2d90
      state: Failed
      reason: SizeLimit
      lastTask: node-17-k7f3s
      message: "needs 189Gi, 143Gi are free under the limit"
```

| Field | Type | Meaning |
| --- | --- | --- |
| `spec.snapshots` | list, at most 500 entries | The copies that the node should hold. |
| `spec.snapshots[].namespace`, `.name` | string, required | The `PodSnapshot`. |
| `spec.snapshots[].contentUID` | string, required | UID of the `PodSnapshotContent`. |
| `spec.snapshots[].contentName` | string, required | Name of the `PodSnapshotContent`. The agent reads it to fill the copy. |
| `spec.unlistedSnapshotCount` | integer | Selected snapshots beyond the 500 entries. They are not filled. |
| `status.used` | quantity | The size in use, as defined in [Fill](#fill). |
| `status.maxSize` | quantity | The configured size limit. |
| `status.snapshots` | list, at most 500 entries | One entry for each copy, with `contentUID` as the key. |
| `status.snapshots[].namespace`, `.name` | string | The `PodSnapshot`. |
| `status.snapshots[].contentUID` | string | UID of the `PodSnapshotContent`. |
| `status.snapshots[].state` | enum | `Pending`, `Ready`, or `Failed`. |
| `status.snapshots[].reason` | enum | Only with `Failed`: `SizeLimit` or `RetriesExhausted`. |
| `status.snapshots[].message` | string | The last failure, in words. |
| `status.snapshots[].attempts` | integer | Failed attempts, 0 to 3. |
| `status.snapshots[].lastFailureTime` | time | When the last attempt failed. |
| `status.snapshots[].size` | quantity | The size of the copy, reported when the fill ends. |
| `status.snapshots[].lastTask` | string | The name of the last task whose result is recorded here. |

`kubectl get snapshotnodecache` shows the name, `used`, `maxSize`, and the
age.

**`SnapshotCacheTask`.** One piece of work for one node: fill a copy, or
remove it. Short name: `snapcachetask`. The coordinator creates and deletes
it, and its `spec` does not change. The agent of the node writes `status`,
through the status subresource. The owner of a task is the cache status
object of its node.

```yaml
apiVersion: nvidia.com/v1alpha1
kind: SnapshotCacheTask
metadata:
  name: node-17-x7k2p
  labels:
    nvidia.com/snapshot-node: node-17
spec:
  nodeName: node-17
  action: Fill
  namespace: team-a
  name: llm-large
  contentUID: 3c9e2b74-1d5a-4f0e-9b68-2a7c4e1f8d03
  contentName: snapcontent-3c9e2b74
  source:
    from: Store
  maxBytes: 153545080832
status:
  state: Running
  updatedAt: "2026-11-29T14:00:00Z"
```

| Field | Type | Meaning |
| --- | --- | --- |
| `metadata.labels["nvidia.com/snapshot-node"]` | string | The name of the node. The agent watches the tasks with its own node name. |
| `spec.nodeName` | string, required | The node that runs the task. |
| `spec.action` | enum, required | `Fill` or `Remove`. |
| `spec.namespace`, `spec.name` | string, required | The `PodSnapshot`. |
| `spec.contentUID` | string, required | UID of the `PodSnapshotContent`. |
| `spec.contentName` | string, required | Name of the `PodSnapshotContent`. |
| `spec.source.from` | enum, required with `Fill` | Where the copy comes from. The only value is `Store`. |
| `spec.maxBytes` | integer, required with `Fill` | The free room under the size limit, in bytes. |
| `status.state` | enum | `Running`, `Succeeded`, or `Failed`. Empty until the agent starts the task. |
| `status.reason` | enum | Only with `Failed`: `FillFailed`, `Timeout`, `SizeLimit`, or `Interrupted`. |
| `status.message` | string | The failure, in words. |
| `status.size` | quantity | Only with `Succeeded` on a Fill task: the size of the copy. |
| `status.updatedAt` | time | When the agent last wrote the status. |

`kubectl get snapshotcachetask` shows the name, the node, the action, the
state, and the age.

**Helm values.** The three values of SNEP-1001 do not change. Both store
types use these new values:

| Value | Type | Default | Meaning |
| --- | --- | --- | --- |
| `storage.nodeCache.maxSize` | quantity, such as `500Gi` | none | The size limit of the copies on each node. Without it, no node fills a copy. The chart rejects a value that is not a positive quantity. |
| `storage.nodeCache.maxStoreFills` | integer, 1 or more | `2` | The number of nodes that fill from the snapshot store at the same time. |
| `storage.nodeCache.fillTimeout` | duration, such as `2h` | `2h` | The longest time for one fill attempt. |

The operator receives `maxSize` too, to work out the free room of a node.
The values apply only when `storage.nodeCache.enabled` is `true`. The number
of attempts, the delays, the 500 entries, and the two intervals in
[Fill Queue](#fill-queue) are fixed.

**Mount.** When `storage.nodeCache.maxSize` is set, PageBroker mounts the
node cache at `/node-cache` with write access. The agent keeps its read-only
mount. Without the value, both mounts stay read-only.

**Permissions.** The chart adds these rules for the group `nvidia.com`,
except where another group is named:

| ClusterRole | Resource | Verbs |
| --- | --- | --- |
| Agent | `snapshotnodecaches` | `get` |
| Agent | `snapshotcachetasks` | `get`, `list`, `watch` |
| Agent | `snapshotcachetasks/status` | `update`, `patch` |
| Operator | `snapshotcachepolicies` | `get`, `list`, `watch` |
| Operator | `snapshotnodecaches` | `get`, `list`, `watch`, `create`, `update`, `patch`, `delete` |
| Operator | `snapshotnodecaches/status` | `update`, `patch` |
| Operator | `snapshotcachetasks` | `get`, `list`, `watch`, `create`, `delete` |
| Operator | `nodes` (core group) | `get`, `list`, `watch` |

The chart gives administrators no role. The cluster administrator grants
write access to `SnapshotCachePolicy`.

### Security

These security rules apply:

- **Placement:** A policy decides which nodes hold a snapshot, and snapshots
  contain process memory. Grant write access to `SnapshotCachePolicy` and to
  Node labels to trusted administrators only.
- **Namespaces:** A policy names each namespace. It has no entry that selects
  the snapshots of all namespaces.
- **Cache status:** The object names snapshots and their namespaces. Restrict
  read access to it as for `PodSnapshotContent`.
- **Agent permissions:** Kubernetes permissions apply to a kind, not to one
  object. Each agent writes only the status of its own tasks, but its
  permissions cover the tasks of all nodes. This limit is accepted. An
  agent reads the cache status object of its node only to attach an event
  to it. The proposal gives an agent no new permission to read policies,
  `PodSnapshot` objects, or Nodes.
- **File operations:** PageBroker writes only under `.fill/` and
  `artifacts/` in the node cache, and receives identities, not paths. A
  deletion does not follow symbolic links.
- **Snapshot store:** A fill only reads the snapshot store, with the
  credentials that PageBroker already has.
- **Deleted copies:** Deleting a copy does not guarantee that its data cannot
  be read from the disk.

### Performance and Scalability

Restore of Qwen2.5 72B on one node with a local NVMe array, median of the
measured runs:

| Snapshot | From S3 | From the node cache |
| --- | --- | --- |
| 1 GPU, 157 GB | 52.6 s | 6.6 s |
| 4 GPUs, 189 GB | 51.5 s | 8.5 s |

From S3, most of the time is the download into memory (29 to 34 s) and the
release of that memory (7.6 to 8.8 s). A restore from a copy needs neither.

Each selected node stores a full copy: a 189 GB snapshot on 50 nodes uses
about 9.5 TB of local disk. The S3 download in the measurement reached 4 to
6.5 GB/s. A fill to the disk is not measured yet.

Each selected node has one cache status object. The coordinator writes it
when a state changes. A task exists only while a fill or a removal runs, and
its agent writes it once a minute. With the default limit, at most two Fill
tasks exist at a time.

The coordinator is the only component that watches the policies and all
snapshots. Each agent adds one watch, on the tasks of its own node.

### Monitoring

The cache status object of a node shows its copies ([API](#api)). The
coordinator emits `CopyReady`, `CopyFailed`, and `CopyRemoved` on the cache
status object of the node, and the agent emits `CopyMissing`. Each event
names the `PodSnapshot` and the `PodSnapshotContent` UID. Kubernetes lists
the events of a cluster-scoped object in the `default` namespace.

| Reason | Type | When |
| --- | --- | --- |
| `CopyReady` | Normal | A fill ended, and the copy is in the node cache. |
| `CopyFailed` | Warning | A fill attempt failed or was refused. The message gives the cause and the attempt number. |
| `CopyRemoved` | Normal | The copy was deleted from the node. |
| `CopyMissing` | Warning | A restore found no copy for a snapshot that the cache status lists as `Ready`. |

The `RestoreSourceSelected` event of SNEP-1001 gains one reason for reading
the snapshot store: the copy is being removed.

### Dependencies

- [SNEP-1001](../1001-local-copy-restore/README.md): the node cache, the
  layout of a copy, and the restore from a copy.
- [SNEP-237](../237-s3-storage/README.md): the S3 download that a fill uses.

### Test Plan

**Unit.** Operator tests cover the selection of copies, and the creation and
deletion of tasks under the limit. Agent tests cover the Fill and Remove
tasks of the node cache controller, with a fake PageBroker. Chart tests
cover the new values, the mount, and the permissions.

**End to end.** The existing suite gains two scenarios, for a PVC store and
for an S3 store:

- A policy fills the copy on the selected nodes only, and a restore reads it.
- Deleting the policy, or the snapshot, removes the copy.

### Graduation Criteria

- **Alpha:** The kinds are `v1alpha1`. No node fills a copy unless the size
  limit is set and a policy exists.
- **Beta:** The end-to-end scenarios pass for both store types. The effect of
  a fill on restores on the same node, and the memory of a fill, are
  measured and documented.
- **GA:** Field evidence shows that the documented limits hold, and the
  names are settled.

## Alternatives

- **An existing file distribution system:** Dragonfly distributes files
  between nodes, and AIStore is an object store. ModelExpress moves model
  weights between serving replicas. None of them knows which snapshots a
  node needs. Each would still need the policy, the cache status, the size
  limit, and the removal, which are most of this proposal.
- **No coordinator:** Each agent could fill as soon as a policy selects a
  copy. Nothing would then limit the load on the snapshot store across
  nodes.
- **Each agent selects its own copies:** Every agent would watch the
  policies and all snapshots in the cluster, and would need permission to
  read them. The operator already watches the snapshots, so the coordinator
  does the selection once.
- **Node cache controller in its own container:** It would need a new image,
  and an API between two containers for the list of restores that read a
  copy. One process keeps that list in memory.
- **Fill source as a field of the cache status object:** The object would
  hold both what a node should hold and the work in progress. It would need
  rules for one fill at a time and for a fill that stopped. A task holds one
  piece of work and is deleted when the work ends.
- **The agent writes the cache status:** The object would have two writers,
  and the agent would need write access to it. A task carries what the
  agent reports, so the coordinator is the only writer.
- **One status object for each copy:** It makes each object small. It also
  adds one object for each snapshot on each node. One object for each node
  is enough up to 500 copies on a node, and a task exists for a copy only
  while work runs on it.
- **Hide a copy by renaming it before removal:** A restore can choose the
  copy just before the rename and then fail to open it. The agent chooses
  the restore source and runs the removal, so it can keep the two apart
  without a rename.
