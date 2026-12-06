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
and removes a copy when its snapshot is deleted or no policy selects it.

## Motivation

SNEP-1001 lets a restore read a copy of a snapshot from the node's local
disk. In one measurement, a 157 GB snapshot restored in 52.6 s from S3 and in
6.6 s from a local copy
([Performance and Scalability](#performance-and-scalability)).

Today an administrator places and removes every copy manually. This SNEP
makes Snapshot manage the copies.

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
- **Size limit:** let an administrator limit the size of the copies on a
  node.
- **Removal:** remove a copy when its snapshot is deleted or when no policy
  selects it for the node, without breaking a restore that reads it.

### Non-Goals

This proposal excludes these features:

- Copying a snapshot from one node to another. A later proposal adds it.
- Removing copies automatically to free space for new ones.
- Saving a copy during a checkpoint or a restore.
- Preferring nodes that hold a copy when scheduling restore Pods.
- Checksums of file contents.
- Requests from users who are not administrators.
- Snapshot stores that are local to a node
  ([#1007](https://github.com/ai-dynamo/snapshot/issues/1007)).

## Proposal

The proposal uses four terms:

- **Node cache:** the directory on a node's local disk that holds copies, as
  SNEP-1001 defines it.
- **Copy:** one snapshot, stored in the node cache.
- **Fill:** the work that places one copy on one node.
- **Policy:** an object in which an administrator names snapshots and nodes.

### How It Works

The following steps show one copy, from the policy to a restore. Each
component is described in detail in [Design Details](#design-details).

1. The administrator creates a policy that selects a snapshot and a group of
   nodes.
2. The coordinator, a controller in the Snapshot operator, works out which
   copies each node should hold. It writes that list into the cache status
   object of each node.
3. The coordinator lets a limited number of nodes fill at the same time. For
   each of them, it writes a source into the entry of one copy.
4. The node cache controller, a controller in the agent on the node, sees
   the source and asks PageBroker to fill the copy.
5. PageBroker downloads the snapshot from the snapshot store into a temporary
   directory, checks the files, and moves the directory into the node cache.
6. The node cache controller lists the copy as `Ready` in the status. The
   coordinator removes the source and lets the next node fill.
7. A restore on the node reads the copy. A restore that starts before step 6
   reads the snapshot store and does not wait.

Illustration I1 shows steps 1 to 6.

```mermaid
sequenceDiagram
    actor Admin as Administrator
    participant Coord as Coordinator (in the operator)
    box On each selected node
    participant CC as Node cache controller (in the agent)
    participant PB as PageBroker
    end
    participant Store as Snapshot store
    Admin->>Coord: 1. Policy selects the snapshot and the nodes
    Coord->>CC: 2. Cache status: the copies this node should hold
    Coord->>CC: 3. Cache status: fill this copy from the store
    CC->>PB: 4. Fill the copy
    Store->>PB: 5. Snapshot files
    PB->>CC: 5. Copy is in the node cache
    CC->>Coord: 6. Cache status: the copy is Ready
```

*I1: One copy, from the policy to `Ready`.*

The administrator, the cache controller, and the coordinator do not call
each other. They read and write the policy and the cache status objects. The
coordinator reads the policy and writes the list of each node. The cache
controller reads only the cache status object of its node, and writes its
status.

Later, the coordinator removes the copy from the list when the snapshot is
deleted or when no policy selects it for the node. The cache controller then
removes the copy. It first waits for the restores that read it.

The node cache stays optional. Without a policy, no node fills a copy, and
restores behave as SNEP-1001 describes.

### Limitations, Risks, and Mitigations

This proposal has these limitations:

- **No automatic eviction:** A fill that does not fit within the size limit
  is refused. The administrator removes copies, by a policy change, to free
  space.
- **No size limit by default:** Without a size limit, fills continue until
  the disk is full, and a fill that cannot write fails
  ([Failure and Recovery](#failure-and-recovery)). The administrator sets a
  limit, or makes sure that the disk has enough space.
- **No content check:** A fill checks that every file is present with the
  expected size. It does not check file contents. A damaged copy can fail a
  restore.
- **Manually deleted copy:** Manually deleting a managed copy is not
  supported. Snapshot does not scan the disk, so the cache status lists the
  copy as `Ready` until a restore does not find it
  ([Failure and Recovery](#failure-and-recovery)).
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

- **Node agent:** gains the node cache controller. It follows the list that
  the coordinator writes for its node, asks PageBroker to fill and delete
  copies, and writes the status of the cache status object of its node. It
  runs whenever the node cache is enabled, and does nothing until the cache
  status object of its node lists a copy. It is separate from the controller
  that runs checkpoints and restores. The two share the list of restores
  that read a copy ([Removal](#removal)), and the restore path reports a
  copy that it does not find ([Failure and Recovery](#failure-and-recovery)).
  It runs in the agent binary and Pod, and could later run from its own
  image ([Alternatives](#alternatives)). The restore path of the agent no
  longer selects a copy that is being removed.
- **PageBroker:** fills and deletes copies. Today it only reads them.
- **Operator:** gains the coordinator, which decides which copies each node
  holds and when a node may fill.
- **Snapshot API and Helm chart:** add two kinds, three Helm values, and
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
first selects that node. It deletes the object when the Node object is
deleted, or when no policy selects the node and its copies are removed.

The cache controller watches only the cache status object of its own node. A
selected node that runs no agent gets the object, and nothing is filled
there.

The coordinator changes the list of a node only after it has read all
policies, snapshots, and Nodes. If it cannot, it changes nothing. While the
operator is not running, no copy is added or removed. Existing copies and
restores are not affected.

A copy on a node is either managed or manual:

- **Managed:** a policy selects the copy for the node. Snapshot fills it,
  counts it, and removes it. The administrator does not change its files.
- **Manual:** no policy selects the copy for the node. The administrator
  places and removes it, as in SNEP-1001. Snapshot does not list, count, or
  remove it.

To move a copy from one kind to the other, the administrator changes the
policy first. A fill never replaces an existing copy. If a complete copy is
already on the node when a policy selects it, the copy is listed as `Ready`
without a download.

### Fill Queue

The cache status objects are the queue. The coordinator keeps no state
outside the API objects.

1. The coordinator counts the nodes that have a source in their cache status
   object. While the count is below the limit, it writes a source into the
   `spec.snapshots` entry of one copy that is not `Ready` or `Failed`. It
   chooses a node that has no source, is `Ready` in Kubernetes, and has a
   status that is newer than five minutes. The order between waiting nodes
   is not defined.
2. The cache controller fills a copy when its entry has a source and the
   status does not list the copy as `Ready` or `Failed`.
3. When the fill ends, the cache controller lists the copy as `Ready` or
   `Failed` in the status.
4. The coordinator removes the source. Another node can then fill.

A node keeps its source while it tries a fill again, so retries are inside
the limit. A node has at most one source, so it runs one fill at a time. The
limit does not apply to restores that read the snapshot store.

While a copy of its node is not `Ready` or `Failed`, the cache controller
writes `status.updatedAt` at least once a minute. The coordinator removes
the source of a node whose status is older than five minutes. Before the
cache controller moves a copy into the node cache, it checks that the entry
still has the source. If the source was removed, or the cache controller
cannot read the object, it cancels the fill.

The object shows where each copy is:

| Entry in `spec.snapshots` | State in `status.snapshots` | Meaning |
| --- | --- | --- |
| Without a source | Not listed | The copy waits for a source. |
| With a source | Not listed | The node fills the copy. |
| With a source | `Pending` | An attempt failed, and the node tries again. |
| With or without a source | `Ready` | The copy is in the node cache. |
| With or without a source | `Failed` | No further attempt is made, for the listed reason. |
| Not listed | Any | The node removes the copy. |

### Fill

One fill follows these steps:

1. The cache controller reads the `PodSnapshotContent` that the entry names,
   and asks PageBroker to fill the copy. The request names the
   `PodSnapshotContent` UID and its storage binding, and no path.
2. PageBroker reads the list of files and their sizes. With an S3 store, the
   list is the `index.json` of the snapshot. With a PVC store, PageBroker
   lists the snapshot directory.
3. If a size limit is set, PageBroker refuses the fill when the snapshot
   does not fit within it.
4. PageBroker copies the files, for all containers of the snapshot, into one
   temporary directory, `.fill/`, beside `artifacts/` in the node cache. It
   writes with direct I/O from a fixed set of buffers, so the memory of a
   fill does not grow with the size of the copy.
5. PageBroker checks that every listed file is present with the listed size,
   and writes the data to the disk.
6. The cache controller checks that the entry still has the source.
7. PageBroker renames the directory to its path under `artifacts/`. It never
   replaces an existing copy.
8. The cache controller lists the copy as `Ready`, with its size.

A restore never sees a partial copy, because the copy appears under
`artifacts/` in one step. A failed or cancelled fill deletes its temporary
directory. If a complete copy is already under `artifacts/`, the cache
controller lists it as `Ready` without a download.

**Size limit.** The limit is optional. The size in use is the total size of
the `Ready` copies. The cache controller records the size of a copy when its
fill ends. Nothing measures the disk. A refused copy is `Failed` with the
reason `SizeLimit`. When a copy is removed from the node, the cache
controller removes the copies with that reason from the status, and the
coordinator queues them again. The limit is not a filesystem quota: other
files on the same disk are not counted. A limit below the size in use stops
new fills and keeps the existing copies. Without a limit, no fill is refused
for its size.

**Timeout.** The timeout starts when the copy starts, in step 4. When it
ends, PageBroker stops the fill.

**Retries.** The cache controller tries a fill three times, and waits one
minute after the first failure and five minutes after the second. These
rules apply:

- A fill that fails or reaches the timeout counts as an attempt. The cache
  controller then lists the copy as `Pending`, with the count and the cause.
- A fill that is refused for the size limit, cancelled, or interrupted by a
  restart does not count.
- The cache status holds the count, so an agent restart keeps it.
- After the third failure the copy is `Failed` with the reason
  `RetriesExhausted`, and the cache controller makes no further attempt.
- To try again, the administrator deletes the cache status object of the
  node. The coordinator creates it again, and every count starts at zero. A
  copy that is already on the node is listed as `Ready` without a download.

### Removal

The coordinator removes a copy from `spec.snapshots` in two cases:

- The `PodSnapshotContent` of the copy no longer exists.
- No policy selects the snapshot for the node.

The cache controller then removes the copy.

One removal follows these steps:

1. The cache controller sees that the status lists a copy that is no longer
   in `spec.snapshots`. From now on, the agent does not select the copy for
   a new restore. New restores read the snapshot store.
2. The cache controller waits for the restores that already selected the
   copy. The restore path of the agent and the cache controller share one
   list in memory. A restore is in it from the choice of the source until
   the restore ends.
3. PageBroker deletes the directory of the copy.
4. The cache controller removes the copy from the status.

Illustration I2 shows the decision and the steps.

```mermaid
flowchart TD
    A{"Copy is still in<br/>spec.snapshots?"} -->|Yes or unknown| K["Keep the copy"]
    A -->|No| R["New restores read<br/>the snapshot store"]
    R --> U{"A restore on the node<br/>still reads the copy?"}
    U -->|Yes| W["Wait"]
    W --> U
    U -->|No| D["PageBroker deletes the copy"]
```

*I2: The removal of one copy.*

The cache controller removes a copy only when it can read the cache status
object of its node. When it cannot, it removes nothing. The coordinator's
rule in [Selecting Copies](#selecting-copies) keeps a list from being
emptied when the coordinator cannot read every object.

A removal has no timeout. A fill of a copy that is no longer in
`spec.snapshots` is cancelled.

To remove a copy from one node only, the administrator changes the labels of
that node, or changes the policy, so that no policy selects the copy for
that node. A copy that a policy still selects is not removed.

### Failure and Recovery

The agent and PageBroker check the disk only at a restore, and for the one
copy that a fill or a removal handles. Nothing scans the disk at other
times.

- **Agent restart:** The cache controller asks PageBroker to delete what is
  left in `.fill/`. A fill that was running starts again, and a removal that
  was running continues. The list of restores in [Removal](#removal) is in
  memory only. An agent restart stops the restores that read a copy. A
  restore that the new agent continues chooses its source again.
- **PageBroker restart:** A fill that was running starts again.
- **Coordinator restart:** The coordinator reads the policies, snapshots,
  Nodes, and cache status objects again and continues. Until then, no copy
  is added or removed, waiting nodes wait, and a running fill continues.
- **Node offline:** The coordinator removes the source of the node, as
  described in [Fill Queue](#fill-queue). The cache status object keeps its
  last content. The coordinator deletes the object when the Node object is
  deleted.
- **Full disk:** A fill that cannot write fails and counts as an attempt.
- **Manually deleted copy:** The copy stays listed as `Ready` until a
  restore on the node does not find it. The restore reads the snapshot
  store. The cache controller sets the copy to `Failed` with the reason
  `Missing`, and emits a `CopyMissing` event. Snapshot does not fill the
  copy again automatically. To fill it again, the administrator deletes the
  cache status object of the node. To remove a copy, change the policy or
  the node labels.

### API

The public additions are two kinds, three Helm values, permissions, and
four events. Both kinds are in `nvidia.com/v1alpha1` and are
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

Policies are additive: a node holds a copy when at least one policy selects
it. The label `kubernetes.io/hostname` selects one node. A policy can change
after it is created.

**`SnapshotNodeCache`.** This is the cache status object. Short name:
`snapnodecache`. The coordinator creates one for each node that a policy
selects, with the name of the Node, and writes `spec`. The cache controller
of the node writes `status`, through the status subresource. Administrators
read it.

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
      source:
        from: Store
    - namespace: team-b
      name: llm-warm
      contentUID: 9a1d7c42-6e2f-4d0b-8a37-0c5b6e4f2d90
      contentName: snapcontent-9a1d7c42
status:
  updatedAt: "2026-11-29T14:00:00Z"
  used: 157Gi
  maxSize: 300Gi
  snapshots:
    - namespace: team-a
      name: llm-base
      contentUID: 5f0c0f8e-3b0a-4c58-9d55-7f1d2a9e1c11
      state: Ready
      size: 157Gi
    - namespace: team-a
      name: llm-large
      contentUID: 3c9e2b74-1d5a-4f0e-9b68-2a7c4e1f8d03
      state: Pending
      attempts: 1
      lastFailureTime: "2026-11-29T13:58:00Z"
      message: "attempt 1 failed: the snapshot store did not answer"
    - namespace: team-b
      name: llm-warm
      contentUID: 9a1d7c42-6e2f-4d0b-8a37-0c5b6e4f2d90
      state: Failed
      reason: SizeLimit
      message: "needs 189Gi, 143Gi are free under the limit"
```

| Field | Type | Meaning |
| --- | --- | --- |
| `spec.snapshots` | list, at most 500 entries | The copies that the node should hold. |
| `spec.snapshots[].namespace`, `.name` | string, required | The `PodSnapshot`. |
| `spec.snapshots[].contentUID` | string, required | UID of the `PodSnapshotContent`. |
| `spec.snapshots[].contentName` | string, required | Name of the `PodSnapshotContent`. The cache controller reads it to fill the copy. |
| `spec.snapshots[].source` | object, on at most one entry | Set while the node may fill this copy. |
| `spec.snapshots[].source.from` | enum, required | Where the copy comes from. The only value is `Store`. |
| `spec.unlistedSnapshotCount` | integer | Selected snapshots beyond the 500 entries. They are not filled. |
| `status.updatedAt` | time | When the cache controller last wrote the status. |
| `status.used` | quantity | The size in use, as defined in [Fill](#fill). |
| `status.maxSize` | quantity | The configured size limit. Absent when no limit is set. |
| `status.snapshots` | list, at most 500 entries | One entry for each copy that the node tried to fill, with `contentUID` as the key. |
| `status.snapshots[].namespace`, `.name` | string | The `PodSnapshot`. |
| `status.snapshots[].contentUID` | string | UID of the `PodSnapshotContent`. |
| `status.snapshots[].state` | enum | `Pending`, `Ready`, or `Failed`. |
| `status.snapshots[].reason` | enum | Only with `Failed`: `SizeLimit`, `RetriesExhausted`, or `Missing`. |
| `status.snapshots[].message` | string | A description of the last failure. |
| `status.snapshots[].attempts` | integer | Failed attempts, 0 to 3. |
| `status.snapshots[].lastFailureTime` | time | When the last attempt failed. |
| `status.snapshots[].size` | quantity | The size of the copy, recorded when the fill ends. |

`kubectl get snapshotnodecache` shows the name, `used`, `maxSize`, and the
age.

**Helm values.** The three values of SNEP-1001 do not change. Both store
types use these new values:

| Value | Type | Default | Meaning |
| --- | --- | --- | --- |
| `storage.nodeCache.maxSize` | quantity, such as `500Gi` | none | The size limit of the copies on each node. Without it, the size of the copies is not limited. The chart rejects a value that is not a positive quantity. |
| `storage.nodeCache.maxStoreFills` | integer, 1 or more | `2` | The number of nodes that fill from the snapshot store at the same time. |
| `storage.nodeCache.fillTimeout` | duration, such as `2h` | `2h` | The longest time for one fill attempt. |

The values apply only when `storage.nodeCache.enabled` is `true`. The number
of attempts, the delays, the 500 entries, and the two intervals in
[Fill Queue](#fill-queue) are fixed.

**Mount.** PageBroker mounts the node cache at `/node-cache` with write
access. Today this mount is read-only. The agent keeps its read-only mount.

**Permissions.** The chart adds these rules for the group `nvidia.com`,
except where another group is named:

| ClusterRole | Resource | Verbs |
| --- | --- | --- |
| Agent | `snapshotnodecaches` | `get`, `list`, `watch` |
| Agent | `snapshotnodecaches/status` | `update`, `patch` |
| Operator | `snapshotcachepolicies` | `get`, `list`, `watch` |
| Operator | `snapshotnodecaches` | `get`, `list`, `watch`, `create`, `update`, `patch`, `delete` |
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
  object. Each agent writes only the status of the cache status object of
  its own node, but its permissions cover the objects of all nodes. This
  limit is accepted. The proposal gives an agent no new permission to read
  policies, `PodSnapshot` objects, or Nodes.
- **Write access:** PageBroker has write access to the node cache on every
  node where the node cache is enabled, also on a node that no policy
  selects. PageBroker already runs as a privileged container, so the
  read-only mount was not a security boundary.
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

Each selected node has one cache status object. Its cache controller writes
the status when a state changes, and once a minute while the node has a copy
to fill.

The coordinator is the only component that watches the policies and all
snapshots. Each cache controller adds one watch, on the cache status object
of its own node.

### Monitoring

The cache status object of a node shows its copies ([API](#api)). The cache
controller also emits these events on the cache status object of its node.
Each event names the `PodSnapshot` and the `PodSnapshotContent` UID.
Kubernetes lists the events of a cluster-scoped object in the `default`
namespace.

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

**Unit.** Operator tests cover the selection of copies and the sources
under the limit. Agent tests cover the fill and the removal in the node
cache controller, with a fake PageBroker. Chart tests cover the new values,
the mount, and the permissions.

**End to end.** The existing suite gains two scenarios, for a PVC store and
for an S3 store:

- A policy fills the copy on the selected nodes only, and a restore reads it.
- Deleting the policy, or the snapshot, removes the copy.

### Graduation Criteria

- **Alpha:** The kinds are `v1alpha1`. No node fills a copy unless the node
  cache is enabled and a policy selects the node.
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
- **No coordinator:** Each cache controller could fill as soon as a policy
  selects a copy. Nothing would then limit the load on the snapshot store
  across nodes.
- **Each node selects its own copies:** Every cache controller would watch
  the policies and all snapshots in the cluster, and would need permission
  to read them. The operator already watches the snapshots, so the coordinator
  does the selection once.
- **Node cache controller in its own container, now:** It would need a new
  image, and an API between two containers for the list of restores that
  read a copy. One process keeps that list in memory. The controller can
  move later, once that API exists.
- **A task object for each fill and removal:** The coordinator would create
  an object for each piece of work, and the cache controller would report in
  it. This adds a third kind, and objects to create and delete for every
  attempt. The source in the list and the state in the status carry the same
  information.
- **One status object for each copy:** It makes each object small. It also
  adds one object for each snapshot on each node. One object for each node
  is sufficient for up to 500 copies on a node.
- **Hide a copy by renaming it before removal:** A restore can choose the
  copy just before the rename and then fail to open it. The agent chooses
  the restore source, and its cache controller runs the removal, in one
  process. So a restore never selects a copy that is being removed, without
  a rename.
