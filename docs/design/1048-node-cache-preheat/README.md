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
<!-- /toc -->

## Summary

Restoring from a copy on the node's local disk can be much faster than
restoring from the snapshot store
([SNEP-1001](../1001-local-copy-restore/README.md)), but today an
administrator has to put each copy there by hand. This proposal lets the
administrator say which snapshots belong on which nodes, and Snapshot takes
care of the rest: it copies them ahead of time, shows what each node holds,
and cleans up copies that are no longer wanted. It also keeps the copies
within a size limit on each node, and keeps the nodes from all reading the
snapshot store at once.

## Motivation

A restore from a local copy can be several times faster than a restore from
the snapshot store, when the node's disk is faster than the store
([Performance and Scalability](#performance-and-scalability)).
But someone has to put the copy there. Today that is the administrator, by
hand, on every node, and nothing shows which node holds what.

### Goals

- **Preheat:** copy chosen snapshots to chosen nodes before restores start,
  without a restore Pod.
- **Selection:** let an administrator choose the snapshots and the nodes,
  including snapshots and nodes that are added later.
- **Store protection:** limit the number of nodes that fill from the
  snapshot store at the same time.
- **Status:** show, for each node, which copies it holds and why a copy
  failed.
- **Size limit:** keep the copies on a node within a configured size.
- **Removal:** remove a copy when its content is deleted or when no policy
  selects it for the node, without breaking a restore that reads it.

### Non-Goals

- Copying a snapshot from one node to another.
- Removing copies automatically to free space for new ones.
- Saving a copy during a checkpoint or a restore.
- Preferring nodes that hold a copy when scheduling restore Pods.
- Checksums of file contents.
- Requests from users who are not administrators.
- Snapshot stores that are local to a node
  ([#1007](https://github.com/ai-dynamo/snapshot/issues/1007)).

## Proposal

A few terms first:

- **Node cache:** the directory on a node's local disk that holds copies, as
  SNEP-1001 defines it.
- **Copy:** the files of one `PodSnapshotContent`, stored in the node cache.
  Snapshots that share a content share its copy.
- **Fill:** the work that places one copy on one node.
- **Policy:** an object in which an administrator names snapshots and nodes.
- **Node cache object:** one object for each selected node. Its spec lists
  the copies that the node should hold. Its status reports the state of
  each copy.
- **Coordinator:** a controller in the Snapshot operator. It decides which
  copies each node holds and when a node may fill.
- **Cache controller:** the node cache controller, a controller in the agent
  on each node. It fills and removes the copies of its node and reports them.
- **Source:** the coordinator's permission to fill one copy, naming where to
  copy from.
- **Store limit:** the number of nodes that may fill from the snapshot store
  at the same time.
- **Size limit:** the largest total size of the copies on one node.

### How It Works

Snapshot cannot migrate manual copies to policy management. Before applying
the first policy, remove all manually placed copies from the node cache on
each selected node. Leave the original snapshots in the snapshot store.

The following steps show how a node gets and uses a copy.

1. The administrator creates a policy that selects a snapshot and a group of
   nodes.
2. The coordinator works out which copies each node should hold. It writes
   that list into the node cache object of each node.
3. The coordinator lets a limited number of nodes fill at the same time. For
   each of them, it writes a source into the entry of one copy.
4. The cache controller sees the source and asks PageBroker to fill the
   copy.
5. PageBroker downloads the snapshot from the snapshot store into a temporary
   directory, checks the files, and then moves the copy into place in one
   step.
6. The cache controller reports the copy as `Ready` in the status. The
   coordinator removes the source and lets the next node fill.
7. A restore uses a selected copy once the controller reports it as
   `Ready`. Until then, it reads the snapshot store without waiting.

Illustration I1 shows steps 1 to 6.

```mermaid
sequenceDiagram
    actor Admin as Administrator
    participant Coord as Coordinator (in the operator)
    box On each selected node
    participant CC as Cache controller (in the agent)
    participant PB as PageBroker
    end
    participant Store as Snapshot store
    Admin->>Coord: 1. Policy selects the snapshot and the nodes
    Coord->>CC: 2. Node cache object: the copies this node should hold
    Coord->>CC: 3. Node cache object: fill this copy from the store
    CC->>PB: 4. Fill the copy
    Store->>PB: 5. Snapshot files
    PB->>CC: 5. Copy is in the node cache
    CC->>Coord: 6. Node cache object: the copy is Ready
```

*I1: One copy, from the policy to `Ready`.*

When the last policy stops selecting a content on a node, Snapshot removes
the managed copy after its readers finish. Deleting the content also removes
the copy. Changing a policy never deletes data from the snapshot store.

### Limitations, Risks, and Mitigations

- **No automatic eviction:** Snapshot does not remove a copy to free space
  for another. The administrator removes copies by a policy change.
- **Restore during a removal:** A restore can choose a copy before it acquires
  its PageBroker reader. If removal wins, that restore fails. A restore that
  is started again reads the snapshot store.
- **No content check:** A fill checks file sizes, not file contents
  ([Fill](#fill)). A damaged copy can fail a restore.
- **Manually deleted copy:** Manually deleting a copy that a policy selects
  is not supported ([Failure and Recovery](#failure-and-recovery)).
- **Node cache disabled:** Disabling the cache or unsetting
  `storage.nodeCache.maxSize` stops managed cleanup. To clear managed copies,
  delete the policies and wait for removal before disabling management.
- **Node that returns:** A node that comes back after its Node object was
  deleted can hold copies that no policy selects
  ([Failure and Recovery](#failure-and-recovery)). The administrator deletes
  them from the disk.
- **Node that cannot restore the snapshot:** A policy can select a node whose
  hardware does not fit the snapshot. Snapshot fills the copy, and the
  existing compatibility checks refuse the restore. Select nodes by a label
  that describes the hardware.
- **No speed check:** Snapshot does not check that the node cache is on a
  fast disk. A restore uses a selected `Ready` copy even when the snapshot
  store would be faster. Select nodes with a fast local disk.
- **Load on the node:** A fill uses the disk, the network, and PageBroker on
  a node that can also run restores.
- **One size limit:** All nodes use the same size limit. Set a limit that
  fits the node with the smallest disk.
- **Existing copies:** The controller counts recovered managed copies even
  when they exceed the size limit ([Fill](#fill)).
- **500 copies on a node:** A node cache object lists at most 500 copies, the
  first by namespace and name. Snapshot does not fill the others, and reports
  their count ([API](#api)).

## Design Details

Each node runs the agent and PageBroker in one Pod. A copy serves restore
Pods on its own node only.

### Changes by Component

- **Node agent:** gains the cache controller, which fills and removes
  the copies of its node and reports them. It runs when the size limit is
  set ([API](#api)), and does nothing until the node cache object of its
  node lists a copy. It is separate from the controller that runs
  checkpoints and restores. The restore path does not choose a copy that is
  being removed ([Removal](#removal)), and reports a copy that it does not
  find ([Failure and Recovery](#failure-and-recovery)).
- **PageBroker:** fills and deletes copies, and records which copy each
  restore reads. Today it only reads copies.
- **Operator:** gains the coordinator, which decides which copies each node
  holds and when a node may fill.
- **Snapshot API and Helm chart:** add two kinds, three Helm values, and
  permissions ([API](#api)).

The existing kinds, the checkpoint path, and the way a restore reads a copy
do not change.

### Selecting Copies

A node holds a copy of a snapshot when at least one policy selects both the
node and the snapshot. The administrator names nodes and `PodSnapshot`
objects in a policy ([API](#api)). The cache controller selects nothing.

The coordinator writes the copies that each node should hold into
`spec.snapshots` of the node cache object of that node. It follows these
rules:

- **From snapshot to copy:** For each selected `PodSnapshot`, the coordinator
  finds its `PodSnapshotContent` through `status.boundSnapshotContentName`.
  The copy holds the files of that content. The coordinator lists the copy
  only when the `PodSnapshotContent` has a `Ready` condition with status
  `"True"` and no deletion timestamp. When several selected snapshots are
  bound to one content, the coordinator lists the copy once, under the first
  of them by namespace and name.
- **Why a copy is listed:** The coordinator writes on each listed copy the
  names of the policies that select it for the node. A change of these names
  alone starts no fill and no removal.
- **When it decides:** When it starts, and when a policy, a Node, a
  `PodSnapshot`, or a `PodSnapshotContent` changes. A snapshot or a node that
  is added later is therefore selected without a policy change.
- **Node cache object:** The coordinator creates it when a policy first
  selects the node. It deletes it when the Node object is deleted, or when
  no policy selects the node and its copies are removed.
- **Incomplete view:** The coordinator changes the list of a node only after
  it has read all policies, `PodSnapshot` objects, `PodSnapshotContent`
  objects, and Nodes. If it cannot, it changes nothing.

The cache controller never adopts or removes manual copies. Clear manual
copies before adding a node to a policy, including through a label change.
Without a policy, Snapshot starts no new fills. It finishes removing copies
that policies no longer select.

A snapshot from another cluster is supported.
[SNEP-740](../740-shared-snapshot/README.md) creates a `PodSnapshotContent`
for it in this cluster, and a `PodSnapshot` in an allowed namespace binds to
that content. A policy selects that `PodSnapshot` like any other. To fill
the copy before users create their own snapshots, an administrator creates
one such `PodSnapshot` and names it in the policy.

The manifest of such a copy names the content of the cluster that took the
snapshot. The artifact handle of an imported content names the same UID:
`artifacts/<uid>/containers/<container>`. For an imported content, the cache
controller and the restore use the UID in the handle where they use the UID
of the content today: for the directory of the copy and for the comparison
with the manifest. The check of SNEP-1001 does not change.

### Fill Queue

The node runs one fill at a time. `maxStoreFills` limits fills across the
cluster; removals do not use this limit. S3 fills also share PageBroker's
local S3 transaction slots with other S3 operations. Their files occupy the
node cache and consume no tmpfs staging byte budget.

There is no separate queue. The node cache objects are the queue, and the
coordinator keeps nothing that it cannot read back from them.

1. The coordinator counts the nodes that have a source. While the count is
   below the store limit ([API](#api)), it picks a node that has no source,
   whose Node has a `Ready` condition with status `"True"`, and whose cache
   controller wrote its status in the last five minutes. It writes a source
   into one of that node's copies that is not `Ready` or `Failed`.
2. The cache controller fills a copy when its entry has a source and the
   status does not report the copy as `Ready` or `Failed`.
3. When the fill ends, the cache controller reports the copy as `Ready` or
   `Failed` in the status.
4. The coordinator removes the source. Another node can then fill.

The store limit is one number for the whole cluster, across all snapshot
stores, and it covers fills only, not restores. Retries stay inside it,
because a node keeps its source while it tries again. A node never has more
than one source, so it fills one copy at a time.

While a copy of its node is not `Ready` or `Failed`, the cache controller
writes `status.updatedAt` at least once a minute. The coordinator removes
the source of a node whose status is older than five minutes. A node with
nothing to fill does not write it, so an old status on such a node is
normal.

A cache controller that cannot read its node cache object for five minutes
cancels its fill. Until it does, more nodes than the store limit can read
the snapshot store.

### Fill

PageBroker uses these paths under the node cache root. Every `<uid>` is the
UID of the `PodSnapshotContent`. For an imported content, it is the UID in
the artifact handle ([Selecting Copies](#selecting-copies)).

| Path | Meaning |
| --- | --- |
| `.fill/<uid>.<transaction-id>` | Private work for one fill attempt. |
| `artifacts/<uid>` | The only location a restore can use. |
| `.delete/<uid>` | An authorized removal awaiting cleanup. Every retry uses this path. |

A fill goes like this:

1. The cache controller reads the `PodSnapshotContent` that the entry names,
   and asks PageBroker to fill the copy. The request identifies the content
   and names no path.
2. PageBroker reads the list of files and their sizes from the snapshot
   store. On a PVC store it scans the directory of the snapshot. On an S3
   store it reads the index that the checkpoint wrote.
3. PageBroker refuses the fill when the snapshot does not fit in the free
   space under the size limit.
4. PageBroker copies the files, for all containers of the snapshot, into one
   temporary directory, `.fill/<uid>.<transaction-id>`, in the node cache. It
   recreates the directories and the file modes that the snapshot records,
   as SNEP-1001 requires for a copy.
5. PageBroker checks that every listed file is present with the listed size.
   It adds an empty `.snapshot-managed` file to the temporary directory.
6. The cache controller checks the remaining space against its local
   accounting and asks PageBroker to commit. PageBroker renames the directory
   to `artifacts/<uid>`. It never replaces an existing copy or publishes
   while `.delete/<uid>` remains.
7. The cache controller reports the copy as `Ready`, with its size and the
   UID of its directory.

Illustration I2 shows the steps.

```mermaid
sequenceDiagram
    participant CC as Cache controller
    participant PB as PageBroker
    participant Store as Snapshot store
    participant Cache as Node cache
    CC->>PB: 1. Fill the copy of this PodSnapshotContent
    Store->>PB: 2. List of files and their sizes
    Note over PB: 3. Refuse a copy that does not fit the size limit
    Store->>PB: 4. Files
    PB->>Cache: 4. Write the files into .fill/
    Note over PB: 5. Check file sizes and mark the managed copy
    CC->>PB: 6. Commit if the copy still fits
    PB->>Cache: 6. Publish all containers in one rename
    Note over CC: 7. Report the copy as Ready, with its size
```

*I2: One fill.*

A restore never sees a partial copy, because the copy appears under
`artifacts/` in one step. A failed or cancelled fill deletes its temporary
directory.

After a restart or a lost commit reply, the controller can recover a managed
copy without a download. It checks the marker, each container's manifest,
and the file types. The marker records ownership. It does not verify file
contents. If a manual copy occupies the path, the fill fails and leaves
the files in place.

**Size limit.**

- **What counts:** the total size of the `Ready` copies. The cache
  controller records the size of a copy when its fill ends. A withdrawn
  `Ready` copy stays in `status.used` until removal finishes, including while
  its files are under `.delete/`. A directory that two copies share is
  counted for each of them. Other files on the same disk are not counted.
- **A copy that does not fit:** is `Failed` with the reason `SizeLimit`.
  When another copy is removed from the node, or the size limit changes,
  the cache controller removes these entries from the status, and the
  coordinator queues them again.
- **A limit below the size in use:** stops new fills and keeps the existing
  copies.

**Timeout.** The timeout starts when the fill starts, in step 1. When it
ends, PageBroker stops the fill.

**Retries.** The cache controller tries a fill three times, and waits one
minute after the first failure and five minutes after the second.

- A fill that fails or reaches the timeout counts as an attempt. The cache
  controller then reports the copy as `Pending`, with the count and the
  cause.
- A fill that an agent restart or a PageBroker restart interrupts counts
  as an attempt.
- A fill that is refused for the size limit or cancelled does not count.
- The node cache object holds the count, so an agent restart keeps it.
- After the third failure the copy is `Failed` with the reason
  `RetriesExhausted`, and the cache controller makes no further attempt.
- To try again, the administrator deletes the node cache object of the
  node. The coordinator creates it again, and every count starts at zero.
  A fill that is running is cancelled. The controller recovers complete
  managed copies from disk and reports them as `Ready` again.

### Removal

The coordinator removes a copy from `spec.snapshots` in two cases:

- The `PodSnapshotContent` of the copy no longer exists, or no longer meets
  the rule in [Selecting Copies](#selecting-copies).
- No policy selects a snapshot of that content for the node.

The cache controller then removes the copy in these steps:

1. The cache controller sees that the status reports a copy that is no
   longer in `spec.snapshots`. From now on, the agent does not choose the
   copy for a new restore. It reads this from the node cache object, so the
   rule holds after an agent restart. New restores read the snapshot store.
2. The cache controller asks PageBroker to delete the directory of the
   copy. PageBroker records which copy each restore reads. It refuses while
   such a restore is running, and the cache controller tries again.
3. PageBroker renames the whole copy from `artifacts/<uid>` to `.delete/<uid>`
   on the same filesystem. The rename hides the copy from new restores in
   one step. PageBroker then removes only the renamed tree.
4. Space becomes available as files are removed. Delete succeeds only after
   cleanup finishes. The cache controller then removes the status row.

The cache controller removes a copy only when it can read the node cache
object of its node. When it cannot, or when the object does not exist, it
starts no new removal. PageBroker can finish a previously authorized removal
under `.delete/` without a new selection decision. The coordinator follows
the same principle
([Selecting Copies](#selecting-copies)).

The status records the UID of the directory of each copy, so the cache
controller finds the directory after the content is deleted. Two contents
can name one directory, for example an imported content and the content that
took the snapshot. When another copy in `spec.snapshots` has the same
directory, the cache controller keeps the directory and only removes the
status row.

The controller cancels an active fill when it sees that the coordinator
withdrew the source. It does not read the assignment again before commit.
If PageBroker publishes first, the controller accounts for the copy.
It removes the copy during reconciliation if no policy still selects it.

If a policy selects the copy again during removal, the controller finishes
removal and clears the status row. The coordinator can then grant a new fill.
The fill cannot publish over unfinished removal.

To remove a copy from one node only, the administrator changes the labels of
that node, or changes the policy, so that no policy selects the copy for
that node.

### Failure and Recovery

The agent and PageBroker inspect the copy involved in a restore, fill, or
removal. Recovery can also inspect the reserved `.fill/` and `.delete/`
directories. It never scans published copies to decide which to delete.

Managed PageBroker establishes recovery before serving work. Its recovery
worker removes interrupted fills before admitting new fills. It finishes
only already renamed trees under `.delete/`, with each UID protected from
concurrent publication. A blocked cleanup does not stop unrelated restores.
Cleanup errors stay visible and retryable. Manual caches have no startup sweep.

The following rules cover process restarts. Atomic rename does not guarantee
that directory changes survive sudden loss of node power.

| Restart | Recovery |
| --- | --- |
| Agent only | `CleanNodeCacheFills` cancels and drains live fills before removing their work. The controller resumes withdrawn `Ready` and interrupted `Pending` removals. Active readers stay protected. |
| PageBroker only | Startup reclaims old fill work even when Abort reports an unknown transaction. It resumes renamed deletions. Published copies remain. New fills wait for old fill cleanup. |
| Both processes | PageBroker recovers reserved work. The agent retains removal status and accounting until cleanup is confirmed, then permits reselection and refill. |

An interrupted fill counts toward the three-attempt limit in [Fill](#fill).
A retry after a lost Delete reply succeeds when both paths are absent.
A lost status reply requires a fresh status read before more work starts.

- **Coordinator restart:** The coordinator reads the policies, snapshots,
  Nodes, and node cache objects again and continues. Until then, no copy
  is added or removed, waiting nodes wait, and a running fill continues.
- **Cache controller not running:** The node gets no source. Its node cache
  object lists a copy that is not `Ready`, and has no `status.updatedAt` or
  an old one.
- **Node offline:** The coordinator removes the source of the node, as
  described in [Fill Queue](#fill-queue). The node cache object keeps its
  last content.
- **Node that returns:** A node that comes back after its Node object was
  deleted can still hold copies. The controller recovers managed copies
  that a policy selects again. It leaves the others on disk.
- **Full disk:** A fill that cannot write fails ([Fill](#fill)).
- **Manually deleted copy:** The status reports the copy as `Ready` until a
  restore on the node does not find it. The restore reads the snapshot
  store. The cache controller sets the copy to `Failed` with the reason
  `Missing`, and emits a `CopyMissing` event. Snapshot does not fill the
  copy again automatically. The administrator fills it again with the retry
  in [Fill](#fill).

### API

Both new kinds are in `nvidia.com/v1alpha1` and are cluster-scoped.

**`SnapshotCachePolicy`.** Administrators write it. It has no status: the
node cache objects show what a policy selected. The following policy
selects every snapshot of `team-a`, one snapshot of `team-b`, and the
labeled snapshots of `team-c`, for the nodes of one pool:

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

A policy that selects no node creates no node cache object. A policy that
selects no snapshot with a `Ready` content gives its nodes an empty list.
Neither case reports an error.

The label `kubernetes.io/hostname` selects one node. A policy can change
after it is created.

**`SnapshotNodeCache`.** This is the node cache object. It has the name of
its Node. The coordinator writes `spec`. The cache controller of the node
writes `status`. Administrators read it.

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
      policies: [gpu-pool-a, team-a-warm]
    - namespace: team-a
      name: llm-large
      contentUID: 3c9e2b74-1d5a-4f0e-9b68-2a7c4e1f8d03
      contentName: snapcontent-3c9e2b74
      policies: [gpu-pool-a]
      source:
        from: Store
status:
  updatedAt: "2026-11-29T14:00:00Z"
  used: 157Gi
  maxSize: 300Gi
  snapshots:
    - namespace: team-a
      name: llm-base
      contentUID: 5f0c0f8e-3b0a-4c58-9d55-7f1d2a9e1c11
      artifactUID: 5f0c0f8e-3b0a-4c58-9d55-7f1d2a9e1c11
      state: Ready
      size: 157Gi
    - namespace: team-a
      name: llm-large
      contentUID: 3c9e2b74-1d5a-4f0e-9b68-2a7c4e1f8d03
      state: Pending
      attempts: 1
      lastFailureTime: "2026-11-29T13:58:00Z"
      message: "attempt 1 failed: the snapshot store did not answer"
```

| Field | Type | Meaning |
| --- | --- | --- |
| `spec.snapshots` | list, at most 500 entries | The copies that the node should hold. |
| `spec.snapshots[].namespace`, `.name` | string, required | The `PodSnapshot` that the copy is listed under. |
| `spec.snapshots[].contentUID` | string, required | UID of the `PodSnapshotContent`. |
| `spec.snapshots[].contentName` | string, required | Name of the `PodSnapshotContent`. The cache controller reads it to fill the copy. |
| `spec.snapshots[].policies` | list of string, 1 to 4 entries | Names of the policies that select this copy for the node, in name order. When more than 4 policies select it, the first 4. |
| `spec.snapshots[].unlistedPolicyCount` | integer | Policies that select this copy beyond the 4 names. |
| `spec.snapshots[].source` | object, on at most one entry | Set while the node may fill this copy. |
| `spec.snapshots[].source.from` | enum, required | Where the copy comes from. The only value is `Store`. |
| `spec.unlistedSnapshotCount` | integer | Selected snapshots beyond the first 500 by namespace and name. They are not filled. |
| `status.updatedAt` | time | When the cache controller last wrote the status. |
| `status.used` | quantity | The size in use, as defined in [Fill](#fill). |
| `status.maxSize` | quantity | The configured size limit. |
| `status.snapshots` | list, at most 500 entries | One entry for each copy that the node holds or tried to fill, including a copy that is being removed, with `contentUID` as the key. |
| `status.snapshots[].namespace`, `.name` | string | The `PodSnapshot` that the copy is listed under. |
| `status.snapshots[].contentUID` | string | UID of the `PodSnapshotContent`. |
| `status.snapshots[].artifactUID` | string | The UID that names the directory of the copy. Equal to `contentUID`, except for an imported content ([Selecting Copies](#selecting-copies)). |
| `status.snapshots[].state` | enum | `Pending`, `Ready`, or `Failed`. |
| `status.snapshots[].reason` | enum | Only with `Failed`: `SizeLimit`, `RetriesExhausted`, or `Missing`. |
| `status.snapshots[].message` | string, at most 256 characters | A description of the last failure. |
| `status.snapshots[].attempts` | integer | Failed attempts, 0 to 3. |
| `status.snapshots[].lastFailureTime` | time | When the last attempt failed. |
| `status.snapshots[].size` | quantity | The size of the copy, recorded when the fill ends. |

**Helm values.** The three values of SNEP-1001 do not change. Both store
types use these new values:

| Value | Type | Default | Meaning |
| --- | --- | --- | --- |
| `storage.nodeCache.maxSize` | quantity, such as `500Gi` | none | The size limit of the copies on each node. Without it, no node fills a copy. |
| `storage.nodeCache.maxStoreFills` | integer, 1 or more | `2` | The store limit: the number of nodes that fill from the snapshot store at the same time. |
| `storage.nodeCache.fillTimeout` | duration, such as `2h` | `2h` | The longest time for one fill attempt. |

The values apply only when `storage.nodeCache.enabled` is `true`. The number
of attempts, the delays, the 500 entries, and the intervals in
[Fill Queue](#fill-queue) are fixed.

**Mount.** When the size limit is set, PageBroker mounts the node cache at
`/node-cache` with write access. Without it, the mount stays read-only, as
today. The agent keeps its read-only mount.

**Permissions.** The chart gives the agent read access to
`snapshotnodecaches` and write access to their status. It gives the operator
read access to `snapshotcachepolicies` and Nodes, and full access to
`snapshotnodecaches`.

The chart gives administrators no role. The cluster administrator grants
write access to `SnapshotCachePolicy`, and delete access to
`SnapshotNodeCache` for the retry in [Fill](#fill).

### Security

- **Placement:** A policy decides which nodes hold a snapshot, and snapshots
  contain process memory. Grant write access to `SnapshotCachePolicy` and to
  Node labels to trusted administrators only.
- **Namespaces:** A policy names each namespace. It has no entry that selects
  the snapshots of all namespaces.
- **Node cache object:** The object names snapshots and their namespaces.
  Restrict read access to it as for `PodSnapshotContent`.
- **Events:** The copy events name snapshots ([Monitoring](#monitoring)).
  Restrict read access to them in the same way.
- **Agent permissions:** Kubernetes permissions apply to a kind, not to one
  object. Each agent writes only the status of the node cache object of
  its own node, but its permissions cover the objects of all nodes. This
  limitation is accepted. The proposal gives an agent no new permission to read
  policies, `PodSnapshot` objects, or Nodes.
- **Write access:** PageBroker gains write access to the node cache
  ([API](#api)). PageBroker already runs as a privileged container, so
  the read-only mount was not a security boundary.
- **File operations:** Managed mode reserves `.fill/` and `.delete/` for
  PageBroker. Administrators must not place manual copies there. PageBroker
  receives identities, not paths, and rejects symbolic links in these paths.
  Publication and removal require same-filesystem rename. The agent keeps
  its read-only mount. Restores cannot read either private work directory.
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

These numbers are from one setup. The gain depends on the speed of the
node's disk and of the snapshot store, and no other setup was measured. On a
slow local disk, a restore from a copy can be slower than a restore from the
snapshot store.

Each selected node stores a full copy: a 189 GB snapshot on 50 nodes uses
about 9.5 TB of local disk.

Each selected node has one node cache object. Its cache controller watches
only that object, and writes its status when a state changes and once a
minute while the node has a copy to fill. The coordinator is the only
component that watches the policies and all snapshots.

### Monitoring

The node cache object of a node shows its copies ([API](#api)). The cache
controller also emits these events on the node cache object of its node.
Each event names the `PodSnapshot` and the `PodSnapshotContent` UID.
Kubernetes lists the events of a cluster-scoped object in the `default`
namespace.

| Reason | Type | When |
| --- | --- | --- |
| `CopyReady` | Normal | A fill ended, and the copy is in the node cache. |
| `CopyFailed` | Warning | A fill attempt failed or was refused. The message gives the cause and the attempt number. |
| `CopyRemoved` | Normal | The copy was deleted from the node. |
| `CopyMissing` | Warning | A restore found no copy for a snapshot that the node cache object reports as `Ready`. |

The `RestoreSourceSelected` event of SNEP-1001 gains one reason for reading
the snapshot store: the copy is being removed.

### Dependencies

- [SNEP-1001](../1001-local-copy-restore/README.md): the node cache, the
  layout of a copy, and the restore from a copy.
- [SNEP-237](../237-s3-storage/README.md): the S3 download that a fill from
  an S3 store uses.
- [SNEP-740](../740-shared-snapshot/README.md): only for snapshots that share
  a content, which includes a snapshot taken in another cluster.

### Test Plan

**Unit.** Operator tests cover the selection of copies and the sources
under the store limit. They include two snapshots on one content, which give
one copy that stays until the last of them is no longer selected, and two
policies that select one copy, which lists both names. Agent tests
cover the fill and the removal in the cache controller, with a fake
PageBroker. They also cover an imported content: its copy is in the
directory that the UID in the artifact handle names, a copy whose manifest
names another UID is refused, and a directory that two contents share stays
until the last of them is removed. Chart tests cover the new values, the
mount, and the permissions.
PageBroker tests cover S3 fills sharing local S3 transaction slots with
restores. A full byte budget with a free slot still admits a fill. Zero or
busy slots refuse before S3 I/O. Fills consume no tmpfs staging bytes.

Removal tests fail or stop work before rename, after rename, and halfway
through cleanup, including after the manifest is gone. A fresh broker resumes
only detached trees. Retries with the same or a new transaction ID finish
cleanup. Both-path conflicts, unsafe entries, and rename errors preserve data.
Overlapping artifact roots also acquire readers. A blocked cleanup on one UID
leaves another UID usable. Tests retain accounting and exclusion through agent
and broker restarts, lost replies, status conflicts, and object replacement.

**End to end.** The existing suite gains these scenarios, for a PVC store and
for an S3 store:

- A policy fills the copy on the selected nodes only, and a restore reads it.
- Deleting the last policy that selects a content removes its managed copy.
  Disabling management leaves the files on disk.
- A manual copy at the destination stays untouched. The controller never
  reports it as `Ready`.
- Withdraw a selection during a fill. If publication wins the race, the
  controller removes the copy even after a restart.
- With more selected nodes than the store limit, no more than the limit
  fill at the same time.
- A copy that does not fit within the size limit is `Failed` with the reason
  `SizeLimit`, and the other copies are not affected.
- A copy that a restore reads is deleted only after that restore ends.
- Withdrawal during an active restore waits for the reader. Once detached,
  new restores use the store. Cleanup, status clearance, reselection, and a
  fresh fill happen in that order, also across process restarts.
- S3 fills contend with restores for local slots without reporting a full
  disk or `SizeLimit` when the broker is busy.
- After a copy is deleted manually, the next restore reads the snapshot
  store, and the copy is `Failed` with the reason `Missing`.

### Graduation Criteria

- **Alpha:** The kinds are `v1alpha1`.
- **Beta:** The end-to-end scenarios pass for both store types. The effect
  of a fill on restores on the same node is documented.
- **GA:** Field evidence shows that the documented limits hold.
