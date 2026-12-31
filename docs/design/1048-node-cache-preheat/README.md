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
care of the copies, reports their status and removes unwanted copies.
It limits disk usage and concurrent downloads. Creating a node cache object
clears all local copies on that node before the first download.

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
  the copies that the node should hold. Its status reports the copies that the
  agent has checked.
- **Coordinator:** a controller in the Snapshot operator. It decides which
  copies each node holds and when a node may fill.
- **Cache controller:** the node cache controller, a controller in the agent
  on each node. It fills and removes the copies of its node and reports them.
- **Source:** the coordinator's permission to fill one copy, naming where to
  copy from.
- **Store limit:** a best-effort limit on the number of nodes that fill from
  snapshot stores at the same time.
- **Size limit:** the largest total size of the copies on one node.

### How It Works

Use a dedicated cache directory. When Snapshot creates or recreates the
node cache object, it clears all copies there, including manual copies.
Keep the original snapshots in the snapshot store.

The following steps show how a node gets and uses a copy.

1. The administrator creates a policy that selects a snapshot and a group of
   nodes.
2. The coordinator works out which copies each node should hold. It writes
   that list into the node cache object of each node. The agent clears the
   managed cache and confirms that the node can accept fills.
3. The coordinator lets a limited number of nodes fill at the same time. For
   each of them, it writes a source that names one copy.
4. The cache controller records `Filling` in the status, then asks PageBroker
   to fill the copy.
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
    Note over CC: 4. Record Filling and the grant UID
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
- **Object replacement:** A new node cache object discards even healthy
  copies. Restores use the store while Snapshot fills the cache again.
  The store limit applies to these downloads.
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
- **Reduced capacity:** A lower limit can leave the cache over capacity.
  New fills wait for space. Snapshot keeps the selected copies.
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
- **Complete view:** At startup, the coordinator waits for its Kubernetes
  cache to sync, then reconciles all nodes. After a change, it can reconcile
  only the affected nodes. If it loses sync, it stops changing selections
  and grants until it rebuilds the full view.
- **Periodic check:** Every 30 minutes, the coordinator compares all node
  cache objects with the current selections in its Kubernetes cache. This
  repairs missed changes after the cache catches up. A node can start a
  fill before the check. The agent removes unwanted copies as usual.

The cache controller starts a reset only for a live, uninitialized object.
Deleting an object alone gives no permission to remove files.
Without a policy, Snapshot starts no new fills. It finishes removing copies
that policies no longer select.

A snapshot from another cluster is supported.
[SNEP-740](../740-shared-snapshot/README.md) creates a `PodSnapshotContent`
for it in this cluster, and a `PodSnapshot` in an allowed namespace binds to
that content. A policy selects that `PodSnapshot` like any other. To fill
the copy before users create their own snapshots, an administrator creates
one such `PodSnapshot` and names it in the policy.

Each node uses the local `PodSnapshotContent` UID (`contentUID`) for its
managed directory. Policies that select the same content share one copy.
Imports with the same store and artifact handles reuse one content.
Distinct content UIDs require separate downloads and disk space. With room for only one, the second fill can fail with
`SizeLimit`.

The coordinator records the source UID in `spec.snapshots[].artifactUID`.
Native content uses its own UID. For an import, the coordinator reads the
original UID from `artifacts/<uid>/containers/<container>` in the handle.
The source UID can contain up to 256 ASCII characters. The local UID has
at most 36 characters. The agent validates the manifest against the source
UID and container, even when it opens a copy under a different local UID.

**Initialize a node.** The agent drains old fills, then reads the object
again. If the UID changed or deletion started, it stops this request.
If the object still needs initialization, the agent asks PageBroker to
clear the managed cache. The request carries only a request ID.

```mermaid
sequenceDiagram
    participant O as Coordinator
    participant A as Cache controller
    participant B as PageBroker
    O->>A: New node cache object with selections
    A->>B: AbortTrackedNodeCacheFills
    B-->>A: Fills drained
    Note over A: Confirm the same live object still needs initialization
    A->>B: ResetNodeCache
    alt Cache in use
        B-->>A: Busy
        Note over A: Retry on the shared minute check
    else Reset succeeds
        B-->>A: Cache empty
        A->>O: Report initialized=true on the same object
        O->>A: Grant a fill when eligible
    end
```

PageBroker requires exclusive access. It checks for a disconnected caller
before changing files. It clears private work, renames `artifacts/` to
`.reset/` and removes that tree. It holds access until disk work stops,
even if the caller disconnects. Active readers can finish before reset.

On Busy, failure or a lost reply, the agent logs the cause and retries on
the shared minute check. Restores use the store. The node uses no fill slot
and spends no attempt. After success the agent sets `status.initialized`
on the same object with a version check. If the write conflicts or its reply
is lost, the agent reads the object again before retrying the write.
A restart before that write can repeat the reset. An initialized object
keeps its copies across restarts, even when the list later becomes empty.

### Fill Queue

The node runs one fill at a time. `maxStoreFills` applies only to fills.
Removals and restores use no fill slots. S3 fills also share PageBroker's
local S3 transaction slots with other S3 operations. Their files occupy the
node cache and consume no tmpfs staging byte budget.

The coordinator keeps one queue of waiting nodes. It adds each node once,
in arrival order. After a restart it rebuilds the queue from the node cache
objects. The order can change. The attempt count and minimum delays survive.

1. Before granting fills, the coordinator uses a field selector to list all
   nodes with a Store source. It counts them against one limit across all
   stores. Below the limit, it picks a node with no source and no
   `Filling` copy. The Node must be `Ready` and the node cache object must
   have `status.initialized` set to true.
2. It grants a source only to a selected copy with no status entry or with
   state `Pending`. A copy in `Removing` counts toward the 500 status entries
   until cleanup ends. If the list is full, a copy that needs a new entry
   waits for space. A `Pending` copy already has an entry and can proceed.
3. Each grant has a fresh `spec.source.grantUID` and permits one attempt.
   The controller records the UID in `status.lastGrantUID` when it claims
   the grant or refuses the copy because the cache is full.
4. A matching UID and a `Filling` row keep the slot during transfer and
   recovery. When the attempt ends, the coordinator clears the source.
   It can reuse the slot once the API confirms release. The node cannot
   reuse the grant, even if the source remains or the status row disappears.
5. A node with more work joins the tail. On each pass the coordinator visits
   each waiting node at most once. It skips copies still waiting for their
   [retry delay](#fill) and can choose another copy on that node. If all
   copies must wait, the node returns to the tail.

```mermaid
sequenceDiagram
    participant A as Node A
    participant O as Coordinator
    participant B as Node B
    A->>O: Pending after the first failure
    O->>O: Confirm release and put A behind B
    O->>B: Grant the free slot
    B->>O: Ready
    O->>O: Release B and check A on the shared minute check
    O->>A: New grant once the delay has elapsed
```

If Kubernetes applies a grant after the request times out, concurrent
fills can temporarily exceed the store limit. When the coordinator sees
that the count is at or above the limit, it waits for capacity before
granting another fill.

The coordinator sets `spec.source.grantedAt` when it grants a source.
The controller sends a heartbeat each minute only while it fills a copy
or resolves the outcome under that grant. Every status write updates
`status.updatedAt`. Between attempts the controller sends no heartbeats.

The coordinator checks the queue on relevant changes and once a minute
while it has grants or waiters. All nodes share this check.
It measures silence from the later of `grantedAt` and `updatedAt`. After
more than five minutes of silence, it releases a still-needed source and
waits five minutes before trying that node again. A real status update
extends this window. An older grant without `grantedAt`
expires if `updatedAt` is missing or more than five minutes old. Keep node
and coordinator clocks in sync to avoid early or late expiry.

When the coordinator removes a copy from the selection, it clears that
copy's source in the same update.

A cache controller that cannot read its node cache object for five minutes
cancels its fill. Until it does, more nodes than the store limit can read
the snapshot store.

For a preview upgrade or rollback, pause new grants, let active fills
finish and clear old sources. Install the CRDs first. Resume scheduling
when the operator and agents use the same grant rules. The agent ignores
a source without a UID. The coordinator clears an unclaimed legacy source
and waits for any `Filling` row to settle before it issues a new grant.

### Fill

PageBroker uses these paths under the node cache root. Every `<uid>` is the
UID of the local `PodSnapshotContent`, including for an import.

| Path | Meaning |
| --- | --- |
| `.fill/<uid>.<transaction-id>` | Private work for one fill attempt. |
| `artifacts/<uid>` | The only location a restore can use. |
| `.delete/<uid>` | An authorized removal awaiting cleanup. Every retry uses this path. |
| `.reset/` | The detached cache during a reset. |

Selection alone creates no status entry. The agent uses the recorded sizes
to calculate free space. A new grant needs no directory checks for the
destination or other selected copies. If the destination already exists,
PageBroker refuses the fill. The agent applies the normal failure policy.

A fill goes like this:

1. The cache controller can go directly from no entry to `Filling`.
   It writes `Filling` and `lastGrantUID` together against the object version
   that grants the source. On a conflict it checks the assignment again. After
   the write succeeds, it starts the timeout, reads the named
   `PodSnapshotContent`, and asks PageBroker to fill the copy. The request
   identifies the content and names no path.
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
   source UID.

Illustration I2 shows the steps.

```mermaid
sequenceDiagram
    participant CC as Cache controller
    participant PB as PageBroker
    participant Store as Snapshot store
    participant Cache as Node cache
    Note over CC: 1. Claim the grant and start the timeout
    CC->>PB: 1. Stage the source under the local content UID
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

After an interrupted fill or a lost commit reply, the controller asks PageBroker to
inspect the local content directory. PageBroker checks the ownership marker
and directory layout. It reports the copy state and, for a managed copy,
the size. The controller can then recover the copy as `Ready` without
downloading it again. A manual copy blocks the fill and stays in place.

Recovery trusts the atomic rename. It does not read manifests or verify
file contents. A managed copy with a mismatched manifest can become
`Ready` and fail at restore. A presence check alone never establishes
ownership.

**Size limit.**

- **What counts:** `status.used` includes `Ready` and `Removing` copies.
  The cache controller keeps the size and `artifactUID` until cleanup ends,
  even while the files are under `.delete/`. It counts each local copy once. Other files on the same disk do not count.
- **A copy that does not fit:** is `Failed` with the reason `SizeLimit`.
  When another copy is removed from the node, or the size limit changes,
  the cache controller removes these entries from the status, and the
  coordinator queues them again.
- **A limit below the size in use:** stops new fills and keeps the existing
  copies.

**Retries.** PageBroker stops the fill when the timeout expires. A failure,
timeout, or interruption counts once. The cache controller records the
count, cause, and `lastFailureTime` with the new state.

- After the first or second failure, the controller reports `Pending`.
  The coordinator releases the slot and waits at least one minute after
  the first failure and five minutes after the second. It measures the
  delay from `lastFailureTime`. The next queue pass can grant another
  attempt if a slot is free.
- After the third failure it reports `Failed` with reason `RetriesExhausted`.
- A size limit refusal or cancellation costs no attempt. After cancellation,
  a selected copy returns to `Pending`.
- To try again, the administrator deletes the node cache object of the
  node. The coordinator creates it again, and every count starts at zero.
  A reset cancels the active fill and clears all local copies on this node.
  Restores use the store until the controller reports the copy as `Ready`.

### Removal

The coordinator removes a copy from `spec.snapshots` in two cases:

- The `PodSnapshotContent` of the copy no longer exists, or no longer meets
  the rule in [Selecting Copies](#selecting-copies).
- No policy selects a snapshot of that content for the node.

As soon as the agent sees the withdrawal, new restores use the snapshot
store, even if the copy still says `Ready`. The agent follows these steps
for a published copy.

1. The cache controller writes `Removing` only if the node cache object has
   the same UID and version and the copy is still absent from the spec.
   On a conflict, it reads the object again before acting.
2. After the write succeeds, the controller asks PageBroker to delete the
   copy. PageBroker refuses while a restore reads it. The controller tries
   again after the reader finishes.
3. PageBroker renames the whole copy from `artifacts/<uid>` to `.delete/<uid>`
   on the same filesystem. The rename hides the copy from new restores in
   one step. PageBroker then removes only the renamed tree.
4. Space becomes available as files are removed. Delete succeeds only after
   cleanup finishes. The cache controller then removes the status row.
   If cleanup fails, PageBroker returns the error and leaves the detached
   tree. The controller can repeat the authorized Delete on reconciliation.
   PageBroker has no background deletion worker.

The cache controller removes a copy only when it can read the node cache
object of its node. When it cannot, or when the object does not exist, it
starts no new removal. PageBroker can finish a previously authorized removal
under `.delete/` without a new selection decision. The coordinator follows
the same principle
([Selecting Copies](#selecting-copies)).

The status row retains `contentUID` after the content is deleted. Removing an
import leaves every other local copy and the source checkpoint untouched.
When a withdrawn row has reason `Missing` or `RetriesExhausted`, PageBroker
checks the local directory. A managed copy enters normal removal with its
measured size. An absent or manual copy needs no deletion. If the check
fails, the controller retains the row and retries.

The controller cancels an active fill when it sees that the coordinator
withdrew the source. It does not read the assignment again before commit.
If PageBroker publishes first, the controller accounts for the copy.
It removes the copy during reconciliation if no policy still selects it.

The coordinator can list a copy again as soon as a policy selects it. If
reselection wins the race with the `Removing` write, the agent keeps the
copy. Once the write succeeds, the agent finishes removal even if the copy
returns to the spec. New restores use the store and a new fill waits until
the controller clears the status entry.

To remove a copy from one node only, the administrator changes the labels of
that node, or changes the policy, so that no policy selects the copy for
that node.

### Failure and Recovery

After initialization, the agent checks individual directories only for
restore, interrupted publication and removal. Before serving requests,
PageBroker clears `.fill/`, `.delete/` and `.reset/` on a writable cache.
It removes unfinished fills and detached
copies. It leaves published copies and read-only caches untouched. A slow
filesystem can delay startup. If cleanup fails, PageBroker logs the error
and continues startup. Leftover files use disk space and a detached copy
blocks publication under the same UID until cleanup succeeds.

After an agent restart, the controller calls `AbortTrackedNodeCacheFills`
to cancel and drain old fills. Active readers stay protected. Atomic rename
does not guarantee durability after power loss.

If Abort fails and a transfer can still be active, the controller keeps
the row in `Filling` and runs the same cleanup. It retries failed cleanup
on the shared minute check. New fills, inspections and removals wait.
Existing ready copies can still serve restores. After cleanup, report
the original failure once or inspect the destination if Commit ran.

Before starting new work, the controller checks the recorded state against
the result on disk. A timestamp alone cannot show that a fill stopped.

| State | What the cache controller does after restart |
| --- | --- |
| No entry | Wait for a fresh grant to fill the copy. |
| `Pending` | Wait for a matching, unused grant before filling. |
| `Filling` | Recover a published managed copy as `Ready`. Otherwise count the interruption once, even if the agent stopped before it called PageBroker. |
| `Ready` | Keep the copy if selected. Otherwise start removal. |
| `Removing` | Resume removal. Keep the size in use until PageBroker confirms cleanup. |
| `Failed` | Keep the failure until a retry or reset allowed by [Fill](#fill). |

After a lost status reply, the controller reads the object again before
acting. It updates the failure count and state in one write to avoid
counting an attempt twice. A repeated delete succeeds when both paths are
absent. The controller clears withdrawn entries without a copy once any
fill work has stopped.

- **Coordinator restart:** The coordinator reads the policies, snapshots,
  Nodes, and node cache objects again and continues. Until then, no copy
  is added or removed, waiting nodes wait, and a running fill continues.
- **Cache controller not running:** A `Ready` node can hold a slot until
  the coordinator detects silence and withdraws the source.
- **Node offline:** The coordinator removes the source of the node, as
  described in [Fill Queue](#fill-queue). The node cache object keeps its
  last content.
- **Node that returns:** A node with the same initialized object keeps
  its copies. If the coordinator creates a new object, the agent resets
  the cache before the first grant.
- **Full disk:** A fill that cannot write fails ([Fill](#fill)).
- **Manually deleted copy:** If a restore cannot find a selected `Ready`
  copy, it reads the snapshot store and reports the missing copy to the
  cache controller. The controller discards the report if the node cache
  object changed or the copy is no longer selected and Ready. Otherwise,
  the controller sets the copy to `Failed` with reason `Missing` and emits
  `CopyMissing`. If the status write fails, it does not retry the report.
  The copy can remain `Ready` and count toward the size limit until another
  restore reports it missing. Snapshot does not refill the copy automatically.
  To retry, follow the steps in [Fill](#fill).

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
      artifactUID: 5f0c0f8e-3b0a-4c58-9d55-7f1d2a9e1c11
      policies: [gpu-pool-a, team-a-warm]
    - namespace: team-a
      name: llm-large
      contentUID: 3c9e2b74-1d5a-4f0e-9b68-2a7c4e1f8d03
      contentName: snapcontent-3c9e2b74
      artifactUID: f4737221-8360-4524-aa7f-e85ebdb63c10
      policies: [gpu-pool-a]
  source:
    contentUID: 3c9e2b74-1d5a-4f0e-9b68-2a7c4e1f8d03
    from: Store
    grantUID: 4d9d7399-6eb9-476b-8eaf-39f03f269a15
    grantedAt: "2026-11-29T13:59:00Z"
status:
  initialized: true
  lastGrantUID: 4d9d7399-6eb9-476b-8eaf-39f03f269a15
  updatedAt: "2026-11-29T14:00:00Z"
  used: 157Gi
  maxSize: 300Gi
  snapshots:
    - namespace: team-a
      name: llm-base
      contentUID: 5f0c0f8e-3b0a-4c58-9d55-7f1d2a9e1c11
      artifactUID: 5f0c0f8e-3b0a-4c58-9d55-7f1d2a9e1c11
      state: Ready
      lastTransitionTime: "2026-11-29T13:50:00Z"
      size: 157Gi
    - namespace: team-a
      name: llm-large
      contentUID: 3c9e2b74-1d5a-4f0e-9b68-2a7c4e1f8d03
      artifactUID: f4737221-8360-4524-aa7f-e85ebdb63c10
      state: Filling
      lastTransitionTime: "2026-11-29T13:59:00Z"
      attempts: 1
      lastFailureTime: "2026-11-29T13:58:00Z"
      message: "attempt 1 failed: the snapshot store did not answer"
```

| Field | Type | Meaning |
| --- | --- | --- |
| `spec.snapshots` | list, at most 500 entries | The copies that the node should hold. |
| `spec.snapshots[].namespace`, `.name` | string, required | The `PodSnapshot` that the copy is listed under. |
| `spec.snapshots[].contentUID` | string, required | Local content UID and managed directory name. |
| `spec.snapshots[].contentName` | string, required | Name of the `PodSnapshotContent`. The cache controller reads it to fill the copy. |
| `spec.snapshots[].artifactUID` | string, required, at most 256 characters | Source UID. For imports, this is the UID in the artifact handle. |
| `spec.snapshots[].policies` | list of string, 1 to 4 entries | Names of the policies that select this copy for the node, in name order. When more than 4 policies select it, the first 4. |
| `spec.snapshots[].unlistedPolicyCount` | integer | Policies that select this copy beyond the 4 names. |
| `spec.source` | object, optional | Set while the node may fill one selected copy. |
| `spec.source.contentUID` | string, required | The content UID of a copy in `spec.snapshots`. |
| `spec.source.from` | enum, required | Where the copy comes from. The only value is `Store`. |
| `spec.source.grantUID` | UUID, optional for older objects | Unique ID of this attempt. Required on each new grant. |
| `spec.source.grantedAt` | time, optional | When the coordinator granted the source. |
| `spec.unlistedSnapshotCount` | integer | Selected snapshots beyond the first 500 by namespace and name. They are not filled. |
| `status.initialized` | boolean, optional | The agent completed reset for this object. An absent value means false. |
| `status.lastGrantUID` | UUID, optional | Last grant the node claimed or settled. Retained until the next claim or settlement. |
| `status.updatedAt` | time | Time of any status write, including a heartbeat permitted by [Fill Queue](#fill-queue). |
| `status.used` | quantity | The size in use, as defined in [Fill](#fill). |
| `status.maxSize` | quantity | The configured size limit. |
| `status.snapshots` | list, at most 500 entries | One entry for each copy that the node holds or tried to fill, including copies in removal, keyed by `contentUID`. |
| `status.snapshots[].namespace`, `.name` | string | The `PodSnapshot` that the copy is listed under. |
| `status.snapshots[].contentUID` | string | Local content UID and managed directory name. |
| `status.snapshots[].artifactUID` | string, optional, at most 256 characters | Source UID for this copy. It can differ from the directory name. |
| `status.snapshots[].state` | enum | `Pending` waits for a fill or retry. `Filling` marks an active attempt. `Ready` is available while selected. `Removing` marks removal in progress. `Failed` stops automatic attempts. |
| `status.snapshots[].lastTransitionTime` | time, optional | When the agent first recorded the current state. Heartbeats and other updates to the same state leave it unchanged. |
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
| `storage.nodeCache.maxStoreFills` | integer, 1 or more | `2` | Best-effort limit on concurrent fills across all snapshot stores. |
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
  Restrict read access to it as for `PodSnapshotContent`. Restrict creation,
  deletion and status writes to trusted controllers and administrators.
  Replacing the object can destroy every local copy on that node.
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
- **File operations:** Reserve a dedicated root for the managed cache.
  Keep store data outside that root. PageBroker rejects symbolic links in
  managed paths and uses same-filesystem rename. The agent mounts the cache
  read-only. Restores cannot read `.fill/`, `.delete/` or `.reset/`.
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
only that object, and writes its status when a state changes. It sends
minute heartbeats only under the conditions in [Fill Queue](#fill-queue). The coordinator is the only
component that watches the policies and all snapshots.

### Monitoring

Use `lastTransitionTime` to see how long a copy has been in its current
state. During a fill, `status.updatedAt` shows contact with the API server.
It does not measure download progress. An old timestamp is normal while
the node waits for a source. Use `attempts` and `lastFailureTime` to check
when the coordinator can grant another attempt.
The cache controller also emits these events on its node cache object.
Each event names the `PodSnapshot` and the `PodSnapshotContent` UID.
Kubernetes lists the events of a cluster-scoped object in the `default`
namespace.

| Reason | Type | When |
| --- | --- | --- |
| `CopyReady` | Normal | A fill ended, and the copy is in the node cache. |
| `CopyFailed` | Warning | A fill attempt failed or was refused. The message gives the cause and the attempt number. |
| `CopyRemoved` | Normal | The copy was deleted from the node. |
| `CopyMissing` | Warning | The cache controller marked a copy as `Missing` after a restore could not find it. |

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

**Unit.** Operator tests compare incremental selection with a full rebuild
after restart. They check queue order, minimum delays, grant expiry and
slot handoff after confirmed release. Agent tests check that a lost reply
or a restart cannot repeat an attempt. Only active fills and recovery send
heartbeats. Failed cleanup delays new work and preserves completed results.
The coordinator counts grants and
never grants a second fill on a node with a `Filling` copy. Two snapshots
on one content give one copy until the last selection ends. A copy selected
by two policies lists both names.

Agent tests use a fake PageBroker for fill and removal. They check that
only state changes update `lastTransitionTime` and an interrupted fill
counts once. Two content UIDs for one source use different local directories.
Removing one leaves the other usable. Restore checks the source UID in the
manifest and rejects a mismatch. Chart tests cover the new values, the
mount, and the permissions.
PageBroker tests cover S3 fills sharing local S3 transaction slots with
restores. A full byte budget with a free slot still admits a fill. Zero or
busy slots refuse before S3 I/O. Fills consume no tmpfs staging bytes.

Removal tests fail or stop work before rename, after rename, and halfway
through cleanup, including after the manifest is gone. Before rename,
a failure leaves the copy published. After rename, the controller keeps
the size in use until cleanup succeeds. A fresh broker clears detached
trees on a writable cache. After a lost reply, an authorized Delete with
a new request ID and no transaction ID succeeds if both paths are absent.
Conflicting paths, unsafe entries and rename errors preserve data.
Overlapping artifact roots also acquire readers. A blocked cleanup on one UID
leaves another UID usable. Tests retain accounting and exclusion through agent
and broker restarts, lost replies, status conflicts, and object replacement.

**End to end.** The existing suite gains these scenarios. Each runs for a
PVC store and for an S3 store, unless it names one.

- A policy fills the copy on the selected nodes only, and a restore reads it.
- Deleting the last policy that selects a content removes its managed copy.
  Disabling management leaves the files on disk.
- Seed a manual copy before first use. Reset removes it. A manual copy
  inserted after initialization blocks publication.
- Restart with the same initialized object. Keep the selected copy and
  clear private work. Recreate the object and verify a new download.
- Hold a reader during reset. Verify that the node consumes no slot and
  retries after the reader finishes. Disconnect before and during reset
  and verify that a delayed request cannot remove a new publication.
- Select 500 copies. Verify that a grant starts one fill without scanning
  other directories. Only the current grant permits a download.
- Withdraw a selection during a fill and restart the agent. The copy is gone
  afterward. The test does not force the order of publication and withdrawal.
- PVC store, two nodes: with timely API responses and healthy agents,
  concurrent fills stay within the store limit even when more nodes wait.
- Fail the first attempt on one node. A second node uses the slot before
  the first node gets a new grant and restores from its copy.
- A copy that does not fit within the size limit is `Failed` with the reason
  `SizeLimit`, and the other copies are not affected.
- PVC store, two nodes: a copy that a restore reads is deleted only after that
  restore ends.
- PVC store, two nodes: withdraw a copy during a restore. New restores use the
  store. Reselect the copy while it is `Removing`. Cleanup waits for readers
  before a fresh fill, and the size stays in use until cleanup ends.
- S3 store: a fill and a store restore on one node both succeed. The fill
  reports no full disk and no `SizeLimit`.
- After a copy is deleted manually, the next restore reads the snapshot
  store. With no concurrent changes, the controller reports `Failed` with
  reason `Missing` and emits `CopyMissing`.

Component tests cover the cases that a cluster test cannot force: a timed-out
grant applied late, a reselection before the `Removing` write, a restart
during removal, publication that wins the withdrawal race, and S3 slot
contention. Tests also verify that stale reports cannot mark a replacement
copy as `Missing`. After a failed status write, a new restore can report the
missing copy again.

### Graduation Criteria

- **Alpha:** The kinds are `v1alpha1`.
- **Beta:** The end-to-end scenarios pass for the store types that each one
  names. The effect of a fill on restores on the same node is documented.
- **GA:** Field evidence shows that the documented limits hold.
