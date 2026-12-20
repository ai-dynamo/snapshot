<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# SNEP-1567: Copy Snapshots Between Nodes

Tracking issue: [#1567](https://github.com/ai-dynamo/snapshot/issues/1567).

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
  - [Capable Nodes](#capable-nodes)
  - [Choosing a Source](#choosing-a-source)
  - [Integrity](#integrity)
  - [Grant](#grant)
  - [Transfer](#transfer)
  - [Retries](#retries)
  - [Removal](#removal)
  - [Failure and Recovery](#failure-and-recovery)
  - [API](#api)
  - [Upgrade and Rollback](#upgrade-and-rollback)
  - [Security](#security)
  - [Performance and Scalability](#performance-and-scalability)
  - [Monitoring](#monitoring)
  - [Dependencies](#dependencies)
  - [Test Plan](#test-plan)
  - [Graduation Criteria](#graduation-criteria)
- [Open Decisions](#open-decisions)
- [Alternatives](#alternatives)
<!-- /toc -->

## Summary

[SNEP-1048](../1048-node-cache-preheat/README.md) fills the node cache of
each selected node from the snapshot store. This proposal lets a node get
its copy from another node over a fast network. Healthy nodes that can
exchange copies share one download per snapshot. Each store-only node
still downloads its own copy.

## Motivation

With SNEP-1048, every selected node downloads the full snapshot from the
snapshot store. Ten nodes mean ten downloads of the same files. The nodes
wait for each other, and the store carries all the traffic.

Nodes that hold GPUs often share a fast network that supports Remote Direct
Memory Access (RDMA). A node that already holds a copy can send it to
another node over that network, without the snapshot store.

### Goals

- **One download.** One healthy, capable node downloads each snapshot.
  The other capable nodes copy it from each other.
- **Later nodes.** A capable node selected later can use an existing sender.
- **Fallback:** A node that cannot copy from another node fills from the
  snapshot store, within the limits of SNEP-1048.
- **Opt-in:** The feature is off by default. Nodes without a suitable
  network keep the behavior of SNEP-1048.
- **Authorization:** A node sends a copy only to the node that the
  coordinator named.
- **Integrity:** A damaged copy does not pass from node to node.

### Non-Goals

- Networks other than InfiniBand, such as Elastic Fabric Adapter (EFA).
- Choosing the sender by network topology.
- Changes to the policy, to the restore path, or to the workload API.
- Sending a snapshot directly into a restoring process.
- Copies between two Snapshot installations.
- The Non-Goals of SNEP-1048, which still apply.

## Proposal

This proposal builds on SNEP-1048 and uses its terms:

- **Node cache:** the directory on a node's local disk that holds copies.
- **Copy:** the files of one snapshot, stored in the node cache.
- **Fill:** the work that places one copy on one node.
- **Policy:** an object in which an administrator names snapshots and nodes.
- **Node cache object:** one object for each selected node. Its spec lists
  the copies that the node should hold. Its status reports each copy.
- **Coordinator:** a controller in the operator. It decides which copies a
  node holds and when the node may fill.
- **Cache controller:** a controller in the agent on each node. It fills
  and removes the copies of its node and reports them.
- **Source:** the coordinator's permission to fill one copy. It says where
  to copy from.
- **Store limit:** the number of nodes that may fill from the snapshot store
  at the same time.
- **Size limit:** the largest total size of the copies on one node.

It adds these terms:

- **Store fill:** a fill that reads the snapshot store.
- **Node fill:** a fill that copies from another node.
- **Sender** and **receiver:** the two nodes of a node fill.
- **Capable node:** a node that can send and receive
  ([Capable Nodes](#capable-nodes)). Any other node is a **store-only
  node**.
- **Seed:** a capable node that runs a store fill, so that it can send the
  copy afterwards.
- **Grant:** the coordinator's permission for one node fill. It names one
  sender, one receiver, and one copy.

### How It Works

An administrator turns the feature on and writes a policy as in SNEP-1048.
The policy selects one snapshot and four capable nodes.

1. No node holds the copy. The coordinator chooses `node-a` as the seed.
   `node-a` fills from the snapshot store.
2. `node-a` reports the copy as `Ready`. The coordinator grants a node fill
   from `node-a` to `node-b`.
3. `node-b` reports the copy as `Ready`. Two nodes can now send. The
   coordinator grants `node-a` to `node-c` and `node-b` to `node-d`.

```mermaid
flowchart LR
    Store[(Snapshot store)] -->|1. store fill| A[node-a]
    A -->|2. node fill| B[node-b]
    A -->|3. node fill| C[node-c]
    B -->|3. node fill| D[node-d]
```

*I1: Four nodes, one store fill, three node fills.*

The coordinator acts on each `Ready` report. It does not wait until all
running fills end.

A store-only node always downloads its own copy. If a node fill fails,
the coordinator tries another eligible sender, then the snapshot store.

A restore never waits for a node fill. It reads a `Ready` copy or the
snapshot store, as in SNEP-1048.

### Limitations, Risks, and Mitigations

- **One network type:** Only InfiniBand is supported. All capable nodes of
  an installation must reach each other. Snapshot does not check this.
- **Shared network card:** A node fill on a card that a workload also uses
  can halve the throughput of both
  ([Performance and Scalability](#performance-and-scalability)). Choose
  cards that workloads do not use.
- **Slow seed:** The other nodes wait while the seed fills. A seed that
  reports status but makes no progress blocks them until the fill timeout.
- **Older copies do not send:** A copy that was filled before the feature
  was on has no inventory ([Integrity](#integrity)). Restores can read it,
  but the node cannot send it.
- **Unencrypted data:** The copied files are not encrypted on the network
  ([Security](#security)). Use the feature only on a network that is
  approved for process memory.
- **Clocks.** Keep each capable node within five seconds of the operator.
  A node that cannot meet this requirement must use the snapshot store.
- **Memory:** PageBroker holds transfer buffers while a node fill runs.
- **Rollback.** Older agents can reject an inventory during recovery of
  an interrupted fill ([Upgrade and Rollback](#upgrade-and-rollback)).

## Design Details

### Changes by Component

- **Coordinator.** Choose a source, give the seed priority for a store
  slot, and replace a failed seed. Write both sides of each grant.
- **Cache controller.** Report whether the node can send and receive.
  Install grants on the sender. Start fills and report outcomes on the
  receiver. Accept the optional inventory during removal and recovery.
- **PageBroker.** Create the inventory during a store fill on a capable
  node. Send or receive the copy and verify its contents on the receiver.
- **Snapshot API and Helm chart.** Extend `SnapshotNodeCache` and add three
  Helm values and the required permissions ([API](#api)).

The policy, configured size limit, and restore path stay the same.

### Capable Nodes

A node is capable when all of these are true:

- The feature is on, and the node cache has a size limit.
- PageBroker found the configured network cards and opened its listener.
  The cache controller reports this in `status.sender` ([API](#api)).
- The Node has a `Ready` condition with status `"True"`.
- The node has a current Lease and meets the clock requirement.

The administrator must provide synchronized clocks. If the platform cannot
confirm the five-second bound, the agent reports `status.sender.ready` as
`false` and explains why in `status.sender.message`. A delayed Lease update
cannot distinguish clock drift from delivery time.

**Lease.** Each capable node uses one Kubernetes Lease in the installation
namespace to report liveness without rewriting idle cache status.

The cache controller renews the Lease every minute while PageBroker can
send. After five minutes without renewal the coordinator stops new grants.
It schedules a check at expiry and skips reconciliation on each renewal.
The Node owns the Lease. Its UID prevents reuse by a replacement Node with
the same name. A Lease proves neither identity nor permission to send.

**Which copies a node can send.** All of these must be true:

- The status reports the copy as `Ready`, with an inventory digest
  ([Integrity](#integrity)).
- A policy still selects the copy for the node.
- The copy is not being removed.

### Choosing a Source

The coordinator uses the node cache objects as its queue. It runs at
startup, on grant or retry expiry, and when a policy, snapshot, Node,
cache object, or Lease state changes.

These limits apply:

- A node runs one fill at a time, of either kind.
- A node sends one copy at a time. It can send one copy and receive another
  at the same time.
- The store limit counts store fills only. Node fills continue while all
  store slots are in use.

For a capable receiver, apply [Retries](#retries) first. If a retry
requires the store, wait for a store slot. Otherwise, use the first rule
that applies to the remaining eligible senders.

1. **A free sender exists:** grant a node fill from it.
2. **All senders are busy:** wait.
3. **A seed is filling this copy:** wait.
4. **No sender and no seed:** make this node the seed. The seed gets a store
   source as in SNEP-1048, and counts against the store limit.

A store-only node always uses a store fill. It is never a seed or a sender.
For the same copy, a seed gets a free store slot before store-only nodes.
The coordinator never stops a running fill to free a slot.

**Seed replacement.** A slow seed that reports status keeps its role.
After failure or timeout, the coordinator releases its source during the
retry delay and chooses another waiting capable node. The first node
keeps its attempt count and retry time. It can later use the new seed.

If no capable node waits, the seed retries as in SNEP-1048. The coordinator
also replaces a seed whose Node is deleted or loses its capabilities.

### Integrity

SNEP-1048 checks file sizes. To detect damage that leaves the size
unchanged, PageBroker writes `.snapshot-inventory` with the copy.

**Format.** The inventory starts with a format version. It lists the
entries under `containers/` in byte order by relative path, including the
container name. It excludes the inventory itself and `.snapshot-managed`.
Version 1 uses these rules.

- Each entry records the path, type, permission bits, size, and chunk
  count. Directories have zero size. Directories and empty files have no
  chunks. Each chunk record contains its offset, length, and digest.
- Use 16 MiB chunks for the trial. Start at offset zero and cover the file
  in order. Only the final chunk can be shorter. Workers hash chunks in
  parallel. Write records in offset order regardless of completion order.
- The proposed encoding uses unsigned 64-bit big-endian integers, paths
  prefixed by their byte length, and raw SHA-256 digests. Encode a file
  as type 1 and a directory as type 2. Hash the exact inventory bytes in
  record order. A change to the encoding, chunk size, or algorithm requires
  a new format version.

**Digest path.** The seed builds the inventory as it writes the files.
After commit, its cache controller publishes the digest with `Ready`. The
coordinator copies that digest into the receiver's source. The receiver
checks the inventory against its source and each chunk against the inventory.
After commit it reports the same digest. Missing or different digests stop
the node fill. If two seeds disagree, the coordinator stops node fills for
that copy and emits `InventoryMismatch`. New fills use the store.

**Recovery.** After a lost commit reply, the cache controller compares the
inventory with the digest in its source or its previously verified status.
If the reference is lost, a valid managed copy stays `Ready` for local
restores. The controller omits `inventoryDigest`, so the node cannot send.

The coordinator sets `spec.snapshots[].recoveryDigest` from another verified
`Ready` copy of the same content and format, unless verified digests differ.
The controller publishes the digest only if the local inventory matches.
Two unverified copies cannot confirm each other. Without a verified copy,
the next capable node that needs a fill becomes the seed.

### Grant

The coordinator writes a grant on two node cache objects: a source on the
receiver, and a `send` entry on the sender. Both carry the same grant UID.
Illustration I2 shows a grant from sender `node-b` to receiver `node-d`.

```mermaid
sequenceDiagram
    participant Coord as Coordinator
    participant RC as Cache controller (node-d)
    participant RP as PageBroker (node-d)
    participant SC as Cache controller (node-b)
    participant SP as PageBroker (node-b)
    Coord->>RC: 1. Source on node-d: from node-b, grant UID
    Coord->>SC: 2. Send entry on node-b: to node-d, same grant UID
    SC->>SP: 3. Allow node-d to read this copy once
    Note over SC: 3. Report the grant UID in the status
    RC->>SC: 4. Read the node cache object of node-b
    Note over RC: 5. Report the node fill as Started
    RC->>RP: 6. Fill from node-b
    RP->>SP: 6. Connect, authenticate, present the grant UID
    SP->>RP: 7. Inventory, then files
    Note over RC: 8. Report the copy as Ready
    Note over SC: 9. Clear the grant UID in the status
    Note over Coord: 10. Remove the source and the send entry
```

*I2: One node fill.*

The illustration shows the order. These rules explain the steps:

- **Steps 1 and 2:** The coordinator writes the `send` entry only after it
  reads the source back from the API server.
- **Step 3:** The cache controller of the sender first checks that it can
  send the copy. It reads only the node cache object of its own node.
- **Step 4.** The receiver reads the sender's object by name. It retries
  with backoff until it sees the grant UID or the start deadline passes.
  It does not list or watch other nodes' objects.
- **Step 5.** The receiver writes `Pending` and `Started` together before
  it connects. The fill timeout starts here and includes the handshake.
- **Step 7:** The PageBroker of the sender first checks the identity of the
  receiver, the grant UID, and the expiry time. A grant admits one
  connection. [Transfer](#transfer) describes how the files move.
- **Step 9:** The sender clears the grant UID only after PageBroker stopped
  all disk and network work for the grant.
- **Step 10:** The coordinator writes a new grant for the sender only after
  the status of the sender no longer reports the grant UID.

**Time limits.** The coordinator sets `expiresAt` to 120 seconds after it
creates the grant. A running transfer continues past that time. For a
grant created at 10:00:00, each component uses its local clock.

| Component | Deadline | Reason |
| --- | --- | --- |
| Receiver | Start before 10:01:35 | Allow 10 seconds to connect and authenticate, plus 10 seconds of clock difference between nodes. |
| Sender | Admit before 10:01:55 | Its clock can be five seconds behind the operator. |
| Coordinator | Expiry at 10:02:00 | The sender can admit no new connection. |

The receiver starts a ten-second timer when it submits `Started`. It must
confirm the write, connect, and authenticate within that time. Expiry of
this timer after a confirmed start counts as a failed attempt.

**Setup expiry.** If the receiver misses its start deadline, it records
`SetupExpired` with the sender name and grant UID. It uses the resource
version of its cache object to serialize this write with `Started`. On a
conflict or a lost reply, it reads the object again. Only one transition
can win for a grant. The coordinator waits for that report while the
receiver remains capable and the copy stays selected.

### Transfer

PageBroker stages, commits, and aborts a node fill as it does a store fill.
A node fill needs no access to the snapshot store.

1. The sender takes a reader on the directory of the copy, as a restore
   does, before it reads a file.
2. The sender sends the inventory.
3. The receiver checks the inventory:
   - Its digest equals the digest in the grant.
   - Its containers are the containers of the content.
   - Every path stays inside the copy, and no path appears twice.
   - Every entry is a directory or a regular file.
4. The receiver checks chunk boundaries and rejects any gap, overlap, or
   size overflow. It refuses a copy that exceeds the size limit.
5. The sender reads each chunk into a buffer. PageBroker transfers it with
   NIXL over RDMA. The receiver verifies each chunk and writes it at the
   offset in the inventory. The sender cannot choose the destination path.
6. The receiver stages all containers in one directory under `.fill/`. It
   checks that all chunks arrived and each file has the expected size.
   It then writes the verified inventory and `.snapshot-managed`.
7. The cache controller checks the remaining space and the fill timeout,
   and asks PageBroker to commit. PageBroker renames the directory into
   `artifacts/` in one step, under the rules of SNEP-1048.

**Size limit.** Both fill types count the serialized inventory bytes in
addition to the snapshot files. The seed computes the inventory size from
the file list and chunk count before it starts the download. The receiver
uses the verified inventory length. Admission, commit, `status.used`, and
recovery count the same bytes. The empty marker adds no bytes.

**Buffers.** Each PageBroker reserves separate send and receive buffers
from one fixed pool. When all buffers for a direction are busy, work in
that direction waits. PageBroker releases buffers, readers, and files only
after disk, digest, and network work stops, including after cancellation.

**Imported content.** For an imported content, SNEP-1048 names the
directory of the copy by another UID than the content. The grant names the
copy by the UID of the content. The sender and the receiver each find the
directory as SNEP-1048 defines.

### Retries

Store and node fills share the three attempts of SNEP-1048. The retry
delays are one minute after the first failure and five after the second.

| Outcome | Counts | Next source |
| --- | --- | --- |
| `SetupExpired` before `Started` | No | Next sender immediately, or the store if none remains. |
| First counted failure, from a node | Yes | Next sender, or the store if none remains. |
| First counted failure, from the store | Yes | Follow the [seed rules](#choosing-a-source). Store-only nodes retry the store. |
| Second counted failure | Yes | Store. |
| Third counted failure | Yes | None. Report `Failed` with `RetriesExhausted`. |
| Cancellation or size limit refusal | No | As in SNEP-1048. |

For each receiver and copy, the coordinator considers senders in ascending
node-name order. After `SetupExpired` or `Failed`, it considers only names
after the last `nodeFill.senderName`, even after a restart. It waits if
all remaining senders are busy. It never wraps around. A successful fill
or a new selection resets the order.

A lost connection, digest mismatch, or timeout after `Started` counts once.
A full disk and the size limit keep their own reasons. A different sender
cannot resolve either condition.

### Removal

When the coordinator observes that the last policy withdrew a copy, it
stops granting transfers for that copy on the affected node. It removes
the outstanding grant from both objects.

- When the sender observes withdrawal, PageBroker refuses new connections.
  It keeps the directory until all restore and transfer readers finish.
- When the receiver observes withdrawal, it cancels the fill. If commit
  won the race, SNEP-1048 removes the copy. The receiver does not read
  the assignment again before commit.

### Failure and Recovery

The coordinator reads the receiver's persisted `nodeFill` for the content
and grant UID before acting on expiry. It ignores results for older grants.
The receiver updates the phase, copy state, and attempt count together.

| State or event | Action |
| --- | --- |
| No report, grant still valid | After a restart between writes, verify the source and complete the missing `send` entry. |
| No report, grant expired | Do not recreate `send`. Wait for the capable receiver to report `SetupExpired`. |
| `SetupExpired` | Release the grant and follow [Retries](#retries). No attempt started. |
| `Started`, even after expiry | Reserve both slots until the receiver reports an outcome, the fill times out, or a node or selection is lost. Never reinstall a consumed grant. |
| Sender PageBroker restarts | It loses its grants. Before `Started`, let setup expire. After `Started`, the receiver reports the transfer outcome. |
| Sender agent restarts | Ask PageBroker for its grants before reporting that the node can send. |
| Receiver restarts before `Started` | Resume setup or report expiry. No attempt started. |
| Receiver restarts after `Started` or loses a commit reply | Check the disk first. Report a committed copy as `Ready` and `Completed` under [Integrity](#integrity). Only an interrupted, uncommitted attempt counts as a failure. |
| `Completed` or `Failed` | Remove the matching grant. The recorded outcome survives cleanup. |
| Orphan `send` entry | Remove it. The sender revokes access, drains the work, and clears the grant UID. |
| Sender cannot find the copy | Check the disk. Report `Failed` with `Missing` only if the copy is absent. |
| Receiver Node deleted or no longer capable | Revoke the grant. The sender stops the transfer. |

The coordinator reads back each removal before it reuses the slot. It also
waits for the sender to clear the old grant UID. A new selection gets a
new grant UID.

### API

This proposal adds no kind. `SnapshotCachePolicy` does not change. A store
source stays `source: {from: Store}`.

**`SnapshotNodeCache`.** The example shows receiver `node-d` and sender
`node-b` during one node fill. Fields of SNEP-1048 are left out.

```yaml
kind: SnapshotNodeCache
metadata:
  name: node-d
spec:
  snapshots:
    - contentUID: 784a7641-737b-4e07-a687-6b2d12779df2
      source:
        from: Node
        senderName: node-b
        grantUID: 12d2b555-d988-41d3-8eb7-2289ed22104f
        expiresAt: "2026-12-20T10:02:00Z"
        inventoryDigest: "sha256:9f2c...e1a0"
status:
  snapshots:
    - contentUID: 784a7641-737b-4e07-a687-6b2d12779df2
      state: Pending
      nodeFill:
        senderName: node-b
        grantUID: 12d2b555-d988-41d3-8eb7-2289ed22104f
        phase: Started
---
kind: SnapshotNodeCache
metadata:
  name: node-b
spec:
  send:
    receiverName: node-d
    contentUID: 784a7641-737b-4e07-a687-6b2d12779df2
    grantUID: 12d2b555-d988-41d3-8eb7-2289ed22104f
    expiresAt: "2026-12-20T10:02:00Z"
status:
  sender:
    ready: true
    endpoint: 10.0.3.12:7000
    version: 1
    grantUID: 12d2b555-d988-41d3-8eb7-2289ed22104f
  snapshots:
    - contentUID: 784a7641-737b-4e07-a687-6b2d12779df2
      state: Ready
      inventoryDigest: "sha256:9f2c...e1a0"
```

The coordinator writes `spec`. The cache controller of the node writes
`status`.

| Field | Type | Meaning |
| --- | --- | --- |
| `spec.snapshots[].source.from` | enum | Gains the value `Node`. |
| `spec.snapshots[].source.senderName` | string | Name of the sender Node. Required with `Node`, not allowed with `Store`. The same rule applies to the next three fields. |
| `spec.snapshots[].source.grantUID` | string | Identifies the grant. Each grant has a new one. |
| `spec.snapshots[].source.expiresAt` | time | The time at which the grant expires. |
| `spec.snapshots[].source.inventoryDigest` | string | Expected inventory digest for this node fill. |
| `spec.snapshots[].recoveryDigest` | string, optional | Reference for a `Ready` copy without a verified digest. Never set with a source. Clear on confirmation, loss of the reference, or withdrawal. |
| `spec.send` | object, optional | The one grant for which this node is the sender. |
| `spec.send.receiverName` | string, required | Name of the receiver Node. It cannot be the node itself. |
| `spec.send.contentUID` | string, required | The copy to send. |
| `spec.send.grantUID`, `.expiresAt` | string, time, required | The same values as in the source on the receiver. |
| `status.sender.ready` | boolean | PageBroker is listening on a node that meets the device and clock requirements. |
| `status.sender.message` | string, at most 256 characters | Why the node cannot send. |
| `status.sender.endpoint` | string | Address and port of the PageBroker listener. |
| `status.sender.version` | integer | Version of the protocol between PageBrokers and of the inventory format. |
| `status.sender.grantUID` | string | The grant that PageBroker currently allows. Empty when there is none. |
| `status.snapshots[].inventoryDigest` | string, optional | Verified digest of a `Ready` copy. Without it the node cannot send this copy. |
| `status.snapshots[].nodeFill` | object | The current or last node fill of this copy. |
| `status.snapshots[].nodeFill.senderName`, `.grantUID` | string | The sender and the grant. |
| `status.snapshots[].nodeFill.phase` | enum | `Started`, `SetupExpired`, `Failed`, or `Completed`. |

The receiver keeps `nodeFill` through grant removal until it records a new
start or expiry, or selection resets. `Completed` identifies the sender of
a committed node fill. After status loss, the original source is unknown.

An object without the new fields is valid and behaves as in SNEP-1048.

**Helm values.** The values of SNEP-1048 do not change.

| Value | Type | Default | Meaning |
| --- | --- | --- | --- |
| `storage.nodeCache.copyBetweenNodes.enabled` | boolean | `false` | Turns node fills on. Requires `storage.nodeCache.maxSize`. |
| `storage.nodeCache.copyBetweenNodes.devices` | list of string | none | The RDMA network cards that PageBroker may use, such as `mlx5_1`. One list for the installation. Required when enabled. |
| `storage.nodeCache.copyBetweenNodes.port` | integer | none | The port of the PageBroker listener. Required when enabled. |

The agent Pod uses the network of the host, so the port is a port of the
node. Choose a port that is free on every node. PageBroker listens on the
IP address of the node.

A node that does not have every listed card is a store-only node. The time
limits, the buffer sizes, and the Lease interval are fixed.

**Permissions.** The chart gives the agent access to create, read, and
update Leases in the namespace of the installation. It gives the operator
access to read and delete them. The agent already has read access to node
cache objects.

### Upgrade and Rollback

**Upgrade.**

1. Install the new version of the kinds. The new fields are optional.
2. Upgrade the agents and the operator with the feature off.
3. Turn the feature on. The coordinator grants a node fill only between two
   nodes that report the same `status.sender.version`.

Existing copies stay valid. Snapshot does not fill them again.

**Turning the feature off.**

1. The coordinator writes no new grant, and removes the grants that did not
   start.
2. A node fill that runs can finish.
3. PageBroker closes its listener, and the operator deletes the Leases.

The copies stay. Later fills are store fills.

**Rollback.** An older agent can remove a tracked `Ready` copy. During
recovery of a withdrawn, interrupted fill, it expects only the marker and
`containers/`. An inventory can block cleanup in that case.

Before any PageBroker writes an inventory, upgrade removal and recovery
on every node to accept that optional file. Before rollback, turn off node
fills. Wait for fills and removals to finish, and check that each retained
copy with an inventory has a `Ready` entry. Resolve interrupted fills
with the newer agent before downgrading.

### Security

- **What moves:** Snapshot files contain process memory. A node fill moves
  them between two nodes of one installation.
- **Authorization.** Only the coordinator writes grants. It grants a
  transfer only while policies select the copy on both nodes.
- **Authentication:** The two PageBrokers authenticate each other before
  the sender sends an inventory or a file. The sender compares the
  authenticated identity of the receiver with the grant.
- **Grant UID:** The grant UID is not a secret, because every agent can
  read node cache objects. It connects the two writes and the reports. It
  does not prove an identity.
- **Node with a reused name:** The identity must show that a new Node is
  not an old Node with the same name. If the chosen method cannot show
  this, the grant must also carry the UID of the Node.
- **Withdrawal.** Until the sender observes revocation, it can still
  admit a connection under the old grant. This window ends at admission
  cutoff, at most two minutes after grant creation. An admitted transfer
  can finish later. [Removal](#removal) covers a late commit.
- **Listener:** PageBroker opens a network listener for the first time. The
  listener serves only the protocol between PageBrokers. The existing
  control interface of PageBroker stays local to the Pod.
- **Paths:** A request names a copy by UID and never by path. The receiver
  rejects paths that leave the copy, symbolic links, and special files.
- **Data on the network:** TLS on the connection protects the handshake. It
  does not protect the files that move over RDMA.
- **Buffers:** The sender gives the receiver access to its transfer buffers
  only. It removes this access when the node fill ends.
- **What the digest proves:** The expected digest passes through node cache
  objects, and an agent can write the status of every node cache object.
  SNEP-1048 accepts this. The digest therefore detects damaged files. It
  does not protect against a hostile agent or a hostile seed.
- **Kubernetes objects:** Snapshot writes no buffer address, credential, or
  file content to an object, an event, or a log.

### Performance and Scalability

**Network.** Two nodes with InfiniBand copied 515 GB between memory buffers
with NIXL. The table shows the range of two runs.

| Use of the network card | Throughput of each Pod |
| --- | --- |
| One Pod | 48.3–48.4 GB/s |
| Two Pods on one card | 24.2–25.4 GB/s |
| Two Pods on separate cards | 47.9–48.2 GB/s |

These runs measured memory transfers only. They exclude disk access,
digest checks, and commit time.

**Disk to disk.** Each run uses the same snapshot on the same two nodes,
and is timed from the request to the commit. These runs are not done yet
([Open Decisions](#open-decisions)).

| Run | Time | GB/s | CPU cores | Peak memory |
| --- | --- | --- | --- | --- |
| Store fill | | | | |
| Store fill with inventory | | | | |
| Node fill, sizes only | | | | |
| Node fill, digest on one worker | | | | |
| Node fill, digest on several workers | | | | |

**API load.** An idle capable node renews one Lease per minute. A normal
transfer needs four coordinator writes to create and remove the two grant
entries. The sender writes status twice to report and clear the UID. The
receiver reads the sender by name and reports `Started` and completion.
Retries, recovery, and the SNEP-1048 fill heartbeat add traffic.

### Monitoring

The node cache object shows each copy, its source, and its last node fill
([API](#api)). `status.sender` shows whether a node can send, and why not.

Events are on the node cache object of the node, as in SNEP-1048:

| Reason | Type | From | When |
| --- | --- | --- | --- |
| `CopyReady` | Normal | Cache controller | As in SNEP-1048. The message now names the source: the store or a node. |
| `CopyFailed` | Warning | Cache controller | As in SNEP-1048. The message now names the source and the next source. |
| `CopyWaiting` | Normal | Coordinator | A copy waits for a sender or for a store slot. The coordinator emits it when the cause changes. |
| `SenderUnavailable` | Warning | Cache controller | PageBroker did not find a configured card or could not open the listener. |
| `InventoryMismatch` | Warning | Coordinator | Two nodes report different inventory digests for one copy. |

`RestoreSourceSelected` does not change. It describes the restore, not the
fill. This proposal adds no metric.

To find why a node fills from the store, read `status.sender` of the node.
Then read the `CopyWaiting` and `CopyFailed` events of its node cache
object.

### Dependencies

- [SNEP-1048](../1048-node-cache-preheat/README.md): the policy, the node
  cache object, the fill, and the removal.
- [SNEP-740](../740-shared-snapshot/README.md): only for an imported
  content.
- NIXL with its UCX plugin and the RDMA libraries in the PageBroker image.
  The image builds only the POSIX plugin today.
- An InfiniBand network between the capable nodes.
- Synchronized clocks on the nodes and the operator.

The Prerequisites page gets the minimum versions with the implementation.

### Test Plan

**Unit.**

- **Operator.** Restart between grant writes, before and after expiry.
  Repair only a valid pair. After successive setup expiries and restarts,
  try each remaining sender in order, then the store. Charge no attempts.
- **Agent.** Race expiry against start and lose the status reply. Exactly
  one transition persists. Interrupt a fill before start, after start, and
  after commit. Only the uncommitted start consumes an attempt.
- **PageBroker.** Vary worker count and chunk completion order. Two seeds
  produce identical inventories for empty files and partial final chunks.
  Reject a missing, overlapping, or changed chunk. Check buffer and reader
  release on cancellation.
- **Size limit.** Accept an exact fit including the inventory. Reject one
  byte over the limit. Restart and check that `status.used` is unchanged.

**End to end,** on capable nodes, for a PVC store and for an S3 store:

- **Four nodes:** one store fill and three node fills. One sender is a node
  that got its copy from a node fill. A restore works on each node.
- **Store-only node with one store slot:** the seed takes the first free
  slot. A running fill finishes.
- **Slow seed:** no second store fill starts while the seed reports status.
- **Failed seed:** another node becomes the seed. Node fills continue while
  all store slots are in use.
- **Unreachable sender.** The handshake times out. Try a second sender,
  then the store. The three attempts share one retry budget.
- **Operator restart during a node fill.** A matching `Started` keeps both
  slots reserved past expiry. A second fill cannot start.
- **Clocks.** Test opposite five-second offsets and delayed Lease delivery.
  Allow the full handshake window. Refuse late admission. A running fill
  continues. Exclude a node whose clock bound is unknown.
- **Withdrawal.** Delay the notification. Refuse new connections once the
  sender observes it. Drain readers and remove a late commit.
- **Status loss.** Delete both cache objects. Local restores still work.
  Select a third node to seed the snapshot. Only recovered copies whose
  inventories match the new seed can send.
- **Changed file with the same size:** the receiver does not commit.
- **Changed inventory on the second sender:** the receiver refuses it,
  because the digest in the grant is the digest of the seed.
- **Wrong receiver, or a grant used twice:** the sender sends nothing.
- **Mixed versions and rollback.** Recover an interrupted withdrawal before
  downgrade. Verify that the older agent can remove a tracked `Ready` copy.
  With the feature off, the listener stays closed. Store fills and restores
  still work, including restores from copies without inventories.
- **Send, receive, and restore at once on one node:** memory stays within
  the buffer limit. The test records the effect on the restore time.

### Graduation Criteria

- **Alpha:** The feature is off by default. The disk measurements are in
  this proposal. Security reviewers approved the authentication method and
  the networks that may carry snapshot data.
- **Beta:** The end-to-end scenarios pass for both store types. The effect
  of a node fill on restores and on workloads of the same node is
  documented.
- **GA:** Field evidence shows that the documented limits hold.

## Open Decisions

Each item gives the recommended choice and who confirms it.

- **Disk measurements:** The disk-to-disk runs in
  [Performance and Scalability](#performance-and-scalability) are not done.
  They decide the buffer size and the number of digest workers. The trial
  buffer size is four buffers of 16 MiB for each direction.
- **Digest or sizes only:** Recommended: the digest design in
  [Integrity](#integrity), if the measurements show an acceptable cost.
  [Alternatives](#alternatives) describes the other option. PageBroker
  maintainers confirm.
- **Digest algorithm:** Recommended: SHA-256. A faster checksum is also
  acceptable, because the digest only detects damage
  ([Security](#security)). PageBroker maintainers confirm.
- **Authentication between PageBrokers:** Recommended: mutual TLS, with one
  certificate for each node that names the Node. Who issues and rotates the
  certificates is open. Security reviewers confirm.
- **Network for process memory:** Which networks may carry unencrypted
  snapshot data. Security reviewers confirm.
- **Device access:** Recommended: no RDMA resource request on the agent Pod,
  because PageBroker is privileged and on the host network. A test on a
  real cluster must confirm this. Chart owners confirm.
- **Names:** `copyBetweenNodes` and the fields in [API](#api). Chart and API
  owners confirm.
- **Time limits:** The grant, connection, clock, and Lease times are trial
  values. Reviewers confirm after the measurements.

## Alternatives

- **Sizes only, no digest.** The receiver checks the file list and the
  sizes, as a store fill does. The copy needs no inventory file and the API
  needs no digest fields. A changed file with the same size then reaches
  every later node. Use this option if the digest costs too much.
- **Store after the first failed node fill.** This is simpler than a second
  sender. It reads the store while other nodes hold the copy.
- **The sender reads the grant from the object of the receiver.** The
  coordinator then writes once, not twice. But the sender must read the
  object of another node for each connection, or PageBroker must call the
  agent. With a `send` entry, each cache controller reads grants from its
  own object.
- **A second seed after a fixed time.** This limits the wait for a slow
  seed. It also starts a second download for every fill that takes longer
  than that time.
- **Status writes to show that a node is alive.** Each idle node would
  write its full status every minute. A Lease is one small object.
