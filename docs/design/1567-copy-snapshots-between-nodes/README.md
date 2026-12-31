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
  - [Limitations, Risks, and Mitigations](#limitations-risks-and-mitigations)
- [Design Details](#design-details)
  - [Changes by Component](#changes-by-component)
  - [Choosing a Source](#choosing-a-source)
  - [Transfer](#transfer)
  - [Failure and Recovery](#failure-and-recovery)
  - [API](#api)
    - [Example Grant](#example-grant)
    - [Spec](#spec)
    - [Status](#status)
    - [PageBroker Requests](#pagebroker-requests)
  - [Configuration](#configuration)
  - [Upgrade and Rollback](#upgrade-and-rollback)
  - [Security](#security)
  - [Performance and Scalability](#performance-and-scalability)
  - [Monitoring](#monitoring)
  - [Dependencies](#dependencies)
  - [Test Plan](#test-plan)
  - [Graduation Criteria](#graduation-criteria)
<!-- /toc -->

## Summary

Nodes with InfiniBand can share one download from the snapshot store.
Each node can fill its cache from another node that already holds the
snapshot. This also works for nodes selected later. The feature is off by
default.

## Motivation

With [SNEP-1048](https://github.com/ai-dynamo/snapshot/pull/1458), a policy
that selects ten nodes for one snapshot can cause ten downloads. The store
limit protects the store, but the other nodes wait. Many GPU nodes share
an InfiniBand network that can carry these copies.

### Goals

- Download once when healthy nodes can exchange a copy.
- Let each new receiver send the copy as soon as it is ready.
- After a failed node transfer, try another available sender, then the store.
- Keep nodes without InfiniBand on the store.

### Non-Goals

- Networks other than InfiniBand, including AWS EFA.
- Choosing a sender by network topology.
- Copies between clusters or between Snapshot installations.
- Changes to policies, the size limit, removal, or restore.
- Verification of file contents. A fill checks file sizes, as in SNEP-1048.

## Proposal

The administrator enables copying between nodes in the Helm chart. Existing
cache policies still select the copies. The coordinator chooses a source
for each fill. A **sender** serves a selected `Ready` copy. A **receiver**
fills its cache from the sender.

For example, a policy selects four nodes with InfiniBand for one snapshot.

1. No node holds the copy. The coordinator tells `node-a` to fill from the
   store.
2. When `node-a` reports `Ready`, the coordinator tells `node-b` to fill
   from `node-a`.
3. When `node-b` reports `Ready`, both nodes can send. In the same round,
   `node-a` sends to `node-c` and `node-b` sends to `node-d`.

```mermaid
flowchart LR
    Store[(Snapshot store)] -->|1. Store fill| A[node-a]
    A -->|2. Node fill| B[node-b]
    A -->|3. Node fill| C[node-c]
    B -->|3. Node fill| D[node-d]
```

A node selected later can use any available sender. A restore never waits
for a fill. It uses a selected, matching `Ready` copy or reads the store.

### Limitations, Risks, and Mitigations

- A slow first download delays the other nodes. The Phase 1 fill timeout
  bounds each attempt. Failures can cause extra store downloads.
- A reported address can be stale or unreachable. Connection attempts
  have a deadline. The receiver can then try another source.
- A damaged file of the expected size can spread to other nodes. This
  proposal accepts that risk. Phase 1 also checks size alone.
- The transfer carries unencrypted process memory. Enable the feature
  only on a network approved for that data.
- A workload and a transfer can share bandwidth on the same card. Use a
  separate card where possible. See
  [Performance and Scalability](#performance-and-scalability).

## Design Details

### Changes by Component

- PageBroker opens the listener and transfers files. Both sources use the
  Phase 1 staging, capacity, publication, and cleanup operations.
- The cache controller in each agent reports listener availability. It
  reads grants from its own `SnapshotNodeCache` and runs them through
  PageBroker.
- The coordinator in the operator selects a source and records permission
  to send. It reconstructs decisions from the node cache objects after a
  restart.

### Choosing a Source

When node transfers are enabled, PageBroker checks device access and opens a
listener. At startup, the agent publishes the listener address in
`status.sender.address` on its node's `SnapshotNodeCache`. The agent updates
the report when availability changes. If the listener fails, the agent clears
the address and reports the reason. A node needs no incoming grant to
report its listener or serve a selected `Ready` copy with send permission.

The operator chooses a source for each fill. For a new `SnapshotNodeCache`,
it waits up to five minutes from `metadata.creationTimestamp` for the agent's
first report. If the agent reports no address or the wait expires, the node
uses the store. A later report applies to future fills.

The operator checks the [Phase 1 fill queue][fill-queue] at startup, when
relevant objects change, and once a minute. For retries, it follows the
[retry rules](#failure-and-recovery). For an initial fill, it chooses the
source as follows.

1. If the receiver has no listener address, use the store.
2. Otherwise, look for another node with a ready copy. Both nodes must
   report `Ready=True` and a listener address. The sender must have the
   content selected and a `Ready` cache entry with the requested artifact UID.
3. If a matching sender is free, use it. If all matching senders are busy,
   wait for one.
4. If there is no matching sender, check whether another node with a listener
   already has permission to download this content. If so, wait for its result.
   Otherwise, grant one store download through the fill queue.

Every store grant, including a retry, counts toward `maxStoreFills` across all
stores. The operator counts each grant before considering the next node,
even before the receiver reports `Filling`. If a store grant write times out,
the operator reads the node's cache object before granting another download.
Kubernetes may still apply the first grant after that read. Both nodes may
then download the same snapshot. Once the operator sees that all store slots
are in use, it waits for a slot to open. Node transfers can still start.

For a node transfer, the operator first writes the destination node in
`spec.send` on the sender's `SnapshotNodeCache`. Once that write succeeds, it
writes the sender's node name and listener address in `spec.source` on the
receiver's `SnapshotNodeCache`. Both entries identify the same content and
carry the same fresh grant UID.

Each agent reads its own node's assignment. The sender's agent tells its
PageBroker which receiver may read the copy. The receiver's agent gives its
PageBroker the sender's address so it can connect and fetch the files.

[fill-queue]: https://github.com/ai-dynamo/snapshot/blob/82c7fd991/docs/design/1048-node-cache-preheat/README.md#fill-queue

### Transfer

With a fresh Store or Node grant, the receiver checks an unreported
destination as in Phase 1. A grant change alone does not invalidate the
local check. If the managed copy matches, the receiver records `Ready`,
its size and the artifact UID without a transfer. It records
`lastGrantUID` in the same write only if a fresh grant names this copy.

An inconclusive check leaves the grant unused. Before a transfer, the
receiver accounts for other selected copies without status rows as in
Phase 1. The transfer requires a current grant.

The coordinator authorizes `node-b` to send the copy, then assigns
`node-b` as the source for `node-d`.

```mermaid
sequenceDiagram
    participant S as node-b agent
    participant B as node-b PageBroker
    participant P as node-d PageBroker
    participant R as node-d agent
    S->>B: Allow node-d to read the copy
    R->>P: Fetch the copy from node-b
    P->>B: Connect and check the grant
    B-->>P: Send the file list and files
    P-->>R: Report staged size
    R->>P: Commit the copy
    P-->>R: Confirm publication
```

1. **Allow the read.** The `node-b` agent checks that the copy is still
   selected and marked `Ready`. It tells PageBroker to allow the read.
   If the agent sends the grant again, the same PageBroker process does
   not start a second transfer.
2. **Start the fill.** The `node-d` agent writes `Filling`, `lastGrantUID`,
   and the artifact UID together, using the object version that granted the
   fill. It starts the copy once the write succeeds and the grant still
   matches. This path needs no store access, credentials, or synchronization.
3. **Connect.** PageBroker on `node-d` connects to the address in
   `spec.source`. The grant on `node-b` may still be arriving. Connection
   and setup have one minute within the Phase 1 fill timeout. The PageBrokers
   check the grant before sharing file names, buffers, or data.
4. **List the files.** Both PageBrokers use `spec.snapshots[].contentUID`
   to locate the copy. Before looking up the directory, PageBroker on `node-b`
   takes a read lease. It lists each requested container's files, sizes, and
   modes. For imports, the manifest's `artifactUID` identifies the original
   source.
5. **Check space.** PageBroker on `node-d` checks the file list against the
   expected containers. The copy must fit both the remaining cache budget
   and the free disk space after the filesystem reserve. PageBroker uses the
   configured preallocation setting.
6. **Copy the files.** NIXL transfers the files over InfiniBand. PageBroker
   on `node-d` stages all containers in `.fill/<uid>.<transaction-id>`.
   It checks that every file is present with the expected size and mode,
   then writes the Phase 1 ownership marker.
7. **Publish the copy.** The `node-d` agent checks the deadline, remaining
   byte allowance, and whether it has seen a grant withdrawal. On Commit,
   PageBroker publishes the copy with one rename. The agent records `Ready`,
   the artifact UID, and the size together. It ignores replies for older grants.

The coordinator checks the current selection and object version on each grant
write. Either grant entry reserves the sender. A node can send one copy
while it receives another.

At the end of the attempt, the operator clears the receiver's source before
releasing the sender. It waits for any `Filling` entry to settle before
assigning the receiver another source.

PageBroker bounds total buffer memory across concurrent sends and receives.
Each direction must be able to make progress. On completion or cancellation,
drain disk and network work before releasing buffers, file handles, and the
read lease. Removal waits for the lease, as it does for a restore.

### Failure and Recovery

Node and store fills share one attempt count and follow the
[Phase 1 retry rules][phase-1-retries]. If the first attempt fails during a node
transfer, the coordinator tries another eligible sender after the retry delay. If none
is free, it queues a store fill. If the first attempt used the store, the
retry also uses the store. After a second failure from either source, the
final attempt uses the store.

- **Coordinator restarts or misses a write reply.** It reads both node cache
  objects and checks the grant UID, node names, and content. It clears an
  unmatched send permission or withdraws a receive grant with no matching
  permission. It waits for active work to finish before assigning another
  source. A late result cannot clear a newer grant.
- **Sender restarts.** If the connection breaks after copying starts, the
  receiver fails the attempt. After restart, the sender's PageBroker can
  accept the grant again if its agent confirms the grant is still current.
  Only one transfer can run under that grant at a time.
- **Receiver restarts or loses contact.** After a restart or a lost Commit
  reply, the receiver follows [Phase 1 recovery][phase-1-recovery]. The
  [Phase 1 heartbeat rules][fill-queue] apply to the receiver's grant.
  During a node transfer, the receiver sends heartbeats independently of
  store access. An idle sender sends none.
- **Either node loses its selection.** The coordinator revokes the grant on
  both nodes. The sender stops accepting connections and drains active work.
  The receiver cancels an unfinished copy when it sees the withdrawal. If it
  already published the copy and its own selection remains, it keeps the copy
  and reports `Ready`. If its selection ended, it follows Phase 1 removal.

[phase-1-retries]: https://github.com/ai-dynamo/snapshot/blob/82c7fd9911631ad65ae61e843cfca332a05f56e1/docs/design/1048-node-cache-preheat/README.md#fill
[phase-1-recovery]: https://github.com/ai-dynamo/snapshot/blob/82c7fd9911631ad65ae61e843cfca332a05f56e1/docs/design/1048-node-cache-preheat/README.md#failure-and-recovery

### API

The proposal extends the Phase 1 `SnapshotNodeCache` resource in
`nvidia.com/v1alpha1`. The resource is cluster-scoped. Its name is the Node
name. The coordinator writes `spec`. Each cache controller writes its own
`status`. Neither agent needs to read the other node's cache object.
`SnapshotCachePolicy` and the workload API stay unchanged.

#### Example Grant

The first attempt on `node-d` failed while reading from `node-a`. One
minute later, the coordinator chose `node-b`. The two objects below show
the new grant before `node-d` starts the retry. The policy selects the
same imported content on both nodes. Its content UID names the local directory.
Its artifact UID identifies the original checkpoint.

```yaml
apiVersion: nvidia.com/v1alpha1
kind: SnapshotNodeCache
metadata:
  name: node-d
spec:
  snapshots:
    - namespace: team-a
      name: llm-large
      contentName: snapcontent-3c9e2b74
      contentUID: 3c9e2b74-1d5a-4f0e-9b68-2a7c4e1f8d03
      artifactUID: f4737221-8360-4524-aa7f-e85ebdb63c10
      policies: [gpu-pool-a]
  source:
    contentUID: 3c9e2b74-1d5a-4f0e-9b68-2a7c4e1f8d03
    from: Node
    node: node-b
    address: 10.0.3.12:7000
    grantUID: 4d9d7399-6eb9-476b-8eaf-39f03f269a15
    grantedAt: "2026-12-20T10:01:00Z"
status:
  lastGrantUID: 8f4ef5ab-46cf-45ce-8fa0-532b4cc32aa1
  updatedAt: "2026-12-20T10:00:00Z"
  used: "0"
  maxSize: 300Gi
  sender:
    address: 10.0.3.14:7000
  snapshots:
    - namespace: team-a
      name: llm-large
      contentUID: 3c9e2b74-1d5a-4f0e-9b68-2a7c4e1f8d03
      state: Pending
      lastTransitionTime: "2026-12-20T10:00:00Z"
      attempts: 1
      lastFailureTime: "2026-12-20T10:00:00Z"
      lastFailedSender: node-a
---
apiVersion: nvidia.com/v1alpha1
kind: SnapshotNodeCache
metadata:
  name: node-b
spec:
  snapshots:
    - namespace: team-a
      name: llm-large
      contentName: snapcontent-3c9e2b74
      contentUID: 3c9e2b74-1d5a-4f0e-9b68-2a7c4e1f8d03
      artifactUID: f4737221-8360-4524-aa7f-e85ebdb63c10
      policies: [gpu-pool-a]
  send:
    contentUID: 3c9e2b74-1d5a-4f0e-9b68-2a7c4e1f8d03
    node: node-d
    grantUID: 4d9d7399-6eb9-476b-8eaf-39f03f269a15
status:
  updatedAt: "2026-12-20T09:58:00Z"
  used: 157Gi
  maxSize: 300Gi
  sender:
    address: 10.0.3.12:7000
  snapshots:
    - namespace: team-a
      name: llm-large
      contentUID: 3c9e2b74-1d5a-4f0e-9b68-2a7c4e1f8d03
      artifactUID: f4737221-8360-4524-aa7f-e85ebdb63c10
      state: Ready
      lastTransitionTime: "2026-12-20T09:58:00Z"
      size: 157Gi
```

#### Spec

The existing `spec.snapshots` list selects copies. The optional
`spec.source` grants one incoming fill. The optional `spec.send` grants
one outgoing transfer. Both can exist on the same node at the same time.

| Field | Type | Required when | Meaning |
| --- | --- | --- | --- |
| `spec.source.contentUID` | string | Source present | A selected content UID. |
| `spec.source.from` | enum | Source present | `Store` or `Node`. |
| `spec.source.grantedAt` | timestamp | Node source | Time of the grant. Remains optional for a Store source. |
| `spec.source.node` | string | Node source | Sender's Node name. |
| `spec.source.address` | string | Node source | Sender's listener address and port at grant time. |
| `spec.source.grantUID` | string | Each new Store or Node source | Fresh UUID for each attempt. |
| `spec.send.contentUID` | string | Send permission present | A selected content UID on the sender. |
| `spec.send.node` | string | Send permission present | Receiver's Node name. |
| `spec.send.grantUID` | string | Send permission present | Same UUID as the receiver's `spec.source.grantUID`. |

The API rejects an unlisted content UID, an incomplete grant, or a peer
that names the local node. A Store source forbids `node` and `address`.
Both sources use the Phase 1 grant UID rules. If `node-b`
fails at 10:02 UTC, `node-d` can retry at 10:07 UTC. When a store slot
opens, the coordinator replaces the source on `node-d` with this entry.

```yaml
spec:
  source:
    contentUID: 3c9e2b74-1d5a-4f0e-9b68-2a7c4e1f8d03
    from: Store
    grantUID: 8f4ef5ab-46cf-45ce-8fa0-532b4cc32aa2
    grantedAt: "2026-12-20T10:07:00Z"
```

The coordinator checks that each grant names the other node. The grant
UID, content UID, and selected artifact UID must match across both objects.
The coordinator copies the sender's reported address into the node source.

#### Status

| Field | Type | Meaning |
| --- | --- | --- |
| `status.lastGrantUID` | optional string | UID of the last incoming grant the receiver claimed or settled, including a Store grant. |
| `status.sender` | optional object | Listener report. While enabled, absence means the controller has yet to report. |
| `status.sender.address` | optional string | Listener address and port. An absent or empty address in a report means the node uses the store. |
| `status.sender.message` | optional string | Reason the listener is unavailable, such as a missing card or a port in use. |
| `status.snapshots[].lastFailedSender` | optional string | Node name to skip when choosing a sender for the retry. Write it with the state, `attempts`, and `lastFailureTime`. |

Clear `lastFailedSender` after a store failure, a successful fill, a terminal
failure, or removal of the status row. Cancellation preserves retry history.

Use the Phase 1 limit of 36 bytes for content UIDs. Limit node names to
253 bytes, grant UIDs to 36 bytes, and addresses and sender messages to
256 bytes each. Share the Phase 1 per-row budget of 256 JSON-encoded
bytes between `lastFailedSender` and `message`. Shorten the diagnostic
first. Always retain the full sender name.

#### PageBroker Requests

The sender agent installs or revokes a permission by grant UID over its
local PageBroker socket. Installation supplies the receiver node name,
content UID, and resolved artifact UID. Revoking an old grant cannot
cancel a newer transfer.

Extend the Phase 1 `FillNodeCacheRequest` with a choice of source. A Store
fill keeps its existing container publications. A node fill supplies the
sender, address, grant UID, content UID, and expected container names.
Reject requests with both sources or neither. Both use the local
content UID as the destination, with the existing free-byte allowance
and transaction timeout. Keep the
`NodeCacheFillStaged` size reply, Commit, and Abort unchanged.

### Configuration

| Helm value | Type | Default | Meaning |
| --- | --- | --- | --- |
| `storage.nodeCache.copyBetweenNodes.enabled` | boolean | `false` | Requires an enabled node cache with a positive size limit. |
| `storage.nodeCache.copyBetweenNodes.port` | integer, 1 to 65535 | Unset | Required when enabled. The agent Pod uses the host network. Choose a free port on participating nodes. |
| `storage.nodeCache.copyBetweenNodes.devices` | list of strings | Unset | Optional list of allowed InfiniBand cards, such as `mlx5_1`. The same list applies to all nodes. |

When the list is empty, PageBroker allows automatic selection among usable
InfiniBand cards. If no allowed card is available, the node uses the store.
A listener failure leaves local restores and store fills available.

### Upgrade and Rollback

1. Install the extended CRD. Upgrade the operator, agents, and PageBrokers
   with the feature off. Then enable it. Existing nodes can serve their
   managed copies. Until their agents report listener addresses, these nodes
   can receive store grants. Several may download the same snapshot.
2. If peers cannot agree on the transfer protocol, fail the attempt before
   exchanging files. Apply the normal retry rules.
3. To disable the feature, stop new node grants and withdraw existing pairs.
   Cancel and drain active transfers, close listeners, and clear listener
   reports. Continue eligible fills through the store queue.
4. Before rollback, confirm that no node grants or transfers remain. The
   disk format stays unchanged. Older brokers can use the existing copies.

### Security

- Enable node transfers only where access to the PageBroker listener and
  transfer network is limited to trusted peers. PageBroker trusts the node
  name each peer reports.
- The listener serves only the transfer protocol. Before sharing file names,
  buffers, or data, the sender checks the receiver name, content UID, and
  grant UID against its active grant. The receiver checks the sender name
  against its source.
- The sender resolves the requested content locally. The receiver chooses
  destination paths. Reject duplicate or unexpected entries, links, special
  files, and paths outside the copy. Bound file counts, path lengths, and
  total metadata before allocation. Check size arithmetic for overflow.
- Restrict remote access to the authorized buffers. Revoke access before
  reusing them. Keep credentials and buffer addresses out of Kubernetes
  objects, events, and logs. Only PageBroker writes the cache.
- Before alpha, obtain security approval for trusting peers on the transfer
  network and sending unencrypted process memory over it.

### Performance and Scalability

Two nodes with InfiniBand copied 515 GB between memory buffers with NIXL.
The table shows the range of two runs.

| Use of the network card | Throughput of each Pod |
| --- | --- |
| One Pod | 48.3–48.4 GB/s |
| Two Pods on one card | 24.2–25.4 GB/s |
| Two Pods on separate cards | 47.9–48.2 GB/s |

These runs exclude disk access and Commit. The [Test Plan](#test-plan)
covers disk-to-disk transfers.

The number of senders can double each round. A successful node fill adds
two coordinator writes to the Phase 1 flow to set and clear `spec.send`.

### Monitoring

- `spec.source` names the source. `spec.send` names the receiver. The
  matching grant UID identifies the transfer.
- `status.sender` reports listener availability. It cannot confirm network
  connectivity. The receiver's copy row records attempts and the last
  failed sender during retries.
- The cache controller emits Phase 1 events on its node cache object.
  Include the sender in `CopyReady` and `CopyFailed` when known. Report
  connection failures and grant mismatches without exposing credentials.

### Dependencies

- [SNEP-1048](https://github.com/ai-dynamo/snapshot/pull/1458) supplies the
  node cache objects, fill queue, and managed copy lifecycle.
- The PageBroker image currently builds NIXL with the POSIX plugin only.
  Add the UCX plugin and its runtime dependencies, including the RDMA
  libraries. Keep POSIX support for local storage.
- Participating nodes need InfiniBand connectivity, device access from
  PageBroker, and a transfer network restricted to trusted peers.

### Test Plan

**Unit.** Operator tests check that one store grant starts the first copy
and that node transfers can start while store slots are full. After a lost
write reply or restart, the operator keeps matching grants and clears stale
permissions. The API-server test checks that a full node cache object with
both grants fits the size limit.

Agent and PageBroker tests reject requests with the wrong receiver name,
content UID, or grant UID. They also reject unsafe file lists. On restart
or withdrawal, active reads finish before cleanup. If only the sender loses
its selection at Commit, the receiver keeps its published copy as `Ready`.
A node that sends and receives at the same time stays within one buffer limit.

**End to end.** Run these scenarios with both PVC and S3 stores.

- Fill four nodes, then add a fifth. Check that the store serves one download
  and that each node restores from its local copy.
- Stop a sender. Check that the receiver tries another eligible sender or
  uses the store when none is free.
- A node with an unavailable listener can still fill from the store and
  restore locally. Disabling node transfers during a copy clears both grants.
- Measure disk-to-disk fill time from a node and from the store. Repeat with
  a concurrent restore and record its latency.

### Graduation Criteria

- **Alpha** requires security approval, passing transfer and fallback tests,
  API-server size validation, and published disk-to-disk measurements.
  The feature stays off by default.
- **Beta** requires recovery, upgrade, disable, and rollback tests on both
  store types. Document the measured effect on concurrent restores.
- **GA** requires sustained operation at the documented concurrency and
  capacity limits without leaked grants, buffers, or read leases.
