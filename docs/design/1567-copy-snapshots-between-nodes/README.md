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
- [Open Questions](#open-questions)
- [Alternatives](#alternatives)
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
stores. When the limit is reached, store downloads wait. Node transfers can
still start.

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
    participant S as Sender agent
    participant B as Sender PageBroker
    participant P as Receiver PageBroker
    participant R as Receiver agent
    S->>B: Allow node-d to read the copy
    R->>P: Fetch the copy from node-b
    P->>B: Connect and authenticate
    B-->>P: Send the file list and files
    P-->>R: Report staged size
    R->>P: Commit the copy
    P-->>R: Confirm publication
```

1. The sender's cache controller checks the selection and the `Ready` row.
   It passes the permission to PageBroker. Repeated updates for the same
   grant cannot start another transfer in the same broker process.
2. The receiver records `Filling`, `lastGrantUID` and the artifact UID in one
   status write against the version that grants the fill. It starts work
   only after confirming that write and the same grant. A node fill needs
   no store access, credentials, or store synchronization.
3. The receiver connects to the address in `spec.source`. The sender may
   still be installing the permission. Allow up to one minute for connection
   and setup within the Phase 1 fill timeout. Both PageBrokers authenticate
   each other and check the grant before exchanging snapshot data.
4. The sender takes the existing read lease before its first directory
   lookup. It lists the files, sizes, and modes for the requested containers.
   Both peers locate the managed directory by `spec.snapshots[].contentUID`.
   For imports, `artifactUID` identifies the original source in the manifest.
5. The receiver validates the file list against the expected containers.
   It checks the remaining cache budget and available disk space after
   filesystem headroom separately. It honors the preallocation setting.
6. NIXL transfers the files over InfiniBand. PageBroker stages all containers
   in `.fill/<uid>.<transaction-id>`. It checks completeness, sizes, and modes
   and writes the Phase 1 ownership marker.
7. The receiver checks the deadline, remaining allowance, and any observed
   withdrawal. Only Commit publishes the copy in one rename. The cache
   controller records `Ready`, the artifact UID, and size together.
   A late reply for a previous grant cannot settle a newer attempt.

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

Both sources share the Phase 1 limit of three attempts. A connection timeout,
failed transfer, or interrupted fill counts once. The receiver records
the state, attempt count, failure time, and failed sender in one status
write. The coordinator derives the next action from that row.

| Result | Next action |
| --- | --- |
| First node transfer fails | Release the pair. After at least one minute, choose a free sender other than `lastFailedSender`. If none is free, queue a Store fill. |
| First Store attempt fails | Release the slot. Queue a fresh grant after at least one minute. |
| Second attempt fails | Release the grant or pair. Queue a fresh Store grant after at least five minutes. |
| Third attempt fails | Report `Failed` with reason `RetriesExhausted`. Release the grant. The Phase 1 administrator reset permits another attempt. |
| Copy exceeds the cache budget | Report `Failed` with reason `SizeLimit`. Changing the sender cannot make the copy fit. |
| Coordinator cancels the fill | Charge no attempt. Return to `Pending` if still selected. |

The coordinator returns the receiver to the queue tail and checks the
delay from `lastFailureTime` on each pass. Store and Node attempts share
the Phase 1 minute check. A receiver cannot start a grant that matches
`status.lastGrantUID`, even if release fails. Use `lastFailedSender` only
to choose another sender. Clear it on a Store failure, success, terminal failure,
or removal of the row. Cancellation preserves the previous retry history.

- **Store grant write.** Count a new grant before considering the next node,
  even if the receiver has yet to report `Filling`. If the write times out,
  read the object before granting another download.
- **Coordinator restart or lost write reply.** Read both objects before
  acting. Match the grant UID, peers, and content. Clear orphaned send
  permissions. Withdraw a node source without a matching permission.
  Reconsider the copy after any active attempt settles. Never clear a
  newer grant using an old result.
- **Receiver restart or lost Commit reply.** Use Phase 1 recovery. Drain
  abandoned work and inspect the directory. Recover a published managed
  copy as `Ready`. Count an interrupted, unpublished attempt once.
- **Sender restart.** The receiver treats a broken transfer as a failure.
  It never reconnects after data transfer starts. A restarted broker can
  install a still-current permission after the agent checks its object
  again. Only one transfer can be active for a grant. This design keeps
  no durable record of consumed permissions on the sender.
- **Lost contact.** Apply the Phase 1 heartbeat and five-minute silence
  rules to the receiver's grant. A node fill can send heartbeats without
  store synchronization. An idle sender needs no heartbeat.
- **Withdrawal.** Clear a withdrawn peer's grant with its selection.
  Revoke the matching grant on the other node. Stop admitting connections
  and drain active work. A receiver that observes withdrawal cancels its
  fill. If Commit won the race, account for the copy and apply Phase 1
  removal. Keep the directory while another selected copy uses it.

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
| `status.snapshots[].lastFailedSender` | optional string | Node name of the last failed sender during a retry. Write it with `attempts` and `lastFailureTime`. |

Use the Phase 1 limit of 36 bytes for content UIDs. Limit node names to
253 bytes, grant UIDs to 36 bytes, and addresses and sender messages to
256 bytes each. Share the Phase 1 per-row budget of 256 JSON-encoded
bytes between `lastFailedSender` and `message`. Shorten the diagnostic
first. Always retain the full sender name.

#### PageBroker Requests

The sender agent installs or revokes a permission by grant UID over its
local PageBroker socket. Installation supplies the receiver identity,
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
   with the feature off. Then enable it. Existing managed copies can send.
2. If peers cannot agree on the transfer protocol, fail the attempt before
   exchanging files. Apply the normal retry rules.
3. To disable the feature, stop new node grants and withdraw existing pairs.
   Cancel and drain active transfers, close listeners, and clear listener
   reports. Continue eligible fills through the store queue.
4. Before rollback, confirm that no node grants or transfers remain. The
   disk format stays unchanged. Older brokers can use the existing copies.

### Security

- Both PageBrokers must authenticate the peer and match its identity to the
  authorized node before sharing file names, buffers, or data. A node name
  or grant UID alone cannot prove identity. A replacement Node with the
  same name must not inherit access.
- The listener serves only the transfer protocol. The sender checks the
  receiver, content UID, and grant UID against its installed permission.
  The receiver verifies the sender against its source.
- The sender resolves the requested content locally. The receiver chooses
  destination paths. Reject duplicate or unexpected entries, links, special
  files, and paths outside the copy. Bound file counts, path lengths, and
  total metadata before allocation. Check size arithmetic for overflow.
- Restrict remote access to the authorized buffers. Revoke access before
  reusing them. Keep credentials and buffer addresses out of Kubernetes
  objects, events, and logs. Only PageBroker writes the cache.
- Authentication does not encrypt the payload. Security approval of peer
  identity and the network carrying process memory is required before alpha.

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
  connection or authentication failures without exposing credentials.

### Dependencies

- [SNEP-1048](https://github.com/ai-dynamo/snapshot/pull/1458) supplies the
  node cache objects, fill queue, and managed copy lifecycle.
- The PageBroker image currently builds NIXL with the POSIX plugin only.
  Add the UCX plugin and its runtime dependencies, including the RDMA
  libraries. Keep POSIX support for local storage.
- Participating nodes need InfiniBand connectivity, device access from
  PageBroker, and an approved way to authenticate peers.

### Test Plan

**Coordinator and API tests**

- Start four healthy nodes with two free store slots. Delay the first
  `Filling` report. Verify one Store grant, then three node transfers.
  A node transfer can start with all store slots in use.
- Restart during the initial wait. Verify that a negative report ends the
  wait immediately and a missing report falls back after five minutes.
- Lose the reply to each grant write and restart between writes. Recover
  matching pairs, release orphans, and preserve newer grants.
- Restart after replacing the failed sender in the API example. Verify
  that `node-b` gets its attempt. After a second failure, fill all store
  slots. Verify that fallback waits for both backoff and a free slot.
- Extend the Phase 1 API-server test to store 500 selections and 500 status
  rows with maximum names, escaped messages, and both grants. Verify status
  updates, readback, and grant removal. Reject invalid source combinations.

**Cache controller and PageBroker tests**

- With either source, recover a matching managed destination without
  starting a transfer. Verify the release order for a Node grant.
- Report a listener and serve an authorized reader without an incoming grant.
- Use a node source while the store is unavailable. Compare the resulting
  files, sizes, and modes with a Store fill. For an import, verify both peers use the
  local directory and preserve the source UID in the manifest.
- Reject an unauthenticated peer, a replacement Node with the same name,
  a stale grant, a second concurrent request, and an unsafe file list.
- Leave a stale address on a Ready Node. Verify bounded setup and one
  charged failure. Restart each peer during transfer. Recover a published
  copy or charge an interruption once. Verify that the receiver uses a
  fresh grant for the next node attempt. Stop after three charged failures.
- Withdraw each peer during transfer and race withdrawal with Commit.
  Verify lease protection, release of buffers after drain, and accounting
  for a published copy until removal completes.
- Refuse an oversized copy before moving payload data. Check disk headroom
  separately. Run a send and a receive concurrently within one buffer limit.

**End-to-end tests on PVC and S3 stores**

- Run the four-node example, then select a fifth node. Verify one store
  download and a successful restore on every node.
- Stop a sender. Verify retry from another sender and fallback to the store
  when no other sender is available.
- Check a missing card and a busy port. Verify store fills and local
  restores still work. Disable the feature during a transfer and verify
  that both grants clear, buffers drain, and Phase 1 behavior resumes.
- Measure disk-to-disk fills from a node and from the store. Repeat with a
  concurrent restore and report its latency.

### Graduation Criteria

- **Alpha** requires security approval, passing transfer and fallback tests,
  API-server size validation, and published disk-to-disk measurements.
  The feature stays off by default.
- **Beta** requires recovery, upgrade, disable, and rollback tests on both
  store types. Document the measured effect on concurrent restores.
- **GA** requires sustained operation at the documented concurrency and
  capacity limits without leaked grants, buffers, or read leases.

## Open Questions

- Which authentication mechanism binds each peer to the current Node
  identity? How will installations provision and rotate credentials?
- Which device mappings does PageBroker need on supported clusters? Verify
  that automatic selection stays on InfiniBand when `devices` is unset.
- What buffer sizes and count sustain throughput while preserving memory
  for restores? Measure both directions together.

## Alternatives

- Omitting `spec.send` saves two writes per transfer. The sender would need
  another way to check which receiver may read the copy.
- File digests can detect damage that a size check misses. A shared design
  for both sources can address integrity separately without changing the
  Phase 1 disk format in this proposal.
- Raising the store limit lets more nodes download at once. It increases
  store load and still transfers the same data repeatedly.
