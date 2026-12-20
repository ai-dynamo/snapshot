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
  - [State and ownership](#state-and-ownership)
  - [Capable nodes](#capable-nodes)
  - [Choosing a source](#choosing-a-source)
  - [Grant and acknowledgment](#grant-and-acknowledgment)
  - [Transfer](#transfer)
  - [Integrity](#integrity)
  - [Retries](#retries)
  - [Removal](#removal)
  - [Failure and Recovery](#failure-and-recovery)
  - [API](#api)
  - [Configuration](#configuration)
  - [Upgrade and rollback](#upgrade-and-rollback)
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

Nodes with InfiniBand can share one download from the snapshot store.
Each node can fill its local cache from another node that already holds
the snapshot. This also works for nodes selected later. The feature is
off by default.

## Motivation

A policy that selects ten nodes for one snapshot can cause ten downloads
of the same files. Limiting concurrent downloads protects the store but
makes other nodes wait. A node with a complete copy can send those files
over the fast network that connects GPU nodes.

### Goals

- Download once when healthy nodes can exchange a copy. Let each new
  receiver send the copy as soon as it is ready.
- Try another eligible sender after a failed transfer, then use the store.
  Nodes without a supported network continue to use the store.
- Authorize one receiver for one copy. Detect damage before publishing
  received files.
- Recover the next action after either controller restarts.

### Non-Goals

- Networks other than InfiniBand, including AWS EFA.
- Topology-aware placement or transfers between Snapshot installations.
- Changes to policy selection, eviction, workload APIs or restore behavior.
- Sending files directly into a restoring process.

## Proposal

An administrator enables copying between nodes and uses the same
`SnapshotCachePolicy` as in Phase 1. A **capable node** can send and
receive copies. A **store-only node** downloads its own copy. A **seed**
is a capable node that downloads a copy from the store to share it.

For example, a policy selects four capable nodes for one snapshot.

1. The operator chooses `node-a` as the seed.
2. When `node-a` reports `Ready`, the operator authorizes `node-b` to
   copy from it.
3. As soon as `node-b` reports `Ready`, both nodes can send.
   `node-a` sends to `node-c` while `node-b` sends to `node-d`.

```mermaid
flowchart LR
    Store[(Snapshot store)] -->|1. store fill| A[node-a]
    A -->|2. node fill| B[node-b]
    A -->|3. node fill| C[node-c]
    B -->|3. node fill| D[node-d]
```

A restore never waits for a fill. It uses a selected, matching `Ready`
copy or reads the snapshot store. A node selected later can receive
the same copy from any eligible sender.

### Limitations, Risks, and Mitigations

- All participating nodes must reach each other over InfiniBand. Snapshot
  does not check connectivity in advance. A failed connection costs time
  before fallback.
- A slow seed can delay other nodes until the fill timeout. A heartbeat
  shows contact with Kubernetes, not transfer progress.
- Sharing a network card with a workload can reduce throughput for both.
  Use separate cards where possible. See [Performance and Scalability](#performance-and-scalability).
- Snapshot files contain process memory. The RDMA data path is unencrypted.
  Enable the feature only on a network approved for that data.
- Copies without a verified inventory remain available for local restores.
  They cannot supply another node.

## Design Details

### State and ownership

This proposal builds on [SNEP-1048 in #1458](https://github.com/ai-dynamo/snapshot/pull/1458)
(Phase 1). It extends the [Phase 1 fill queue](https://github.com/ai-dynamo/snapshot/blob/75cfd069e6642a90114a1691283a13ebfc63e056/docs/design/1048-node-cache-preheat/README.md#fill-queue).
The coordinator in the operator selects a source. The cache controller in
the agent runs the same fill for either source. Only source preparation
and transfer differ.

| Owner | What it records or controls | How it recovers |
| --- | --- | --- |
| Coordinator | Selection, one incoming `spec.source` and at most one outgoing `spec.send` on each `SnapshotNodeCache` | Read the objects to find reservations, seeds and available senders. Rebuild timers from recorded times. |
| Cache controller | Its own object's status, including the active grant, copy state, failed attempts and sender acknowledgment | Read the object and ask PageBroker about work or publications whose outcome is uncertain. |
| PageBroker | Staging, publication, active transfers, read leases and buffers | Drain unfinished work and inspect the physical copy under Phase 1 rules. |

After a restart, controllers rebuild scheduling decisions from Kubernetes
objects. They need no private history of grants or senders.
The agent still owns cancellation handles for running work. A status
write cannot prove that a disk read or network operation has stopped.

Use `contentUID` for selection and accounting. Resolve the physical
`artifactUID` from the selected entry before any disk operation. An import
and the original content can share a directory. Each controller checks the
UID of the cache object before applying work from an earlier read. A grant
UID identifies one authorization, even if both nodes and the copy stay
the same.

### Capable nodes

The administrator enables the feature on a managed cache and specifies
the InfiniBand devices and listener port. PageBroker checks device access
and opens the listener. The agent reports the endpoint, protocol version
and readiness in `status.sender`. A missing card or unavailable port leaves
the node store-only. The agent reports the cause.

The coordinator requires a Node with `Ready=True`, a ready sender report
and a current Kubernetes Lease. Both peers must report the same protocol
version. The platform must keep each node's clock within five seconds of
the operator. If the agent cannot confirm that bound, it reports the node
as store-only. Lease delivery time cannot establish clock accuracy.

The agent renews one Lease per capable node every minute in the installation
namespace. The Node owns the Lease. Check its UID so a replacement Node
cannot inherit it. The coordinator checks expiry after five minutes without
renewal. It need not reconcile on every renewal. This small write avoids
rewriting up to 500 idle copy records. Phase 1 Store heartbeats still apply
to Store grants.

Phase 1 can grant a Store fill before the first status update. When this
feature is enabled, give a new cache object one Lease expiry interval from
`metadata.creationTimestamp` to report capability. A positive report with
a valid Lease or an explicit negative report ends the wait immediately.
On expiry, use the store. An operator restart cannot extend the wait.
A later capability report affects future grants.

### Choosing a source

The coordinator waits for its Kubernetes cache to sync before it changes
grants. Reconcile at startup, when selection, capability or copy status
changes, and when grants, Leases or retry delays expire. Repeat the Phase 1
check once a minute to recover missed events. Recheck live objects before
granting work. A failed read authorizes no new transfer.

- A node can receive one fill and send one copy concurrently. Any
  `spec.source` or `Filling` row reserves the receiver. A Node source
  reserves its sender from the first write. Count a matching `spec.send`
  and sender acknowledgment as the same reservation. Either also holds
  the sender until cleared, even if the source is gone.
- Count only Store sources against `maxStoreFills` across all stores.
  A node fill can proceed while all store slots are busy.
- A sender must still have the content selected, a matching `Ready` row
  and a verified inventory digest. Exclude the receiver itself.

For a selected copy due for a fill, apply [Retries](#retries) first.
A store-only receiver or a retry that requires the store uses the Phase 1
queue. For a capable receiver, use the first applicable rule.

1. Grant a transfer from a free eligible sender.
2. If all remaining eligible senders are busy, wait for one to finish.
3. If a capable node already holds a Store grant for this copy, wait for
   that seed. Count the grant even before it reports `Filling`.
4. Otherwise grant one capable node a Store source. For the same copy,
   prefer a seed to a store-only node when a slot opens. Never preempt
   a running fill.

Once a healthy seed has a grant, wait for its result. After an uncertain
grant write, read the destination object before choosing another seed.
If the seed loses capability, its store fill can continue as a store-only
fill. A different capable node can seed the remaining nodes. Failures and
late writes can cause extra downloads.

### Grant and acknowledgment

A **grant** authorizes a single node fill. The coordinator writes the
receiver's `spec.source` first and reads it back before writing the matching
`spec.send` on the sender. Both use the same fresh grant UID, content UID
and expiry. Each names the other node and binds the grant to the peer's
Node and cache object UIDs. The coordinator uses conditional writes and
checks that both selections still match.

```mermaid
sequenceDiagram
    participant O as Coordinator
    participant R as Receiver agent
    participant P as Receiver PageBroker
    participant S as Sender agent
    participant B as Sender PageBroker
    O->>R: Write source on receiver and confirm
    O->>S: Write send on sender
    S->>B: Install single-use grant
    B-->>S: Installed
    S-->>R: Receiver reads sender acknowledgment from Kubernetes
    R->>R: Record Filling and grant UID together
    R->>P: Stage the copy
    P->>B: Connect and authenticate
    B-->>P: Send inventory and files
    P-->>R: Report staged size and digest
    R->>P: Commit
    P-->>R: Confirm publication
    R->>R: Record Ready
    O->>R: Remove source
    O->>S: Remove send
    S->>B: Revoke and drain
    S->>S: Clear acknowledgment
```

The arrows between controllers represent Kubernetes object reads and
writes. Only PageBrokers exchange files.

1. The sender agent checks its selection, readiness and grant. PageBroker installs
   it once. Repeating the same request returns its current state without
   granting a second connection. The agent records `status.sender.grantUID`
   after installation. It retains that acknowledgment even after the
   connection closes.
2. The receiver reads the sender's cache object by name with backoff.
   It checks the grant, peer identities, version, endpoint, acknowledgment
   and digest. It never lists or watches other nodes' objects.
3. The receiver conditionally writes `Filling`, the artifact UID and
   `status.receive` together against the resource version that grants
   the copy. Only a confirmed write permits a connection. A lost reply
   requires a fresh read. A new grant for the same copy cannot confirm
   an old start.
4. The receiver runs [Transfer](#transfer) and records the outcome with
   the matching grant UID. The coordinator removes the source first,
   confirms its removal and then removes the matching send entry.
5. The sender revokes access, waits for PageBroker to drain all work and
   clears its acknowledgment only after `spec.send` is gone. The coordinator
   waits for that confirmation before reusing the sender. The receiver
   clears its receipt after the matching source is gone and recovery ends.
   Do not issue a new node grant to a receiver with an unsettled receipt.

**Admission deadlines.** The proposed grant lasts 120 seconds from
`grantedAt`. The receiver submits its start write at least 25 seconds
before `expiresAt`. It has ten seconds from submission to confirm the
write, connect and authenticate. This leaves ten seconds for relative
clock skew and five seconds for the sender's cutoff. The sender stops
admitting connections five seconds before expiry on its clock.

If setup misses the start deadline, the receiver records `SetupExpired`
and `Pending` in one conditional write. It uses the same resource version
check as the start write. Only one can succeed. A handshake timeout after
a confirmed start counts once. Grant expiry stops new admissions. It never
ends a running fill. The Phase 1 fill timeout starts when `Filling` is
confirmed and includes the handshake, staging and Commit.

### Transfer

A node fill needs no snapshot store access. It uses the same transaction,
deadline, capacity checks, private staging directory, Commit and Abort as
a store fill. The agent starts a node fill without waiting for store
credentials or store synchronization.

1. The sender's PageBroker authenticates the receiver, checks the grant
   and admits one connection. Acquire the existing read lease for the
   artifact UID before the first directory lookup or inventory check.
2. The receiver's PageBroker verifies the [inventory](#integrity) against
   the grant and the expected containers. The receiver chooses every
   destination path. It rejects duplicate paths, links, special files and
   paths outside the copy.
3. Check the complete size against the caller's remaining cache budget
   and, separately, the available disk space after filesystem headroom.
   Clamp usable space at zero. Honor the existing preallocation setting.
4. PageBroker stages all containers in `.fill/<uid>.<transaction-id>`.
   NIXL transfers chunks over RDMA. The receiver checks each chunk before
   writing it at its recorded offset. Verify completeness, file sizes and
   modes before writing the inventory and `.snapshot-managed` marker.
5. The staged reply returns the size and verified digest. The agent checks
   the deadline, latest acknowledged allowance and any observed withdrawal.
   Only Commit publishes the directory at `artifacts/<uid>`. Record `Ready`,
   the artifact UID, size and verified digest together after success.
6. If another fill already published the copy, inspect it under the Phase 1
   rules. Reuse a verified match without another Commit. Never replace a
   publication or publish while `.delete/<uid>` remains.

Each PageBroker shares a bounded pool across transfers. Reserve capacity
for each direction so a send cannot consume the receive buffers. Release
buffers, file handles and the read lease only after disk, digest and
network work ends, including on cancellation. Unrelated cleanup retries
must not retain the reader.

### Integrity

A store fill on a capable node uses its prepared file list to build
`.snapshot-inventory` as it writes the files. No second pass over the
payload is needed. The seed reports the digest after Commit. The coordinator
puts that digest in each receiver's source. Every receiver verifies the
inventory and the chunks before it can become a sender.

The proposed version 1 inventory covers the entries below `containers/` in
byte order by relative path. Record the path, type, permissions, file size
and ordered chunk lengths, offsets and digests. Directories and empty files
have no chunks. Exclude the inventory and marker. Use 16 MiB chunks for the
trial, with a shorter final chunk where necessary. Use SHA-256 for chunks
and the exact serialized inventory. Worker completion order cannot affect
the encoding. Version the format when the encoding or algorithm changes.

Before allocating or copying data, bound the encoded inventory, each path,
entry and chunk count, and total bytes including framing. Check offsets and
arithmetic for overflow. Reject gaps, overlaps, extra data and unsupported
versions. Specify the wire bounds with the protocol and test both ends at
and beyond each limit. Only a digest and size cross the local control
interface. The inventory stays with PageBroker.

**Layout and accounting.** Extend PageBroker's managed layout to allow one
optional regular `.snapshot-inventory` file beside the marker and
`containers/`. Count its exact encoded length in Stage, Commit, Inspect
and `status.used`. A seed computes that length from the prepared inventory
before copying. A receiver uses the verified length. Retain Phase 1 charges
for `Removing` rows and for each logical owner of a shared directory.

**Recovery.** Ordinary Inspect still checks ownership and layout and counts
bytes without reading file contents. A missing marker means unmanaged data.
A marked directory with an unsafe layout is corrupt. An absent inventory
alone leaves a valid Phase 1 copy usable. An unreadable or mismatched
inventory disables sending. It cannot authorize deletion.

After an uncertain Commit, recover local readiness independently of sender
eligibility. PageBroker can compare the inventory under its read lease with
the expected digest from the matching grant or previously verified status.
Without a trusted reference, leave `inventoryDigest` unset. The next capable
node that needs a copy can seed it from the store.

To recover sender eligibility, the coordinator can give the node one
`spec.recoveryDigest` reference at a time, naming the content and the
digest of another verified `Ready` copy in the same format. Clear it after
the check, on loss of the reference or on withdrawal. Two unverified copies
cannot confirm each other. If verified digests disagree, suspend node
fills for that content, emit `InventoryMismatch` and use the store while
the reports disagree.

### Retries

Both sources share the Phase 1 attempt count. Record the result, attempt
count, failure time and any retry position in the same status update.
Wait one minute after the first charged failure and five after the second.
The coordinator derives eligibility from `attempts` and `lastFailureTime`
after a restart. Releasing a grant never resets either field.

| Observation | Receiver status | Coordinator action |
| --- | --- | --- |
| Setup expired before a start | `Pending` with a matching `SetupExpired` receipt. No charge. | Release the pair. Try the next sender immediately, then the store. |
| First node transfer fails | `Pending` with one failure and the previous sender. | Release the pair. After backoff, try the next sender, then the store. |
| First seed download fails | `Pending` with one failure. | If another capable node waits, release the seed's Store grant and choose a replacement. Otherwise keep the Store grant. |
| Second charged failure | `Pending` with two failures. | Use the store after backoff. |
| Third charged failure | `Failed` with `RetriesExhausted`. | Release the grant. Use the Phase 1 administrator reset to retry. |
| Withdrawal before publication | `Pending` if still selected. No charge. | Recompute eligibility. |
| Cache budget exceeded | `Failed` with `SizeLimit`. No charge. | Follow Phase 1 capacity recovery. Changing senders cannot make the copy fit. |

Phase 1 keeps a Store grant between attempts. The seed handoff above is
the exception. While the seed's matching row is `Pending` in its first
retry delay, the coordinator can release the grant with a conditional
write. If the seed resumed `Filling`, the write conflicts. Confirm release
before granting another seed. The old seed can receive from the new one
when its retry is due. Store-only nodes keep Phase 1 behavior. Disk
exhaustion remains a storage failure, separate from `SizeLimit`.

For one receiver and content, consider eligible senders in ascending
node-name order. After setup expiry or a failed node attempt, save the
sender name in `afterSender` on the waiting row. Consider only later names.
Wait if all remaining senders are busy. When none remains, use the store.
Clear the position on success, terminal failure or a new selection.
A cancellation does not advance the position.

### Removal

When selection ends, the coordinator withdraws the affected authorization.
Clear a withdrawn receiver's source in the same update as its selection.
A withdrawn sender immediately stops admitting connections when it sees
the change. Revoke both sides of the pair and drain existing readers.

The receiver cancels its fill when it observes withdrawal. A final check
uses the last accepted state. It adds no API read before Commit. If
publication won the race, account for the copy and follow Phase 1 removal.
New restores stop using a withdrawn copy as soon as the agent observes
withdrawal. Keep the directory while another selected owner needs it.

Use the existing `Removing` transition, synchronous Delete and cleanup
retry. A busy reader or failed cleanup retains the reservation. A failed
API read grants no new deletion authority.

### Failure and Recovery

On startup and after a missed event, reconcile the two objects by grant
UID. Read back uncertain writes before acting. Ignore late results from
an older grant or a replaced cache object. Keep an unresolved `Filling`
row until inspection establishes the outcome.

| Observation | Next action |
| --- | --- |
| Source exists without a matching send entry | Complete the pair only while both selections and peer UIDs match, the grant can still start and no other grant holds the sender. Revoke invalid pairs. Handle expiry as below. |
| Grant expired without a start | Never recreate the send entry. For an eligible receiver wait for the matching setup expiry report. On loss of eligibility, withdraw the source conditionally and reread on conflict. |
| Receiver already recovered a matching `Ready` copy | Clear the grant without starting a transfer or charging a failure. |
| Matching receipt and `Filling` | Reserve both slots past admission expiry. The agent enforces the fill timeout. The coordinator waits for an outcome or revokes the grant on loss of eligibility. |
| Sender agent restarts | Query PageBroker before reporting capability. If status acknowledges a grant that PageBroker no longer holds, never install it again. Retain the acknowledgment until withdrawal and drain. |
| Sender PageBroker restarts | Installed grants are lost. An unstarted receiver can report setup expiry. A started receiver resolves the interrupted transfer. |
| Receiver restarts before `Filling` | Resume valid setup or report expiry. No attempt started. |
| Receiver restarts after `Filling` or loses a Commit reply | Drain abandoned work through Phase 1 bulk abort, which preserves committed results. Inspect the artifact UID. Recover a published copy as `Ready`. Count an interrupted, unpublished attempt once. |
| Outcome write applied but reply lost | Read the matching receipt and row. Do not repeat a transfer, charge a second failure or advance to another sender twice. |
| Orphaned send entry or lost peer | Revoke admission, drain work and clear the acknowledgment. Never transfer an old grant to a replacement Node. |
| Sender reports a missing copy | Confirm absence before recording `Failed/Missing`. A timeout or permission error proves no absence. |
| Cache object deleted by an administrator | Cancel work for the old UID. New restores use the store until the coordinator recreates selection and the agent recovers `Ready`. Recover sender eligibility separately. |

If the status table fills before the start, release a grant that needs a
new row. Preserve all owned rows. A receiver that cannot read its object
for five minutes cancels its fill as in Phase 1. A node fill does not need
a Store heartbeat. A stale Lease stops new grants and triggers revocation.
A delayed notification can allow admission until the sender cutoff.

### API

Extend `SnapshotNodeCache`. Keep `SnapshotCachePolicy` and the workload
API unchanged. A Phase 1 Store source still uses `spec.source.contentUID`,
`from: Store` and `grantedAt`. The example shows selected fields during
a node fill from `node-b` to `node-d`. UIDs and digests are abbreviated.

```yaml
kind: SnapshotNodeCache
metadata:
  name: node-d
  uid: cache-d
spec:
  snapshots:
    - contentUID: content-1
      artifactUID: artifact-1
  source:
    contentUID: content-1
    from: Node
    grantedAt: "2026-12-20T10:00:00Z"
    senderName: node-b
    senderUID: uid-b
    senderCacheUID: cache-b
    grantUID: grant-1
    expiresAt: "2026-12-20T10:02:00Z"
    inventoryDigest: "sha256:9f2c...e1a0"
status:
  receive:
    contentUID: content-1
    grantUID: grant-1
  snapshots:
    - contentUID: content-1
      artifactUID: artifact-1
      state: Filling
---
kind: SnapshotNodeCache
metadata:
  name: node-b
  uid: cache-b
spec:
  snapshots:
    - contentUID: content-1
      artifactUID: artifact-1
  send:
    contentUID: content-1
    receiverName: node-d
    receiverUID: uid-d
    receiverCacheUID: cache-d
    grantUID: grant-1
    expiresAt: "2026-12-20T10:02:00Z"
status:
  sender:
    ready: true
    endpoint: 10.0.3.12:7000
    version: 1
    grantUID: grant-1
  snapshots:
    - contentUID: content-1
      artifactUID: artifact-1
      state: Ready
      inventoryDigest: "sha256:9f2c...e1a0"
```

The coordinator writes `spec`. Each agent writes its own `status`.
Omitting all new fields preserves Phase 1 behavior.

| Field | Contract |
| --- | --- |
| `spec.source.from` | Adds `Node`. For this value require `grantedAt` and all the node source fields below. |
| `spec.source.senderName`, `senderUID`, `senderCacheUID` | Sender Node name, Node UID and cache object UID. Forbid these and the following three fields on Store sources. |
| `spec.source.grantUID`, `expiresAt`, `inventoryDigest` | Unique grant ID, admission expiry time and expected inventory digest. |
| `spec.send` | Optional outgoing authorization. Require the selected content UID, receiver name, Node UID, cache object UID, matching grant UID and expiry. Reject self-transfers. |
| `spec.recoveryDigest` | Optional pair of `contentUID` and `inventoryDigest` for one selected copy, independent of a fill. |
| `status.sender` | Optional capability report. Boolean `ready`, diagnostic `message`, listener `endpoint`, integer `version` for the protocol and inventory, and optional acknowledged `grantUID`. |
| `status.receive` | Optional receipt with `contentUID` and `grantUID`. Optional `result` is `SetupExpired` for a missed start. Otherwise the matching row gives the outcome. |
| `status.snapshots[].afterSender` | Optional last sender name while waiting for another attempt. |
| `status.snapshots[].inventoryDigest` | Optional verified digest on a `Ready` copy. Required to send. |

For a matching receipt, `Filling` means the attempt started, `Ready` means
the copy is available and `Failed` stops retries. Returning to `Pending`
ends this grant. A setup expiry sets `result` without changing the count.
A charged failure updates `attempts` and `lastFailureTime`. Update the
receipt and the row atomically. An old receipt cannot settle a new grant.

**Object size.** Keep one receipt and one sender acknowledgment per node.
Do not retain completed grant history on each row. Phase 1 already uses
about 1.48 MiB of the default 1.5 MiB request limit in its full-object
test. Limit node names to 253 bytes, grant IDs and peer UIDs to 36 bytes,
endpoints and sender messages to 256 bytes each and version 1 digests to
`sha256:` plus 64 hex digits. Keep the combined JSON-encoded values of
`afterSender` and the row's `message` within the Phase 1 budget of 256
bytes. Shorten diagnostic text first.
Test full objects before accepting the schema. Never drop required state,
attempt counts or selected entries to make a write fit.

### Configuration

| Helm value | Default | Use |
| --- | --- | --- |
| `storage.nodeCache.copyBetweenNodes.enabled` | `false` | Requires an enabled cache with a positive `maxSize`. |
| `storage.nodeCache.copyBetweenNodes.devices` | Unset | Required list of allowed InfiniBand cards, such as `mlx5_1`. The same list applies to all nodes. |
| `storage.nodeCache.copyBetweenNodes.port` | Unset | Required listener port on the host network. Choose a port available on each participating node. |

The chart grants the agent access to create, read and update Leases in the
installation namespace. The operator reads and deletes these Leases.
The receiver uses its existing permission to read a named cache object.

### Upgrade and rollback

1. Install the extended CRD. Upgrade all agents, PageBrokers and the
   operator with the feature off. Every broker must accept and count the
   optional inventory before any broker writes one.
2. Enable the feature. Existing copies stay in place. Only peers with
   matching versions exchange data.
3. To disable it, stop issuing grants and revoke grants that did not
   start. Let active transfers finish or reach their deadlines. Drain
   readers, close listeners and remove the Leases. Resume Store fills.

An older PageBroker can report a marked directory with an inventory as
corrupt during **any** later inspection, including after a cache object
reset. A `Ready` row alone cannot make rollback safe. Before downgrading,
disable transfers and withdraw the affected selections. Wait for Phase 1
removal and verify that no inventory-bearing copies or pending transfers
remain. Keep the newer broker if cleanup cannot finish. Restore the
selections after rollback. Their next fills use the store.

### Security

- Only the coordinator grants access. A grant UID is visible to agents
  and cannot authenticate a peer. Both PageBrokers authenticate each other
  and verify the Node identities against the grant before exchanging data.
  A new Node with the same name must not inherit access.
- The proposed mutual TLS handshake protects connection setup. It does
  not encrypt RDMA payloads. Keep the local control socket inside the Pod.
  Limit the network listener to the peer protocol.
- The sender exposes only the authorized transfer buffers. Revoke remote
  access before reusing them. Never put buffer addresses, credentials or
  file data in Kubernetes objects, Events or logs.
- Only PageBroker writes the cache. The agent retains its read-only mount.
  A peer supplies no host paths. Workload access stays unchanged.
- As in Phase 1, agent permissions allow status writes across node cache
  objects. The digest detects accidental damage. It cannot establish trust
  in a compromised seed or agent.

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

The coordinator writes and removes one authorization on each node.
The sender acknowledges installation and drain. The receiver combines
the receipt with its existing status writes. Retries and recovery can
add reads and writes.

### Monitoring

Read `spec.source` to identify the current source and `status.sender` to
check capability. Inspect the copy's state, attempts and failure time for
retry progress. Each component emits Events on the affected node cache
object in the `default` namespace.

| Reason | Type | Owner and trigger |
| --- | --- | --- |
| `CopyReady` | Normal | Agent confirms publication or recovery. Name the source only when known. |
| `CopyFailed` | Warning | Agent reports the cause and attempt number. The coordinator chooses the next source. |
| `CopyWaiting` | Normal | Coordinator reports a change in the reason for waiting for a sender or store slot. |
| `SenderUnavailable` | Warning | Agent reports why PageBroker cannot send. |
| `InventoryMismatch` | Warning | Coordinator observes conflicting verified digests for the same content and format. |

Phase 1 removal, missing-copy and restore Events stay unchanged.

### Dependencies

- The Phase 1 managed node cache and [SNEP-740](../740-shared-snapshot/README.md)
  for imports.
- NIXL with its UCX plugin, RDMA libraries and InfiniBand connectivity.
- Synchronized clocks and an approved method to authenticate Node identities.

### Test Plan

**Controller and API tests**

- Start four healthy nodes with no capability reports. Delay the reports
  and restart the operator during startup. Verify one seed. Check explicit
  store-only fallback and expiry of the initial wait separately.
- Restart the coordinator between grant writes and after each removal.
  Drop the reply to each write in turn. Rebuild reservations from the
  objects. Never allocate a sender twice or revive a withdrawn grant.
- Restart the sender before acknowledgment, after admission and after
  drain but before withdrawal. Restart PageBroker separately. A consumed
  grant never admits a second connection.
- Race start with expiry, withdrawal and replacement of either cache object.
  Only one conditional transition wins. Verify an old result cannot change
  a new attempt for the same content.
- Restart after a failed seed, setup expiry and charged failure. Preserve
  the retry deadline and sender order. Keep the Store slot on a normal
  retry and release it for a replacement seed. Stop at three failures.
- Extend the full-object admission test. Persist 500 selections and status
  rows with maximum names, escaped messages, both grants and mixed retry
  positions and digests. Verify status updates, readback and grant removal.
  Reject invalid source combinations and an unlisted content UID.

**PageBroker tests**

- Vary worker count and completion order. Check identical inventories for
  empty files and partial final chunks. Reject oversized metadata, unsafe
  paths, gaps, overlaps, a changed inventory and same-size file damage.
- Accept an exact fit including the inventory. Refuse one byte over the
  budget. Test disk headroom separately. Verify accounting after restart,
  including two owners of one physical UID.
- Withdraw during inventory validation and during the last network read.
  Delete must wait for readers. Verify cancellation drains buffers and
  unrelated transfers continue.
- Lose the Commit reply, restart both processes and recover the published
  copy without downloading or charging an attempt. Test an existing
  publication by an alias and an interrupted stage with no publication.

**End-to-end tests on PVC and S3**

- Run the four-node example, then select another node. Verify one healthy
  store download, forwarding by a receiver and successful restores.
  Repeat with occupied store slots and an additional store-only node.
- Stall a seed, fail it, then isolate a sender. Verify replacement, a
  second sender and eventual store fallback. Test opposite five-second
  clock offsets, late admission and a transfer that continues past expiry.
- Reject a wrong receiver and a replay. Recreate a Node with the same name.
  Verify that it cannot use the old authorization.
- Delete cache objects. Verify store fallback during rediscovery, local
  restore after `Ready` and sending only after digest verification.
  Disable the feature and test downgrade after cleanup.
- Send, receive and restore at once. Measure peak memory and restore time.
  Compare disk-to-disk fills from request to Commit with store fills,
  with and without inventory generation. Measure CPU, throughput and peak
  memory for one and multiple digest workers.

### Graduation Criteria

- **Alpha.** Default off. Demonstrate bounded object and buffer sizes and
  publish disk-to-disk measurements. Obtain security approval for peer
  identity and the network carrying process memory.
- **Beta.** Pass recovery, mixed-version, withdrawal and restore scenarios
  on both store types. Document the measured effect on workloads.
- **GA.** Verify the documented limits under sustained use and complete
  upgrade and rollback validation.

## Open Decisions

- **Identity and network.** Security reviewers must confirm certificate
  issuance and rotation, how certificates bind to Node UIDs, and which
  networks may carry unencrypted process memory.
- **Devices and clocks.** Chart owners must verify device access on a
  real cluster and identify how the platform confirms clock accuracy.
- **Measurements.** PageBroker maintainers must confirm digest cost,
  wire limits, worker count and buffer sizes. The trial uses four 16 MiB
  buffers per direction. Validate admission times under API load before
  fixing the defaults.

## Alternatives

- **Check sizes only.** This avoids hashing but permits one damaged file
  of the expected size to spread to every receiver.
- **Use one receiver grant only.** This saves a coordinator write but
  requires the sender to discover and authorize work on other nodes.
  A matching send entry keeps the sender's authority on its own object.
- **Use full status writes for idle liveness.** A small Lease avoids
  rewriting the entire copy list each minute.
