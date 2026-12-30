<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# SNEP-1632: Google Cloud Storage Snapshot Store

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [Limitations, Risks, and Mitigations](#limitations-risks-and-mitigations)
- [Design Details](#design-details)
  - [API](#api)
    - [SnapshotStore](#snapshotstore)
    - [Store Identity](#store-identity)
    - [PageBroker Protocol](#pagebroker-protocol)
    - [Create-Only Writes](#create-only-writes)
    - [Maintenance](#maintenance)
  - [Security](#security)
  - [Configuration](#configuration)
  - [Performance and Scalability](#performance-and-scalability)
  - [Monitoring](#monitoring)
  - [Dependencies](#dependencies)
  - [Test Plan](#test-plan)
  - [Graduation Criteria](#graduation-criteria)
- [Alternatives](#alternatives)
- [Appendix](#appendix)
  - [Measurement Setup](#measurement-setup)
<!-- /toc -->

## Summary

Snapshot can keep snapshots in Google Cloud Storage (GCS). An administrator
registers a bucket as a `SnapshotStore` with a `gcs` block, next to the
existing `pvc` and `s3` blocks. A `PodSnapshot` or a `SnapshotJob` selects the
store by name, as for any other store. Checkpoint, restore, and cleanup work
exactly as for an `s3` store. Only the tools that move the data and the way
Snapshot authenticates are new. Snapshot reaches the bucket without keys.
PageBroker and the operator use Workload Identity Federation for GKE and get
short-lived tokens that refresh by themselves. No Secret, HMAC key, or service
account key is created or stored.

## Motivation

GKE users keep model weights and other data in GCS. Today, they have two ways
to keep snapshots there, and both have problems:

- **An `s3` store on the S3-compatible XML API of GCS.** This needs an HMAC
  key, which is a long-lived secret. Many organizations block HMAC keys by
  policy, and the keys do not use Workload Identity.
- **A `pvc` store on a bucket mounted with Cloud Storage FUSE.** This works
  without a code change, and it is keyless. In our measurements, it is slower:
  a restore takes 5 to 7 seconds longer, and a publication takes twice as long.
  A large snapshot can fail, because its publication outlasts the 5 minutes
  that the operator waits after the source Pod ends.

PageBroker already has a fast object store path for S3: parallel uploads with
rclone and parallel ranged reads with Model Streamer. Both tools support GCS. A
native GCS store uses that path and needs no key.

### Goals

- Register a GCS bucket and an optional prefix as a `SnapshotStore` with a
  `gcs` block. The bucket and the prefix identify the store.
- Checkpoint to a GCS store and restore from it on another node. Keep the
  artifact layout, publication, and cleanup contracts of [SNEP-237:
  S3-compatible object storage for checkpoints](../237-s3-storage/README.md)
  and [SNEP-248: SnapshotStore](../248-snapshot-store/README.md).
- Reach the bucket with no stored credential. Workload Identity Federation for
  GKE is the identity of PageBroker and the operator. It also works for
  PageBroker, which runs on the host network.
- Never fall back to the service account of the node. A failed token exchange
  fails the operation.
- Publish and restore with parallel transfers. Restore throughput is similar to
  the S3 path.
- Create the default store from `storage.type: gcs`, as `storage.type: s3` does
  today.

### Non-Goals

- HMAC keys, the XML API, or a credentials Secret for GCS. Where HMAC keys are
  allowed, the `s3` store already works.
- A different identity for each GCS store. In this iteration, one identity per
  component serves every GCS store.
- Identity sources other than Workload Identity Federation for GKE, such as a
  cluster outside GKE.
- Direct (unstaged) restore from GCS. As for S3, a restore stages the snapshot
  in the memory of PageBroker first.
- Bucket provisioning or bucket policy: location, soft delete, retention,
  versioning, encryption, and hierarchical namespace.
- Parallel upload of one large file. This iteration uploads several files at
  the same time, and each file as one stream.
- A guide for Cloud Storage FUSE as a `pvc` store, which is a separate change.

## Proposal

A `gcs` store is a third kind of `SnapshotStore`. It names a bucket and an
optional prefix.

**Same flows as S3.** This SNEP adds no new flow. Checkpoint, restore, and
cleanup work exactly as for an `s3` store, with a GCS bucket in place of the
S3-compatible store. The system diagram and the sequence diagrams in
[SNEP-237: Overview and flows](../237-s3-storage/README.md#overview-and-flows)
apply as drawn, with one change: in place of the credential Secret, PageBroker
and the operator get a projected token and a credential configuration, as
described below. Everything that SNEP-248 defines for a store also applies
without change. That includes the store binding, the access check, the `Ready`
condition, and the protection finalizer. It also includes `reclaimPolicy`,
`allowedNamespaces`, the `.origin` and `.retained` files, sharing between
clusters, and the default store. What is new is limited to how Snapshot
authenticates to GCS and the tools that move the data.

**Registering a store.** The administrator creates the bucket and grants object
access on it to the identities of PageBroker and the operator. Then the
administrator creates the store. The operator computes the store ID from the
bucket and the prefix, and runs the access check. When the check passes, the
store becomes `Ready`.

**Identity.** PageBroker and the operator each authenticate as their own
Kubernetes service account, through Workload Identity Federation for GKE. The
Helm chart mounts a projected token and a credential configuration into each
of them. The client libraries exchange the token at the Security Token Service
(STS). This path does not use the metadata server, so it also works for
PageBroker on the host network.

**What differs from S3.** The agent sends PageBroker the bucket and the prefix,
as it sends the location of an S3 store. The artifact layout and the index
format are the same as for S3. Only the credentials and the tools differ:

| Operation | `s3` store | `gcs` store |
| --- | --- | --- |
| Credentials | A Secret, or the workload identity of the Snapshot Pods | The identity of the Snapshot Pods; no Secret |
| Upload | rclone S3 backend, multipart upload of each file | rclone GCS backend, several files at once, one resumable upload for each file |
| Restore | Model Streamer S3 reader | Model Streamer GCS reader |
| Create-only write | `If-None-Match: *` | `ifGenerationMatch=0`; see [Create-Only Writes](#create-only-writes) |
| Cleanup and access check | AWS SDK for Go, in the operator | Go GCS client, in the operator |

### Limitations, Risks, and Mitigations

| Risk | What goes wrong | How the design handles it |
| --- | --- | --- |
| Node identity on the host network | PageBroker runs on the host network, which the GKE metadata server does not serve. Through the metadata server, a client gets the service account of the node, which all host-network Pods share. | PageBroker exchanges its projected token at STS, without the metadata server. Without the GCS identity, GCS stores are refused. The service account of the node is never used. |
| Create-only writes need an rclone change | rclone 1.76.1 cannot send `ifGenerationMatch=0` for `index.json` and `.origin`. | A small change to the GCS backend of rclone adds it, as its S3 backend already sends `If-None-Match`. Alpha waits for an rclone release with the change; see [Create-Only Writes](#create-only-writes). |
| One stream for each file | rclone uploads each file as one stream, at 70 to 110 MB/s. A 71 GB file took 17 minutes, but the operator fails a checkpoint 5 minutes after the source Pod ends. | PageBroker uploads several files at once: a 6 GB snapshot at sleep level 2 published in 56 seconds. Issue [#748](https://github.com/ai-dynamo/snapshot/issues/748) would make the window configurable for every store. |
| Bucket settings keep or lock data | Soft delete and versioning keep deleted data, and bill for it. A retention policy blocks deletion. A bucket with hierarchical namespace keeps empty folders. | Document the settings: soft delete off or short, a lifecycle rule for old versions, no retention policy, and a flat bucket. A blocked deletion retries, as on S3. |
| Rollback | After a downgrade to a release without GCS support, snapshots in GCS stores cannot be captured or restored. The earlier release cannot reach GCS, so the data in the bucket stays. | Before a downgrade, switch the default store and workloads off GCS stores. After upgrading again, recreate the store with the same bucket and prefix. It gets the same store ID, so the existing snapshots are found again. |
| CI has no GCS project | The emulator in CI does not cover the identity path. | The initial implementation is validated on GKE, including the identity path, with logs on its pull requests. llm-d plans to add a GCS store to its nightly end-to-end tests on GKE to test this feature. |

## Design Details

### API

#### SnapshotStore

`SnapshotStoreSpec` gets an optional `gcs` block. Exactly one of `pvc`, `s3`,
and `gcs` is set, and a store cannot change from one block to another. The
bucket and the prefix are the store ID inputs, and CEL transition rules make
them immutable. The code below shows the changed rules and the new type:

```go
// +kubebuilder:validation:XValidation:rule="[has(self.pvc), has(self.s3), has(self.gcs)].exists_one(x, x)",message="exactly one of pvc, s3 or gcs must be set"
// +kubebuilder:validation:XValidation:rule="has(self.pvc) == has(oldSelf.pvc) && has(self.s3) == has(oldSelf.s3) && has(self.gcs) == has(oldSelf.gcs)",message="the store block cannot change between pvc, s3 and gcs"
type SnapshotStoreSpec struct {
    ReclaimPolicy     ReclaimPolicy      `json:"reclaimPolicy,omitempty"`
    PVC               *PVCStoreSpec      `json:"pvc,omitempty"`
    S3                *S3StoreSpec       `json:"s3,omitempty"`
    // GCS stores snapshots in a Google Cloud Storage bucket.
    GCS               *GCSStoreSpec      `json:"gcs,omitempty"`
    AllowedNamespaces *AllowedNamespaces `json:"allowedNamespaces,omitempty"`
}

// Bucket and Prefix identify the store and cannot change. An absent and an
// empty prefix are the same.
// +kubebuilder:validation:XValidation:rule="self.bucket == oldSelf.bucket && (has(self.prefix) ? self.prefix : '') == (has(oldSelf.prefix) ? oldSelf.prefix : '')",message="bucket and prefix are immutable"
// +kubebuilder:validation:XValidation:rule="!has(self.prefix) || !self.prefix.split('/').exists(p, p == '.' || p == '..')",message="prefix must not contain a . or .. segment"
type GCSStoreSpec struct {
    // Bucket holds the snapshots: lowercase letters, digits, '-', '_' and
    // '.', starting and ending with a letter or digit.
    // +kubebuilder:validation:Required
    // +kubebuilder:validation:MinLength=3
    // +kubebuilder:validation:MaxLength=222
    // +kubebuilder:validation:Pattern=`^[a-z0-9][a-z0-9._-]*[a-z0-9]$`
    Bucket string `json:"bucket"`

    // Prefix is the object name prefix that holds the snapshots. It is
    // relative; empty is the bucket root. Same rules as the S3 prefix.
    // +kubebuilder:validation:MaxLength=384
    // +kubebuilder:validation:Pattern=`^([!-.0-\[\]-~]+(/[!-.0-\[\]-~]+)*)?$`
    // +optional
    Prefix string `json:"prefix,omitempty"`
}
```

The block has no credentials field. Every GCS store uses the GCS identity of
the installation; see [Security](#security).

The existing `Ready` reasons apply. `CredentialsUnavailable` means that the GCS
identity is not set up, or that the token exchange failed. `StoreUnreachable`
names the failed step of the access check and the HTTP status.

#### Store Identity

The store ID is `store-v1-` followed by the lowercase hex SHA-256 of four
length-prefixed fields, with the encoding that SNEP-237 defines. The fields are
`"snapshot.store/v1"`, `"gcs"`, the bucket, and the normalized prefix. The
prefix is normalized with the S3 rules.

The endpoint is not an input. A bucket name is globally unique, and every GCS
endpoint reaches the same bucket.

`api/storage` gets a `GCS` type with `StoreID()`. The shared vectors in
`api/storage/testdata/identity.json`, and the PageBroker copy of that file, get
GCS cases. `PodSnapshot`, `SnapshotJob`, and `PodSnapshotContent` do not
change.

**Store uniqueness.** The duplicate and nesting checks of SNEP-248 work as for
S3, with the bucket as the location key. One case needs an addition. A GCS
bucket can also be registered as an `s3` store, through the XML API of GCS.
The two stores then reach the same objects, but they have different location
keys, so the operator never compares them. The nesting check needs that
comparison. Each store keeps its snapshots in its own `artifacts/` directory,
and deleting a snapshot removes its directory there. A store that lies inside
that directory loses its snapshots. For example, take an `s3` store on bucket
`ckpt` with prefix `team`, and a `gcs` store on `ckpt` with prefix
`team/artifacts/<content UID>`. Without an addition, both are accepted, and
deleting that content of the `s3` store deletes every snapshot of the `gcs`
store.

For the nesting check, an `s3` store whose endpoint is a host under
`googleapis.com` therefore gets the location key of a `gcs` store on the same
bucket. That covers the global endpoint `https://storage.googleapis.com`,
regional endpoints such as `https://storage.us-central1.rep.googleapis.com`,
locational endpoints such as `https://us-central1-storage.googleapis.com`, and
Private Service Connect endpoints. A store inside the `artifacts/` directory of
an older store is then `InvalidLocation`, whichever kind each store is. Store
IDs do not change. Other names for the bucket, such as a custom DNS alias, are
not detected, as SNEP-248 notes for two hostnames of one bucket. Two such
stores at the same prefix are both accepted. As SNEP-248 explains for two
hostnames, that is harmless, because a sweep keeps every directory whose
content exists in the cluster.

#### PageBroker Protocol

The agent resolves a GCS store and sends its location in the `StorageBackend`
selector, as for S3: with a target or an existing artifact. `Commit` and
`Abort` name the transaction. The agent reads no Secret or ConfigMap for a GCS
store, and its Role does not change. The message carries no credential,
because PageBroker uses its own identity:

```protobuf
message GcsStorage
{
  string bucket = 1;
  string prefix = 2;  // Normalized; empty is the bucket root.
}
message StorageBackend
{
  oneof kind
  {
    FilesystemStorage filesystem = 1;
    S3Storage s3 = 2;
    GcsStorage gcs = 3;
  }
}
```

As for S3, a reply carries only the store ID and the artifact handle. The
agent's `samePublication()` compares a GCS publication by those two fields, as
it does for S3.

Most of the S3 backend of PageBroker does not depend on S3: the fixed index
key, the index format, the idempotent `Commit`, `.origin`, and
`GetArtifactMetadata`. A first change, with no change in behavior, moves this
code into a shared object store layer, with S3 as its first transport. GCS
becomes a second transport. PageBroker needs no startup GCS store, because
every request names its GCS store. The transports differ in these ways:

- **Uploads.** rclone runs its GCS backend with the identity of PageBroker,
  uniform bucket-level access, and literal object names. GCS uploads take the
  same `uploadActiveFiles` permits as S3 uploads. Each file is one resumable
  upload, so PageBroker uploads several files of a batch at the same time. For
  each file in flight, the Google client in rclone holds a 16 MiB chunk,
  outside the buffers that `--max-buffer-memory` limits. PageBroker therefore
  sets the number of files in flight so that their chunks fit the share of
  `uploadBufferBytes` that each rclone process gets, as for S3. Today, the
  share must hold one padded S3 part: at least 9 MiB, for the smallest part of
  8 MiB. One GCS chunk needs 16 MiB, so with the GCS identity set, each rclone
  process needs at least 16 MiB. The chart checks this when it renders, before
  any Pod restarts, so existing stores keep running. PageBroker refuses GCS
  requests below that share instead of refusing to start. Installations
  without GCS keep the 9 MiB minimum. A checkpoint is limited to 1 TiB
  (`kMaxCheckpointBytes`), as for S3, although GCS accepts objects of up to
  5 TiB.
- **Restores.** The GCS reader of Model Streamer stages the
  `gs://<bucket>/<key>` objects. The native session gets no credentials and
  uses the identity of PageBroker. GCS stores get their own reader defaults:
  16 readers with 8 requests each. With them, the download of an 80 GB
  snapshot took 18.8 seconds. With the S3 defaults, it took 48 seconds. In
  the S3 plugin of Model Streamer, ending one session stops the S3 clients of
  every session, so PageBroker ends sessions together, once none of them is
  reading. Until tests show that the GCS plugin does not need this, GCS
  sessions follow the same rule.

An earlier PageBroker ignores the unknown `gcs` field, finds no storage kind,
and refuses the request before any I/O.

#### Create-Only Writes

SNEP-237 and SNEP-248 need create-only writes for three objects. PageBroker
publishes `index.json` last. PageBroker and the operator write `.origin` when it
is absent. The operator writes `.retained`. GCS supports create-only writes with
the precondition `ifGenerationMatch=0`:

- The Go client of the operator sets the precondition on `.origin` and
  `.retained`. A `412 Precondition Failed` means that the marker exists.
- PageBroker writes `index.json` and `.origin` with the precondition, through
  rclone, as it sends `If-None-Match: *` for S3. rclone 1.76.1, which
  PageBroker pins, cannot send it yet. A small change to the GCS backend of
  rclone maps the upload header `x-goog-if-generation-match` to the
  precondition, as its S3 backend maps `If-None-Match`. Alpha needs a pinned
  rclone release with that change.
- Publication then works as for S3, in the shared object store layer.
  PageBroker reads the index before the write and after a failed write. The
  same bytes confirm a retry, different bytes return `TRANSACTION_CONFLICT`,
  and a write that cannot be confirmed returns `OUTCOME_UNKNOWN`.

#### Maintenance

The operator builds a GCS maintenance backend for each GCS store, as it builds
an S3 backend for each S3 store. The backend implements the existing `Backend`
interface with the Go GCS client, `cloud.google.com/go/storage`:

- `Delete` lists the objects under `<prefix>/artifacts/<content UID>/` and
  deletes them with bounded concurrency. `DeleteHandles` does the same below
  each handle. A missing object counts as deleted. Any other failure keeps the
  finalizer and requeues the work item.
- `Candidates` lists `<prefix>/artifacts/` with the delimiter `/`.
- `ReadMarker` and `WriteMarker` read and create `.origin` and `.retained`.
- `ArtifactExists` reads the `index.json` of the handle.

The access check uses the same client. It writes
`artifacts/.access-check-<cluster ID>`, reads it back, finds it in a listing of
at most one object, and deletes it.

### Security

**No stored credential.** No component creates, mounts, or reads a Secret for a
GCS store. The credential configuration names the token file, the STS
endpoint, and the audience, and holds no secret. The short-lived access tokens
stay in the memory of PageBroker, its rclone child processes, and the operator.
They never reach the agent, a request, a status, an event, or a log.

**Identity.** `GOOGLE_APPLICATION_CREDENTIALS` names the credential
configuration that the chart builds. The client libraries then use only that
file and never ask the metadata server, so a failed exchange fails the
operation. Without the GCS identity, the operator sets GCS stores to
`Ready=False` with `CredentialsUnavailable`, and PageBroker refuses GCS
requests. This matches the S3 rule that excludes instance metadata. The chart
builds this configuration:

```json
{
  "type": "external_account",
  "audience": "identitynamespace:<project>.svc.id.goog:https://container.googleapis.com/v1/projects/<project>/locations/<location>/clusters/<cluster>",
  "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
  "token_url": "https://sts.googleapis.com/v1/token",
  "credential_source": { "file": "/var/run/secrets/snapshot/gcs-identity/token" }
}
```

The audience of the projected token is the workload identity pool,
`<project>.svc.id.goog`, so the token is not valid for the Kubernetes API. The
STS audience names the pool and the identity provider of the cluster. The Cloud
Storage FUSE CSI driver takes the same provider URL for host-network Pods. The
prototype verified this configuration on GKE 1.36.

**Permissions.** Grant roles on the bucket, not on the project:

| Component | Principal | Permissions on the bucket | Predefined role |
| --- | --- | --- | --- |
| PageBroker | `principal://iam.googleapis.com/projects/<number>/locations/global/workloadIdentityPools/<project>.svc.id.goog/subject/ns/<snapshot-namespace>/sa/<agent-service-account>` | `storage.objects.create`, `get`, `list`, `delete` | `roles/storage.objectUser` |
| Operator | The same form, with the service account of the operator | `storage.objects.create`, `get`, `list`, `delete` | `roles/storage.objectUser` |

GCS needs `storage.objects.delete` to replace an object. PageBroker needs it,
because a retried upload replaces the objects that it wrote before. The
operator needs `create` for the access check and the markers. The agent
container gets no token and needs no Google permission.

**Who holds the identity.** Anyone who can run a Pod as the service account of
the agent or of the operator can reach the bucket. In Workload Identity
Federation for GKE, the clusters of a project also share the pool
`<project>.svc.id.goog`. A grant to `ns/snapshot/sa/snapshot` therefore applies
to that service account in every cluster of the project. Clusters that must not
share a bucket need different namespaces or service account names for Snapshot.

**Data.** A snapshot holds process memory, which can include model weights,
prompts, and secrets. Keep public access prevention and uniform bucket-level
access on the bucket. Customer-managed encryption keys need no change in
Snapshot.

The rules of SNEP-248 for who can create a store and for shared stores do not
change. A store can name any bucket that the Snapshot principals can reach, so
grant them access only to checkpoint buckets.

### Configuration

A GCS store is configured in two places, as an S3 store is:

- **The Helm chart of Snapshot** (`charts/snapshot`) sets up the GCS identity
  of PageBroker and the operator, once for the installation. It can also make
  a bucket the default store.
- **`SnapshotStore` objects** add buckets at any time. A `gcs` store holds no
  identity. Every GCS store uses the identity of the installation, and the
  administrator grants that identity access to each bucket.

The chart gets a `storage.gcs` block:

```yaml
storage:
  type: gcs              # pvc, s3 or gcs
  gcs:
    # The default store, used when storage.type is gcs.
    bucket: ""
    prefix: ""
    identity:
      # The identity provider of the cluster, for example
      # https://container.googleapis.com/v1/projects/<project>/locations/<location>/clusters/<cluster>
      # Required for any GCS store, with any storage.type.
      identityProvider: ""
      # Lifetime of the projected token. Kubernetes rotates the token before it
      # expires. At least 600.
      tokenExpirationSeconds: 3600
```

The chart applies these rules:

- `storage.type: gcs` creates the default store from `bucket` and `prefix`, and
  requires `operator.bindNewContents: true`, as `s3` does. No checkpoint PVC is
  mounted, so non-target artifacts are not supported, as with an S3 default.
- The chart sets up the GCS identity when `identityProvider` is set. An
  installation with a PVC or S3 default store can therefore add GCS stores.
- The chart renders the credential configuration into a ConfigMap. It takes
  the project from `identityProvider`.
- The chart mounts the credential configuration and a projected token into the
  PageBroker container and the operator, and sets
  `GOOGLE_APPLICATION_CREDENTIALS`. A change restarts both.
- The render fails without `bucket` or `identityProvider` for
  `storage.type: gcs`, with `tokenExpirationSeconds` below 600, and, with the
  GCS identity set, when each rclone process would get less than 16 MiB of
  `uploadBufferBytes`.
- The limits in `pageBroker.s3.limits` on transactions, staging, and
  concurrent uploads also apply to GCS stores.

This `SnapshotStore` adds a bucket for team A. Only the `team-a` namespace can
use it, and its `PodSnapshot`s select it with `snapshotStoreName: team-a-gcs`.
Workloads that name no store keep using the default store:

```yaml
apiVersion: nvidia.com/v1alpha1
kind: SnapshotStore
metadata:
  name: team-a-gcs
spec:
  allowedNamespaces:
    from: List
    names:
      - team-a
  gcs:
    bucket: team-a-snapshots
    prefix: snapshots
```

The change is additive, and an upgrade needs no migration. The documentation
gets a GCS section in `docs/operate/configure-storage.md`, rows in the API and
Helm references, and a row in Prerequisites.

### Performance and Scalability

Restore is the critical path, because it runs at every scale-out. The prototype
compared the native GCS path with a `pvc` store on Cloud Storage FUSE, on the
same two H100 nodes. The workload was Qwen3-32B on vLLM at sleep level 2, with
a snapshot of 6 GB in 220 objects. See [Measurement Setup](#measurement-setup).
The results are:

| Measurement | Native GCS prototype | `pvc` store on FUSE |
| --- | ---: | ---: |
| Restore, from Pod scheduled to Ready | 20 s | 25 to 27 s |
| Snapshot read rate during a restore | 2.1 to 2.5 GB/s, into memory staging | 0.5 to 0.7 GB/s, CRIU reads the mount |
| Two restores at the same time, one on each node | 24 s each | 26 to 27 s |
| Publication | 56 s (107 MB/s) | 107 s (56 MB/s) |
| Peak memory of PageBroker during a restore | 6.6 GB (staging) | None for the snapshot |

We also measured a snapshot with the weights inside, on the same node type and
across two zones. It was 80 GB, with one file of 71 GB. The restore took 66
seconds, and the publication took 1,020 seconds, at about 71 MB/s. A `pvc`
store on Filestore restored it in 49 seconds and published it in 256 seconds.
On FUSE, the operator failed the checkpoint 5 minutes after the source Pod
ended, with 24 GB published.

These measurements have limits:

- Each store had one capture, and each restore scenario ran once or twice.
- The prototype ran on v0.3.0, and release v0.4 changed the restore sessions.
  We repeat the measurements on the ported code before alpha is complete.

The design scales as follows:

- **Uploads.** `uploadActiveFiles` and `uploadBufferBytes` bound the uploads of
  the process, for S3 and GCS stores together. One stream limits a large file:
  one 8 GiB object uploaded at 92 MB/s.
- **Restores.** The GCS reader keeps up to 16 × 8 requests in flight on each
  node. Staging memory equals the size of the snapshot, as for S3. Nodes that
  restore one snapshot often can use the node cache of [SNEP-1001: Restore
  from a Local Checkpoint Copy](../1001-local-copy-restore/README.md).
- **Cleanup.** The Go client deletes one object for each request, so the
  operator deletes the objects of one content with bounded concurrency.

### Monitoring

GCS stores need no new metric, event, or condition:

- The `Ready` condition of the `SnapshotStore` uses the existing reasons. The
  message of a failed check names the step and the HTTP status.
- `snapshot_store_ready{store}` and `snapshot_store_bound_contents{store}`
  cover GCS stores.
- A failed checkpoint or restore reports `ACCESS_DENIED` or
  `STORAGE_UNAVAILABLE`, as today. A failed token exchange adds
  `GCS credentials did not resolve`.

The troubleshooting pages get entries for credentials that do not resolve and
for a denied permission.

### Dependencies

This SNEP depends on these components and features:

- [SNEP-248](../248-snapshot-store/README.md): `SnapshotStore`, the
  per-request `StorageBackend`, and the access check.
  [SNEP-237](../237-s3-storage/README.md): the artifact layout, the index, and
  maintenance.
- rclone, which the PageBroker image already pins (1.76.1 on `main`). Its GCS
  backend is part of the same binary. Alpha needs a release with the
  precondition change; see [Create-Only Writes](#create-only-writes).
- The GCS reader of Model Streamer, `libstreamergcs.so`, from the pinned SDK
  archive (0.18.1 on `main`). The image adds the library and its notices. The
  prototype used SDK 0.17.0, so its support for a credential configuration in
  0.18.1 needs a check.
- The Go GCS client, `cloud.google.com/go/storage`, in the operator, with
  Application Default Credentials.
- Workload Identity Federation for GKE on the cluster. Node pools do not need
  the GKE metadata server.
- No new driver, CUDA, or Kubernetes version.

### Test Plan

The tracking issue is
[#1632](https://github.com/ai-dynamo/snapshot/issues/1632). Implementation and
test issues follow when this SNEP is accepted.

Unit tests cover each component:

- **API:** CEL accepts exactly one of `pvc`, `s3`, and `gcs`, and refuses a
  change of block, bucket, or prefix. The bucket and prefix rules hold. The GCS
  vectors are the same in the Go file and in the PageBroker copy.
- **Operator:** the store ID and location of a GCS store, `DuplicateStore`, and
  `InvalidLocation`. For a `gcs` store and an `s3` store on the same bucket,
  at the global, a regional, or a locational GCS endpoint, a nested store is
  `InvalidLocation`, and a store at the same prefix is accepted. The access
  check fails at each step against a fake GCS API, and reports
  `CredentialsUnavailable` without the GCS identity. A `412` on a marker means
  that it exists. Deletion, sweeps, and the default store from
  `storage.type: gcs` work.
- **Agent:** a `gcs` store becomes `GcsStorage`, without a Secret read.
- **PageBroker:** request validation, the rclone environment for GCS, `gs://`
  locators, and the error mapping. A `412` with the same index confirms a
  retry, and a different index returns `TRANSACTION_CONFLICT`.
- **Chart:** the GCS identity renders the right volumes, environment, and
  ConfigMap. Without GCS, nothing renders. The render fails for missing values.

An end-to-end test runs in CI without a Google account. The GPU suite
(`e2e.yaml`) runs the S3 store tests against MinIO in the test cluster. It
runs the same tests for a GCS store against a GCS emulator: a GCS store
checkpoints and restores, a deletion and a sweep remove the data, and `Retain`
keeps it. Another test uses an S3 store and a GCS store at the same time on
one PageBroker: uploads stay within the shared limits, and cancelling one
restore lets the other finish. The emulator does not authenticate, so these
tests cover the data path and not the identity. Choosing an emulator that
works with rclone, the GCS reader of Model Streamer, and the Go client is part
of the alpha work.

The initial implementation is validated end to end on a GKE cluster with GPU
nodes. Its pull requests include the logs of the agent, PageBroker, and the
operator, the status of the store, and the timings. The validation covers
these scenarios:

- An installation with Workload Identity Federation for GKE and no Secret for
  storage.
- A `SnapshotJob` publishes a vLLM snapshot, and a Pod in another zone restores
  it. A deletion and a sweep remove the data, and `Retain` keeps it.
- A store whose operator principal has no access stays `Ready=False`. A
  PageBroker without access fails before the capture, with `ACCESS_DENIED`.
- An upload and a restore run longer than one token lifetime, with
  `tokenExpirationSeconds: 600`.
- PageBroker cannot read a bucket that only the node service account can read.
- A PVC default store with one GCS store.

Downstream, llm-d runs nightly end-to-end tests of its guides on GKE. It plans
to add a test with a GCS store, which keeps covering the identity path after
the initial implementation.

### Graduation Criteria

The proposal has three maturity stages. Alpha is the first release. It is
opt-in, because a GCS store exists only when an administrator creates one.

- **Alpha:** the `gcs` block, its store ID, and its CEL rules. The default
  store from `storage.type: gcs`. Workload Identity Federation for GKE as the
  identity. Publication with a generation precondition, restore, cleanup,
  markers, and the access check. Unit and emulator tests run in CI. The initial
  implementation is validated on GKE, with logs on its pull requests. The
  documentation covers configuration, permissions, and bucket settings. Like
  the `s3` block, alpha needs `operator.bindNewContents` and
  `pageBroker.artifactAddressing`.
- **Beta:** a publication of large files fits the capture window
  ([#748](https://github.com/ai-dynamo/snapshot/issues/748)). A recurring
  end-to-end test on GKE covers GCS stores, in this project or in a downstream
  project such as llm-d.
- **GA:** follows the maturity of the `SnapshotStore` API. Upgrade and rollback
  are documented.

## Alternatives

Besides the two options in [Motivation](#motivation), we considered these
designs:

- **An `s3` store with OAuth tokens, through the XML API.** The S3 clients of
  rclone and Model Streamer sign requests with Signature Version 4 only.
  Rejected: a token would have to be injected and refreshed outside both tools.
- **google-cloud-cpp linked into PageBroker.** This would give create-only
  writes and parallel uploads of one file. Rejected for this iteration:
  PageBroker uses rclone for S3 uploads and no longer builds or links the AWS
  C++ SDK, and this would add a C++ SDK back for GCS only. Create-only writes
  can come from a change to rclone, and large files fit once
  [#748](https://github.com/ai-dynamo/snapshot/issues/748) makes the capture
  window configurable.

## Appendix

### Measurement Setup

The H100 measurements used this setup:

- GKE 1.36.6, one zone, two `a3-highgpu-1g` Spot nodes with one H100 each,
  driver 580.196.07, and containerd 2.3.7.
- Qwen3-32B in bf16 on `vllm/vllm-openai:v0.31.0`, with the llm-d snapshot
  wrapper at sleep level 2. After a restore, the wrapper reloaded the weights
  with Run:ai Model Streamer from a bucket in the same region.
- The native path ran the prototype, based on v0.3.0, with a flat bucket. The
  FUSE path ran v0.3.2 without change, with the Cloud Storage FUSE CSI driver
  and a bucket with hierarchical namespace. Both buckets had soft delete off.
- Each node read the snapshot for the first time, or after its page cache was
  dropped.

The 80 GB measurement used the reference vLLM application of Snapshot and
v0.3.0.
