# API Reference

This page describes Snapshot's custom resources and the Pod contract for
checkpoint and restore. The custom resources use `nvidia.com/v1alpha1`.

To see how these fit together, read [Core Concepts](../overview/core-concepts.md).
To use them in a checkpoint and restore, follow
[Using Snapshot](../using-snapshot/README.md). For chart settings, see
[Helm Chart Values](helm-values.md).

## Custom Resources

| Kind                 | Scope      | Short name        | Created by                                   |
|----------------------|------------|-------------------|----------------------------------------------|
| `PodSnapshot`        | Namespaced | `podsnap`         | The caller (or a controller / `SnapshotJob`) |
| `PodSnapshotContent` | Cluster    | `podsnapcontent`  | The operator only                            |
| `SnapshotJob`        | Namespaced | `snapjob`         | The caller                                   |
| `SnapshotStore`      | Cluster    | `snapstore`       | The administrator, or the operator for the default store |
| `SnapshotCachePolicy` | Cluster | — | The administrator |
| `SnapshotNodeCache` | Cluster | — | The operator; named after its Node |
| `SharedSnapshot`     | Cluster    | `sharedsnap`      | The administrator                            |
| `PodGroupSnapshot`   | Namespaced | `podgroupsnap`    | The caller                                   |
| `PodGroupSnapshotContent` | Cluster | `podgroupsnapcontent` | The operator only |
| `PodGroupRestore`    | Namespaced | `podgrouprestore` | The operator only |

Each resource's `spec` is immutable after creation, except those of
`SnapshotStore`, `SharedSnapshot`, `SnapshotCachePolicy`, and `SnapshotNodeCache`.
The location fields and the backend of a store are immutable. You can edit
`reclaimPolicy`, `allowedNamespaces`, and the S3 access settings. On a
`SharedSnapshot`, you can edit only `allowedNamespaces`.

### SnapshotCachePolicy

Selects snapshots to copy onto nodes. It has no status. See
[managed copies](../operate/configure-storage.md#manage-copies-with-policies).

| `spec` field | Type | Required | Description |
| --- | --- | --- | --- |
| `nodeSelector` | map[string]string | no | Node labels that must all match; omission selects all nodes. |
| `snapshots` | list | yes | At least one selection. |
| `snapshots[].namespace` | string | yes | Namespace of the selected PodSnapshots. |
| `snapshots[].name` | string | no | Select one PodSnapshot by name; cannot be used with `selector`. |
| `snapshots[].selector` | map[string]string | no | Nonempty set of PodSnapshot labels that must all match. Omit both name and selector to select the whole namespace. |

### SnapshotNodeCache

The operator owns `spec`; the node agent owns `status`. Each list holds up to
500 content UIDs. The operator grants at most one fill per node at a time.

| Field | Type | Description |
| --- | --- | --- |
| `spec.snapshots` | list | Desired copies, keyed by `contentUID`. |
| `spec.snapshots[].namespace`, `.name` | string | PodSnapshot alias shown for the copy. |
| `spec.snapshots[].contentName`, `.contentUID` | string | Immutable source content identity. |
| `spec.snapshots[].artifactUID` | string | Required source UID. The operator uses the content UID for native copies and the UID in the artifact handle for imports. |
| `spec.snapshots[].policies` | []string | Up to four selecting policy names. |
| `spec.snapshots[].unlistedPolicyCount` | int32 | Additional selecting policies. |
| `spec.source` | object | Only this field authorizes a fill. Absent while the node has no grant. |
| `spec.source.contentUID` | string | Content UID of the listed copy the node may fill. |
| `spec.source.from` | string | `Store` to read from the snapshot store. |
| `spec.source.grantUID` | UUID | Unique ID for one fill attempt. Older sources can omit it. |
| `spec.source.grantedAt` | timestamp, optional | When the operator granted this source. Older grants can omit it. |
| `spec.unlistedSnapshotCount` | int32 | Selected copies beyond the list limit; these are not filled. |
| `status.initialized` | boolean, optional | The agent cleared the managed cache for this object. Until true, the operator withholds grants. Recreating the object clears all local copies. |
| `status.lastGrantUID` | UUID, optional | Last grant the agent claimed or settled. The agent cannot reuse it. |
| `status.updatedAt` | timestamp | Time of any status write. Periodic heartbeats follow the [grant rules](../operate/configure-storage.md#manage-copies-with-policies). |
| `status.used`, `.maxSize` | quantity | Accounted Ready and Removing bytes, and configured limit. Each local directory counts once. |
| `status.snapshots` | list | Tracked copies, keyed by `contentUID`. |
| `status.snapshots[].namespace`, `.name` | string | Display alias of the copy. |
| `status.snapshots[].contentUID` | string | Content UID of the copy. |
| `status.snapshots[].artifactUID` | string | Source UID for the fill. |
| `status.snapshots[].state` | string | `Pending` waits for a fill or retry. `Filling` marks an admitted attempt. `Ready` can serve while selected. `Removing` authorizes cleanup. `Failed` stops automatic attempts. |
| `status.snapshots[].reason` | string | For Failed: `SizeLimit`, `RetriesExhausted` or `Missing`. |
| `status.snapshots[].message` | string | Last failure; limited to 256 characters. |
| `status.snapshots[].attempts` | int32 | Failed attempts, from zero to three. |
| `status.snapshots[].lastTransitionTime` | timestamp | Time of row creation or the last state change. Older rows can omit it. |
| `status.snapshots[].lastFailureTime` | timestamp | Time from which the operator measures the minimum retry delay. |
| `status.snapshots[].size` | quantity | Bytes counted while Ready or Removing. |

Rows and selections use the local `PodSnapshotContent` UID as the key.
Each content has its own managed directory under that UID, even for imports.
A selection can have no status row until the operator grants a fill.
The agent checks the granted destination first. The first report can be
`Ready`, `Filling`, or `Failed` with reason `SizeLimit`. A timeout leaves
the check unresolved and the grant unused.

Before a download, the agent also checks other selected copies without
rows to account for space in use. If a checked copy must wait for a fill,
the agent records `Pending` with zero attempts and the checked `artifactUID`.
Only the granted copy can start a download.

The agent also records `artifactUID` when it starts a fill or finds an existing
copy. It keeps the UID for `Ready`, `Removing`, and `Failed` with reason `Missing`.
If the source lookup failed, a withdrawn copy can enter `Removing` without
an `artifactUID`.

The operator releases the slot after each completed attempt. It can issue
a fresh grant at least one minute after the first failure or five minutes
after the second. The third failure gives `Failed` with `RetriesExhausted`. Cancellation
and `SizeLimit` do not add an attempt.

Withdrawal stops new restores from using the copy. After `Removing` is
confirmed, cleanup continues through reselection and restart. Its bytes stay
counted until cleanup completes and the row is removed.

### PodSnapshot

The namespaced binding for one container's snapshot; consumed by restore.

`spec`: set exactly one of `source.podRef` and `source.sharedSnapshotRef`. With
`source.sharedSnapshotRef`, the `PodSnapshot` checkpoints no pod, and
`checkpointRetryLimit`, `containers`, `snapshotStoreName` and `podGroup` are
not allowed.

| Field                      | Type     | Required | Description                                                                                                         |
|----------------------------|----------|----------|---------------------------------------------------------------------------------------------------------------------|
| `source.podRef.name`       | string   | with `podRef` | Name of the source pod, in the same namespace. |
| `source.podRef.uid`        | string   | no       | UID of the source pod, so the agent dumps that exact pod and not a same-named recreation.                           |
| `source.podRef.containers` | []string | with `podRef` | Container(s) to checkpoint. Exactly one in `v1alpha1`; each must be a DNS label. |
| `source.sharedSnapshotRef.name` | string | with `sharedSnapshotRef` | Name of a [SharedSnapshot](#sharedsnapshot). The operator binds the `PodSnapshot` to its snapshot when the `SharedSnapshot` allows this namespace. |
| `checkpointRetryLimit`     | int32    | no       | Maximum retries for a failed standalone checkpoint, up to 10. An unset value uses `config.checkpoint.defaultRetryLimit`. Set `0` to disable retries. |
| `containers`               | []ContainerSnapshotConfig | no       | Settings for a checkpointed container, by `name`. At most one entry. See [Container settings](#container-settings). |
| `snapshotStoreName`        | string   | no       | The `SnapshotStore` that holds the snapshot. Empty means the default store. See [SnapshotStore](#snapshotstore). |
| `podGroup` | PodGroupSnapshotMembership | no | Coordinated checkpoint membership. Omitted means standalone. See [Pod Group Membership](#pod-group-membership). |

`status`:

| Field                      | Type        | Description                                                                                                              |
|----------------------------|-------------|--------------------------------------------------------------------------------------------------------------------------|
| `boundSnapshotContentName` | string      | Name of the bound cluster-scoped `PodSnapshotContent`; unset until the agent binds it.                                   |
| `conditions`               | []Condition | `Ready` (checkpoint and binding complete, snapshot usable for restore) and `Failed` (checkpoint or binding failed terminally). |

### PodSnapshotContent

The cluster-scoped record of one container's snapshot. The operator creates it
when it binds a `PodSnapshot` that checkpoints a pod, or for a `SharedSnapshot`
that imports a snapshot. Callers never create it.

`spec`: `snapshotRef` and `source` are set together. Both are absent on
imported content, which describes a snapshot that this cluster did not
checkpoint. Imported content requires `storage` with a `snapshotStoreName` and
`reclaimPolicy: Retain`, and has no `checkpointRetryLimit` and no `podGroup`.

| Field                   | Type         | Required | Description                                                                                                                                                                                                      |
|-------------------------|--------------|----------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `snapshotRef.namespace` | string       | with `snapshotRef` | Namespace of the `PodSnapshot` that took the snapshot. |
| `snapshotRef.name`      | string       | with `snapshotRef` | Name of the `PodSnapshot` that took the snapshot. |
| `snapshotRef.uid`       | string       | no       | UID recorded at binding time, to detect a delete-and-recreate.                                                                                                                                                   |
| `source.podRef`         | PodReference | with `source` | The pod to dump (`name` / `uid` / `containers`). |
| `source.nodeName`       | string       | with `source` | Node the source pod runs on; selects the node agent that performs the dump. |
| `storage.storeID`       | string       | with `storage` | Backend-neutral store binding, immutable with the rest of `spec`. When `storage` is present, the ID must be `store-v1-` followed by 64 lowercase hexadecimal characters. Omitted by legacy filesystem producers. |
| `checkpointRetryLimit`  | int32                     | no       | The retry limit copied from the `PodSnapshot`. For standalone checkpoints, an unset value uses `config.checkpoint.defaultRetryLimit`.                                                          |
| `containers`            | []ContainerSnapshotConfig | no       | The `PodSnapshot`'s [container settings](#container-settings), with defaults filled in. Every restore of this checkpoint uses them, even after the `PodSnapshot` or `SnapshotJob` changes or is gone.            |
| `podGroup` | PodGroupSnapshotMembership | no | Coordinated checkpoint membership. Omitted means standalone. See [Pod Group Membership](#pod-group-membership). |

`status`:

| Field                                           | Type                         | Description                                                                                                                                                                                                                                |
|-------------------------------------------------|------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `conditions`                                    | []Condition                  | `Ready` (snapshot taken and usable for restore), `Failed` (checkpoint failed terminally), and `Started` (the checkpoint is about to change the workload). `Started` is never removed.                                                      |
| `startedContainerID`                            | string                       | Runtime ID of the container the checkpoint started on. Written once, with `Started`.                                                                                                                                                       |
| `source`                                        | CheckpointSource             | Where the snapshot was taken, written with `Ready`. Informational only: the restore compatibility gates compare the snapshot's manifest, not this block. Every field below is optional and absent when the value could not be read. |
| `source.node.name`                              | string                       | Node the source pod ran on.                                                                                                                                                                                                                |
| `source.node.architecture`                      | string                       | Node CPU architecture, as `GOARCH` spells it.                                                                                                                                                                                              |
| `source.node.kernelVersion`                     | string                       | Node kernel release.                                                                                                                                                                                                                       |
| `source.node.cpuFeatures`                       | []string                     | Instruction-set flags from the node's `/proc/cpuinfo` that every processor reported, such as `avx512f` on x86_64 or `sve2` on arm64, sorted.                                                                                               |
| `source.pod.image`                              | string                       | Container image reference the checkpoint ran.                                                                                                                                                                                                 |
| `source.pod.imageDigest`                        | string                       | Identifies which build of the image ran, which a mutable tag does not.                                                                                                                                                                     |
| `source.pod.memory`                             | string                       | Container memory limit; absent if it had none.                                                                                                                                                                                             |
| `source.pod.cpu`                                | string                       | Container CPU limit; absent if it had none.                                                                                                                                                                                                |
| `source.devices.nvidia.driverVersion`           | string                       | NVIDIA driver the checkpoint ran against.                                                                                                                                                                                                     |
| `source.devices.nvidia.instances[].productName` | string                       | GPU model as `nvidia-smi` reports it, one entry per GPU the checkpointed container could see.                                                                                                                                                  |
| `storage.artifacts`                             | []PublishedContainerArtifact | Optional confirmed publications, keyed by `containerName`. Requires `spec.storage`; container names must be checkpointed containers. Does not replace Ready/Failed conditions.                                                                    |
| `storage.artifacts[].containerName`             | string                       | Required container name; entries must be unique.                                                                                                                                                                                           |
| `storage.artifacts[].artifactHandle`            | string                       | Required opaque publication locator within the bound store, up to 4096 characters. Callers must not interpret it as a filesystem path.                                                                                                     |
| `boundPodSnapshots` | []{namespace, name, uid} | The `PodSnapshot` objects that can restore from this content. At most 64 entries. Only the operator writes it. A `PodSnapshot` that is not in the list cannot restore from the content, except the one in `spec.snapshotRef` while the list is empty. |
| `sharedSnapshots` | []{name, uid} | The `SharedSnapshot` objects that resolve to this content. At most 64 entries. Only the operator writes it. |

For group members, the node agent adds `nvidia.com/snapshot-source-cleanup`
before it records `Started`. This finalizer keeps the work order while the agent
completes the checkpoint or settles the recorded source container. The agent
removes it once the source is settled. See [A Pod Group Member Fails Without Reaching a Step](../troubleshooting/checkpoints.md#a-pod-group-member-fails-without-reaching-a-step).

### SnapshotStore

The cluster-scoped description of one place for snapshots. See
[Create a Store](../operate/configure-storage.md#create-a-store).

`spec`: set exactly one of `pvc` or `s3`. The `pvc` and `s3` blocks cannot
change to each other.

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `reclaimPolicy` | string | no | `Delete` | `Delete` removes the data of a snapshot with its content. `Retain` keeps it. The content copies the value when it binds, and the value cannot change on the content. |
| `pvc.claimName` | string | with `pvc` | — | The claim that holds the snapshots. The operator and every agent must mount it. Immutable. |
| `pvc.subPath` | string | no | claim root | The directory in the claim. Relative, with no `.`, `..` or `.claims` part. Immutable. |
| `s3.endpoint` | string | with `s3` | — | The service URL, with no path. Immutable. |
| `s3.region` | string | with `s3` | — | The region. Immutable. |
| `s3.bucket` | string | with `s3` | — | The bucket. Immutable. |
| `s3.prefix` | string | no | none | The key prefix. Immutable. |
| `s3.credentialsSecretRef` | {name, key} | no | workload identity | A Secret in the Snapshot namespace that holds a shared-credentials file. `key` defaults to `credentials`. |
| `s3.addressing` | string | no | `virtual` | `path` or `virtual`. Each store uses its own mode. |
| `s3.allowHTTP` | bool | no | `false` | Required for an `http://` endpoint. |
| `s3.caBundleConfigMapRef` | {name, key} | no | system roots | A ConfigMap in the Snapshot namespace that holds a PEM bundle. `key` defaults to `ca.crt`. It must equal the CA bundle of PageBroker. |
| `allowedNamespaces` | {from, names} | no | every namespace | `from: List` admits only the namespaces in `names`. |

`status`:

| Field | Type | Description |
|-------|------|-------------|
| `storeID` | string | The identity of the store, a digest of its location. |
| `conditions` | []Condition | `Ready`. The reasons are `StoreReachable`, `ClaimNotMounted`, `CredentialsUnavailable`, `DuplicateStore`, `InvalidLocation`, `RestoreSettingsMismatch`, `StoreUnreachable` and `StoreTerminating`. |

The operator keeps a store while content is bound to it. The default store is
named by `storage.defaultStoreName`; the operator creates it from the `storage.*`
values when the cluster has no store.

### SharedSnapshot

Makes one snapshot available to a set of namespaces. An administrator creates
it. It has two uses, and `spec.source` selects one:

- **Share a snapshot of this cluster.** `source.podSnapshotRef` names a
  `PodSnapshot` in another namespace of the cluster.
- **Import a snapshot from another cluster.** `source.storage` names a
  `SnapshotStore` of this cluster and the artifact handles of the snapshot.
  The store must point at the location where the other cluster wrote the
  snapshot. No data is copied.

In both cases, a `PodSnapshot` in one of the allowed namespaces names the
`SharedSnapshot` in `source.sharedSnapshotRef`. A Pod in that namespace then
restores from that `PodSnapshot` as from any other. For the two procedures
and the reasons of the `Ready` condition, see
[Share Snapshots Across Namespaces and Clusters](../operate/share-snapshots.md).

`spec`: set exactly one of `source.podSnapshotRef` and `source.storage`.
`source` and `containers` are immutable.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `allowedNamespaces` | {from, names} | yes | The namespaces that can bind a `PodSnapshot` to this snapshot. `from: All` admits every namespace. `from: List` admits only the namespaces in `names`, and an empty list admits none. A change applies to later bindings only. |
| `source.podSnapshotRef.namespace` | string | with `podSnapshotRef` | Namespace of a `PodSnapshot` in this cluster. |
| `source.podSnapshotRef.name` | string | with `podSnapshotRef` | Name of that `PodSnapshot`. |
| `source.storage.snapshotStoreName` | string | no | The `SnapshotStore` of this cluster that points at the location of the snapshot. Empty means the default store. |
| `source.storage.artifacts` | []PublishedContainerArtifact | with `storage` | The artifact handles of the snapshot, copied from `status.storage.artifacts` of the `PodSnapshotContent` in the cluster that took it. Exactly one entry in `v1alpha1`. |
| `containers` | []ContainerSnapshotConfig | no | [Container settings](#container-settings) that a restore applies. Allowed only with `source.storage`. At most one entry, whose `name` appears in `source.storage.artifacts`. `checkpointReadinessProbe` is not allowed. |

`status`:

| Field | Type | Description |
|-------|------|-------------|
| `contentName` | string | The `PodSnapshotContent` that this object resolves to. |
| `conditions` | []Condition | `Ready`. |

### SnapshotJob

Runs a checkpoint-ready workload pod and checkpoints it into a `PodSnapshot` in
one declarative object.

`spec`:

| Field                                  | Type            | Required | Default    | Description                                                                                                                                                                             |
|----------------------------------------|-----------------|----------|------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `podTemplate`                          | PodTemplateSpec | yes      | —          | The workload to run and checkpoint. The controller injects the snapshot contract (control volume, readiness probe, and the block-iouring seccomp profile unless `seccomp.applyToSourcePods` is `false`); image, command, GPU resources, and sidecars are the caller's. |
| `podSnapshotTemplate.targetContainers` | []string        | no       | `["main"]` | Container(s) to checkpoint. Exactly one in `v1alpha1`; each must name a container present in `podTemplate`.                                                                             |
| `podSnapshotTemplate.checkpointRetryLimit` | int32 | no       | —          | Copied to the generated `PodSnapshot`: times a failed checkpoint may be retried, to a maximum of 10. Unset defers to `config.checkpoint.defaultRetryLimit`.                                                        |
| `podSnapshotTemplate.containers`       | []ContainerSnapshotConfig | no       | —          | [Container settings](#container-settings), copied to the generated `PodSnapshot`. Each `name` must be in `targetContainers`.                                                            |
| `podSnapshotTemplate.snapshotStoreName` | string | no       | default store | The `SnapshotStore` that holds the snapshot, copied to the generated `PodSnapshot`. |
| `activeDeadlineSeconds`                | int64           | no       | `3600`     | Total time allowed for scheduling, quiesce, and dump; applied to the batch/v1 Job.                                                                                                      |
| `nonTargetArtifacts.containers`        | []string        | no       | —          | Non-target containers that write artifacts to the snapshot volume. Must be nonempty if `nonTargetArtifacts` is set.                                                               |
| `nonTargetArtifacts.onFailure`         | string          | no       | `Retain`   | `Retain` keeps a failed attempt's artifacts. `Cleanup` lets the operator delete them once all writers have stopped.                                                                     |

`podSnapshotTemplate` itself is required; its fields are optional. The object's
`metadata.name` must be at most 63 characters (it is used as a label value).

`status`:

| Field             | Type        | Description                                                     |
|-------------------|-------------|-----------------------------------------------------------------|
| `podSnapshotName` | string      | Name of the produced `PodSnapshot` (empty means never created). |
| `podSnapshotUID`  | string      | UID of the produced `PodSnapshot`.                              |
| `sourceJobUID`    | string      | UID of the source batch/v1 Job.                                 |
| `startedAt`       | time        | When the source pod was first observed Ready.                   |
| `completedAt`     | time        | When a terminal condition was set.                              |
| `conditions`      | []Condition | See below.                                                      |

`SnapshotJob` conditions (all four are always present; read `reason` and `message` for detail):

| Type        | True when                                                                       |
|-------------|---------------------------------------------------------------------------------|
| `Running`   | The source pod is running and ready.                                            |
| `Captured`  | The CRIU dump of the target container is complete (the `PodSnapshot` is Ready). |
| `Completed` | The snapshot is durable and the source Job has finished.                      |
| `Failed`    | A terminal failure occurred.                                                    |

### Container settings

An entry in `PodSnapshot.spec.containers`,
`SnapshotJob.spec.podSnapshotTemplate.containers`, or
`PodGroupSnapshot.spec.members[].podSnapshotTemplate.containers`, of type
`ContainerSnapshotConfig`, sets lifecycle hooks for one checkpointed
container. Every field but `name` is optional. What the workload
must do for each hook is in the
[Workload Contract](workload-contract.md#lifecycle-hooks).

| Field                                          | Type          | Default | Description                                                                                  |
|------------------------------------------------|---------------|---------|----------------------------------------------------------------------------------------------|
| `name`                                         | string        | —       | Required. A container in `source.podRef.containers` (`targetContainers` in a `SnapshotJob`). |
| `checkpointReadinessProbe.file.path`           | string        | —       | Checkpoint once a regular file exists at this path in the container.                         |
| `checkpointReadinessProbe.httpGet.path`        | string        | `/`     | Checkpoint once a GET to this path on the Pod IP returns a 2xx status.                       |
| `checkpointReadinessProbe.httpGet.port`        | int or string | —       | Required with `httpGet`. A port number, or the name of one of the container's ports.         |
| `checkpointReadinessProbe.initialDelaySeconds` | int32         | `0`     | Seconds after the container starts before the first check.                                   |
| `checkpointReadinessProbe.periodSeconds`       | int32         | `1`     | Seconds between checks.                                                                      |
| `checkpointReadinessProbe.timeoutSeconds`      | int32         | `1`     | Seconds each check may take.                                                                 |
| `checkpointReadinessProbe.successThreshold`    | int32         | `1`     | Checks in a row that must succeed.                                                           |
| `lifecycle.postRestore.file.path`              | string        | —       | After restore, create an empty file at this path in the container.                           |
| `lifecycle.postRestore.httpPost.path`          | string        | `/`     | After restore, send a POST with an empty body to this path on the Pod IP.                    |
| `lifecycle.postRestore.httpPost.port`          | int or string | —       | Required with `httpPost`. A port number, or the name of one of the container's ports.        |
| `lifecycle.postRestore.periodSeconds`          | int32         | `1`     | Seconds between attempts.                                                                    |
| `lifecycle.postRestore.timeoutSeconds`         | int32         | `1`     | Seconds each attempt may take.                                                               |

A probe sets exactly one of `file` or `httpGet`, and `postRestore` exactly one
of `file` or `httpPost`. A file path is absolute and clean (no empty, `.` or
`..` parts) and at most 4096 characters, and the two hooks' file paths must
differ.

Without a `checkpointReadinessProbe`, the node agent checkpoints once the
container is Ready, as before. With one, the probe decides instead, and a
`SnapshotJob` keeps the container's own readiness probe rather than replacing
it with the `ready-for-snapshot` one. A probe the
agent can never run fails the `PodSnapshot` with reason
`InvalidCheckpointReadinessProbe`; while it waits, the source Pod gets a
`WaitingForCheckpointReadiness` event.

A restore succeeds only after its `postRestore` action succeeds, within
`config.restore.timeoutSeconds`; an agent restart can extend that by one
timeout, as
[Lifecycle hooks](../design/lifecycle-hooks/README.md#recovery-after-an-agent-restart)
explains. Its failures name the steps
`checking the post-restore action` and `running the post-restore action`; see
[Troubleshoot Restores](../troubleshooting/restores.md#checking-the-post-restore-action).

### Pod Group Membership

`PodGroupSnapshotMembership` identifies a member of a group checkpoint.

| Field      | Type   | Required | Description |
|------------|--------|----------|-------------|
| `name`     | string | yes      | Name of the cluster-scoped `PodGroupSnapshotContent`, at most 253 characters. |
| `uid`      | string | yes      | UID of that content, 1 to 128 characters. |
| `memberID` | string | yes      | Member ID in the group content, a DNS label of at most 63 characters. |

The group controller sets this field on each member's `PodSnapshot`. The
snapshot controller copies it unchanged into `PodSnapshotContent`. A member is
checkpointed and restored only with its group. Membership is immutable.

### PodGroupSnapshot

> [!NOTE]
> Pod groups are alpha. See
> [SNEP-324: Coordinated multi-Pod snapshot and restore](https://github.com/ai-dynamo/snapshot/pull/325).

A `PodGroupSnapshot` checkpoints a fixed group of Pods together. Its
`metadata.name` must be at most 63 characters.

The agent never retries a failed group member dump, regardless of
`checkpointRetryLimit` or the agent's default. See
[Failure handling in SNEP-324](https://github.com/ai-dynamo/snapshot/blob/e7eedf3a9d7d87389698f6185d44333b525ac2ec/docs/design/324-multi-pod-snapshot-restore/README.md#failure-handling-and-recovery).

The caller sets these fields in `spec`.

| Field                                      | Type                        | Required | Description |
|--------------------------------------------|-----------------------------|----------|-------------|
| `deadlineSeconds`                          | int64                       | yes      | Time from creation to complete the checkpoint. From 1 to 86400 seconds. |
| `podSnapshotMetadata`                      | PodSnapshotTemplateMetadata | no       | Labels and annotations copied to every member's `PodSnapshot`. Uses the `SnapshotJob` template rules. Invalid metadata fails the group with `InvalidSpec`. |
| `members`                                  | []PodGroupSnapshotMember    | yes      | The Pods to checkpoint together, from 1 to 256. A member's position in the list is its rank. |
| `members[].id`                             | string                      | yes      | Member ID, a DNS label unique in the group. |
| `members[].source.podRef.name`              | string                      | yes      | Name of the source Pod in the same namespace. |
| `members[].source.podRef.uid`               | string                      | no       | UID of the source Pod. The controller records the Pod it checked in `status.members[].sourcePod` and pins its UID in the member's `PodSnapshot`. A supplied UID must match that Pod. |
| `members[].source.podRef.containers`        | []string                    | yes      | Exactly one container to checkpoint. Its name must be a DNS label. |
| `members[].podSnapshotTemplate.containers` | []ContainerSnapshotConfig   | no       | [Container settings](#container-settings) for the member. At most one entry, whose `name` appears in `source.podRef.containers`. |

The operator reports these fields in `status`.

| Field                   | Type                           | Description |
|-------------------------|--------------------------------|-------------|
| `boundGroupContentRef`  | ObjectIdentity                 | Name and UID of the `PodGroupSnapshotContent` that records the group. Set once when checkpointing starts. |
| `checkpointedMembers`   | int32                          | Number of members in phase `Checkpointed`. |
| `totalMembers`          | int32                          | Number of declared members. |
| `members`               | []PodGroupSnapshotMemberStatus | Member progress, keyed by `id`. An entry cannot be removed once written. |
| `members[].id`          | string                         | The member's ID in `spec.members`. |
| `members[].rank`        | int32                          | Position in `spec.members`, from 0 to 255. |
| `members[].sourcePod`   | PodGroupMemberSourcePod        | Name, UID and `nodeName` of the source Pod the controller checked, recorded together when checkpointing starts. The member's `PodSnapshot` must pin this UID. |
| `members[].podSnapshot` | ObjectIdentity                 | Name and UID of the member's `PodSnapshot`. |
| `members[].startedAt`   | time                           | Time of the `Started` condition on the member's `PodSnapshotContent`. |
| `members[].phase`       | string                         | One of `Pending`, `Admitted`, `Checkpointing`, `Checkpointed`, or `Failed`. Defaults to `Pending`. |
| `members[].reason`      | string                         | Reason for the member's phase, at most 1024 characters. |
| `members[].message`     | string                         | Details about the phase, at most 1024 characters. |
| `conditions`            | []Condition                    | See [Pod Group Conditions](#pod-group-conditions). |

The member's `sourcePod`, `podSnapshot`, and `startedAt` are write-once.
An unfinished member reaches `Checkpointed` when its bound
`PodSnapshotContent` matches the recorded UID and is Ready. A failed
`PodSnapshot` or a deleted pinned `PodSnapshot` takes precedence.
`Checkpointed` and `Failed` are final.

### PodGroupSnapshotContent

The operator creates this cluster-scoped record when group checkpointing
starts. Its spec is immutable and lists the member IDs in rank order. The
record binds each member's content by name and UID.

| Field                      | Type                                  | Description |
|----------------------------|---------------------------------------|-------------|
| `spec.members`             | []PodGroupSnapshotContentMember       | From 1 to 256 members. Each `id` is unique. Its position is its rank. |
| `status.members`           | []PodGroupSnapshotContentMemberStatus | Bindings keyed by `id`. Each entry names a declared member. |
| `status.members[].content` | ObjectIdentity                        | Name and UID of the member's `PodSnapshotContent`. A binding cannot change or be removed. |
| `status.conditions`        | []Condition                           | `Ready` when every declared member is bound and its content exists with the recorded UID and is Ready. |

If the record is ready, the reason is `Checkpointed`. If it is unavailable,
the reason is `ArtifactUnavailable`. The condition's message names the members
that prevent readiness and why, up to the condition message limit.

### PodGroupRestore

The operator creates one attempt when it sees the first Pod with a valid group
declaration and an existing snapshot. See
[Group Restore Targets](restore-pod-contract.md#group-restore-targets).

The attempt's name is the snapshot name followed by a hash of the snapshot
UID and group key. The hash is at least 80 bits. The attempt has no owner
reference. The operator deletes a finished attempt, or one
abandoned before its formation clock starts, once none of its recorded Pods
exists. If you delete an attempt explicitly, its in-use finalizer stays until
the attempt finishes or is abandoned and no Pod carries its claim. Released
Pods keep their claims until they are deleted.

An unclaimed Pod waiting for the previous attempt to be removed gets a
`GroupPending` Event that names that attempt.

If the name is already in use by an attempt with a different snapshot
reference or selector, the operator reports a `PodGroupRestoreConflict`
Warning Event on the Pod. The Pod waits for the conflicting attempt to be
removed.

The operator sets these fields in `spec`.

| Field                     | Type          | Description |
|---------------------------|---------------|-------------|
| `snapshotRef`              | ObjectIdentity | Name and UID of the `PodGroupSnapshot` in this namespace. |
| `selector`                 | LabelSelector  | The group's exact label key and value pairs in nonempty `matchLabels`. |
| `formationTimeoutSeconds`  | int64          | Time to form the group from `status.formationStartTime`. From 1 to 86400 seconds. Defaults to the operator's configured value, 30 minutes. |
| `deadlineSeconds`          | int64          | Time to restore from `status.formedTime`. From 1 to 86400 seconds. Defaults to the operator's configured value, one hour. |

The operator reports these fields in `status`.

| Field                | Type                          | Description |
|----------------------|-------------------------------|-------------|
| `formationStartTime` | time                          | Set once when the operator first sees a recorded Pod on a node. |
| `formedTime`          | time                          | Set once when the group forms. |
| `groupContentRef`     | ObjectIdentity                | The group content's name and UID, fixed at formation. |
| `joinedMembers`       | int32                         | Number of distinct declared members with a live claimed Pod while forming. Counts the fixed membership after formation. |
| `releasedMembers`     | int32                         | Number of members in phase `Released`. |
| `totalMembers`        | int32                         | Number of declared members. |
| `pods`                | []PodGroupRestorePod           | At most 512 recorded Pods, keyed by `uid`. Entries hold the Pod name, UID, member ID, optional validated mapping, and observed claim. At the limit, the operator leaves additional matching Pods unrecorded and unclaimed. Before formation, a successful registration check reports the limit in `Formed` when additional matching Pods cannot be recorded. |
| `members`             | []PodGroupRestoreMemberStatus | Membership keyed by `id`, written once at formation. Pins and progress update as the attempt runs. |
| `conditions`          | []Condition                    | See [Pod Group Conditions](#pod-group-conditions). |

Both lists use `containerMappings`, keyed by `source`. When present, it
contains exactly one source and destination pair. A recorded Pod can lack
a mapping until validation succeeds. Every formed member has a mapping and
a `pod` reference with name and UID.

The member's `nodeName`, `containers`, and IPv4 `targetPodIP` are pinned at
admission. Its `startedAt` records the agent's `nvidia.com/RestoreStarted`
condition. Failure cleanup can end a destination before a start is recorded.
The member's `phase` is `Pending`, `Admitted`, `Restoring`, `Released`, or
`Failed`. `Released` means the agent wrote `restore-complete` and any
`postRestore` notification succeeded. `Released` and `Failed` are final.
The `reason` and `message` explain the phase.

### Pod Group Conditions

Read the condition's `reason` and `message` for detail.

| Type       | True when |
|------------|-----------|
| `Formed`   | The restore group has fixed its membership. The reason is `GroupFormed`. |
| `Admitted` | The attempt has committed, with reason `Committed`. |
| `Ready`    | For a group snapshot, every member is `Checkpointed` and the bound group content is Ready. For a group restore, every member is `Released`. For group content, every member is bound and Ready. |
| `Failed`   | The attempt failed. |

Before the commit, `Admitted` is `False`. A restore first waits for `Formed`.
Once admission starts, the reason is `Admitting` while the members admit,
or the reason for the wait or failure.
A group snapshot reports `Refused` before creating members if another
unfinished group snapshot holds one of its source Pod UIDs.

| Reason                  | Meaning |
|-------------------------|---------|
| `MembersMissing`        | One or more declared restore members have no Pod. |
| `DuplicateMember`       | More than one Pod names the same member ID. |
| `MemberNotCaptured`     | A restore Pod names an ID absent from the snapshot. |
| `PodContractInvalid`    | A recorded restore Pod fails the Pod contract. |
| `PodNotScheduled`       | A restore Pod has no assigned node. |
| `NodeNotGroupCapable`   | The node lacks a Ready agent that supports groups. |
| `DestinationNotRunning` | A destination container is not running. |
| `SnapshotNotReady`      | The snapshot exists and is waiting to become Ready. |
| `SourcePodUnscheduled`  | A source Pod has no assigned node. |
| `AgentNotReady`         | A source node lacks a Ready agent that supports groups. The message names the nodes and why. |
| `PreviousGroupCleanup`  | Admission waits for an earlier group's member `PodSnapshot`s to be deleted. |
| `PodSnapshotNameConflict` | Admission waits for the conflicting object at a member's PodSnapshot name to be removed. |
| `Admitting`            | The attempt waits for the agents to pass the admission barrier. |
| `Committed`            | The agents passed the admission barrier and a member reported its start. |
| `FormationTimeout`      | The group failed to form within its formation timeout. |
| `Refused`               | The attempt ended before Snapshot changed a workload. |
| `InvalidSpec`           | Group snapshot metadata fails validation. |
| `DeadlineExceeded`     | The checkpoint or restore deadline expired. |
| `StalePodReference`     | A member's source Pod was replaced after the controller checked it. |
| `MemberFailed`         | A member failed and the attempt failed with it. |
| `CoordinatorLost`      | The attempt lost its coordination session. |
| `Cancelled`            | The attempt was cancelled because its group was deleted. |
| `ArtifactUnavailable`  | A member's snapshot cannot be restored. |
| `TargetPodDeleted`     | A restore Pod was lost or replaced after formation. |
| `PodIPChanged`         | A restore Pod's IP or destination container changed after pinning. |

A released member whose post-restore action fails reports
`Restored=False` with reason `PostRestoreCleanupPending` while the agent ends
its pinned destination. This reason classifies as `Pending`. The agent
reports `RestoreFailed` after cleanup.

## Restore

The caller sets these annotations on the new pod to trigger a restore:

| Annotation                              | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
|-----------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `nvidia.com/restore-from`               | Names the `PodSnapshot`, in the pod's namespace, to restore into the pod.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `nvidia.com/restore-container-map`      | Optional. Comma-separated `source=destination` pairs mapping the single checkpointed container to one or more restore containers. When absent, the checkpointed container name is the destination.                                                                                                                                                                                                                                                                                                                                                                       |
| `nvidia.com/snapshot-skip-compat-check` | Optional. Set to `"true"` to attempt the restore without the compatibility checks, which otherwise refuse a snapshot this node cannot run. The value must parse as a boolean, so any other spelling, including `"yes"`, leaves the checks in place. Treat it as a debugging escape hatch: a restore that should have been refused instead fails somewhere inside CRIU. Adding it to a pod whose restore was already refused reopens that restore in place, so this is the one case that needs no new pod. A restore that was attempted and failed still does. A refused pod that already cold started is not reopened, and the request does nothing: its container runs its own command. The same is true when the cold start record has a destination that did not end, or when the agent cannot read the record. To restore again, create a new restore pod. |
| `nvidia.com/restore-retry-limit`        | Optional. How many more restore attempts each destination container gets after its first attempt fails, as a non-negative integer. Overrides `config.restore.defaultRetryLimit`, which defaults to `0`. Any other value fails the restore before its first attempt.                                                                                                                                                                                                                                                                                           |

Snapshot then reports restore progress with a pod status condition, written by
the node agent and not set by the caller:

| Pod condition                   | Description                                                                                                                                                         |
|---------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `nvidia.com/Restored`           | Added to the pod by the node agent once a restore is under way; becomes `True` when the restore completes. Observe it alongside pod readiness to confirm a restore. |
| `nvidia.com/RestoreStarted`     | Group restore targets only. `True` once the group's restore commits, before the node agent changes the pod. Never removed.                                         |
| `nvidia.com/GroupRestoreFailed` | Group restore targets only. When the failure has a group reason, set to `True` by the time `Restored` reports `RestoreFailed`. It can also appear with `PostRestoreCleanupPending`. Only `Restored` reports the terminal outcome. |

With a retry limit above 0, the node agent also writes this annotation when a
restore attempt starts and when one fails:

| Annotation                        | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
|-----------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `nvidia.com/restore-retry-status` | JSON with one entry per destination container that started an attempt. Each entry holds `attempt`, the current or last attempt from 1; `retryLimit`; `deadline`, when the restore times out; `retryAt`, when a waiting retry falls due; `containerID`, the container of the last attempt; `podUID`, the Pod the entry belongs to; and `lastFailure`, the `step` and `cause` of the last failed attempt. `lastFailure.snapshotUnusable` is `true` when the snapshot is missing, corrupt, or unsupported. |

The agent writes the annotation in the background, so it can change after
the `nvidia.com/Restored` condition. An agent that restarts continues the
restore from it.

All attempts of a restore share one deadline, `config.restore.timeoutSeconds`,
from the start of the first. Only a failure that left the container untouched
is retried; see
[Restore Retry](../design/restore-retry/README.md#recovery-after-a-failed-attempt).

When a destination container starts again after the restore ended, the node
agent sets the condition back to `RestoreInProgress` and emits a
`RestoreRepeated` event. When the new container already has its
`lifecycle.postRestore` file, the node agent does not restore it again and sets
the condition to `False`. See
[Restoring Again](restore-pod-contract.md#restoring-again).

The node agent also writes this annotation. Callers do not set or change it:

| Annotation                         | Description                                                                                                                                                                                        |
|------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `nvidia.com/restore-container-ids` | Comma-separated `destination=containerID` pairs, written when the restore ends: the container that each destination was restored in. Empty when the restore ended before it reached a destination. |

## Labels

Snapshot sets and consumes these labels itself; callers do not set them. They are
listed for selection and debugging.

| Label                                  | Applied to                      | Purpose                                                                                                        |
|----------------------------------------|---------------------------------|----------------------------------------------------------------------------------------------------------------|
| `nvidia.com/snapshot-capture-eligible` | Source pod                      | Added by the agent's pre-bind gate after the source pod passes validation; the node agent's source-pod informer selects on it. |
| `nvidia.com/snapshot-node`             | `PodSnapshotContent`            | Mirrors `spec.source.nodeName` so each node agent can select its own work.                                     |
| `nvidia.com/snapshot-job`              | `PodSnapshot`                   | Maps a produced `PodSnapshot` back to the `SnapshotJob` that created it.                                       |
| `nvidia.com/snapshot-job-uid`          | `SnapshotJob`-created resources | Binds them to one `SnapshotJob` incarnation, since names can be reused.                                        |
| `nvidia.com/podgroupsnapshot` | `PodGroupRestore` | Holds the snapshot name. Match `spec.snapshotRef.uid` to select one exact snapshot. |

## The Snapshot-Control Volume

Checkpoint and restore are coordinated through a per-pod `emptyDir` that the
workload and the node agent share.

| Item        | Value                  | Description                                                                                         |
|-------------|------------------------|-----------------------------------------------------------------------------------------------------|
| Volume name | `snapshot-control`     | Per-pod `emptyDir`. With multiple target containers, each mounts it with `subPath=<containerName>`. |
| Mount path  | `/snapshot-control`    | Where the workload sees the control directory.                                                      |
| Environment | `SNAPSHOT_CONTROL_DIR` | Exposes the mount path to the workload (legacy name: `DYN_SNAPSHOT_CONTROL_DIR`).                   |

Sentinel files inside the volume:

| File                  | Written by | Meaning                                                                        |
|-----------------------|------------|--------------------------------------------------------------------------------|
| `refresh-environment` | Node agent | [Refreshing the Environment](workload-contract.md#refreshing-the-environment). |
| `cuda-checkpoint-job` | Node agent | The persisted CUDA checkpoint job file.                                        |

The other sentinel files are outside the volume, in `/tmp/snapshot-status` in
the container's own filesystem, so a container that starts again finds none,
unless `/tmp` is a volume:

| File                                      | Written by | Meaning                                                                                                                                                                                                           |
|-------------------------------------------|------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `/tmp/snapshot-status/ready-for-snapshot` | Workload   | The model is loaded and it is safe to checkpoint. The source readiness probe gates on this. Until v0.7.0, the probe that a `SnapshotJob` adds also accepts the deprecated `/snapshot-control/ready-for-snapshot`. |
| `/tmp/snapshot-status/restore-complete`   | Node agent | The restore finished and the workload may resume. Deprecated as a signal to the workload: use a `lifecycle.postRestore` action instead.                                                                           |
| `/tmp/snapshot-status/restore-failed`     | Node agent | The restore failed. The agent writes it before it stops the destination container; the restore proxy then exits with code 112. See [Exit codes](restore-pod-contract.md#exit-codes).                              |
| `/tmp/snapshot-status/cold-start`         | Node agent | Tells the restore proxy to give up on the restore and run the container's own command. See [Cold start](restore-pod-contract.md#cold-start).                                                                      |

A checkpoint always terminates the source process, so there is no
`snapshot-complete` sentinel. Checkpointing also requires a seccomp profile that
blocks io_uring (which CRIU cannot checkpoint); the chart installs it at
`profiles/block-iouring.json`.

## Advanced: Non-Target Artifacts

A non-target container can write output to the snapshot volume. Declare it in `spec.nonTargetArtifacts.containers` (regular containers only, excluding target containers). Do not combine this field with the legacy `nvidia.com/snapshot-non-target-artifact-containers` annotation.

Snapshot injects `SNAPSHOT_JOB_UID` and `SNAPSHOT_NON_TARGET_ARTIFACT_SUBDIR` (`non-target-artifacts/<SnapshotJob UID>`, relative to the PVC root). Supply the PVC mount, write beneath that directory, and finish before the container exits. It must be writable by the container and removable by the operator. Restore consumers find the attempt through the `PodSnapshot`'s `nvidia.com/snapshot-job-uid` label.

On failure, `Retain` (the default) keeps the output. `Cleanup` deletes it only when the `SnapshotJob` is `Failed` and all source Pod containers are confirmed stopped. If proof cannot arrive, such as after Pod removal, Snapshot retains the directory and emits a `NonTargetArtifactsRetained` warning once per attempt per operator process. Verify writer exit before manual removal. Successful output is caller-managed. This applies only to the shared PVC, not S3 or snapshots.
