<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Share Snapshots Across Namespaces and Clusters

This page shows how to restore a snapshot in a namespace or in a cluster that
did not take it. You do not checkpoint the workload again, and Snapshot copies
no data.

An administrator creates a `SharedSnapshot`. It names the snapshot and the
namespaces that can use it. A user in one of those namespaces creates a
`PodSnapshot` that names the `SharedSnapshot`. The user restores from that
`PodSnapshot` as from any other.

A `SharedSnapshot` names the snapshot in one of two ways:

- **A snapshot of this cluster.** The `SharedSnapshot` names the `PodSnapshot`
  that has the snapshot. See
  [Share a Snapshot with Other Namespaces](#share-a-snapshot-with-other-namespaces).
- **A snapshot of another cluster.** The `SharedSnapshot` names a store and
  the artifact handle of the snapshot. Use it to promote a snapshot, for
  example from a development cluster to a production cluster. Both clusters
  read the snapshot from one location in a snapshot store. See
  [Requirements for an Import](#requirements-for-an-import) and the two
  sections after it.

## Share a Snapshot with Other Namespaces

Use this procedure when the cluster has a `PodSnapshot` of the snapshot. It
needs no store binding and no change of the reclaim policy.

Do these steps as an administrator:

1. Make sure that the `PodSnapshot` is `Ready`:

   ```bash
   kubectl wait podsnapshot/<snapshot> \
     --namespace <namespace> \
     --for=condition=Ready \
     --timeout=5m
   ```

2. Write the `SharedSnapshot` to the file `shared-snapshot.yaml`:

   ```yaml
   apiVersion: nvidia.com/v1alpha1
   kind: SharedSnapshot
   metadata:
     name: llama-stable
   spec:
     allowedNamespaces:
       from: List
       names:
         - serving-a
         - serving-b
     source:
       podSnapshotRef:
         namespace: training
         name: llama
   ```

   Do not set `containers`. A restore applies the container settings of the
   snapshot.

3. Create the `SharedSnapshot`:

   ```bash
   kubectl apply --filename shared-snapshot.yaml
   ```

4. Wait until the `SharedSnapshot` is `Ready`:

   ```bash
   kubectl wait sharedsnapshot/llama-stable --for=condition=Ready --timeout=5m
   ```

Then a user of an allowed namespace does the steps in
[Restore in an Allowed Namespace](#restore-in-an-allowed-namespace).

These rules apply:

- The operator reads the `PodSnapshot` one time. After that, the
  `SharedSnapshot` refers to the snapshot and not to the `PodSnapshot`. If you
  delete the `PodSnapshot` and create another with the same name, the
  `SharedSnapshot` keeps the first snapshot.
- The `SharedSnapshot` is a user of the snapshot, as a `PodSnapshot` is. The
  snapshot stays when you delete the `PodSnapshot` that took it.
  See [What a Deletion Removes](#what-a-deletion-removes).
- The `PodSnapshot` can be one that names another `SharedSnapshot`. Both
  objects then use the same snapshot.

## Requirements for an Import

On the rest of this page, cluster A is the cluster that took the snapshot.
Cluster B is the cluster that imports it.

Check these requirements before you import a snapshot:

- **Store binding is on in both clusters.** Set
  `operator.bindNewContents: true`; see
  [Enable Artifact Addressing](configure-storage.md#enable-artifact-addressing).
  A snapshot that cluster A takes with the value off has no artifact handle,
  and you cannot import it.
- **The store in cluster A has `reclaimPolicy: Retain`.** Set it before you
  checkpoint. With `Delete`, cluster A removes the data when the last
  `PodSnapshot` of the snapshot is deleted there. The snapshot in cluster B
  then has no data. For a snapshot that exists, see
  [Keep Snapshots with Retain](configure-storage.md#keep-snapshots-with-retain).
- **Cluster B has a `SnapshotStore` at the same location.** For an S3 store,
  that is the same bucket and prefix. For a PVC store, that is the same
  directory of the same volume. The store must be `Ready`.
- **Cluster B can write to the location.** A store is `Ready` only after the
  operator wrote a test object to it. The credentials of cluster B can
  therefore also change and delete the data. Import a snapshot only between
  clusters that trust each other; see
  [Share a Store Between Clusters](configure-storage.md#share-a-store-between-clusters).
- **Cluster B runs the same Snapshot release as cluster A, or a newer one.**

You can also import a snapshot in the cluster that took it. Use the store that
holds the snapshot. There are two cases:

- **The content of the snapshot was deleted.** The data must be retained, as
  for an import in cluster B.
- **The content of the snapshot exists.** List all containers of that content
  with their artifact handles. The `SharedSnapshot` then uses that content,
  and the content stays while the `SharedSnapshot` exists. If you list only
  some of the containers, the `SharedSnapshot` gets its own content. That
  content does not keep the data: with `Delete`, the operator removes the data
  when it deletes the content that took the snapshot.

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:40fe181a9c39a4a2e7b34d35241cccb46c8f337fb20b9d9e49ccdb7dec0a60a0 -->

To reuse existing content, match its `lifecycle` settings in `spec.containers`.
The operator ignores `checkpointReadinessProbe` when it checks for a match.
A container entry with only a `name` also counts as no settings.

<!-- /coderabbit-ai-generated:v1 -->

## Read the Snapshot in Cluster A

Do these steps in cluster A:

1. Checkpoint the pod into the store that has `reclaimPolicy: Retain`. See
   [Checkpoint a Pod](../using-snapshot/checkpoint.md). Name the store in
   `spec.snapshotStoreName` of the `PodSnapshot`, unless it is the default
   store.

2. Read the name of the content that the `PodSnapshot` is bound to:

   ```bash
   kubectl get podsnapshot <snapshot> \
     --namespace <namespace> \
     --output jsonpath='{.status.boundSnapshotContentName}{"\n"}'
   ```

3. Read the store name and the artifact handle from the content:

   ```bash
   kubectl get podsnapshotcontent <content> \
     --output jsonpath='{.spec.storage.snapshotStoreName}{"\n"}{.status.storage.artifacts}{"\n"}'
   ```

   The output has the store name and one entry for the checkpointed container:

   ```text
   team-a
   [{"artifactHandle":"artifacts/<uid>/containers/main","containerName":"main"}]
   ```

   The artifact handle is relative to the location of the store. It is valid
   in both clusters. Copy it without a change.

4. Read the location of that store:

   ```bash
   kubectl get snapshotstore <store> --output jsonpath='{.spec}{"\n"}'
   ```

5. Read the container settings of the snapshot:

   ```bash
   kubectl get podsnapshotcontent <content> \
     --output jsonpath='{.spec.containers}{"\n"}'
   ```

   A restore in cluster B does not read these settings from the store. If the
   output has a `lifecycle` field, copy the `name` and the `lifecycle` of the
   container to the `SharedSnapshot` in the next section. Do not copy
   `checkpointReadinessProbe`. A `SharedSnapshot` does not checkpoint a pod,
   and the API server refuses a `SharedSnapshot` that sets this field.

## Import the Snapshot in Cluster B

Do these steps in cluster B as an administrator:

1. Create a `SnapshotStore` at the location from step 4 of the previous
   section. See [Create a Store](configure-storage.md#create-a-store). Skip
   this step if cluster B has a store at that location.

2. Wait until the store is `Ready`:

   ```bash
   kubectl wait snapshotstore/<store> --for=condition=Ready --timeout=5m
   ```

3. Write the `SharedSnapshot` to the file `shared-snapshot.yaml`:

   ```yaml
   apiVersion: nvidia.com/v1alpha1
   kind: SharedSnapshot
   metadata:
     name: llama-stable
   spec:
     allowedNamespaces:
       from: List
       names:
         - serving-a
         - serving-b
     source:
       storage:
         snapshotStoreName: shared-store
         artifacts:
           - containerName: main
             artifactHandle: artifacts/<uid>/containers/main
     containers:
       - name: main
         lifecycle:
           postRestore:
             httpPost:
               path: /resume
               port: 8000
   ```

   Set the fields as follows:

   - **`allowedNamespaces`:** the namespaces that can use the snapshot.
     `from: All` admits every namespace, including one that is created later.
   - **`source.storage.snapshotStoreName`:** the store of cluster B. An empty
     value selects the default store.
   - **`source.storage.artifacts`:** the entry that you copied from cluster A.
   - **`containers`:** the container settings that a restore applies: the
     `name` and the `lifecycle` that you copied from cluster A. Leave the
     field out if the snapshot has no `lifecycle`.

   You can edit `allowedNamespaces` later. `source` and `containers` cannot
   change. For each field, see
   [API Reference](../reference/api.md#sharedsnapshot).

4. Create the `SharedSnapshot`:

   ```bash
   kubectl apply --filename shared-snapshot.yaml
   ```

5. Wait until the `SharedSnapshot` is `Ready`:

   ```bash
   kubectl wait sharedsnapshot/llama-stable --for=condition=Ready --timeout=5m
   ```

   `Ready` means that the operator found the snapshot at the artifact handle.
   It does not mean that a restore works on a given node. If the object does
   not become `Ready`, see
   [When an Object Is Not Ready](#when-an-object-is-not-ready).

## Restore in an Allowed Namespace

Do these steps as a user of an allowed namespace. For an import, that is a
namespace of cluster B:

1. Write a `PodSnapshot` that names the `SharedSnapshot` to the file
   `pod-snapshot.yaml`:

   ```yaml
   apiVersion: nvidia.com/v1alpha1
   kind: PodSnapshot
   metadata:
     name: llama
     namespace: serving-a
   spec:
     source:
       sharedSnapshotRef:
         name: llama-stable
   ```

   This `PodSnapshot` checkpoints no pod.

2. Create the `PodSnapshot`:

   ```bash
   kubectl apply --filename pod-snapshot.yaml
   ```

3. Wait until the `PodSnapshot` is `Ready`:

   ```bash
   kubectl wait podsnapshot/llama \
     --namespace serving-a \
     --for=condition=Ready \
     --timeout=5m
   ```

4. Create a restore Pod with the annotation `nvidia.com/restore-from: llama`.
   See [Restore a Pod](../using-snapshot/restore.md).

Write the restore Pod as for a restore in the namespace or the cluster that
took the snapshot. The restore runs the same compatibility checks. `snapshotctl restore` does not
accept a `PodSnapshot` that names a `SharedSnapshot`; see
[`snapshotctl` CLI](../reference/cli.md).

## How Access Works

`allowedNamespaces` of the `SharedSnapshot` is the grant:

- The operator checks the namespace of a `PodSnapshot` one time, when it binds
  the `PodSnapshot` to the snapshot.
- A `PodSnapshot` in a namespace that is not allowed waits with
  `NamespaceNotAllowed`. It binds when you add its namespace.
- A `PodSnapshot` that is bound keeps its binding when you remove its
  namespace or delete the `SharedSnapshot`. To remove that access, delete the
  `PodSnapshot`.
- The operator does not check `allowedNamespaces` of the `SnapshotStore` on
  this path. A namespace that the store does not admit can restore a shared
  snapshot.

`SharedSnapshot` is cluster-scoped. The chart grants access to it only to the
operator, and creates no role for users. A `SharedSnapshot` gives the allowed
namespaces the process memory of the snapshot. That memory can hold model
weights, request data, and credentials. Grant the permission to create or
change a `SharedSnapshot` as you grant cluster-admin. A user in an allowed
namespace needs no permission on the `SharedSnapshot`. To restore, the user
needs only the permissions to create a `PodSnapshot` and the restore workload
in that namespace. The restore workload is the restore Pod, or the
`Deployment` that creates it.

## What a Deletion Removes

The following table shows the result of each deletion.

| You delete | Result |
| --- | --- |
| A `PodSnapshot` that names the `SharedSnapshot` | Pods in that namespace cannot restore from it. Other `PodSnapshot` objects of the snapshot are not affected |
| The `SharedSnapshot` | No new `PodSnapshot` can bind through it. A `PodSnapshot` that is bound stays `Ready` and can restore |
| The last `PodSnapshot` and the last `SharedSnapshot` of the snapshot | The operator deletes the `PodSnapshotContent` of the snapshot |

What happens to the data depends on the source of the `SharedSnapshot`:

- **A snapshot of this cluster.** The `PodSnapshot` that took the snapshot
  and each `SharedSnapshot` are users of the same `PodSnapshotContent`. When
  the operator deletes that content, the reclaim policy of the content
  applies, as for a snapshot that is not shared. With `Delete`, the store
  removes the data.
- **An imported snapshot.** The operator removes no data of imported content.
  Imported content records `reclaimPolicy: Retain`, whatever the policy of
  the store in cluster B is, and the operator in cluster B writes nothing to
  the store when it deletes that content. To remove the data, see
  [The Data of a Deleted Snapshot Stays in the Store](../troubleshooting/checkpoints.md#the-data-of-a-deleted-snapshot-stays-in-the-store).

  There is one exception. A `SharedSnapshot` that imports a snapshot of this
  cluster can use the content that took the snapshot; see
  [Requirements for an Import](#requirements-for-an-import). When the
  operator deletes that content, its reclaim policy applies, as in the first
  case.

## Use One Snapshot in More Than One SharedSnapshot

Two `SharedSnapshot` objects that name the same `PodSnapshot`, or the same
store and the same artifact handle, use one `PodSnapshotContent`. Use this to give different sets of
namespaces access to one snapshot. A `PodSnapshot` is checked against the
`SharedSnapshot` that it names.

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:1b91e129def0ae67e456afc48fdcdeb3a2ef4f0794c2564d16eb5a78624a4c85 -->

For an import, the restore settings must match the existing content. See
[Requirements for an Import](#requirements-for-an-import).

<!-- /coderabbit-ai-generated:v1 -->

## Limits

The following limits apply to a snapshot that is shared or imported:

- At most 64 `PodSnapshot` objects of a cluster can use one snapshot. The next
  one waits with `PodSnapshotLimitReached`.
- At most 64 `SharedSnapshot` objects of a cluster can name one snapshot. The
  next one waits with `SharedSnapshotLimitReached`.
- `allowedNamespaces.names` has at most 64 entries.
- A `SharedSnapshot` names the artifact handle of one container, and
  `containers` has at most one entry.
- You cannot share the snapshot of a pod group member. Such a snapshot
  restores only with its group.

## When an Object Is Not Ready

The `Ready` condition gives a reason and a message. To read it for a
`SharedSnapshot`, run this command:

```bash
kubectl get sharedsnapshot <name> \
  --output jsonpath='{.status.conditions[?(@.type=="Ready")]}{"\n"}'
```

The following table lists the reasons on a `SharedSnapshot`.

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:912f09b36dd19ae971a9062a115f3f634c7b4cde06498d647f94eb866eddf171 -->

| Reason | Meaning | What to do |
| --- | --- | --- |
| `SnapshotReady` | The snapshot is found, and a `PodSnapshot` can bind | Nothing |
| `PodSnapshotNotFound` | The `PodSnapshot` in `source.podSnapshotRef` does not exist | Check the namespace and the name. The `SharedSnapshot` becomes `Ready` when the `PodSnapshot` exists and is `Ready` |
| `PodSnapshotNotReady` | The `PodSnapshot` in `source.podSnapshotRef` is not `Ready`, failed, or is being deleted. The message says which | Wait until the `PodSnapshot` is `Ready`. If it failed or is being deleted, name a `PodSnapshot` that is `Ready` in a new `SharedSnapshot` |
| `StoreNotFound` | The named store does not exist, or the name is empty and the cluster has no default store | Create the store |
| `StoreNotReady` | The store is not `Ready`, or `operator.bindNewContents` is off. The message says which | Repair the store, see [Create a Store](configure-storage.md#create-a-store), or turn on `operator.bindNewContents` |
| `StoreTerminating` | The store is being deleted | Wait until the store is gone, then create it again |
| `StoreUnreachable` | The operator could not check the artifact handle in the store. The operator log has the error. The operator tries again | Check the credentials of the store and the network path to it |
| `ArtifactNotFound` | The store has no complete snapshot at the artifact handle. The operator tries again | Compare the handle with the one in cluster A. Check that the store points at the same location, and that cluster A retained the data |
| `ArtifactHandleInvalid` | The artifact handle does not have the form `artifacts/<uid>/containers/<container>` | Delete the `SharedSnapshot`, and create it again with the handle from cluster A |
| `ContentNotReady` | The `PodSnapshotContent` of the snapshot is being deleted, or it is not `Ready` | Wait. The operator tries again when the content changes |
| `ContentNotUsable` | The `PodSnapshotContent` that holds the snapshot cannot be used, or it is gone. The message says why | Follow the message. If it says so, delete the `SharedSnapshot` and create it again |
| `ContainerSettingsDiffer` | The restore settings in `spec.containers` do not match those of the existing `PodSnapshotContent` | Delete the `SharedSnapshot` and create it again with the matching `lifecycle` settings. See [Requirements for an Import](#requirements-for-an-import) |
| `SharedSnapshotLimitReached` | 64 `SharedSnapshot` objects already name the snapshot | Delete a `SharedSnapshot` that you do not need |

<!-- /coderabbit-ai-generated:v1 -->

A `PodSnapshot` that names a `SharedSnapshot` is `Ready` or it waits. It does
not get the `Failed` condition. When the operator binds it, the `PodSnapshot`
gets the Event `SharedSnapshotBound`. The following table lists the reasons
while it waits.

| Reason | Meaning | What to do |
| --- | --- | --- |
| `SharedSnapshotNotFound` | The named `SharedSnapshot` does not exist | Check the name. The `PodSnapshot` binds when the `SharedSnapshot` exists |
| `SharedSnapshotNotReady` | The `SharedSnapshot` is not `Ready`, or it is being deleted | Ask the administrator to check the `SharedSnapshot` |
| `NamespaceNotAllowed` | `allowedNamespaces` of the `SharedSnapshot` does not admit this namespace | Ask the administrator to add the namespace |
| `ContentNotReady` | The `PodSnapshotContent` of the snapshot does not exist, is being deleted, or is not `Ready` | Wait. If it does not change, ask the administrator to check the `SharedSnapshot` |
| `ContentNotUsable` | The `SharedSnapshot` was created again and names other content than the one this `PodSnapshot` is bound to | Delete the `PodSnapshot` and create it again |
| `PodSnapshotLimitReached` | 64 `PodSnapshot` objects already use the snapshot | Delete a `PodSnapshot` of the snapshot that you do not need |

When a restore fails, see
[Troubleshoot Restores](../troubleshooting/restores.md).

## Next Steps

- [Configure Storage](configure-storage.md) - Create stores and set their
  reclaim policy
- [Restore a Pod](../using-snapshot/restore.md) - Start a new replica from a
  snapshot
- [API Reference](../reference/api.md#sharedsnapshot) - The fields of
  `SharedSnapshot`
