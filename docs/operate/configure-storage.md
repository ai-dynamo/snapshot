# Configure Storage

Snapshot keeps every snapshot in one snapshot store that all node agents can reach.
By default, the store is a snapshot volume, which is a Kubernetes
PersistentVolumeClaim (PVC) that supports `ReadWriteMany`. You can use an
S3-compatible bucket instead with `storage.type: s3`. Snapshot does not mount the store into workload pods. A non-target artifact writer mounts it itself.

The node agent's PageBroker container publishes snapshots to the store and reads
them back for restore. See [Architecture Overview](../overview/architecture-overview.md)
for what PageBroker does.

> [!NOTE]
> To choose a storage type and tune it for faster restores, see
> [Tune Storage](tune-storage/README.md). It compares NFS (VAST or Amazon EFS),
> local NVMe with RAID0, and Amazon S3, and has a setup and tuning page for each.

The snapshot store must prevent unauthorized modification of artifacts through
filesystem permissions or the storage server's access controls. PageBroker requests
owner-only permissions for new GPU files and directories, but does not reject
directory modes that allow group or other users to write. Network filesystems such
as SMB can report these modes from mount settings rather than per-directory permissions.

## The Snapshot Volume

### PVC Settings

With `storage.type: pvc`, the default, the snapshot store is a Kubernetes
PersistentVolumeClaim (PVC). Agents on multiple GPU nodes mount it at the same
time, so it must support `ReadWriteMany` (RWX). The chart provisions one PVC per
cluster by default and mounts it at `/checkpoints` in every agent. The claim is
always in the Helm release namespace. For `storage.type: s3`, see
[Other Backends](#other-backends).

Set the following Helm values to control the PVC. The
[Helm Chart Values](../reference/helm-values.md#storage) reference lists all
storage values:

| Value                      | Purpose                                             | Default        |
|----------------------------|-----------------------------------------------------|----------------|
| `storage.pvc.create`       | Create the PVC (set `false` to use an existing one) | `true`         |
| `storage.pvc.name`         | Shared RWX PVC mounted by every agent               | `snapshot-pvc` |
| `storage.pvc.size`         | Requested size                                      | `1Ti`          |
| `storage.pvc.storageClass` | Storage class (empty = cluster default)             | `""`           |
| `storage.pvc.basePath`     | Mount path inside the agent                         | `/checkpoints` |

### Use an RWX Storage Class

If the cluster has no default storage class that can provision RWX, set one:

```bash
helm install snapshot oci://ghcr.io/ai-dynamo/snapshot/snapshot \
  --namespace snapshot --create-namespace \
  --set storage.pvc.storageClass=<rwx-storage-class>
```

### Use an Existing PVC

Point the chart at an existing RWX claim instead of creating one:

```bash
helm install snapshot ... \
  --set storage.pvc.create=false \
  --set storage.pvc.name=<existing-rwx-pvc>
```

The named claim must support `ReadWriteMany`. Access modes are immutable, so a
`ReadWriteOnce` claim cannot be converted in place. Create a new RWX claim and, if
the existing checkpoints are needed, copy them over once.

### Add Claims for PVC Stores

A PVC `SnapshotStore` can name the snapshot volume or a claim listed in
`storage.pvc.claimNames`. The operator, the agent and PageBroker mount each
listed claim at `/checkpoints/.claims/<claimName>`.

With `operator.bindNewContents` on, a store on a listed claim can become `Ready`
after its checks pass. For example, the store directory must be writable, and
no other store can have the same location. With it off, the operator checks
only the default store. Turn it on after the agent rollout finishes; see
[Enable Artifact Addressing](#enable-artifact-addressing). New snapshots still
bind only through the store at the location of the `storage.*` values; see
[Default Store](#default-store).

To add a claim:

1. Create the claim in the release namespace. It must support `ReadWriteMany`
2. Make sure the claim is `Bound`. A claim of a storage class with
   `volumeBindingMode: WaitForFirstConsumer` stays `Pending` until a pod uses
   it, so bind it first, for example with a temporary pod
3. Add the claim to `storage.pvc.claimNames` and run `helm upgrade`. The
   operator and every agent pod restart

The list is the whole set, so an upgrade repeats the claims it keeps. Keep the
other values of the release too, for example `storage.pvc.create` and
`storage.pvc.name`: add `--reset-then-reuse-values` to the command, or pass them
again. Without that, Helm resets them to the chart defaults and the agents mount
the default claim. See [Upgrade](upgrade.md). The chart fails the render when a
listed claim does not exist or is not bound. `helm template` and a client-side
dry run cannot read the cluster, so they skip that check. When `storage.type`
is `pvc`, the chart also refuses `storage.pvc.name` in the list, because that
claim is already mounted. With listed claims, `storage.pvc.basePath` must stay
`/checkpoints`.

### Retention

When the chart creates the PVC, `helm uninstall` does not delete it, so the
snapshots stay on the volume. To reuse them, install again with
`storage.pvc.create=false` and `storage.pvc.name` set to the kept claim (see
[Use an Existing PVC](#use-an-existing-pvc)). To free the storage, delete the
claim yourself:

```bash
kubectl delete pvc snapshot-pvc --namespace snapshot
```

A claim that you created yourself is never deleted by the chart.

## Other Backends

The snapshot store is `pvc` by default. To store snapshots in an S3-compatible
bucket instead, set `storage.type: s3`.

> [!NOTE]
> `storage.type` also has an `oci` value that is reserved for future use. It is
> not supported today.

With `storage.type: s3` and an empty `storage.pvc.claimNames`, the operator
manager runs as a non-root user. See
[Install on OpenShift](../get-started/installation.md#install-on-openshift)
for the operator manager's user and group settings.

### S3 Requirements

- `storage.type: s3` requires `operator.bindNewContents: true`, because S3 has no
  legacy local-path checkpoint mode. The chart fails the render without it. See
  [Enable Artifact Addressing](#enable-artifact-addressing) for the rollout order
- A bucket with versioning keeps an old version and a delete marker for every
  object that Snapshot deletes. That covers each deleted snapshot and the test
  object of the store access check, which the operator writes and deletes every
  ten minutes. Add a lifecycle rule under the `artifacts/` directory of the
  store: `<prefix>/artifacts/`, or `artifacts/` when the prefix is empty. This
  example is for the prefix `team-a`:

  ```json
  {
    "Rules": [
      {
        "ID": "snapshot-expire-old-versions",
        "Status": "Enabled",
        "Filter": { "Prefix": "team-a/artifacts/" },
        "NoncurrentVersionExpiration": { "NoncurrentDays": 1 },
        "Expiration": { "ExpiredObjectDeleteMarker": true }
      }
    ]
  }
  ```

  The rule removes old versions for good. Old versions become eligible for
  removal after one day. They can stay longer, for example until the next
  midnight UTC. After they are removed, bucket versioning cannot restore a
  deleted snapshot. One day is only an example. Choose the retention period
  that your site needs.

### Required S3 Settings

With `storage.type: s3`, set these values:

- `storage.s3.endpoint` - S3-compatible endpoint
- `storage.s3.region` - Bucket region
- `storage.s3.bucket` - Bucket that holds the snapshots

Credentials of the default store come from one of two places:

- `storage.s3.credentialsSecretRef` - Secret that holds a credentials file with
  static keys. The chart names it in the default `SnapshotStore`. The agent and
  the operator read it through the API, and no container mounts it
- No Secret - the workload identity of the Snapshot pods; see
  [Use Workload Identity for S3](#use-workload-identity-for-s3)

See [Helm Chart Values](../reference/helm-values.md#storage) for all S3 values,
including the key prefix and the credentials key.

### Optional S3 Settings

PageBroker, the node agent container that reads and writes the snapshot store,
uses these settings to connect to the buckets and tune transfers.
`storage.s3.caBundleConfigMapRef` applies to every S3 store, also when the
default store is a PVC. `storage.s3.addressing` applies to the default store
only; set `spec.s3.addressing` on every other S3 store. The other settings apply
only to `storage.type: s3`.

| Value | Effect | Default |
|-------|--------|---------|
| `storage.s3.addressing` | `path` or `virtual` bucket addressing | PageBroker's `virtual` |
| `storage.s3.allowHttp` | Accepts a plain-http endpoint; the chart refuses one otherwise. For local testing only: checkpoint payloads and credentials cross the network unencrypted | `false` |
| `storage.s3.caBundleConfigMapRef`, `storage.s3.caBundleConfigMapKey` | CA bundle for the endpoint, used by PageBroker and the operator | system trust |
| `pageBroker.s3.limits` | Transfer and transaction limits; keys, defaults and bounds are in the [values reference](../reference/helm-values.md#s3-transfer-limits) | see reference |
| `pageBroker.transferEngine.modelStreamer` | Tuning for the engine that reads S3 restores, written as given; keys are in [Model Streamer configuration](../../agent/pagebroker/MODEL_STREAMER.md) | no file |

When `pageBroker.s3.limits.stagingBytes` is omitted, the chart fills it from the
staging volume cap, so PageBroker refuses a staged restore the volume cannot
hold instead of filling it. An explicit `stagingBytes` is not checked against
the volume.

### Use Workload Identity for S3

Leave `storage.s3.credentialsSecretRef` empty to reach the bucket without static
keys. PageBroker and the operator then resolve credentials through the default
credential chain of their S3 clients. The chain renews these credentials itself
in both components, without a restart.

Two identities need access to the bucket, because uploads and restores run in
PageBroker, and cleanup and the store access check run in the operator:

| Component | Service account | Annotations value | Access under the store's prefix |
|-----------|-----------------|-------------------|---------------------------------|
| PageBroker, in the agent pod | The agent's: the release's full name, for example `snapshot`, unless `serviceAccount.name` sets another. With `serviceAccount.create: false` and no name, it is `default` | `serviceAccount.annotations` | Read, write and list |
| Operator | The operator's, the agent's default name with `-operator` appended | `operator.serviceAccount.annotations` | Read, write, list and delete |

Bind each to an identity with that access. How the pods get that identity
depends on the platform:

- **The platform injects it.** Bind both service accounts in the way your
  platform defines: with an annotation on the service account, or with an
  association that names the service account and is created on the platform
  side. Set the annotation values only in the first case. The platform adds the
  token and its variables to the pods
- **A credential endpoint issues it.** Set `storage.s3.credentialEndpoint.url`
  to the endpoint's `https` URL. The chart then mounts a service-account token
  into PageBroker and the operator, which present it to the endpoint and renew
  the credentials before they expire. Also set
  `storage.s3.credentialEndpoint.tokenAudience` to the audience the endpoint
  expects; it is required, because a token without an audience is also valid
  for the Kubernetes API. This cannot be combined with
  `storage.s3.credentialsSecretRef`

Use one of the two. If the platform also injects an identity into these pods,
PageBroker and the operator use it and ignore the credential endpoint.

The chart sets up the credential endpoint only when `storage.type` is `s3`.
When the default store is a PVC, an S3 store that names no Secret gets its
identity from the platform, so use the first way, or name a Secret in the store.

The endpoint must implement the container-credentials protocol of the S3
clients: a `GET` request that carries the token as the `Authorization` header,
answered with JSON credentials and their expiry.

Kubernetes rotates the token before `tokenExpirationSeconds` runs out, so an
upload or a restore that outlasts one token keeps working.

The chart applies the annotation values only to the service accounts it
creates: the agent's with `serviceAccount.create: true`, the operator's with
`rbac.create: true`. With either set to `false`, annotate the existing service
account directly. The platform injects an identity when a pod is created, and
changing an annotation alone does not restart a pod, so after adding or changing
one restart the agent DaemonSet and the operator Deployment.

Instance metadata is excluded from the chain. A workload identity that does not
resolve therefore fails the operation and never falls back to the node's role,
which every pod on the node shares.

With `storage.s3.caBundleConfigMapRef` set, PageBroker and the operator trust
only that bundle, for the store and for the service that issues the credentials.
The bundle must therefore also contain the CA of the token or credential
service.

A credential endpoint behind a private CA works for uploads, restores and
cleanup. With `storage.s3.credentialEndpoint.url` set, the chart also mounts the
bundle as the system certificate file of the PageBroker container, which
restores use for the credential request. That mount does not follow a change to
the ConfigMap; restart the agent pods after you replace the bundle.

A token service that the platform runs behind a private CA works for uploads
and cleanup. Restores cannot reach it yet.

To check it, list the variables your platform injected into the PageBroker
container, then take a snapshot:

```bash
kubectl get pod <agent-pod> -n <snapshot-ns> \
  -o jsonpath='{range .spec.containers[?(@.name=="pagebroker")].env[*]}{.name}{"\n"}{end}'
```

When credentials do not resolve, a checkpoint fails with a storage error on the
`PodSnapshotContent` that ends in `S3 credentials did not resolve`, and a
restore fails on the restore pod's `nvidia.com/Restored` condition; see
[Find the Message](../troubleshooting/reading-a-failure-message.md#find-the-message).
The operator logs the failed cleanup request.

An empty `storage.s3.credentialsSecretRef` is not an error for the chart. If a
Secret was meant to be set and no identity is bound, the install succeeds and
the first checkpoint fails with:

```text
PageBroker STORAGE_UNAVAILABLE: S3 checkpoint operation failed: S3 credentials did not resolve
```

Check the default store: an empty `spec.s3.credentialsSecretRef` means that it
uses workload identity. Replace `<default-store>` with the value of
`storage.defaultStoreName`, which is `default` unless you changed it.

```bash
kubectl get snapshotstore <default-store> -o jsonpath='{.spec.s3.credentialsSecretRef}'
```

### Change S3 Settings

PageBroker reads the S3 settings once at startup, so changing one restarts
PageBroker on each node, and it can fail to start briefly until the operator has
rewritten its configuration. See
[PageBroker Does Not Start After an S3 Settings Change](../troubleshooting/agent.md#pagebroker-does-not-start-after-an-s3-settings-change).

After changing the endpoint, bucket, region or prefix, restart the agent
DaemonSet once the operator pod is Ready, so PageBroker reads the operator's
current configuration. PageBroker does not re-read it while running.

Such a change does not move the default store, and new snapshots wait with
`StoreNotReady` until a `Ready` store at the new location is the default. See
[Default Store](#default-store).

## Node Cache

The node cache is a directory on a node's local disk that holds copies of
checkpoints. With `storage.nodeCache.enabled: true`, a restore reads a copy
found on its node, and reads the snapshot store when the node holds none. With
the setting off, which is the default, nothing changes.

Without `storage.nodeCache.maxSize`, the cache stays in manual mode. An
administrator places and removes the copies with their own tools. With a
positive size limit, policies control which copies Snapshot fills and removes.
In managed mode, only PageBroker writes to the cache. The agent reads the
cache and updates the status of the node's `SnapshotNodeCache`.

A restore from a copy does not read the snapshot store. It therefore also
works after the installation is pointed at another store. Remove the copies
when that is not wanted.

In manual mode, place the copy before workloads that use that checkpoint are
scheduled to the node. A copy can also be added while such workloads are
running. In that case it must appear in the node cache in a single step, by a
rename of a complete directory, as [Place a Copy](#place-a-copy) describes. A
restore that starts while the copy is still being written then reads the
snapshot store, and never a partial copy.

The examples use `/mnt/nvme/snapshot-cache` as the directory.

### Manage Copies with Policies

Set `storage.nodeCache.enabled: true` and a positive `maxSize`, such as `100Gi`,
to enable managed copies. `maxSize` limits the total Ready and Removing bytes on
each node.

**Use a dedicated directory.** When the operator creates or recreates a
`SnapshotNodeCache` object, PageBroker deletes every copy under `artifacts/`
on that node. This includes manual and imported copies. Keep the originals
in the snapshot store. Never put a store, a nested mount or other data in
the managed cache. Check the backing volumes for aliases and bind mounts
that the chart cannot detect.

PageBroker reserves `.fill/`, `.delete/` and `.reset/` for private work.
A fill adds `.snapshot-managed` before publishing the copy. If a directory
already occupies the destination, the fill fails and leaves it in place.
In managed mode, restores use only selected copies that the agent reports
as `Ready`. Other restores read the snapshot store.

The default `fillTimeout` is `2h`. Set the size in whole bytes and the timeout
to a positive duration of at most 4,294,967,295 seconds.

`maxStoreFills` sets a best-effort limit on concurrent fills across all nodes
and stores. The default is `2`. A delayed grant or a disconnected agent can
temporarily cause more fills. The operator waits for a free slot when it
sees that the count has reached or exceeded the limit.

A Ready node can receive a grant after the agent sets `status.initialized`
to true. While the field is absent or false, restores use the snapshot
store. An active reader can finish. The agent retries a busy or failed reset
on its next minute check. Check the agent logs if the field stays unset.
The node holds no store slot and spends no fill attempts during reset.

With a
matching Store grant, the agent sends minute heartbeats during a fill and
while resolving its outcome. It sends no heartbeats between attempts.
If PageBroker cannot confirm that a transfer stopped, the agent pauses new
cache work until cleanup succeeds. Existing ready copies remain available.

`status.updatedAt` records any status write. The operator checks active grants
each minute. Silence must exceed five minutes since the later of
`spec.source.grantedAt` and `status.updatedAt` before it releases a still-needed
grant. A real status update extends this window. The operator then delays that
node for five minutes. An older grant without `grantedAt` expires when
`updatedAt` is missing or more than five minutes old.

When you upgrade or roll back the preview, pause new grants, let active
fills finish and clear old sources. Install the CRDs first. Resume grants
after the operator and agents use the same grant rules. An older agent
can repeat a grant. An older operator can hold a slot between attempts.

Create a policy after you install the cache CRDs and upgrade all components:

```yaml
apiVersion: nvidia.com/v1alpha1
kind: SnapshotCachePolicy
metadata:
  name: model-cache
spec:
  nodeSelector:
    snapshot-cache: "true"
  snapshots:
    - namespace: inference
      name: model-ready
```

Label the intended nodes with `snapshot-cache=true`. Without a policy, Snapshot
fills no copies. Check `kubectl get snapshotnodecaches` and inspect the object
with the node's name. Its status lists Ready copies, bytes used and failures.

If you used a preview that shared directories across imports, withdraw the
policies and wait for removal before upgrading. Use a fresh cache root if
old untracked copies remain. Install the CRDs, then the operator and matching
agent and PageBroker images. Restore policies after all agents use the new
layout. Follow the same steps before rolling back.

Each managed directory uses the local `contentUID`. The `artifactUID` in
selection and status identifies the source checkpoint. Imports with the same
store and artifact handles share one content and one copy. Distinct local
content UIDs use separate copies and count separately toward `maxSize`.

`CopyReady`, `CopyFailed`, `CopyRemoved` and `CopyMissing` Events name the result.
After a failure the operator frees the slot and puts the node at the end
of the queue. It checks waiting nodes on changes and once a minute.
The same copy needs a new grant. It waits at least one minute after the
first failure and five minutes after the second. A third failure stops retries.
`SizeLimit` spends no attempt and clears when space becomes available.
To retry a `Missing` or `RetriesExhausted` copy, you can delete the node's
`SnapshotNodeCache` object. **Recreation clears all copies on the node**
and resets all attempt counts, including those of other policies. Restrict
this operation to trusted administrators.

```bash
kubectl delete snapshotnodecache <node-name>
```

If a policy still selects the node, the operator recreates the object.
The agent cancels the old fill and resets the cache before new downloads.
Deleting the object alone starts no cleanup. Restarting the agent or
PageBroker with the same initialized object preserves published copies.

When the last policy stops selecting a copy, Snapshot writes `Removing` and
removes the copy after readers finish. Reselection before that write keeps the
copy. After the write, cleanup continues even if the policy selects it again.
This also applies if PageBroker publishes the copy while the policy changes.
The original stays in the snapshot store.
To clear managed copies, delete the policies and wait for removal before
you disable the cache or unset `maxSize`. Either setting stops cleanup and
leaves the remaining files on disk.

Snapshot does not evict copies to admit another. Once the agent observes
withdrawal, new restores use the snapshot store. PageBroker protects readers
that already hold the copy. A restore can fail between selecting the local
path and acquiring that protection. Retry the restore if this occurs.
If a restore confirms a Ready copy is absent, the agent writes
`Failed/Missing`, releases its accounted bytes, and uses the snapshot store.
Do not delete selected copies by hand.

If the cache object changes during a deletion, Snapshot excludes the copy
until it can confirm the result of the deletion.
PageBroker first renames the whole copy out of `artifacts/` on the same
filesystem. It reports success only when the renamed tree is gone. Removing
bytes stay charged until cleanup completes and the status row clears. A selected
copy can then fill again.

At startup, PageBroker checks `.fill/`, `.delete/` and `.reset/` on a
writable cache. It removes unfinished fills and detached copies, even if
their manifests are gone. It leaves published copies under `artifacts/`
in place. A slow filesystem can delay startup. PageBroker logs cleanup
errors and continues. Files left in `.delete/` use disk space and block
new fills for the same directory UID. If cleanup fails, check the PageBroker
logs and verify that the cache is writable. Restart PageBroker to retry
cleanup.

These recovery rules cover process restarts, not sudden loss of node power.
A reset also clears unverifiable trees under `artifacts/`.

Bound PVC and S3 content uses its published descriptor. Existing unbound content
can fill from the configured default PVC if it is mounted; an unbound S3 source
is not supported. The agent can recover a published copy after an interrupted fill.
Manual copies remain readable with managed mode off. The following sections
describe manual copy placement.

### Prepare the Nodes

Set these Helm values when you install or [upgrade](upgrade.md) Snapshot.
They apply to both `pvc` and `s3` stores:

```yaml
storage:
  nodeCache:
    enabled: true
    path: /mnt/nvme/snapshot-cache
    createIfMissing: true
```

The default path is `/var/lib/snapshot/cache`. The same path is used on every
node that runs the agent. Any local filesystem that supports direct I/O works,
as for the snapshot store.

With `createIfMissing: true`, the default, a node that does not have the
directory gets an empty one, and restores on that node read the snapshot
store.

With `createIfMissing: false`, Snapshot does not create the directory. Create
it yourself on every node that runs the agent, before you install or upgrade.
On a node without the directory, the agent Pod does not start. It stays in
`ContainerCreating` with a `FailedMount` event, and that node runs no
checkpoints or restores until you create the directory.

A directory that Snapshot created is on the node's root disk, unless a disk
is mounted at that path. Check on each node that the directory is on the
intended disk before you place copies:

```bash
df -h /mnt/nvme/snapshot-cache
```

If you mount a disk at the path after the agent Pod started, restart the
agent Pod on that node. The Pod otherwise keeps the directory it started with:

```bash
kubectl delete pod --namespace <snapshot-namespace> \
  --selector app.kubernetes.io/component=snapshot-agent \
  --field-selector spec.nodeName=<node>
```

### Place a Copy

A copy lives at `<path>/artifacts/<uid>/containers/<container>/`. `<uid>`
is the UID of the snapshot's `PodSnapshotContent`, and `<container>` is the
name of the checkpointed container. The directory holds the same files as the
checkpoint in the store, including `manifest.yaml`.

Find the UID of a snapshot with these commands:

```bash
content=$(kubectl get podsnapshot <snapshot> --namespace <namespace> \
  --output jsonpath='{.status.boundSnapshotContentName}')
kubectl get podsnapshotcontent "$content" --output jsonpath='{.metadata.uid}'
```

The agent treats an existing directory as complete. Build the copy beside
`artifacts/` on the same filesystem, then rename it into place. `<source>` is
the directory of the snapshot store, such as the mounted snapshot volume:

```bash
cd /mnt/nvme/snapshot-cache &&
  cp -a <source>/artifacts/<uid>/containers/<container> \
    .incoming-<uid>-<container> &&
  mkdir -p artifacts/<uid>/containers &&
  mv -T .incoming-<uid>-<container> artifacts/<uid>/containers/<container>
```

`mv -T` fails when a non-empty copy is already there. Remove the existing
copy first, as in [Remove a Copy](#remove-a-copy).

After a failed `cp`, remove the `.incoming-` directory before you copy again.

Keep the file modes and owners of the checkpoint, as `cp -a` does. A copy must
be a directory, not a symbolic link, and its manifest must name the same
snapshot and container. Otherwise the restore reads the snapshot store.

Snapshot checks only the manifest of a copy, not its files. A restore from a
damaged or partial copy fails; it does not fall back to the snapshot store.

### Fill Nodes from the Snapshot Volume

With `storage.type: pvc`, the checkpoint in the snapshot volume is already a
directory with this layout. Run the commands in [Place a Copy](#place-a-copy)
on each node to fill, with the snapshot volume as `<source>`. For example, run
them in a Pod on the node that mounts the snapshot volume's claim and the node
cache directory. The claim is in the Helm release namespace.

### Fill Nodes from an S3 Store

With `storage.type: s3`, a checkpoint is stored under
`<prefix>/artifacts/<uid>/containers/<container>/` in the bucket. Its files
are the objects below `data/`. Objects carry no file modes and no empty
directories, so `index.json` beside `data/` records both, and it lists empty
files that have no object.

Build the copy from the objects and the index with a script. Save the
following script on the node, set the five values at its top, and run it as
root. It needs `jq` and the AWS CLI, with credentials that can read the
bucket. The script stops at the first failed command, and it places the copy
only after every file has the size that the index records. A failed download
therefore never leaves a copy in place. The script assumes file names without
a newline, and it does not check objects under `data/` that the index does not
list.

```bash
#!/usr/bin/env bash
set -euo pipefail

# The bucket with the key prefix of the store, or only the bucket if the
# store has no prefix.
store=s3://<bucket>/<prefix>
snapshot_uid=<uid>
container=<container>
cache=/mnt/nvme/snapshot-cache
aws=(aws)  # For a store that is not Amazon S3: (aws --endpoint-url <endpoint>)

src="$store/artifacts/$snapshot_uid/containers/$container"
copy="$cache/artifacts/$snapshot_uid/containers/$container"
tmp="$cache/.incoming-$snapshot_uid-$container"
index="$tmp.index.json"

mkdir "$tmp"
"${aws[@]}" s3 cp "$src/index.json" "$index"
"${aws[@]}" s3 sync "$src/data/" "$tmp/"

# Directories, including empty ones, with their modes.
jq -r '.directories[] | "\(.mode) \(.path)"' "$index" |
  while read -r mode path; do
    mkdir -p "$tmp/$path"
    chmod "$(printf '%o' "$mode")" "$tmp/$path"
  done

# Files. An empty file has no object, so create it. Every other file must
# have been downloaded in full.
jq -r '.files[] | "\(.mode) \(.size) \(.path)"' "$index" |
  while read -r mode size path; do
    file="$tmp/$path"
    if [ "$size" -eq 0 ] && [ ! -e "$file" ]; then
      : > "$file"
    fi
    if [ ! -f "$file" ] || [ "$(stat -c %s "$file")" -ne "$size" ]; then
      echo "incomplete download: $path" >&2
      exit 1
    fi
    chmod "$(printf '%o' "$mode")" "$file"
  done

chmod "$(printf '%o' "$(jq -r .rootMode "$index")")" "$tmp"
rm "$index"
mkdir -p "$(dirname "$copy")"
mv -T "$tmp" "$copy"
```

The modes in the index are decimal numbers, which `printf` converts to the
octal form that `chmod` takes. After a failed run, remove the `.incoming-`
directory and its `.index.json` file before you run the script again.

### Check Which Source a Restore Used

With the node cache enabled, each restore Pod gets a `RestoreSourceSelected`
event. It says which source the restore reads. Read it with this command:

```bash
kubectl get events --namespace <namespace> \
  --field-selector \
  involvedObject.name=<restore-pod>,reason=RestoreSourceSelected
```

The message is `Restoring from the node cache`, or
`Restoring from the snapshot store:` followed by one of these reasons:

- `this node holds no copy`
- `the copy on this node could not be read`
- `the copy on this node has no readable manifest`
- `the copy on this node belongs to another checkpoint`

### Remove a Copy

Snapshot does not remove a copy, including when its snapshot is deleted.
Remove a copy in two steps. First rename it out of `artifacts/`, so that new
restores read the snapshot store. The rename covers every container of that
snapshot:

```bash
cd /mnt/nvme/snapshot-cache && mv artifacts/<uid> .removing-<uid>
```

Then wait for restores on the node to finish, and remove it:

```bash
rm -rf /mnt/nvme/snapshot-cache/.removing-<uid>
```

A restore that selected the copy just before the rename can still fail.

Snapshot does not limit the size of the directory, so remove copies that are
no longer needed.

### Restrict Access

A copy determines the state of the restored process, and it contains process
memory that can hold secrets. Restrict read and write access to the directory
as you restrict the snapshot store.

## PageBroker Staging

### How Staging Works

Every agent pod also runs a PageBroker sidecar, from its own image at the
agent's tag, which owns the movement of checkpoint data between the PVC and the
node. Both containers mount the same PVC
at `/checkpoints`, so artifacts land in the same place regardless of which
container wrote them.

PageBroker handles every capture and restore. GPU capture uses CustomStorage
when the driver supports it, otherwise it uses the driver-managed format.
Restore follows the saved artifact format. Filesystem checkpoint and restore use
POSIX.

PageBroker runs as privileged root so its GPU engine can operate on workload
CUDA processes and device mappings, and it can write artifacts on the shared PVC.

PageBroker adds one memory-backed volume per agent pod, shared by the agent and
the sidecar:

- **Checkpoint.** By default, CRIU dumps the image into a staging directory on
  that volume. When the dump succeeds, PageBroker publishes it to the PVC: it
  renames any previous artifact for the same snapshot aside, then renames
  the new one into place. The destination path is briefly absent between those
  two renames. A failed dump is aborted and never touches the PVC.
  A checkpoint to a PVC with
  [GPU CustomStorage](../get-started/prerequisites.md#gpu-customstorage) does
  not use staging. PageBroker writes it directly to a temporary directory
  beside the destination on the PVC. This is also true for a PVC store that a
  `SnapshotStore` names. A failed checkpoint removes the temporary directory
  and never publishes a snapshot, but it does write to the PVC. A GPU
  checkpoint in the driver-managed format and a checkpoint to an S3 store use
  staging.
- **Restore.** By default (`pageBroker.restoreMode: direct`), CRIU restores
  directly from the artifact already on the PVC; nothing is copied into
  staging. Setting `pageBroker.restoreMode: staged` has PageBroker copy the
  artifact into staging first, and CRIU restores from memory instead.

A copy in the [node cache](#node-cache) is always read in place. For every
other restore, `pageBroker.restoreMode` selects the restore source:

- `direct` (default) prepares a PageBroker transaction and mounts the original
  snapshot directory read-only for CRIU. It does not copy CPU images into staging.
- `staged` copies snapshot files into PageBroker staging before CRIU runs.

When testing a build, set `image.agent.tag` for both the agent and PageBroker,
and verify the running containers' image digests. A separate
`image.pageBroker.tag` is rejected because the two images share an internal
protocol and ship as a pair.

### Size the Staging Volume

The staging volume is RAM, so size the agent pod for it:

| Value                                | Purpose                                                                                        | Default      |
|---------------------------------------|--------------------------------------------------------------------------------------------------|--------------|
| `pageBroker.staging.sizeLimit`       | Cap on the RAM-backed staging volume shared by checkpoint and staged restore; unbounded without it | `56Gi`       |
| `daemonset.resources.limits.memory`  | Bounds the largest CRIU image, since CRIU writes staging from the agent container         | `64Gi`       |
| `pageBroker.resources.limits.memory` | Bounds staged-restore prefetch, since PageBroker fills staging only in staged restore mode       | `256Gi`      |
| `pageBroker.resources.requests`      | GPU transfer buffers and process memory; added to the agent's requests when scheduling          | 8 CPU / 32Gi |

To checkpoint workloads whose CPU memory exceeds the defaults, raise the
staging cap and the agent memory limit together, leaving headroom above the
cap for agent process memory. For example, a 200Gi staging budget with 24Gi
of headroom:

```bash
helm upgrade snapshot ... \
  --set daemonset.resources.limits.memory=224Gi \
  --set pageBroker.staging.sizeLimit=200Gi
```

Leave `pageBroker.resources.limits.memory` at its chart default (`256Gi`)
here: PageBroker needs headroom above the staging cap too, on top of the
default GPU transfer buffers (4 GiB per visible GPU, `32Gi` on an eight-GPU
node by default). The chart default already covers both; raise it further
only if your node has more GPUs or a larger `pageBroker.stagingBytesPerGPU`.

Each agent pod requests 10 CPU and 33Gi of memory in total by default, including
the GPU engine transfer buffers. Nodes must have that allocatable capacity.
Limits are not checked at scheduling time.

#### Nodes Where CPU and GPU Share Memory

On a node whose CPU and GPU share one memory pool, such as NVIDIA GB10
(DGX Spark, 128 GB), the staging volume, PageBroker's GPU transfer buffers and
the workload's own GPU memory all come out of the same RAM:

- A checkpoint needs room in that pool for its staged CPU image while the
  workload is still running. With GPU CustomStorage, the GPU state is written
  to the snapshot volume directly and does not pass through staging.
- Size the requests and limits for the node rather than keeping the defaults,
  which assume a large multi-GPU node. On a dedicated DGX Spark serving one
  model of about 30 GB, a 1Gi request and a 48Gi limit for the agent, 8Gi and
  64Gi for PageBroker, and `pageBroker.staging.sizeLimit=40Gi` checkpoint the
  Nemotron 3.5 Lightning NIM (about 27 GiB) in about 6 seconds and restore it
  in 6 to 7 seconds.
- The small requests do not reserve that memory. While checkpoints run, keep
  other workloads' memory off the node, or raise the requests.
- Keep `pageBroker.restoreMode` at `direct` (the default): a restore then
  reads the CPU images from the snapshot volume instead of copying them into
  staging.

### Why the Staging Volume Needs a Cap

Staging is an `emptyDir` with `medium: Memory`: a tmpfs living in the node's
RAM, where a snapshot is written before it is committed to the snapshot store, and where it is prefetched before CRIU restores from it. It is
not accounted like a disk. A memory-backed `emptyDir` has no size of its own,
so **without a `sizeLimit` it grows until the node runs out of memory**, and
its pages are charged to the cgroup of whichever container wrote them, not to
the volume and not to the pod as a whole.

Two containers write it, each against its own limit:

| Writer | When | Charged to |
|---|---|---|
| agent | checkpoint (CRIU writes the image) | `daemonset.resources.limits.memory` |
| PageBroker | staged restore (prefetching the artifact) | `pageBroker.resources.limits.memory` |

One oversized request is enough to exceed a container's limit, and the
kernel OOM-kills **that container**, not the request. The agent or PageBroker
restarts, and every other checkpoint and restore in flight on that node dies with
it, including other tenants'. A single workload too large to stage therefore
takes checkpointing and restore off the whole node rather than failing its own
request.

A `sizeLimit` converts that into an ordinary failure. The tmpfs fills before
the cgroup does, the write fails with `ENOSPC`, and the request fails while the
node keeps serving everything else.

### How the Cap Is Chosen

The limit has to leave room rather than merely match: the volume's pages and
the writing container's own allocations share one cgroup, so a cap equal to the
container limit lets the two together reach it while the volume is still under
its cap.

**The chart enforces this.** A `sizeLimit` that does not leave room is lowered
to one that does: the **smaller** of the two writers' memory limits, less a
reserve of 8Gi or an eighth of a smaller limit. The smaller limit is what
matters because either container can be the one that fills the volume. Nothing
is rejected: a chart that refuses to render would break installs that work
today, so the cap is made safe instead.

The defaults already fit, so a release on chart defaults renders `56Gi`
unchanged, as does any configuration that leaves its own headroom. A lowered
cap appears in the rendered manifest as a byte count, which is where to look if
a checkpoint fails with less staging than expected.

Configurations the chart lowers, all of which could otherwise OOM-kill a
container:

- `sizeLimit` at or above either writer's memory limit.
- Either memory limit lowered without lowering the cap with it, including small
  test clusters that only set the limits.

To keep a specific staging size, raise **both** writers' memory limits above it
rather than raising the cap alone. The cap follows whichever is smaller.

The staging-space check (`INSUFFICIENT_STORAGE`) only rejects a transfer that
would exceed `sizeLimit`; it does not guarantee protection from an OOM kill,
and it has no way to know the size of a snapshot before CRIU writes it. The headroom above is what makes an oversized snapshot fail the checkpoint instead
of the agent. Leaving `sizeLimit` missing, null, or empty falls back to the
chart's `56Gi` default, not the node's allocatable memory.

### Restore Without Preallocation

By default, an S3 restore reserves each staging file before it downloads. A
restore that does not fit is rejected at admission with `INSUFFICIENT_STORAGE`
with either setting. If the volume fills after admission, the restore fails
when it next reserves a file, and PageBroker returns `STORAGE_ERROR`.
With `pageBroker.transferEngine.modelStreamer.restorePreallocate: false`,
PageBroker skips the reservation and the download allocates pages as it writes
them.

This setting also applies to S3 node cache fills. PageBroker checks that
the copy leaves 1 GiB free on the cache disk before it starts. Other writers
can still consume that space. If preallocation fails because the disk is
full, the fill returns `INSUFFICIENT_STORAGE`.

> [!WARNING]
> With `restorePreallocate: false`, a mapped write to a full staging volume
> or cache disk can crash PageBroker with `SIGBUS`. Every checkpoint, restore
> and cache fill in progress on the node fails. The agent only reports that
> the PageBroker connection closed (`read PageBroker response: EOF`). To tell it
> from other causes, check the `pagebroker` container in the agent Pod: it
> restarts, and its last state is `terminated` with reason `Error` and
> exit code 135 (128 + `SIGBUS`). Its previous logs
> (`kubectl logs <agent-pod> -n <snapshot-ns> -c pagebroker --previous`) end
> without a message about the failure.

Before you set it to `false`, check that:

- If you fill the node cache from S3, the cache disk has enough space for
  the fill and any concurrent writes.
- The staging volume has room for every restore and checkpoint that can run on
  the node at the same time. PageBroker admits a restore by checking its files'
  total logical size against `stagingBytes` and the volume's free space, but the
  filesystem allocates each file in whole pages. A checkpoint reserves one byte
  until Commit, when the agent has PageBroker upload it to the snapshot store,
  so its files are not counted while they are written.
  [Restore batching](../../agent/pagebroker/MODEL_STREAMER.md#restore-batching)
  lists what to add up.
- The node has that much RAM available. The staging volume is memory, and its
  `sizeLimit` caps the volume without reserving the RAM.

### Upgrade from a Chart Without PageBroker

When upgrading from a chart that shipped without PageBroker, do not use
`helm upgrade --reuse-values`: it keeps the previous chart's defaults, including
the old 4Gi agent memory limit. Use `--reset-then-reuse-values` instead, which
resets to the new chart's defaults but still carries forward any value you
explicitly overrode before, including an old memory limit or staging size, if
you had set one. Review `daemonset.resources.limits.memory`,
`pageBroker.resources.limits.memory`, and `pageBroker.staging.sizeLimit`
together after upgrading, or pass all three explicitly.

## Store Identity and Artifact Addressing

Snapshot ties each snapshot to the store it was written to. Every restore from
the snapshot store and every delete checks this link first, so a snapshot cannot
be read or deleted through a different store, for example after the installation
is pointed at another bucket. This is called artifact addressing. It is off by
default, and `storage.type: s3` requires it.

- **Artifact:** the stored data of one checkpointed container
- **Content:** the `PodSnapshotContent` object that records one snapshot
- **Bound:** content that records the ID of its store
- **Store ID:** the identity of the store, built from its settings

### Enable Artifact Addressing

The operator Deployment and agent DaemonSet roll independently. Keep new content
unbound while upgrading agents: an older agent cannot record a bound publication
descriptor. Use two Helm upgrades when enabling this contract on an existing
installation:

1. Select matching agent/operator/PageBroker images that implement the artifact
   contract, including the PageBroker PVC backend. Set
   `pageBroker.artifactAddressing=true` and keep
   `operator.bindNewContents=false`. This rolls out compatible brokers while
   allowing legacy snapshots throughout the rollout. Wait for the agent DaemonSet
   rollout to complete on every node before continuing.
2. Set `operator.bindNewContents=true`, keeping
   `pageBroker.artifactAddressing=true`. This changes only what the operator
   binds; it does not roll the agents again. New contents now record the
   configured store and require publication descriptors.

Both settings default to `false`. Agent and PageBroker images must still
match. A fresh installation with compatible images may enable both settings
together, provided no checkpoints are submitted until all agents are ready.
Existing unbound contents remain readable through the legacy path.

Once bound content exists, keep a compatible broker with artifact addressing
enabled for its reads and restores. Turning off `operator.bindNewContents` stops
new bound snapshots while preserving support for existing ones; it does not
convert their storage format or permit downgrading the agents to a legacy build.

### Store Identity

The chart resolves the `storage.*`
values into `storage.yaml` in the existing configuration ConfigMap, mounted at
`/etc/snapshot/storage.yaml` in PageBroker and the operator manager. The file
carries one backend block and that populated block selects the backend; Helm's
`storage.type` only chooses which block to render. The agent
receives only its existing `config.yaml`; its configuration has no PVC identity
block. Provisioning settings (`create`, `size`, `storageClass`) do not identify
the artifact store.

The PVC store ID hashes the backend, claim namespace/name and normalized path
inside the claim. The current installation uses the entire claim, so that path
is `/`, independent of the container-local `/checkpoints` mount. Neither a
caller-supplied store ID nor an additional PVC namespace setting is required.
`storage.pvc.basePath` retains its existing mount-path meaning.

For S3, the store ID hashes the backend, endpoint, region, bucket and prefix.
Credentials, bucket addressing and the CA bundle are not part of it, so changing
them does not change the ID.

The operator validates this resolved identity at startup and uses it to check
artifact cleanup against each content's recorded store. New snapshots use the legacy filesystem flow by default. Artifact addressing requires a compatible
PageBroker image and the separate activation steps in
[Enable Artifact Addressing](#enable-artifact-addressing); see
[Other Backends](#other-backends) for `storage.type: s3`.

### Default Store

With `operator.bindNewContents` on, a request that names no store uses the
`SnapshotStore` named by `storage.defaultStoreName`. With it off, such a request
does not read the store. When the cluster has no store, the operator creates
that store at start from the `storage.*` values. The operator never changes a
store that exists.

A request binds only through a store at the location of the `storage.*` values,
and one location has one `Ready` store.

- **Changed credentials, CA bundle, addressing or `allowHttp`:** the store keeps
  its old settings. Edit the `SnapshotStore` too
- **Changed endpoint, bucket, region or prefix:** the default store stays at the
  old location, and new snapshots wait with `StoreNotReady`. Create a store at
  the new location, set `storage.defaultStoreName` to its name, and run
  `helm upgrade`:

  ```yaml
  apiVersion: nvidia.com/v1alpha1
  kind: SnapshotStore
  metadata:
    name: default-2
  spec:
    s3:
      endpoint: https://s3.example.com
      region: us-east-1
      bucket: new-bucket
      prefix: snapshots
  ```

  The endpoint, region, bucket and prefix must equal the `storage.s3` values.
  Write the endpoint with a lowercase scheme. Write the prefix in its cleaned
  form: no leading or trailing `/`, no `//`, and no `.` segment. Leave `prefix`
  out when the cleaned prefix is empty. Give the store the credentials Secret,
  CA bundle and addressing of `storage.s3` too, and leave `addressing` out when
  `storage.s3.addressing` is empty. Set `allowHTTP` to the value of
  `storage.s3.allowHttp`. Set `credentialsSecretRef.key` to
  `storage.s3.credentialsSecretKey` and
  `caBundleConfigMapRef.key` to `storage.s3.caBundleConfigMapKey`. A store that
  omits a key uses the default key, and the check fails when the object has no
  such key.

- **Another name at the same location:** stop creating snapshots, delete the
  snapshots that use the old store, delete the old store, create the new store
  at the same location, change `storage.defaultStoreName`, and run
  `helm upgrade`. The old store is
  removed only when no snapshot uses it, and the new store becomes `Ready` only
  after that. Deleting a snapshot removes its data, so do this only when the
  snapshots are no longer needed. If the operator restarts after you delete the
  old store and before the new store exists, it creates a store with the old
  name at the same location again. The new store is then `DuplicateStore`.
  Delete the store that has the old name, and the new store becomes `Ready`

A change of only `storage.defaultStoreName` restarts the operator and not the
agents.

### Create a Store

A `SnapshotStore` is a cluster object that describes one place for snapshots.
Set exactly one of `pvc` or `s3`. The location fields cannot change after you
create the store.

With `operator.bindNewContents` off, the operator checks only the default store.
A request that names another store fails with `StoreNotReady`. Turn binding on
after the agent rollout finishes; see
[Enable Artifact Addressing](#enable-artifact-addressing).

A PVC store uses a claim that the operator and every agent mount. With a PVC
default store, the snapshot volume is mounted already, and the chart does not
accept it in the list. Add any other claim to `storage.pvc.claimNames` first; see
[Add Claims for PVC Stores](#add-claims-for-pvc-stores).

```yaml
apiVersion: nvidia.com/v1alpha1
kind: SnapshotStore
metadata:
  name: team-a
spec:
  reclaimPolicy: Delete
  pvc:
    claimName: team-a-snapshots
    subPath: prod
```

An S3 store names the bucket and, if it needs them, a Secret and a CA bundle in
the Snapshot namespace. Without `credentialsSecretRef`, the store uses workload
identity; see [Use Workload Identity for S3](#use-workload-identity-for-s3).

```yaml
apiVersion: nvidia.com/v1alpha1
kind: SnapshotStore
metadata:
  name: fast-s3
spec:
  s3:
    endpoint: https://s3.example.com
    region: us-east-1
    bucket: team-a
    prefix: snapshots
    credentialsSecretRef:
      name: team-a-s3
      key: credentials
```

With `operator.bindNewContents` on, the operator checks each store. It writes,
reads, lists and deletes a test object, then sets the `Ready` condition. A store
that is not `Ready` takes no new snapshots. The reason says why:

| Reason | Cause |
| --- | --- |
| `ClaimNotMounted` | The operator does not mount the claim |
| `CredentialsUnavailable` | The Secret or its key is missing or empty |
| `DuplicateStore` | An older store has the same location. The message names it |
| `InvalidLocation` | The location is not valid, or lies inside the `artifacts` directory of an older store |
| `RestoreSettingsMismatch` | The CA bundle of the store differs from the CA bundle that PageBroker started with. Such a store could save snapshots, but could not restore them |
| `StoreUnreachable` | The test object failed. The message names the step |
| `StoreTerminating` | You deleted the store while content uses it |

The operator keeps a store while content is bound to it. Two metrics show the
state of each store: `snapshot_store_ready{store}` is 1 when the store is
`Ready`, and `snapshot_store_bound_contents{store}` counts the content bound to
it.

The operator limits the Role of the agent to the Secrets and ConfigMaps that
stores name, and every agent can read each of them. The chart does not mount
the Secret of a store in a container. Each S3 store sets its own addressing
mode in `spec.s3.addressing`, and a store that omits it uses `virtual`. Two S3
stores can differ in endpoint, region, addressing mode and credentials. The CA
bundle of each S3 store must equal the bundle of
`storage.s3.caBundleConfigMapRef`; see
[Optional S3 Settings](#optional-s3-settings).

### Keep Snapshots with Retain

`reclaimPolicy` says what happens to the data of a snapshot when its content is
deleted. The store copies the value to the content when it binds, and the value
cannot change after that. A new value applies to content bound later.

- **`Delete`:** the operator removes the data with the content. This is the
  default
- **`Retain`:** the operator keeps the data. It writes
  `artifacts/<content UID>/.retained` in the store and emits the event
  `SnapshotsRetained`

The operator also keeps every directory that has a `.retained` file, whatever
the policy. To keep a snapshot that was bound before the upgrade, create the
file yourself, and do not remove it before the content is deleted.

A snapshot that another cluster imports needs `Retain`; see
[Share Snapshots Across Namespaces and Clusters](share-snapshots.md).

With `Delete`, a deletion removes the artifacts that the content records, and a
later sweep removes the rest of the directory. Sweeps run every
`operator.artifactCleanup.scanInterval`, 10 minutes by default. A sweep removes
at most `operator.artifactCleanup.batchSize` directories per store, 10 by
default, so the removal can take several sweeps. A directory that no content
used at the upgrade is never swept and needs a manual cleanup. When data stays
after a deletion, see
[The Data of a Deleted Snapshot Stays in the Store](../troubleshooting/checkpoints.md#the-data-of-a-deleted-snapshot-stays-in-the-store).

### Share a Store Between Clusters

Several clusters can use one location. Every snapshot directory has a file
`.origin` with the ID of the cluster that wrote it. Each cluster deletes and
sweeps only its own directories. The credentials of each cluster can still read
and delete the snapshots of the others, so share a store only between clusters
that trust each other. The directories of a cluster that you destroyed stay
until you remove them. To restore a snapshot in a cluster that did not take
it, see [Share Snapshots Across Namespaces and Clusters](share-snapshots.md).

A store can lie inside another store, for example `team-a` and `team-a/prod`.
Each store keeps its snapshots in its own `artifacts` directory. The operator
refuses a store whose location is inside the `artifacts` directory of an older
store.

### Install with `rbac.create: false`

With `rbac.create: false`, the chart creates no role for stores. Without these
rules, the stores fail after the upgrade. Create them yourself:

- **Operator, cluster-wide:** `snapshotstores` with `create`, `get`, `list`,
  `watch`, `update` and `patch`; `snapshotstores/status` with `get`, `update`
  and `patch`; `snapshotstores/finalizers` with `update`; `get` and `patch` on
  the CRD `snapshotstores.nvidia.com`; and `get` on the namespace
  `kube-system`, whose UID is the cluster ID.
- **Operator, cluster-wide, for `SharedSnapshot`:** `sharedsnapshots` with
  `get`, `list`, `watch`, `update` and `patch`; `sharedsnapshots/status` with
  `get`, `update` and `patch`; and `sharedsnapshots/finalizers` with `update`.
  When `crdUpgrade.enabled` is `true`, which is the default, also grant `get`
  and `patch` on the CRD `sharedsnapshots.nvidia.com`. The `crd-installer`
  init container uses them to apply the CRD. The operator watches
  `SharedSnapshot` objects in every installation. Without these rules, it does
  not start. See
  [Share Snapshots Across Namespaces and Clusters](share-snapshots.md).
- **Operator, in the Snapshot namespace:** `get`, `list` and `watch` on Secrets
  and ConfigMaps.
- **Agent, cluster-wide:** `get`, `list` and `watch` on `snapshotstores`, and
  `get` on the namespace `kube-system`.
- **Agent, in the Snapshot namespace:** a Role bound to the service account of
  the agent. With `rbac.create: false` the operator does not change this Role.
  Add a rule with `get` on each Secret and ConfigMap that a store names, with
  `resourceNames`, and change the rules when the stores change. Without a rule,
  the agent gets `Forbidden`, and a checkpoint or restore fails with
  `StoreUnavailable`.

### One Installation per Cluster

A cluster supports one Snapshot installation. The store, its status and its
finalizer are cluster-wide, so two installations would change the same objects.

A non-target artifact writer mounts the snapshot volume itself, and the
operator cleans its artifacts below the default store. This needs a PVC default
store. When the default store is S3, no snapshot volume is mounted for the
operator. Non-target artifacts are therefore not supported in that installation,
even when the job names a PVC store.

### Limit a Store to Namespaces

By default, a snapshot in any namespace can use a store. To reserve a store,
list the namespaces in `allowedNamespaces`. The list is checked when
`operator.bindNewContents` is on; with it off, a request for the default store
does not read the store. When you create a store, set the list in its manifest:

```yaml
apiVersion: nvidia.com/v1alpha1
kind: SnapshotStore
metadata:
  name: default
spec:
  allowedNamespaces:
    from: List
    names:
      - team-a
  s3:
    endpoint: https://s3.example.com
    region: us-east-1
    bucket: snapshots
```

- **`from: List`:** only the namespaces in `names` can use the store. An empty
  or absent `names` admits no namespace
- **`from: All`, or no `allowedNamespaces`:** every namespace can use the store

For a store that exists, change only the list:

```bash
kubectl patch snapshotstore default --type merge \
  --patch '{"spec":{"allowedNamespaces":{"from":"List","names":["team-a"]}}}'
```

A `PodSnapshot` or a `SnapshotJob` in another namespace waits with
`NamespaceNotAllowed` and continues when its namespace is added. The list can
be edited. A snapshot that is already taken is not affected by an edit: its
restore and its deletion do not read the list. The list applies to new content.
A `PodSnapshot` that already has content continues with it when its namespace
is removed from the list.

### How PageBroker Addresses Artifacts

Checkpoints bound to a store are addressed by
identity rather than by path: the agent names the store, the content UID and
the container, and PageBroker publishes the image at
`artifacts/<contentUID>/containers/<name>/`, the same layout as before, with a
`publication.json` next to `manifest.yaml` recording the store ID, the
artifact handle and the deterministic commit ID. Commit returns that handle
as the publication descriptor; restores and metadata reads name the
descriptor, and PageBroker refuses a descriptor from another store
(`STORE_MISMATCH`), a publication that is missing (`ARTIFACT_NOT_FOUND`) or
whose evidence does not match (`ARTIFACT_CORRUPT`). A transaction that
outlives PageBroker's fixed 2h5m lifetime fails Commit with
`TRANSACTION_EXPIRED`. PageBroker begins expiry cleanup, but active GPU work
or a filesystem cleanup error can defer removal until a later sweep. Legacy
path-addressed requests are unchanged, and content without a store binding
keeps using them.

Before the first file of such a checkpoint, PageBroker writes
`artifacts/<contentUID>/.origin`. The file names the cluster that created the
directory. Cleanup in one cluster then keeps the snapshots of another cluster
that shares the store. PageBroker writes the file only when it is absent. Every
writer of one snapshot writes the same content, so the content never changes.
For what the store must support, see
[Prerequisites](../get-started/prerequisites.md#cleanup-markers-in-a-snapshot-store).

## Diagnose Slow GPU Restores

Use [Troubleshoot Slow Restores](../troubleshooting/slow-restores.md) to interpret phase times,
check storage throughput, and compare repeated restores.
