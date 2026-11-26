# Storage

For backend tuning and examples, see [Storage best practices](storage/README.md).

Snapshot keeps every snapshot in one store that all node agents reach: a
snapshot volume by default, or an S3-compatible bucket with `storage.type: s3`.
Each agent's PageBroker sidecar publishes snapshots there and reads them back
for restore. Snapshot does not mount the store into workload pods; a non-target
artifact writer mounts it itself.

The snapshot store must prevent unauthorized modification of artifacts through
filesystem permissions or the storage server's access controls. PageBroker requests
owner-only permissions for new GPU files and directories, but does not reject
directory modes that allow group or other users to write. Network filesystems such
as SMB can report these modes from mount settings rather than per-directory permissions.

## The snapshot volume

With `storage.type: pvc`, the default, the snapshot store is a Kubernetes
PersistentVolumeClaim (PVC). Because
agents on multiple GPU nodes mount it concurrently, it must support
`ReadWriteMany` (RWX). The chart provisions one PVC per cluster by default and
mounts it at `/checkpoints` in every agent.

## Configuration

For `storage.type: pvc`, the chart's `storage.pvc` values control the PVC (for
`s3`, see [Other backends](#other-backends)):

| Value                      | Purpose                                             | Default        |
|----------------------------|-----------------------------------------------------|----------------|
| `storage.pvc.create`       | Create the PVC (set `false` to use an existing one) | `true`         |
| `storage.pvc.name`         | Shared RWX PVC mounted by every agent               | `snapshot-pvc` |
| `storage.pvc.size`         | Requested size                                      | `1Ti`          |
| `storage.pvc.storageClass` | Storage class (empty = cluster default)             | `""`           |
| `storage.pvc.basePath`     | Mount path inside the agent                         | `/checkpoints` |

The claim is always in the Helm release namespace. The chart resolves these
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

The operator validates this resolved identity at startup and uses it to check
artifact cleanup against each content's recorded store. New snapshots use the
legacy filesystem flow by default. Artifact addressing requires a compatible
PageBroker image and the separate activation steps below; see
[Other backends](#other-backends) for `storage.type: s3`.

### Enable artifact addressing

The operator Deployment and agent DaemonSet roll independently. Keep new content
unbound while upgrading agents: an older agent cannot record a bound publication
descriptor. Use two Helm upgrades when enabling this contract on an existing
installation:

1. Select matching agent/operator/PageBroker images that implement the artifact
   contract, including the PageBroker PVC backend. Set
   `pageBroker.artifactAddressing=true` and keep
   `operator.bindNewContents=false`. This configures compatible brokers while
   allowing legacy snapshots throughout the rollout. Wait for the agent DaemonSet
   rollout to complete on every node before continuing.
2. Set `operator.bindNewContents=true`, keeping
   `pageBroker.artifactAddressing=true`. This changes only what the operator
   binds; it does not roll the agents again. New contents now record the
   configured store and require publication descriptors.

Both settings default to `false`, so the chart adds no artifact-backend
arguments until explicitly enabled. Agent and PageBroker images must still
match. A fresh installation with compatible images may enable both settings
together, provided no checkpoints are submitted until all agents are ready.
Existing unbound contents remain readable through the legacy path.

Once bound content exists, keep a compatible broker with artifact addressing
enabled for its reads and restores. Turning off `operator.bindNewContents` stops
new bound snapshots while preserving support for existing ones; it does not
convert their storage format or permit downgrading the agents to a legacy build.

If the cluster has no default storage class that can provision RWX, set one:

```bash
helm install snapshot oci://ghcr.io/ai-dynamo/snapshot/snapshot \
  --namespace snapshot --create-namespace \
  --set storage.pvc.storageClass=<rwx-storage-class>
```

### Use an existing PVC

Point the chart at an existing RWX claim instead of creating one:

```bash
helm install snapshot ... \
  --set storage.pvc.create=false \
  --set storage.pvc.name=<existing-rwx-pvc>
```

The named claim must support `ReadWriteMany`. Access modes are immutable, so a
`ReadWriteOnce` claim cannot be converted in place — create a new RWX claim and, if
the existing checkpoints are needed, copy them over once.

## PageBroker staging

Every agent pod also runs a PageBroker sidecar, from its own image at the
agent's tag, which owns the movement of checkpoint data between the PVC and the
node. Both containers mount the same PVC
at `/checkpoints`, so artifacts land in the same place regardless of which
container wrote them.

PageBroker runs as privileged root so its GPU engine can operate on workload
CUDA processes and device mappings, and it can write artifacts on the shared PVC.

PageBroker adds one memory-backed volume per agent pod, shared by the agent and
the sidecar:

- **Checkpoint.** By default, CRIU dumps the image into a staging directory on
  that volume. When the dump succeeds, PageBroker publishes it to the PVC: it
  renames any previous artifact for the same snapshot aside, then renames
  the new one into place. The destination path is briefly absent between those
  two renames. A failed dump is aborted and never touches the PVC. GPU
  A GPU CustomStorage checkpoint instead writes directly to a temporary
  directory beside the destination on the PVC; a failed one removes that
  temporary directory without promoting it, so it still never publishes a
  completed snapshot, but it does touch the PVC along the way.
- **Restore.** By default (`pageBroker.restoreMode: direct`), CRIU restores
  directly from the artifact already on the PVC; nothing is copied into
  staging. Setting `pageBroker.restoreMode: staged` has PageBroker copy the
  artifact into staging first, and CRIU restores from memory instead.

With `pageBroker.artifactAddressing=true`, the sidecar receives the resolved
store configuration (`--storage-config /etc/snapshot/storage.yaml`) and derives
the store identity from it at startup. Checkpoints bound to that store are addressed by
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

Because the staging volume is RAM, size the agent pod for it:

| Value                                | Purpose                                                                                        | Default      |
|---------------------------------------|--------------------------------------------------------------------------------------------------|--------------|
| `pageBroker.staging.sizeLimit`       | Cap on the RAM-backed staging volume shared by checkpoint and staged restore; unbounded without it | `56Gi`       |
| `daemonset.resources.limits.memory`  | Bounds the largest CRIU image, since CRIU writes staging from the agent container         | `64Gi`       |
| `pageBroker.resources.limits.memory` | Bounds staged-restore prefetch, since PageBroker fills staging only in staged restore mode       | `256Gi`      |
| `pageBroker.resources.requests`      | GPU transfer rings and process memory; added to the agent's requests when scheduling            | 8 CPU / 32Gi |

### Why the staging volume needs a cap

Staging is an `emptyDir` with `medium: Memory`: a tmpfs living in the node's
RAM, where a snapshot is written before it is committed to the snapshot
store, and where it is prefetched before CRIU restores from it. It is
not accounted like a disk. A memory-backed `emptyDir` has no size of its own,
so **without a `sizeLimit` it grows until the node runs out of memory**, and
its pages are charged to the cgroup of whichever container wrote them — not to
the volume, and not to the pod as a whole.

Two containers write it, each against its own limit:

| Writer | When | Charged to |
|---|---|---|
| agent | checkpoint — CRIU writes the image | `daemonset.resources.limits.memory` |
| PageBroker | staged restore — prefetching the artifact | `pageBroker.resources.limits.memory` |

So one oversized request is enough to exceed a container's limit, and the
kernel OOM-kills **that container**, not the request. The agent or PageBroker
restarts, and every other checkpoint and restore in flight on that node dies with
it — including other tenants'. A single workload too large to stage therefore
takes checkpointing and restore off the whole node rather than failing its own
request.

A `sizeLimit` converts that into an ordinary failure. The tmpfs fills before
the cgroup does, the write fails with `ENOSPC`, and the request fails while the
node keeps serving everything else.

### How the cap is chosen

The limit has to leave room rather than merely match: the volume's pages and
the writing container's own allocations share one cgroup, so a cap equal to the
container limit lets the two together reach it while the volume is still under
its cap.

**The chart enforces this.** A `sizeLimit` that does not leave room is lowered
to one that does — the **smaller** of the two writers' memory limits, less a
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
rather than raising the cap alone — the cap follows whichever is smaller.

The staging-space check (`INSUFFICIENT_STORAGE`) only rejects a transfer that
would exceed `sizeLimit`; it does not guarantee protection from an OOM kill,
and it has no way to know the size of a snapshot before CRIU writes it — the
headroom above is what makes an oversized snapshot fail the checkpoint instead
of the agent. Leaving `sizeLimit` missing, null, or empty falls back to the
chart's `56Gi` default, not the node's allocatable memory.

To checkpoint workloads whose CPU memory exceeds the defaults, raise the
staging cap and the agent memory limit together, leaving headroom above the
cap for agent process memory — for example, a 200Gi staging budget with 24Gi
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
only if your node has more GPUs or a larger `pageBroker.transferBufferCount`.

Each agent pod requests 10 CPU and 33Gi of memory in total by default, including
the GPU engine transfer rings. Nodes must have that allocatable capacity.
Limits are not checked at scheduling time.

When upgrading from a chart that shipped without PageBroker, do not use
`helm upgrade --reuse-values`: it keeps the previous chart's defaults, including
the old 4Gi agent memory limit. Use `--reset-then-reuse-values` instead, which
resets to the new chart's defaults but still carries forward any value you
explicitly overrode before — including an old memory limit or staging size, if
you had set one. Review `daemonset.resources.limits.memory`,
`pageBroker.resources.limits.memory`, and `pageBroker.staging.sizeLimit`
together after upgrading, or pass all three explicitly.

## Retention

Chart-created PVCs are retained when the Helm release is removed, so checkpoints
survive an uninstall.

## Other backends

`storage.type` supports `pvc` and `s3`. `oci` is reserved in the chart for
future use and is not supported today.

`storage.type: s3` requires `operator.bindNewContents: true`, because S3 has no
legacy local-path checkpoint mode; the chart fails the render without it. See
[Enable artifact addressing](#enable-artifact-addressing) for the rollout order.

S3 credentials come from one of two places:

- `storage.s3.credentialsSecretRef` - Secret that holds a credentials file with
  static keys
- No Secret - the workload identity of the Snapshot pods; see
  [Use workload identity for S3](#use-workload-identity-for-s3)

### S3 settings PageBroker reads

With `storage.type: s3`, the chart passes PageBroker the settings below. The S3
backend ships with the agent and PageBroker images of a Snapshot release newer
than v0.2.0; see [Compatibility](../reference/compatibility.md). PageBroker reads them once at
startup, so changing one restarts PageBroker on each node, and it can fail to
start briefly until the operator has rewritten its configuration. See
[PageBroker does not start after an S3 settings change](troubleshooting.md#pagebroker-does-not-start-after-an-s3-settings-change).
After changing the endpoint, bucket, region or prefix, restart the agent
DaemonSet once the operator pod is Ready, so PageBroker reads the operator's
current configuration; PageBroker does not re-read it while running.

| Value | Effect | Default |
|-------|--------|---------|
| `storage.s3.addressing` | `path` or `virtual` bucket addressing | PageBroker's `virtual` |
| `storage.s3.allowHttp` | Accepts a plain-http endpoint; the chart refuses one otherwise. For local testing only: checkpoint payloads and credentials cross the network unencrypted | `false` |
| `storage.s3.caBundleConfigMapRef`, `storage.s3.caBundleConfigMapKey` | CA bundle for the endpoint, used by PageBroker and the operator | system trust |
| `pageBroker.s3.limits` | Transfer and transaction limits; keys, defaults and bounds are in the [values reference](../reference/api.md#s3-transfer-limits) | see reference |
| `pageBroker.transferEngine.modelStreamer` | Tuning for the engine that reads S3 restores, written as given; keys are in [Model Streamer configuration](../../agent/pagebroker/MODEL_STREAMER.md) | no file |

When `pageBroker.s3.limits.stagingBytes` is omitted, the chart fills it from the
staging volume cap, so PageBroker refuses a staged restore the volume cannot
hold instead of filling it. An explicit `stagingBytes` is not checked against
the volume.

### Use workload identity for S3

Leave `storage.s3.credentialsSecretRef` empty to reach the bucket without static
keys. No Secret is mounted. PageBroker and the operator then resolve credentials
through the default credential chain of their S3 clients. Unlike a mounted
credentials file, which PageBroker reads once at startup, these credentials are
renewed by the chain itself in both components, without a restart.

Two identities need access to the bucket, because uploads and restores run in
PageBroker and cleanup runs in the operator:

| Component | Service account | Annotations value | Access under the store's prefix |
|-----------|-----------------|-------------------|---------------------------------|
| PageBroker, in the agent pod | The agent's: the release's full name, for example `snapshot`, unless `serviceAccount.name` sets another. With `serviceAccount.create: false` and no name, it is `default` | `serviceAccount.annotations` | Read, write and list |
| Operator | The operator's, the agent's default name with `-operator` appended | `operator.serviceAccount.annotations` | List and delete |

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
`PodSnapshotContent`, and a restore fails on the restore pod's
`nvidia.com/Restored` condition; see
[Reading a failure message](troubleshooting.md#reading-a-failure-message).
The operator logs the failed cleanup request.

An empty `storage.s3.credentialsSecretRef` is not an error for the chart. If a
Secret was meant to be set and no identity is bound, the install succeeds and
the first checkpoint fails with:

```text
PageBroker STORAGE_UNAVAILABLE: S3 checkpoint operation failed
```

Check the PageBroker container's variables with the command above: no
`AWS_SHARED_CREDENTIALS_FILE` means no Secret is mounted.

### PageBroker restore source

`pageBroker.restoreMode` selects the restore source for every restore:

- `direct` (default) prepares a PageBroker transaction and mounts the original
  snapshot directory read-only for CRIU. It does not copy CPU images into staging.
- `staged` copies snapshot files into PageBroker staging before CRIU runs.

When testing a build, set `image.agent.tag` for both the agent and PageBroker,
and verify the running containers' image digests. A separate
`image.pageBroker.tag` is rejected because the two images share an internal
protocol and ship as a pair.

### Diagnose slow GPU restores

Use [Why is my restore slow?](storage/slow-restore.md) to interpret phase times,
check storage throughput, and compare repeated restores.
