# API reference

Snapshot's API is a set of Kubernetes custom resources, plus the annotations,
labels, pod conditions, and Helm configuration that drive them. All custom
resources are in API group `nvidia.com`, version `v1alpha1`.

For how these fit together, see [How to use it](../../README.md#how-to-use-it)
and the [usage guides](../guides/README.md).

## Custom resources

| Kind                 | Scope      | Short name       | Created by                                   |
|----------------------|------------|------------------|----------------------------------------------|
| `PodSnapshot`        | Namespaced | `podsnap`        | The caller (or a controller / `SnapshotJob`) |
| `PodSnapshotContent` | Cluster    | `podsnapcontent` | The operator only                            |
| `SnapshotJob`        | Namespaced | `snapjob`        | The caller                                   |

Each resource's `spec` is immutable after creation.

### PodSnapshot

The namespaced binding for one container's snapshot; consumed by restore.

`spec`:

| Field                      | Type     | Required | Description                                                                                                         |
|----------------------------|----------|----------|---------------------------------------------------------------------------------------------------------------------|
| `source.podRef.name`       | string   | yes      | Name of the source pod, in the same namespace.                                                                      |
| `source.podRef.uid`        | string   | no       | UID of the source pod, so the agent dumps that exact pod and not a same-named recreation.                           |
| `source.podRef.containers` | []string | yes      | Container(s) to checkpoint. Exactly one in `v1alpha1`; each must be a DNS label.                                    |
| `containers`               | []ContainerSnapshotConfig | no       | Settings for a checkpointed container, by `name`. At most one entry. See [Container settings](#container-settings). |

`status`:

| Field                      | Type        | Description                                                                                                              |
|----------------------------|-------------|--------------------------------------------------------------------------------------------------------------------------|
| `boundSnapshotContentName` | string      | Name of the bound cluster-scoped `PodSnapshotContent`; unset until the agent binds it.                                   |
| `conditions`               | []Condition | `Ready` (checkpoint and binding complete, snapshot usable for restore) and `Failed` (checkpoint or binding failed terminally). |

### PodSnapshotContent

The cluster-scoped record of one container's snapshot. The operator creates it
when it binds a `PodSnapshot`; callers never create it.

`spec`:

| Field                   | Type         | Required | Description                                                                                                                                                                                                      |
|-------------------------|--------------|----------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `snapshotRef.namespace` | string       | yes      | Namespace of the bound `PodSnapshot`.                                                                                                                                                                            |
| `snapshotRef.name`      | string       | yes      | Name of the bound `PodSnapshot`.                                                                                                                                                                                 |
| `snapshotRef.uid`       | string       | no       | UID recorded at binding time, to detect a delete-and-recreate.                                                                                                                                                   |
| `source.podRef`         | PodReference | yes      | The pod to dump (`name` / `uid` / `containers`).                                                                                                                                                                 |
| `source.nodeName`       | string       | yes      | Node the source pod runs on; selects the node agent that performs the dump.                                                                                                                                      |
| `storage.storeID`       | string       | no       | Backend-neutral store binding, immutable with the rest of `spec`. When `storage` is present, the ID must be `store-v1-` followed by 64 lowercase hexadecimal characters. Omitted by legacy filesystem producers. |
| `containers`            | []ContainerSnapshotConfig | no       | The `PodSnapshot`'s [container settings](#container-settings), with defaults filled in. Every restore of this checkpoint uses them, even after the `PodSnapshot` or `SnapshotJob` changes or is gone.            |

`status`:

| Field                                           | Type                         | Description                                                                                                                                                                                                                                |
|-------------------------------------------------|------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `conditions`                                    | []Condition                  | `Ready` (snapshot taken and usable for restore) and `Failed` (checkpoint failed terminally).                                                                                                                                               |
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

### SnapshotJob

Runs a checkpoint-ready workload pod and checkpoints it into a `PodSnapshot` in
one declarative object.

`spec`:

| Field                                  | Type            | Required | Default    | Description                                                                                                                                                                             |
|----------------------------------------|-----------------|----------|------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `podTemplate`                          | PodTemplateSpec | yes      | —          | The workload to run and checkpoint. The controller injects the snapshot contract (control volume, readiness probe, seccomp); image, command, GPU resources, and sidecars are the caller's. |
| `podSnapshotTemplate.targetContainers` | []string        | no       | `["main"]` | Container(s) to checkpoint. Exactly one in `v1alpha1`; each must name a container present in `podTemplate`.                                                                             |
| `podSnapshotTemplate.containers`       | []ContainerSnapshotConfig | no       | —          | [Container settings](#container-settings), copied to the generated `PodSnapshot`. Each `name` must be in `targetContainers`.                                                            |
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

An entry in `PodSnapshot.spec.containers` or
`SnapshotJob.spec.podSnapshotTemplate.containers`, of type
`ContainerSnapshotConfig`, sets lifecycle hooks for one checkpointed
container. Every field but `name` is optional. What the workload
must do for each hook is in the
[workload contract](workload-contract.md#lifecycle-hooks).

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
[Lifecycle hooks](architecture/lifecycle-hooks.md#recovery-after-an-agent-restart)
explains. Its failures name the steps
`checking the post-restore action` and `running the post-restore action`; see
[Troubleshooting](../operations/troubleshooting.md#checking-the-post-restore-action).

## Restore

The caller sets these annotations on the new pod to trigger a restore:

| Annotation                              | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
|-----------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `nvidia.com/restore-from`               | Names the `PodSnapshot`, in the pod's namespace, to restore into the pod.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `nvidia.com/restore-container-map`      | Optional. Comma-separated `source=destination` pairs mapping the single checkpointed container to one or more restore containers. When absent, the checkpointed container name is the destination.                                                                                                                                                                                                                                                                                                                                                                       |
| `nvidia.com/snapshot-skip-compat-check` | Optional. Set to `"true"` to attempt the restore without the compatibility checks, which otherwise refuse a snapshot this node cannot run. The value must parse as a boolean, so any other spelling, including `"yes"`, leaves the checks in place. Treat it as a debugging escape hatch: a restore that should have been refused instead fails somewhere inside CRIU. Adding it to a pod whose restore was already refused reopens that restore in place, so this is the one case that needs no new pod — a restore that was attempted and failed still does. |

Snapshot then reports restore progress with a pod status condition — written by
the node agent, not set by the caller:

| Pod condition         | Description                                                                                                                                                         |
|-----------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `nvidia.com/Restored` | Added to the pod by the node agent once a restore is under way; becomes `True` when the restore completes. Observe it alongside pod readiness to confirm a restore. |

## Advanced: non-target artifacts

A non-target container can write output to the snapshot volume. Declare it in `spec.nonTargetArtifacts.containers` (regular containers only, excluding target containers). Do not combine this field with the legacy `nvidia.com/snapshot-non-target-artifact-containers` annotation.

Snapshot injects `SNAPSHOT_JOB_UID` and `SNAPSHOT_NON_TARGET_ARTIFACT_SUBDIR` (`non-target-artifacts/<SnapshotJob UID>`, relative to the PVC root). Supply the PVC mount, write beneath that directory, and finish before the container exits. It must be writable by the container and removable by the operator. Restore consumers find the attempt through the `PodSnapshot`'s `nvidia.com/snapshot-job-uid` label.

On failure, `Retain` (the default) keeps the output. `Cleanup` deletes it only when the `SnapshotJob` is `Failed` and all source Pod containers are confirmed stopped. If proof cannot arrive, such as after Pod removal, Snapshot retains the directory and emits a `NonTargetArtifactsRetained` warning once per attempt per operator process. Verify writer exit before manual removal. Successful output is caller-managed. This applies only to the shared PVC, not S3 or snapshots.

## Labels

Snapshot sets and consumes these labels itself; callers do not set them. They are
listed for selection and debugging.

| Label                                  | Applied to                      | Purpose                                                                                                        |
|----------------------------------------|---------------------------------|----------------------------------------------------------------------------------------------------------------|
| `nvidia.com/snapshot-capture-eligible` | Source pod                      | Added by the agent's pre-bind gate after the source pod passes validation; the node agent's source-pod informer selects on it. |
| `nvidia.com/snapshot-node`             | `PodSnapshotContent`            | Mirrors `spec.source.nodeName` so each node agent can select its own work.                                     |
| `nvidia.com/snapshot-job`              | `PodSnapshot`                   | Maps a produced `PodSnapshot` back to the `SnapshotJob` that created it.                                       |
| `nvidia.com/snapshot-job-uid`          | `SnapshotJob`-created resources | Binds them to one `SnapshotJob` incarnation, since names can be reused.                                        |

## The snapshot-control volume

Checkpoint and restore are coordinated through a per-pod `emptyDir` that the
workload and the node agent share.

| Item        | Value                  | Description                                                                                         |
|-------------|------------------------|-----------------------------------------------------------------------------------------------------|
| Volume name | `snapshot-control`     | Per-pod `emptyDir`. With multiple target containers, each mounts it with `subPath=<containerName>`. |
| Mount path  | `/snapshot-control`    | Where the workload sees the control directory.                                                      |
| Environment | `SNAPSHOT_CONTROL_DIR` | Exposes the mount path to the workload (legacy name: `DYN_SNAPSHOT_CONTROL_DIR`).                   |

Sentinel files inside the volume:

| File                  | Written by | Meaning                                                                                     |
|-----------------------|------------|---------------------------------------------------------------------------------------------|
| `ready-for-snapshot`  | Workload   | The model is loaded and it is safe to checkpoint. The source readiness probe gates on this. |
| `restore-complete`    | Node agent | The restore finished and the workload may resume.                                           |
| `restore-environment` | Node agent | [The Restore Pod's Environment](workload-contract.md#the-restore-pods-environment).         |
| `cuda-checkpoint-job` | Node agent | The persisted CUDA checkpoint job file.                                                     |

A checkpoint always terminates the source process, so there is no
`snapshot-complete` sentinel. Checkpointing also requires a seccomp profile that
blocks io_uring (which CRIU cannot checkpoint); the chart installs it at
`profiles/block-iouring.json`.

## Configuration

Snapshot is configured through the Helm chart. The values below show their
defaults; see [Storage](../operations/storage.md) for the storage model.

### Images and rollout

| Value                         | Default                                 | Description                                                                      |
|-------------------------------|-----------------------------------------|----------------------------------------------------------------------------------|
| `image.operator.repository`   | `ghcr.io/ai-dynamo/snapshot/operator`   | Operator image.                                                                  |
| `image.agent.repository`      | `ghcr.io/ai-dynamo/snapshot/agent`      | Agent image.                                                                     |
| `image.pageBroker.repository` | `ghcr.io/ai-dynamo/snapshot/pagebroker` | PageBroker sidecar image, pulled at `image.agent.tag`.                           |
| `image.operator.tag`          | chart `appVersion`                      | Operator image tag; defaults to the chart's `appVersion` when empty.             |
| `image.agent.tag`             | chart `appVersion`                      | Agent and PageBroker image tag; defaults to the chart's `appVersion` when empty. |
| `crdUpgrade.enabled`          | `true`                                  | Re-apply the CRDs on every rollout via an init container.                        |
| `runtime.type`                | `containerd`                            | Container runtime: `containerd` or `crio`.                                       |
| `runtime.socketPath`          | `""`                                    | Runtime socket path; empty uses the conventional path for the type.              |
| `openshift.enabled`           | `false`                                 | Enable OpenShift RBAC/SCC pieces. Keep `false` on vanilla Kubernetes.            |

### Storage

| Value                                     | Default        | Description                                                                                                                                                                                               |
|-------------------------------------------|----------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `pageBroker.restoreMode`                  | `direct`       | PageBroker restore source: `staged` copies CPU images into staging, `direct` reads the original artifact.                                                                                                 |
| `storage.type`                            | `pvc`          | Snapshot store backend: `pvc` or `s3`.                                                                                                                                                                  |
| `storage.pvc.create`                      | `true`         | Create the PVC; set `false` to use an existing one.                                                                                                                                                       |
| `storage.pvc.name`                        | `snapshot-pvc` | Shared PVC name.                                                                                                                                                                                          |
| `storage.pvc.size`                        | `1Ti`          | Requested size.                                                                                                                                                                                           |
| `storage.pvc.storageClass`                | `""`           | Storage class; empty uses the cluster default. Must support `ReadWriteMany`.                                                                                                                              |
| `storage.pvc.basePath`                    | `/checkpoints` | Fixed agent mount path; cannot be changed.                                                                                                                                                                |
| `storage.s3.endpoint`                     | `""`           | Required with `storage.type: s3`. S3-compatible endpoint, an absolute http(s) URL.                                                                                                                        |
| `storage.s3.region`                       | `""`           | Required with `storage.type: s3`. Bucket region.                                                                                                                                                          |
| `storage.s3.bucket`                       | `""`           | Required with `storage.type: s3`. Bucket holding the snapshots.                                                                                                                                         |
| `storage.s3.prefix`                       | `""`           | Key prefix inside the bucket; empty is the bucket root.                                                                                                                                                   |
| `storage.s3.credentialsSecretRef`         | `""`           | Secret holding a shared-credentials file, mounted into PageBroker and the operator. Empty selects [workload identity](../operations/storage.md#use-workload-identity-for-s3). |
| `storage.s3.credentialsSecretKey`         | `credentials`  | Key in that Secret holding the credentials file.                                                                                                                                                          |
| `storage.s3.credentialEndpoint.url`       | `""`           | `https` URL of an endpoint that exchanges a service-account token for temporary S3 credentials. The endpoint must implement the container-credentials protocol of the S3 clients. Empty disables it. Cannot be combined with `storage.s3.credentialsSecretRef`. See [workload identity](../operations/storage.md#use-workload-identity-for-s3). |
| `storage.s3.credentialEndpoint.tokenAudience` | `""`           | Audience of the token presented to the endpoint. Required with `storage.s3.credentialEndpoint.url`. |
| `storage.s3.credentialEndpoint.tokenExpirationSeconds` | `3600`         | Lifetime of the token; Kubernetes rotates it before it expires. At least 600. |
| `storage.s3.addressing`                   | `""`           | Bucket addressing PageBroker uses: `virtual` (its default when empty) or `path`.                                                                                                                          |
| `storage.s3.allowHttp`                    | `false`        | Accept a plain-http endpoint.                                                                                                                                                                             |
| `storage.s3.caBundleConfigMapRef`         | `""`           | ConfigMap holding the CA bundle for the endpoint's TLS certificate, mounted into PageBroker and the operator.                                                                                             |
| `storage.s3.caBundleConfigMapKey`         | `ca.crt`       | Key in that ConfigMap holding the bundle.                                                                                                                                                                 |
| `pageBroker.artifactAddressing`           | `false`        | Pass store configuration to a compatible PageBroker artifact backend. Deploy this before enabling `operator.bindNewContents`.                                                                             |
| `operator.bindNewContents`                | `false`        | Bind new snapshots to the configured store. Enable after all agents have completed the compatible artifact-backend rollout; see [storage activation](../operations/storage.md#enable-artifact-addressing). Required for `storage.type: s3`. |
| `pageBroker.s3.limits`                    | `{}`           | PageBroker's S3 transfer and transaction limits; see [S3 transfer limits](#s3-transfer-limits) for the keys and bounds.                                                                                |
| `pageBroker.transferEngine.modelStreamer` | `{}`           | Tuning for the engine that reads S3 restores, written as given; keys are in [Model Streamer configuration](../../agent/pagebroker/MODEL_STREAMER.md).                                                |
| `pageBroker.transferEngine.modelStreamer.restoreBatchBytes` | `10000000000` | S3 restore batch and shared admission budget in bytes; an oversized file runs alone. Does not cap total staging memory. |
| `pageBroker.transferEngine.modelStreamer.restorePreparationSlots` | `3` | Retained batches per S3 restore, including preparation in progress; 1–20. Does not increase native download admission limits. |

### S3 transfer limits

`pageBroker.s3.limits` accepts PageBroker's own keys, with its bounds. The chart
rejects a key PageBroker does not know, an `activeTransactions` at or above
`pageBroker.maxConcurrentRequests`, and an `addressing` other than `path` or
`virtual`; PageBroker enforces the remaining bounds at startup.

| Key | Default | Bounds |
|-----|---------|--------|
| `transactionSeconds` | 7200 | 1 to 7200 |
| `stagingBytes` | the staging volume cap, `pageBroker.staging.sizeLimit` as lowered in [How the cap is chosen](../operations/storage.md#how-the-cap-is-chosen), and at most 1 TiB | 1 byte to 1 TiB |
| `activeTransactions` | 8 | 1 to 1024, below `pageBroker.maxConcurrentRequests` |
| `uploadPartBytes` | 64 MiB | 8 MiB to 1 GiB |
| `uploadBufferBytes` | 1 GiB | at most 16 GiB, and at least `uploadActiveFiles` × (`uploadPartBytes` rounded up to a whole MiB, plus 1 MiB) |
| `uploadActiveFiles` | 2 | 1 to 64 |
| `requestSeconds` | 60 | 1 to 60 |
| `uploadRequestRetries` | 3 | 0 to 10 |
| `uploadConnectSeconds` | the smaller of 5 and `requestSeconds` | 1 to `requestSeconds` |

### PageBroker GPU engine

PageBroker runs in a persistent container in the agent DaemonSet. Its GPU engine
uses CustomStorage for checkpoints when the driver supports it; otherwise a
checkpoint uses the driver-managed format. The agent runs CRIU. GPU payloads
are read directly from the original snapshot.
`pageBroker.restoreMode` selects whether CRIU reads CPU images directly (the
default) or from tmpfs staging. Restore uses the format recorded in the snapshot.

| Value                              | Default                                    | Description                                       |
|------------------------------------|--------------------------------------------|---------------------------------------------------|
| `pageBroker.maxConcurrentRequests` | `16`                                       | Concurrent control request limit.                 |
| `pageBroker.transferBufferCount`   | `32`                                       | Persistent ring slots per visible GPU.            |
| `pageBroker.transferChunkBytes`    | `134217728`                                | Bytes per slot before allocation rounding.        |
| `pageBroker.maxPinnedBytes`        | `0`                                        | Total pinned memory limit. Zero sets no limit.    |
| `pageBroker.resources`             | 8 CPU / 32Gi request, 32 CPU / 256Gi limit | Resources for the broker and embedded GPU engine. |

The default rings reserve 4 GiB per GPU, or 32 GiB for eight GPUs, plus overhead.
PageBroker checks the memory budget before it reports GPU readiness. It checks
manifest structure and exact extent lengths. It does not generate or verify GPU
payload checksums.

### Agent DaemonSet and access

| Value                          | Default                                 | Description                                                                                                                               |
|--------------------------------|-----------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------|
| `daemonset.snapshotLogLevel`   | `info`                                  | Agent log level (`trace`/`debug`/`info`/`warn`/`error`).                                                                                  |
| `daemonset.resources` | 2 CPU / 1Gi request, 4 CPU / 64Gi limit | Agent resource requests and limits. The memory limit also bounds the largest CRIU image, which CRIU writes into PageBroker staging. A GPU CustomStorage checkpoint writes directly to the PVC instead and is not bound by this. |
| `pageBroker.staging.sizeLimit` | `64Gi` | Cap on the memory-backed staging volume shared by the agent and PageBroker, used for a checkpoint (except GPU CustomStorage) and a staged restore. |
| `daemonset.nodeSelector`       | `nvidia.com/gpu.present: "true"`        | Targets GPU nodes.                                                                                                                        |
| `daemonset.tolerations`        | GPU + `dedicated`                       | Node tolerations.                                                                                                                         |
| `daemonset.affinity` | `{}` | Affinity for the agent pod. The chart adds `kubernetes.io/arch In (amd64, arm64)` to every non-empty required node selector term, so a term with `example.com/pool DoesNotExist` keeps the agent off those nodes on supported architectures. Empty and null terms still match no nodes. |
| `daemonset.runtimeClassName`   | `nvidia`                                | RuntimeClass for the agent pod; `""` omits it, for nodes where the NVIDIA runtime is containerd's default.                                |
| `daemonset.imagePullSecrets`   | `[]`                                    | Pull secrets for the agent image; empty for the public GHCR image.                                                                        |
| `seccomp.deploy`               | `true`                                  | Install the block-iouring seccomp profile (required for CRIU; set `false` on RHCOS 9.6+).                                                 |
| `rbac.create`                  | `true`                                  | Create agent and operator RBAC.                                                                                                           |
| `serviceAccount.create`        | `true`                                  | Create the agent service account.                                                                                                         |
| `serviceAccount.annotations` | `{}` | Annotations for the service account that the agent and PageBroker share, for example to bind a workload identity. Applied only with `serviceAccount.create: true`, and a change does not restart the agent; see [Use workload identity for S3](../operations/storage.md#use-workload-identity-for-s3). |
| `operator.serviceAccount.annotations` | `{}` | Annotations for the operator's service account, for example to bind a workload identity. Applied only with `rbac.create: true`, and a change does not restart the operator; see [Use workload identity for S3](../operations/storage.md#use-workload-identity-for-s3). |

### Agent config (`config.*`)

`config.*` renders into the agent ConfigMap.

- `config.overlay.exclusions` — rootfs-diff tar exclusions. Default: `/proc`, `/sys`, `/dev`, `*/.cache/huggingface`, `*/__pycache__`, `*.pyc`. A file the checkpointed processes hold open or mapped at dump time is archived even when an exclusion matches it, so CRIU can reopen it. Other excluded files are not restored; the workload must recreate them if needed.
- `config.checkpoint.timeoutSeconds` — maximum seconds for a checkpoint before the agent marks it failed. Default `3600`.
- `config.restore.timeoutSeconds` — maximum seconds for a restore before the agent marks it failed. Default `7200`.

`config.criu.*` — CRIU options:

| Value               | Default                                | Description                                                                              |
|---------------------|----------------------------------------|------------------------------------------------------------------------------------------|
| `binaryPath`        | `/usr/local/sbin/criu`                 | Path to the criu binary.                                                                 |
| `ghostLimit`        | `536870912`                            | Max size in bytes of a deleted-but-open file saved inline as a ghost file.               |
| `logLevel`          | `4`                                    | CRIU verbosity (0–4).                                                                    |
| `workDir`           | `/var/criu-work`                       | CRIU temporary-file directory.                                                           |
| `shellJob`          | `true`                                 | Treat containers as session leaders.                                                     |
| `tcpClose`          | `false`                                | Close non-listening TCP sockets on restore.                                              |
| `tcpEstablished`    | `true`                                 | Preserve established TCP sockets. `tcpClose` and `tcpEstablished` cannot both be `true`. |
| `fileLocks`         | `true`                                 | Preserve file locks.                                                                     |
| `orphanPtsMaster`   | `true`                                 | Support containers with TTYs.                                                            |
| `extUnixSk`         | `true`                                 | External Unix sockets.                                                                   |
| `linkRemap`         | `true`                                 | Support deleted-but-open files (e.g. `/dev/shm` semaphores).                             |
| `extMasters`        | `true`                                 | External bind-mount masters.                                                             |
| `manageCgroupsMode` | `soft`                                 | CRIU cgroup mode: `ignore` / `soft` / `full` / `strict`.                                 |
| `imageIoMode`       | `direct`                               | CRIU image I/O: `writeback` or `direct`.                                                 |
| `rstSibling`        | `true`                                 | Restore as a sibling process (required for go-criu swrk mode).                           |
| `mntnsCompatMode`   | `false`                                | Mount-namespace compatibility mode, applied during restore.                              |
| `evasiveDevices`    | `true`                                 | Use any device path when the original is inaccessible.                                   |
| `forceIrmap`        | `true`                                 | Force resolving inotify/fsnotify watch names.                                            |
| `autoDedup`         | `false`                                | Auto-deduplicate memory pages.                                                           |
| `lazyPages`         | `false`                                | Lazy page migration (experimental).                                                      |
| `libDir`            | `/usr/local/lib/snapshot/criu-plugins` | CRIU plugin directory used by the chart.                                                 |
| `allowUprobes`      | `true`                                 | Kernel/userspace probe compatibility.                                                    |
| `skipInFlight`      | `true`                                 | Skip in-flight TCP connections.                                                          |
