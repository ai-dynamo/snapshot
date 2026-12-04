<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Helm Chart Values

Use this page to look up the Helm values that configure Snapshot. Set a value
with `--set` or in a values file when you install or upgrade the chart. The
tables show each value's default.

For what the storage values mean, see
[Configure Storage](../operate/configure-storage.md). For the full list of
values, see [values.yaml](../../charts/snapshot/values.yaml).

## Images and Rollout

| Value                         | Default                                 | Description                                                                      |
|-------------------------------|-----------------------------------------|----------------------------------------------------------------------------------|
| `image.operator.repository`   | `ghcr.io/ai-dynamo/snapshot/operator`   | Operator image.                                                                  |
| `image.agent.repository`      | `ghcr.io/ai-dynamo/snapshot/agent`      | Agent image.                                                                     |
| `image.pageBroker.repository` | `ghcr.io/ai-dynamo/snapshot/pagebroker` | PageBroker sidecar image, pulled at `image.agent.tag`.                           |
| `image.operator.tag`          | chart `appVersion`                      | Operator image tag; defaults to the chart's `appVersion` when empty.             |
| `image.agent.tag`             | chart `appVersion`                      | Agent and PageBroker image tag; defaults to the chart's `appVersion` when empty. |
| `crdUpgrade.enabled`          | `true`                                  | Re-apply the CRDs on every rollout via an init container.                        |
| `crdUpgrade.logLevel` | `info` | Init container log level. |
| `runtime.type`                | `containerd`                            | Container runtime: `containerd` or `crio`.                                       |
| `runtime.socketPath`          | `""`                                    | Runtime socket path; empty uses the conventional path for the type.              |
| `runtime.storageDir` | `""` | Host per-container storage dir, mounted at the identical path in the agent (empty = default for `runtime.type`). |
| `openshift.enabled`           | `false`                                 | Enable OpenShift RBAC/SCC pieces. Keep `false` on vanilla Kubernetes.            |

## Storage

| Value                                     | Default                   | Description                                                                                                                                                                                               |
|-------------------------------------------|---------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `pageBroker.restoreMode`                  | `direct`                  | PageBroker restore source: `staged` copies CPU images into staging, `direct` reads the original artifact. A copy in the node cache is always read in place.                                               |
| `storage.type`                            | `pvc`                     | Snapshot store backend: `pvc` or `s3`.                                                                                                                                                                  |
| `storage.pvc.create`                      | `true`                    | Create the PVC; set `false` to use an existing one.                                                                                                                                                       |
| `storage.pvc.name`                        | `snapshot-pvc`            | Shared PVC name.                                                                                                                                                                                          |
| `storage.pvc.size`                        | `1Ti`                     | Requested size.                                                                                                                                                                                           |
| `storage.pvc.storageClass`                | `""`                      | Storage class; empty uses the cluster default. Must support `ReadWriteMany`.                                                                                                                              |
| `storage.pvc.basePath`                    | `/checkpoints`            | Fixed agent mount path; cannot be changed.                                                                                                                                                                |
| `storage.nodeCache.enabled`               | `false`                   | Restore from a checkpoint copy on the node's local disk when one is there. See [Node Cache](../operate/configure-storage.md#node-cache).                                                                  |
| `storage.nodeCache.path`                  | `/var/lib/snapshot/cache` | Absolute, normalized path of the directory on the node, and not `/`. The same path is used on every node that runs the agent.                                                                  |
| `storage.nodeCache.createIfMissing`       | `true`                    | Create the directory, empty, on a node that does not have it. With `false`, the agent Pod does not start on such a node.                                                                                  |
| `storage.s3.endpoint`                     | `""`                      | Required with `storage.type: s3`. S3-compatible endpoint, an absolute http(s) URL.                                                                                                                        |
| `storage.s3.region`                       | `""`                      | Required with `storage.type: s3`. Bucket region.                                                                                                                                                          |
| `storage.s3.bucket`                       | `""`                      | Required with `storage.type: s3`. Bucket holding the snapshots.                                                                                                                                         |
| `storage.s3.prefix`                       | `""`                      | Key prefix inside the bucket; empty is the bucket root.                                                                                                                                                   |
| `storage.s3.credentialsSecretRef`         | `""`                      | Secret holding a shared-credentials file, mounted into PageBroker and the operator. Empty selects [workload identity](../operate/configure-storage.md#use-workload-identity-for-s3). |
| `storage.s3.credentialsSecretKey`         | `credentials`             | Key in that Secret holding the credentials file.                                                                                                                                                          |
| `storage.s3.credentialEndpoint.url`       | `""`                      | `https` URL of an endpoint that exchanges a service-account token for temporary S3 credentials. The endpoint must implement the container-credentials protocol of the S3 clients. Empty disables it. Cannot be combined with `storage.s3.credentialsSecretRef`. See [workload identity](../operate/configure-storage.md#use-workload-identity-for-s3). |
| `storage.s3.credentialEndpoint.tokenAudience` | `""`                      | Audience of the token presented to the endpoint. Required with `storage.s3.credentialEndpoint.url`. |
| `storage.s3.credentialEndpoint.tokenExpirationSeconds` | `3600`                    | Lifetime of the token; Kubernetes rotates it before it expires. At least 600. |
| `storage.s3.addressing`                   | `""`                      | Bucket addressing PageBroker uses: `virtual` (its default when empty) or `path`.                                                                                                                          |
| `storage.s3.allowHttp`                    | `false`                   | Accept a plain-http endpoint.                                                                                                                                                                             |
| `storage.s3.caBundleConfigMapRef`         | `""`                      | ConfigMap holding the CA bundle for the endpoint's TLS certificate, mounted into PageBroker and the operator.                                                                                             |
| `storage.s3.caBundleConfigMapKey`         | `ca.crt`                  | Key in that ConfigMap holding the bundle.                                                                                                                                                                 |
| `pageBroker.artifactAddressing`           | `false`                   | Pass store configuration to a compatible PageBroker artifact backend. Deploy this before enabling `operator.bindNewContents`.                                                                             |
| `operator.bindNewContents`                | `false`                   | Bind new snapshots to the configured store. Enable after all agents have completed the compatible artifact-backend rollout; see [storage activation](../operate/configure-storage.md#enable-artifact-addressing). Required for `storage.type: s3`. |
| `pageBroker.s3.limits`                    | `{}`                      | PageBroker's S3 transfer and transaction limits; see [S3 Transfer Limits](#s3-transfer-limits) for the keys and bounds.                                                                                |
| `pageBroker.transferEngine.modelStreamer` | `{}`                      | Tuning for the engine that reads S3 restores, written as given; keys are in [Model Streamer configuration](../../agent/pagebroker/MODEL_STREAMER.md).                                                |
| `pageBroker.transferEngine.modelStreamer.restoreBatchBytes` | `10000000000`             | S3 restore batch and shared admission budget in bytes; an oversized file runs alone. Does not cap total staging memory. |
| `pageBroker.transferEngine.modelStreamer.restorePreparationSlots` | `3`                       | Retained batches per S3 restore, including preparation in progress; 1–20. Does not increase native download admission limits. |

## S3 Transfer Limits

`pageBroker.s3.limits` accepts PageBroker's own keys, with its bounds. The chart
rejects a key PageBroker does not know, an `activeTransactions` at or above
`pageBroker.maxConcurrentRequests`, and an `addressing` other than `path` or
`virtual`; PageBroker enforces the remaining bounds at startup.

| Key | Default | Bounds |
|-----|---------|--------|
| `transactionSeconds` | 7200 | 1 to 7200 |
| `stagingBytes` | the staging volume cap, `pageBroker.staging.sizeLimit` as lowered in [How the Cap Is Chosen](../operate/configure-storage.md#how-the-cap-is-chosen), and at most 1 TiB | 1 byte to 1 TiB |
| `activeTransactions` | 8 | 1 to 1024, below `pageBroker.maxConcurrentRequests` |
| `uploadPartBytes` | 64 MiB | 8 MiB to 1 GiB |
| `uploadBufferBytes` | 1 GiB | at most 16 GiB, and at least `uploadActiveFiles` × (`uploadPartBytes` rounded up to a whole MiB, plus 1 MiB) |
| `uploadActiveFiles` | 2 | 1 to 64 |
| `requestSeconds` | 60 | 1 to 60 |
| `uploadRequestRetries` | 3 | 0 to 10 |
| `uploadConnectSeconds` | the smaller of 5 and `requestSeconds` | 1 to `requestSeconds` |

## PageBroker GPU Engine

PageBroker runs in a persistent container in the agent DaemonSet. Its GPU engine
uses CustomStorage for checkpoints when the driver supports it; otherwise a
checkpoint uses the driver-managed format. The agent runs CRIU. GPU payloads
are read directly from the original snapshot.
`pageBroker.restoreMode` selects whether CRIU reads CPU images directly (the
default) or from tmpfs staging. A copy in the node cache is always read
directly. Restore uses the format recorded in the snapshot.

| Value                              | Default                                    | Description                                       |
|------------------------------------|--------------------------------------------|---------------------------------------------------|
| `pageBroker.maxConcurrentRequests` | `16`                                       | Concurrent control request limit.                 |
| `pageBroker.stagingBytesPerGPU`    | `4294967296`                               | Pinned transfer memory per visible GPU (4 GiB).   |
| `pageBroker.resources`             | 8 CPU / 32Gi request, 32 CPU / 256Gi limit | Resources for the broker and embedded GPU engine. |

PageBroker splits this memory into 128 MiB slots that all GPUs share,
preferring memory on the target GPU's NUMA node, so a GPU that is ready can use
slots that another GPU is not using. Each slot holds one read in flight, and
PageBroker runs one transfer worker for every 16 slots, from 1 to 16 workers:
16 on an eight-GPU node and 4 on a two-GPU node with the defaults. The value
must be a multiple of 134217728 (128 MiB). To trade restore speed for host
memory, change `stagingBytesPerGPU`.

`stagingBytesPerGPU` replaces `transferBufferCount`, `transferChunkBytes` and
`maxPinnedBytes` from v0.3.0. The chart refuses to render while any of them is
set. To keep a tuned budget, set `stagingBytesPerGPU` to the old
`transferBufferCount` × `transferChunkBytes`.

The default reserves 4 GiB per GPU, or 32 GiB for eight GPUs, plus overhead.
PageBroker checks the memory budget before it reports GPU readiness. It checks
manifest structure and exact extent lengths. It does not generate or verify GPU
payload checksums.

## Operator

| Value | Default | Description |
|-------|---------|-------------|
| `operator.resources` | 50m CPU / 64Mi request, 500m CPU / 256Mi limit | CPU and memory requests/limits for the operator manager. |
| `operator.nodeSelector` | `{}` | Node selector for the operator pod. |
| `operator.affinity` | `{}` | Affinity rules for the operator pod. |
| `operator.tolerations` | `[]` | Tolerations for the operator pod. |
| `operator.serviceAccount.annotations` | `{}` | Annotations for the operator's service account, for example to bind a workload identity. Applied only with `rbac.create: true`, and a change does not restart the operator; see [Use Workload Identity for S3](../operate/configure-storage.md#use-workload-identity-for-s3). |

## Agent DaemonSet and Access

| Value                          | Default                                 | Description                                                                                                                               |
|--------------------------------|-----------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------|
| `daemonset.snapshotLogLevel`   | `info`                                  | Agent log level (`trace`/`debug`/`info`/`warn`/`error`).                                                                                  |
| `daemonset.resources` | 2 CPU / 1Gi request, 4 CPU / 64Gi limit | Agent resource requests and limits. The memory limit also bounds the largest CRIU image, which CRIU writes into PageBroker staging. A GPU CustomStorage checkpoint writes directly to the PVC instead and is not bound by this. |
| `pageBroker.staging.sizeLimit` | `56Gi` | Cap on the memory-backed staging volume shared by the agent and PageBroker, used for a checkpoint (except GPU CustomStorage) and a staged restore. |
| `daemonset.nodeSelector`       | `nvidia.com/gpu.present: "true"`        | Node selector for the agent and coordinator Pods. |
| `daemonset.tolerations` | `nvidia.com/gpu` and `dedicated` | Node tolerations for the agent and coordinator. The chart also gives both a toleration for all taints. |
| `daemonset.affinity` | `{}` | The agent and coordinator share node affinity, including the supported architectures (amd64 and arm64) in each non-empty required term. Pod affinity and anti-affinity rules apply to the agent. To select only agent Pods, match `app.kubernetes.io/component: snapshot-agent`. Empty and null node selector terms match no nodes. |
| `daemonset.runtimeClassName`   | `nvidia`                                | RuntimeClass for the agent pod; `""` omits it, for nodes where the NVIDIA runtime is containerd's default.                                |
| `daemonset.imagePullSecrets`   | `[]`                                    | Pull secrets for the image the agent and coordinator share. |
| `seccomp.deploy`               | `true`                                  | Install the block-iouring seccomp profile (required for CRIU; on RHCOS 9.6+, set `false` and `seccomp.applyToSourcePods=false`).          |
| `seccomp.applyToSourcePods`    | `true`                                  | Set the block-iouring seccomp profile on SnapshotJob source Pods; `false` sets none and keeps any profile the `podTemplate` sets itself. On OpenShift, see [Install on OpenShift](../get-started/installation.md#install-on-openshift). |
| `rbac.create`                  | `true`                                  | Create RBAC for the agent, operator, and any enabled coordinator. |
| `serviceAccount.create`        | `true`                                  | Create the agent service account.                                                                                                         |
| `serviceAccount.annotations` | `{}` | Annotations for the service account that the agent and PageBroker share, for example to bind a workload identity. Applied only with `serviceAccount.create: true`, and a change does not restart the agent; see [Use Workload Identity for S3](../operate/configure-storage.md#use-workload-identity-for-s3). |

## Pod Groups

Pod groups are alpha. See
[SNEP-324: Coordinated multi-Pod snapshot and restore](https://github.com/ai-dynamo/snapshot/pull/325).

With `podGroups.enabled`, the chart runs the coordinator in the
`<fullname>-coordinator` DaemonSet on the Pod network. The agent and
coordinator DaemonSets report readiness independently. See
[Prerequisites](../get-started/prerequisites.md#pod-groups).

Before you create group resources, verify that both DaemonSets are ready and
that the operator and agents support pod groups. See
[Group Restore Targets](restore-pod-contract.md#group-restore-targets).

| Value                                 | Default                                     | Description                                                                                                                        |
|---------------------------------------|---------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------|
| `podGroups.enabled`                   | `false`                                     | Turn pod groups on. The chart installs their CRDs at either setting. Checkpointing and restoring a group also need an operator and agents that support pod groups. |
| `coordinator.port`                    | `4224`                                      | TLS port for agent connections on the coordinator Pod's IP. 1024 to 65535. |
| `coordinator.healthPort`              | `4225`                                      | Port for health probes on the coordinator Pod's IP. 1024 to 65535. |
| `coordinator.maxMemoryBytes`          | `1073741824`                                | Caps total data and control reservations separately. To start, the coordinator needs room for one member's data and a 256-member session's control bucket. Use at least 58 MiB with the other defaults. |
| `coordinator.memberBytes`             | `2097152`                                   | Bytes each member reserves in its session's Snapshot bucket. |
| `coordinator.maxValueBytes`           | `32505856`                                  | Largest value an agent may write, in bytes, up to 33488896. At this default, the coordinator can buffer about 124 MiB per reading connection. See sizing below. |
| `coordinator.maxLibraryValueBytes`    | `4096`                                      | Largest value a communication library may write to a session, in bytes. Must be at most `coordinator.maxValueBytes`. |
| `coordinator.maxLibraryKeys`          | `4096`                                      | How many keys communication libraries may write to a session, deleted ones included.                                               |
| `coordinator.resources`               | 100m CPU / 128Mi request, 1 CPU / 2Gi limit | Coordinator resources. Go's soft limit is 90% of the memory limit, when set; see sizing below.             |
| `coordinator.tls.serving.secretName`  | `""`                                        | Your own `kubernetes.io/tls` Secret with `tls.crt` and `tls.key`, in the release namespace. Empty: the operator issues one.        |
| `coordinator.tls.trust.configMapName` | `""`                                        | Your own ConfigMap holding the CA bundle agents trust, in the release namespace.                                                   |
| `coordinator.tls.trust.secretName`    | `""`                                        | Your own Secret holding that CA bundle, in the release namespace.                                                                  |
| `coordinator.tls.trust.key`           | `ca.crt`                                    | Key holding the CA bundle in your ConfigMap or Secret.                                                                             |
| `coordinator.tls.serverName`          | `""`                                        | DNS name your serving certificate carries, which agents verify. It is never resolved. Empty: `<fullname>-coordinator.<namespace>`. |

With `podGroups.enabled`, the coordinator uses its own ServiceAccount,
`<fullname>-coordinator`. The `serviceAccount.*` values configure the agents'
account. Choose an agent account name distinct from the coordinator's.

The chart also deploys these resources:

- With `rbac.create`, the coordinator's ClusterRole and ClusterRoleBinding,
  both named `<fullname>-coordinator`.
- The operator's issuer of the coordinator's TLS certificate, unless you bring
  your own. With `rbac.create`, its Role and RoleBinding,
  `<fullname>-operator-coordinator-tls`, for the operator's ServiceAccount.
- The agent's part: its pod group flags, and the
  `nvidia.com/snapshot-podgroup-protocols: v1` annotation on the agent pod,
  which the operator reads to place groups. `daemonset.podAnnotations` cannot
  override it. With `rbac.create`, the agent's ClusterRole gains
  `get` on `PodGroupSnapshot` and `PodGroupSnapshotContent`, and
  `get`, `list`, and `watch` on `PodGroupRestore`.

The coordinator's `/tmp` is an `emptyDir` in memory, sized to
`coordinator.maxMemoryBytes` plus 64 MiB. It holds the control buckets' file
store, which `coordinator.maxMemoryBytes` also bounds.

Size `coordinator.resources.limits.memory` for all of these:

- The data cap, `coordinator.maxMemoryBytes`.
- The control store in memory, also capped by `coordinator.maxMemoryBytes`,
  with the volume's 64 MiB margin.
- About 124 MiB of reply buffer per reading connection at the default.
  For large values, the server limit is four times the sum of the largest
  value and 64 KiB of framing. The server can still count replies from a
  completed socket write while it queues the next batch.
- Runtime and ingest-queue overhead, with headroom for garbage collection.

Each member's client allows about 62 MiB of outstanding replies at the
default. This budget is separate from the coordinator's reply buffers.

The default 2 GiB limit is not a worst-case guarantee. Go's 90% soft limit helps
with garbage collection but cannot prevent an out-of-memory kill.

Each session reserves data and control space when it opens. Its Snapshot bucket
reserves the larger of `memberBytes` times the member count and the size of
its largest stored record. A stored record includes its subject, headers, and
framing. The library bucket reserves enough space for its key and value limits.
The control bucket reserves file storage based on the member count.

The coordinator checks that `coordinator.maxMemoryBytes` can hold the data
reservation of a one-member session and the control bucket of a 256-member
session in their separate stores. It refuses to start if either reservation
cannot fit. With the other chart defaults, the minimum is 60,225,821 bytes.

The smaller of the two capacities limits how many sessions a coordinator can
open. This table shows the number of sessions at the chart defaults when all
sessions have the same member count.

| Members per session | Data capacity | Control capacity | Sessions per coordinator |
|--------------------:|--------------:|-----------------:|-------------------------:|
| 2                   | 17            | 16,506           | 17                       |
| 16                  | 17            | 2,128            | 17                       |
| 64                  | 6             | 533              | 6                        |
| 256                 | 1             | 133              | 1                        |

While capacity is full, members wait to join. The coordinator becomes ready
while sessions wait and rechecks each attempt every five seconds. If there is
room for a control bucket at a check, the coordinator reports `DeadlineExceeded`
for an expired attempt. For an attempt still within its deadline, the
coordinator reports `Refused` if its data reservation can never fit.

To fit more sessions, raise `coordinator.maxMemoryBytes`. If data capacity
limits the number of sessions, you can also reduce `coordinator.memberBytes`,
`coordinator.maxValueBytes`, or the library limits.

By default, the operator issues the coordinator's certificate under a private
CA, and writes three resources in the release namespace:
`<fullname>-coordinator-ca`, `<fullname>-coordinator-tls`, and
`<fullname>-coordinator-ca-bundle`. To bring your own instead, for example from
cert-manager and trust-manager, set `coordinator.tls.serving.secretName` and
exactly one of `coordinator.tls.trust.configMapName` and
`coordinator.tls.trust.secretName`. The operator then issues nothing. The chart
refuses one without the other, `coordinator.tls.serverName` or
`coordinator.tls.trust.key` without your own resources, and a name the operator
writes. See
[Security Boundaries](../overview/architecture-overview.md#security-boundaries).

The operator replaces its CA near expiry, or when the CA Secret is lost or
damaged. After a replacement near expiry, the trust bundle keeps the replaced
CA until it expires; a lost or damaged CA Secret loses it. A replacement can
disrupt group attempts that reconnect while it propagates. Recovery needs both
sides to reload from their mounted files: each coordinator its serving
certificate, and each agent its trust in `ca.crt`. The kubelet refreshes those
files on each node's own schedule.

### Turn Pod Groups Off

Each `PodGroupSnapshot` and `PodGroupRestore` holds a finalizer that only the
operator's group controllers remove. Delete all group resources while the
controllers and their permissions are still deployed. Follow these steps before
turning off `podGroups.enabled`.

1. Stop creating `PodGroupSnapshot` objects and group restore Pods.
2. To retire the group restore Pods, scale down or delete the workloads that
   create them, and wait until their Pods are gone.
3. Delete every `PodGroupRestore` and `PodGroupSnapshot`. A deleted
   `PodGroupSnapshot` is unavailable for restore. The following command
   waits for them to be gone.

   ```bash
   kubectl delete podgrouprestores,podgroupsnapshots --all --all-namespaces
   ```

4. Check that none is left. The following command prints
   `No resources found` when both lists are empty.

   ```bash
   kubectl get podgrouprestores,podgroupsnapshots --all-namespaces
   ```

5. Set `podGroups.enabled=false` with `helm upgrade`.

If you turned pod groups off while group resources remain, set
`podGroups.enabled=true` on the same Helm release. Then follow the steps above.
Leave the `nvidia.com/snapshot-podgroup-in-use` finalizer in place. Removing it
by hand can leave the cluster-scoped `PodGroupSnapshotContent` in the cluster.

## Agent Config (`config.*`)

`config.*` renders into the agent ConfigMap. The agent reads it at startup, so
a `helm upgrade` that changes a `config.*` value or `pageBroker.restoreMode`
restarts the agent pod on each node.

- `config.overlay.exclusions` - Rootfs-diff tar exclusions. Default: `/proc`, `/sys`, `/dev`, `*/.cache/huggingface`, `*/__pycache__`, `*.pyc`. A file the checkpointed processes hold open or mapped at dump time is archived even when an exclusion matches it, so CRIU can reopen it. Other excluded files are not restored; the workload must recreate them if needed.
- `config.checkpoint.timeoutSeconds` - Maximum seconds for a checkpoint before the agent marks it failed. Default `3600`. For a `PodGroupSnapshot` member, the group deadline set by `deadlineSeconds` ends the session and prevents a new dump from starting. If a dump is in progress, the agent records the failure after the dump returns.
- `config.checkpoint.defaultRetryLimit` - Times a failed checkpoint may be retried, beyond the first attempt. The agent makes one dump attempt for each pod group member. Default `0`, which keeps retry off. It applies to a request that asks for no particular number; a `PodSnapshot` sets its own with `spec.checkpointRetryLimit`. It is a default, not a ceiling: a request may ask for more, including when this is `0`. Both are capped at 10, since each fresh attempt suspends the workload again. The agent refuses to start on a value outside 0 to 10, and the chart's schema rejects one at install. `config.checkpoint.timeoutSeconds` above covers every attempt together, and a fresh attempt waits 5 seconds, doubling to at most 60, before it starts, so a large limit ends at that deadline, as `CheckpointTimeout`, rather than with `RetriesExhausted`. See [A Checkpoint Fails with `RetriesExhausted`](../troubleshooting/checkpoints.md#a-checkpoint-fails-with-retriesexhausted).
- `config.restore.timeoutSeconds` - Maximum seconds for a restore before the agent marks it failed. Default `7200`. A target of a `PodGroupRestore` is bounded by the group's `deadlineSeconds` instead.

`config.criu.*` - CRIU options:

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
