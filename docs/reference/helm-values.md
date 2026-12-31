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
| `storage.defaultStoreName`                | `default`                 | Name of the `SnapshotStore` that a request without a store name uses; the operator creates it from the `storage.*` values when the cluster has no store. See [Default Store](../operate/configure-storage.md#default-store). |
| `storage.pvc.create`                      | `true`                    | Create the PVC; set `false` to use an existing one.                                                                                                                                                       |
| `storage.pvc.name`                        | `snapshot-pvc`            | Shared PVC name.                                                                                                                                                                                          |
| `storage.pvc.size`                        | `1Ti`                     | Requested size.                                                                                                                                                                                           |
| `storage.pvc.storageClass`                | `""`                      | Storage class; empty uses the cluster default. Must support `ReadWriteMany`.                                                                                                                              |
| `storage.pvc.basePath`                    | `/checkpoints`            | Fixed agent mount path; cannot be changed.                                                                                                                                                                |
| `storage.pvc.claimNames`                  | `[]`                      | Claims that PVC `SnapshotStore` objects may name, besides `storage.pvc.name`. See [Add Claims for PVC Stores](../operate/configure-storage.md#add-claims-for-pvc-stores). |
| `storage.nodeCache.enabled`               | `false`                   | Restore from a checkpoint copy on the node's local disk when one is there. See [Node Cache](../operate/configure-storage.md#node-cache).                                                                  |
| `storage.nodeCache.path`                  | `/var/lib/snapshot/cache` | Absolute, normalized path of the directory on the node, and not `/`. The same path is used on every node that runs the agent.                                                                  |
| `storage.nodeCache.createIfMissing`       | `true`                    | Create the directory, empty, on a node that does not have it. With `false`, the agent Pod does not start on such a node.                                                                                  |
| `storage.nodeCache.sources`               | —                         | Explicit cache sources, tried in order; when set, `path` is ignored. This release supports one source: `type: hostPath` with `path` and optional `createIfMissing` (inherited from the legacy value when omitted), or `type: pvc` with an existing, bound `claimName` mounted read-only. See [Node Cache](../operate/configure-storage.md#node-cache).                                                                  |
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
| `pageBroker.artifactAddressing`           | `false`                   | Confirm that the PageBroker image implements the PVC artifact backend. Deploy this before enabling `operator.bindNewContents`.                                                                            |
| `operator.bindNewContents`                | `false`                   | Bind new snapshots to the configured store. Enable after all agents have completed the compatible artifact-backend rollout; see [storage activation](../operate/configure-storage.md#enable-artifact-addressing). Required for `storage.type: s3`. |
| `pageBroker.s3.limits`                    | `{}`                      | PageBroker's S3 transfer and transaction limits; see [S3 Transfer Limits](#s3-transfer-limits) for the keys and bounds.                                                                                |
| `pageBroker.transferEngine.modelStreamer` | `{}`                      | Tuning for the engine that reads S3 restores, written as given; keys are in [Model Streamer configuration](../../agent/pagebroker/MODEL_STREAMER.md).                                                |
| `pageBroker.transferEngine.modelStreamer.restoreBatchBytes` | `10000000000`             | S3 restore batch size in bytes, and the bytes one S3 connection downloads at once; an oversized file runs alone. Does not cap total staging memory. |
| `pageBroker.transferEngine.modelStreamer.restorePreparationSlots` | `3`                       | Batches that PageBroker holds at once for all S3 restores together, prepared or being downloaded; 1–20. Does not increase native download admission limits. |
| `pageBroker.transferEngine.modelStreamer.restorePreallocate` | `true`                    | Reserve each S3 restore staging file before it downloads. `false` can be faster on huge-page tmpfs, but a volume that fills during a restore crashes PageBroker; see [Restore Without Preallocation](../operate/configure-storage.md#restore-without-preallocation). |

## S3 Transfer Limits

`pageBroker.s3.limits` accepts PageBroker's own keys, with its bounds. The chart
rejects a key PageBroker does not know, an `activeTransactions` at or above
`pageBroker.maxConcurrentRequests`, and an `addressing` other than `path` or
`virtual`; PageBroker enforces the remaining bounds at startup.

The limits and `pageBroker.transferEngine.modelStreamer` apply with every
`storage.type`. With `storage.type: pvc` they apply to the S3 stores that
requests name. In that installation:

- PageBroker lowers `activeTransactions` to
  `pageBroker.maxConcurrentRequests - 1` when it is higher, and the chart does
  not reject it.
- `transactionSeconds` limits only the wait for one native restore submission.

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
| `operator.checkpointCompletionGrace` | `5m` | How long a checkpoint waits for the node agent's result after its source Pod fails or is being deleted, before the PodSnapshot fails with `CheckpointResultTimeout`. Counted from the latest container finish time, including init containers, or else from the Pod's deletion time. Separate from `config.checkpoint.timeoutSeconds`. Set it above the upload time of the largest snapshot. |
| `operator.nodeSelector` | `{}` | Node selector for the operator pod. |
| `operator.affinity` | `{}` | Affinity rules for the operator pod. |
| `operator.tolerations` | `[]` | Tolerations for the operator pod. |
| `operator.readinessProbe` | `initialDelaySeconds: 5`, `periodSeconds: 10`, `timeoutSeconds: 1`, `failureThreshold: 3` | Timing of the readiness probe on the manager's `/readyz` endpoint, port 8081. |
| `operator.livenessProbe` | `initialDelaySeconds: 15`, `periodSeconds: 20`, `timeoutSeconds: 1`, `failureThreshold: 3` | Timing of the liveness probe on the manager's `/healthz` endpoint, port 8081. Kubernetes restarts the manager after `failureThreshold` failed probes in a row. |
| `operator.serviceAccount.annotations` | `{}` | Annotations for the operator's service account, for example to bind a workload identity. Applied only with `rbac.create: true`, and a change does not restart the operator; see [Use Workload Identity for S3](../operate/configure-storage.md#use-workload-identity-for-s3). |

Both probes accept only these four fields. The endpoints answer when the
manager starts, on standby replicas and on the leader. A ready operator Pod is
not necessarily the replica that reconciles.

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

> **Do not use pod groups yet.** They are alpha and experimental, and the work
> continues. Keep `podGroups.enabled` at `false`. The behavior, these values
> and the group APIs can change in any release, and group resources you create
> now have no migration path.

See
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
| `podGroups.restoreDeadline`  | `1h`    | Time a group restore has to finish, from when its group forms. A duration in whole seconds, from `1s` to `24h`. |
| `podGroups.formationTimeout` | `30m`   | Time allowed to form the group after the operator first sees a recorded Pod on a node. A duration in whole seconds, from `1s` to `24h`. |
| `coordinator.port`                    | `4224`                                      | TLS port for agent connections on the coordinator Pod's IP. 1024 to 65535, except 4225, which is reserved for health probes. |
| `coordinator.maxMemoryBytes`          | `1073741824`                                | Caps total data and control reservations separately. See [Coordinator Tuning](#coordinator-tuning). |
| `coordinator.resources`               | 100m CPU / 128Mi request, 1 CPU / 2Gi limit | Coordinator resources. Go's soft limit is 90% of the memory limit, when set; see sizing below.             |
| `coordinator.tls.serving.secretName`  | `""`                                        | Your own `kubernetes.io/tls` Secret with `tls.crt` and `tls.key`, in the release namespace. Empty: the operator issues one.        |
| `coordinator.tls.trust.configMapName` | `""`                                        | Your own ConfigMap holding the CA bundle agents trust, in the release namespace.                                                   |
| `coordinator.tls.trust.secretName`    | `""`                                        | Your own Secret holding that CA bundle, in the release namespace.                                                                  |
| `coordinator.tls.trust.key`           | `ca.crt`                                    | Key holding the CA bundle in your ConfigMap or Secret.                                                                             |
| `coordinator.tls.serverName`          | `""`                                        | DNS name your serving certificate carries, which agents verify. It is never resolved. Empty: `<fullname>-coordinator.<namespace>`. |

The chart rejects unknown top-level `coordinator` keys and unknown keys in its
TLS settings, even when pod groups are disabled.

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
  `nvidia.com/snapshot-podgroup-protocols: v3` annotation on the agent pod,
  which the operator reads to place groups. `daemonset.podAnnotations` cannot
  override it. With `rbac.create`, the agent's ClusterRole gains
  `get` on `PodGroupSnapshot` and `PodGroupSnapshotContent`, and
  `get`, `list`, and `watch` on `PodGroupRestore`.

With `rbac.create`, the agent has `patch` on `PodSnapshotContent` for the
source-cleanup finalizer. The grant stays when pod groups are off so the agent
can finish recovery for a member that already started.

With `rbac.create`, the chart also creates a ValidatingAdmissionPolicy and its
binding, both named `<fullname>-agent-content-users`. The agent writes the
checkpoint result to the status of a `PodSnapshotContent`. The policy refuses
a status write from the agent's service account that changes
`status.boundPodSnapshots` or `status.sharedSnapshots`. These two lists decide
who can restore from the content, and only the operator writes them. With
`rbac.create: false`, create an equal policy yourself, or the agent's service
account can change the lists. The agent and the operator must then have
different service accounts. With one shared account, the policy also refuses
the list writes of the operator.

With pod groups enabled and no external TLS settings, the operator issues the
coordinator's certificate under a private CA. It writes three resources in
the release namespace:
`<fullname>-coordinator-ca`, `<fullname>-coordinator-tls`, and
`<fullname>-coordinator-ca-bundle`. To bring your own instead, for example from
cert-manager and trust-manager, set `coordinator.tls.serving.secretName` and
exactly one of `coordinator.tls.trust.configMapName` and
`coordinator.tls.trust.secretName`. The operator then issues nothing. The chart
refuses one without the other, `coordinator.tls.serverName` or
`coordinator.tls.trust.key` without your own resources, and a name the operator
writes. See
[Security Boundaries](../overview/architecture-overview.md#security-boundaries).

See [Built-in Coordinator TLS](../get-started/installation.md#built-in-coordinator-tls)
for certificate lifetimes and renewal.

With `rbac.create: true`, enabling pod groups grants the operator access to
`PodGroupRestore` objects and permission to patch Pods across namespaces to
claim restore targets. Grant users or workload controllers read access to
`podgrouprestores` in the workload namespace if they need to observe attempts.

### Coordinator Tuning

Unset tuning values use the coordinator's defaults.

| Value | Default | Description |
| --- | --- | --- |
| `coordinator.memberBytes` | Unset | Bytes reserved for data per member. |
| `coordinator.maxValueBytes` | Unset | Largest value an agent can write, in bytes, up to 33488896. |
| `coordinator.maxLibraryValueBytes` | Unset (4 KiB) | Largest value a communication library can write to a session, in bytes. Must be at most `coordinator.maxValueBytes`. |
| `coordinator.maxLibraryKeys` | Unset | Maximum number of keys communication libraries can write per session, including deleted keys. |

The coordinator's `/tmp` is an `emptyDir` in memory, sized to
`coordinator.maxMemoryBytes` plus 64 MiB. It holds the state used to coordinate
sessions.

Size `coordinator.resources.limits.memory` for all of these:

- The data cap, `coordinator.maxMemoryBytes`.
- The control state in memory, also capped by `coordinator.maxMemoryBytes`,
  with the volume's 64 MiB margin.
- Reply buffers for concurrent reads. These scale with `coordinator.maxValueBytes`.
- Runtime and ingest-queue overhead, with headroom for garbage collection.

The default 2 GiB limit is not a worst-case guarantee. Go's 90% soft limit helps
with garbage collection but cannot prevent an out-of-memory kill.

Each session reserves separate data and control space when it opens.
The data reservation is the larger of `memberBytes` times the member count
and the largest record an agent can write, plus `maxLibraryKeys` times the
largest library record. A record includes its subject, headers, and framing.
The control reservation is based on the member count and is counted against a
separate limit of `coordinator.maxMemoryBytes`.

The coordinator checks that `coordinator.maxMemoryBytes` can cover the data
reservation of a one-member session and the separate control reservation of a
256-member session. It refuses to start if either reservation cannot fit.

While capacity is full, members wait to join. The coordinator becomes ready
while sessions wait and rechecks each attempt every five seconds. If there is
room for an attempt's control state at a check, the coordinator reports
`DeadlineExceeded` for an expired attempt. For an attempt still within its
deadline, the coordinator reports `Refused` if its data reservation can never
fit.

To fit more sessions, raise `coordinator.maxMemoryBytes`. If data capacity
limits the number of sessions, you can also reduce `coordinator.memberBytes`,
`coordinator.maxValueBytes`, or the library limits.
When lowering `coordinator.maxValueBytes` below 4 KiB, also lower
`coordinator.maxLibraryValueBytes` to at most that limit.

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
- `config.restore.timeoutSeconds` - Maximum seconds for a restore, across all of its attempts, before the agent marks it failed. Default `7200`. A target of a `PodGroupRestore` is bounded by the group's `deadlineSeconds` instead.
- `config.restore.defaultRetryLimit` - How many more restore attempts each destination container gets after its first attempt fails. A restore Pod overrides it with `nvidia.com/restore-retry-limit`. Default `0`. The agent refuses to start on a negative value, and the chart's schema rejects one at install.
- `config.restore.snapshotWaitSeconds` - Maximum seconds a standalone restore waits for its `PodSnapshot` and bound `PodSnapshotContent` to exist and become `Ready`, measured from when the earliest waiting destination container started. Default `0`, which waits indefinitely. When the limit expires, the agent writes `restore-failed`, stops the waiting destination containers, leaves any already-restored destination containers running, and sets `nvidia.com/Restored` to `False` with reason `RestoreFailed` (or `RestorePartiallySucceeded` when another destination container is already restored). On a first wait without `nvidia.com/restore-container-map`, the limit cannot apply while the `PodSnapshot` is missing or while a `PodSnapshot` from a `SharedSnapshot` has no bound `PodSnapshotContent` yet. During an in-progress restore after a container restart, the agent falls back to `nvidia.com/restore-container-ids` to identify the destination containers. Does not apply to pod group restores, API read errors, `PodIPPending`, or `ArtifactPending`. The agent refuses to start on a negative value, and the chart's schema rejects one at install. See [A Restore Stops Waiting for Its Snapshot](../troubleshooting/restores.md#a-restore-stops-waiting-for-its-snapshot).
- `config.restore.preserveLogs.enabled` - Keep a copy of the log of each restore attempt on the restore Pod's node. Default `false`. See [The Agent Log Has Only Part of the Restore Log](../troubleshooting/restores.md#the-agent-log-has-only-part-of-the-restore-log).
- `config.restore.preserveLogs.path` - Absolute, normalized path of the directory on the node, and not `/`. The same path is used on every node that runs the agent, and the directory is created where it is missing. Installations that share a node each need their own path. This is a chart value only: the chart mounts the directory at `/restore-logs` in the agent. Default `/var/lib/snapshot/restore-logs`.
- `config.restore.preserveLogs.maxTotalBytes` - Maximum total size of the logs kept on one node. The agent removes the oldest logs to make room for a new one, and does not keep a log larger than this value. Default `1073741824` (1 GiB).
- `config.restore.preserveLogs.maxFiles` - Maximum number of logs kept on one node. Default `200`.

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
| `mntnsCompatMode`   | `false`                                | Mount-namespace compatibility mode for restore. A snapshot keeps the value set when it was checkpointed, so a change applies only to new snapshots. See [Troubleshoot Restores](../troubleshooting/restores.md#a-restore-fails-with-mnt-v2-failed-to-copy-sharing). |
| `evasiveDevices`    | `true`                                 | Use any device path when the original is inaccessible.                                   |
| `forceIrmap`        | `true`                                 | Force resolving inotify/fsnotify watch names.                                            |
| `autoDedup`         | `false`                                | Auto-deduplicate memory pages.                                                           |
| `lazyPages`         | `false`                                | Lazy page migration (experimental).                                                      |
| `libDir`            | `/usr/local/lib/snapshot/criu-plugins` | CRIU plugin directory used by the chart.                                                 |
| `allowUprobes`      | `true`                                 | Kernel/userspace probe compatibility.                                                    |
| `skipInFlight`      | `true`                                 | Skip in-flight TCP connections.                                                          |
