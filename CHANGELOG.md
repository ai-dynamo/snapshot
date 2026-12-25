<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Changelog

Notable changes to Snapshot, in the format of
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html); see
[RELEASE.md](RELEASE.md) for how releases are cut and which versions receive
security fixes.

Entries describe what changed for someone operating Snapshot — new
capabilities, behavior changes, and anything requiring action on upgrade. CRD
changes and changes to checkpoint or restore semantics are called out
explicitly, because they affect checkpoints that already exist. The full
commit-level history for each release is on its
[GitHub release page](https://github.com/ai-dynamo/snapshot/releases).

New entries are files in `changelog.d/unreleased/`, as
[Changelog Entries](changelog.d/README.md) describes, until the next release
adds them here.

## [Unreleased]

## [0.4.0](https://github.com/ai-dynamo/snapshot/releases/tag/v0.4.0) - 2026-12-23

### Added

- vLLM with ModelExpress recipes, for one GPU and for eight GPUs: checkpoint
  vLLM without its model weights. A restored replica reloads them through
  ModelExpress, from a running replica over RDMA or from the model cache. See
  [Prepare a vLLM Workload with ModelExpress](docs/using-snapshot/supported-frameworks/vllm-modelexpress.md).
- Restore More Replicas: a section of Restore a Pod that scales the restored
  Deployment, so each new pod restores from the same snapshot. See
  [Restore More Replicas](docs/using-snapshot/restore.md#restore-more-replicas).
- The node agent emits a `LivenessProbeDuringCheckpoint` Warning event when
  the checkpointed container has a liveness probe. A probe that fails during
  the dump restarts the container and fails the checkpoint. See
  [Pod Requirements](docs/reference/workload-contract.md#pod-requirements).
- Alpha pod group checkpoint and restore with `podGroups.enabled`, for a group
  of Pods across several nodes. **Experimental and incomplete: do not use it
  yet.** It is in the release so that the parts can be tested together, not for
  any workload you care about. The node agent records the container that started
  a group checkpoint, restores into the destination pinned by its attempt, and
  resumes pending cleanup after a restart. Group restore completion markers
  identify the container instance they release. Off by default, and the
  behavior, the values and the group APIs can change in any release while the
  work continues. See
  [Group Restore Targets](docs/reference/restore-pod-contract.md#group-restore-targets).
- `pageBroker.transferEngine.modelStreamer.restorePreallocate`: with `false`,
  an S3 restore sizes each staging file instead of reserving it with
  `posix_fallocate`, so the reader threads allocate pages as they download.
  Default `true` keeps today's behavior. Earlier PageBroker builds reject the
  key, so remove it before rolling back. See
  [Model Streamer configuration](agent/pagebroker/MODEL_STREAMER.md#restore-batching).
- Node cache: with `storage.nodeCache.enabled`, a restore reads a checkpoint
  copy from a directory on its node's local disk, and reads the snapshot store
  when the node holds none. An administrator places and removes the copies.
  Off by default. Deploy the matching agent and PageBroker images together. See
  [Node Cache](docs/operate/configure-storage.md#node-cache).
- The node agent resolves the `SnapshotStore` of bound content before a
  checkpoint or a restore. When it cannot use the store, the operation fails
  with reason `StoreUnavailable` before any I/O. A restore that finds a usable
  copy in the node cache does not need the store. A restore that is already in
  progress waits five minutes before it fails with `StoreUnavailable`. Content
  without a store binding is not affected. See
  [A Restore Fails with `StoreUnavailable`](docs/troubleshooting/restores.md#a-restore-fails-with-storeunavailable).
- `SnapshotStore` (short name `snapstore`) is a new cluster-scoped kind that
  describes a place for snapshots, a PVC claim or an S3 bucket. A `PodSnapshot` or a `SnapshotJob`
  names a store in `snapshotStoreName`; without a name it uses the store named by
  `storage.defaultStoreName`, which the operator creates from the `storage.*`
  values when no `SnapshotStore` exists. Without `operator.bindNewContents`, a request that names no store
  creates unbound content, and no store policy applies to it; see
  [Enable Artifact Addressing](docs/operate/configure-storage.md#enable-artifact-addressing).
  A store sets `reclaimPolicy`: `Retain` keeps the data of a snapshot
  after its content is deleted. A store can limit the namespaces that use it. The
  operator checks each store, with `operator.bindNewContents` on, and shows
  the result in the `Ready` condition. The
  metrics `snapshot_store_ready` and `snapshot_store_bound_contents` report each
  store. **CRD change:** install the new CRDs before the upgrade. Create stores
  other than the default only after the agent rollout finishes. See
  [Create a Store](docs/operate/configure-storage.md#create-a-store).
- `storage.pvc.claimNames` lists claims that the operator and the agents mount,
  so that PVC stores can use claims other than the default one. Do not list the
  snapshot volume: it is mounted already, and the chart refuses it in the list. A
  store whose claim is not listed is not `Ready`.
- The operator and PageBroker mark each snapshot directory with `.origin`, the
  ID of its cluster. A sweep removes only a directory that names its own cluster,
  so several clusters can share one store. The operator writes `.origin` for
  content that was bound before the upgrade. A directory that no content uses
  at the upgrade never gets one, and the sweep does not remove it. Deleting a content removes only the
  artifacts that it records, and the next sweep removes the rest. A content that
  records none keeps its data until a sweep removes it. Sweeps run every 10
  minutes by default, and a sweep removes at most `batchSize` directories per
  store, so it can take several sweeps. A
  deletion that finds another cluster's `.origin` leaves the directory and emits
  `OtherClusterSnapshotsSkipped`. **Before a rollback**, copy retained data out
  of the store that `storage.*` names: the previous release deletes it. See
  [Keep Snapshots with Retain](docs/operate/configure-storage.md#keep-snapshots-with-retain).
- The node agent retries a checkpoint whose store is unavailable, with the
  retries of its `PodSnapshot`. A restore in progress waits five minutes for the
  store, and fails with `StoreUnavailable` if the store is still unusable then.
  The agent reads the Secret and the CA bundle of
  an S3 store from the Snapshot namespace and sends them to PageBroker with each
  request, so several S3 stores can differ in endpoint, region and credentials.
  The chart adds a Role for this, and the operator lists in it only the Secrets
  and ConfigMaps that stores name. An install with `rbac.create: false` must add
  the rules that [Install with `rbac.create: false`](docs/operate/configure-storage.md#install-with-rbaccreate-false)
  lists.
- **Breaking:** the operator no longer takes `--artifact-cleanup-s3-credentials-path`
  and `--artifact-cleanup-s3-ca-bundle-path`, and the chart no longer mounts the
  S3 credentials Secret in the operator or in PageBroker. An operator that starts
  with either flag fails with an unknown-flag error, so remove them from
  hand-edited arguments. `storage.s3.credentialsSecretRef` still names the Secret
  of the default store. `storage.s3.caBundleConfigMapRef` now applies to S3
  stores when the default store is a PVC. Set `spec.s3.addressing` on each S3
  store: `storage.s3.addressing` applies to the default store only, and a store
  that omits the field uses `virtual`.
- A cluster supports one Snapshot installation. Non-target artifacts are not
  supported when the default store is S3.
- [Deploy Model Revisions With Argo CD](docs/operate/argocd.md): checkpoint each
  revision once and restore replicas from its snapshot using the existing
  recipe manifests.
- Checkpoint retries, off by default. `config.checkpoint.defaultRetryLimit`
  (default `0`) sets how many times a failed checkpoint is retried beyond the
  first attempt, and an attempt a retry follows emits a
  `CheckpointAttemptFailed` event on the source Pod. A `PodSnapshot` sets its
  own with `spec.checkpointRetryLimit`: unset defers to the cluster default, and
  an explicit `0` asks for no retry. Neither may exceed 10. CRD change: deploy
  the matching CRDs, operator and node agent together. See
  [Checkpoint retries](docs/troubleshooting/checkpoints.md#a-checkpoint-fails-with-retriesexhausted).
- Storage shortages on a checkpoint now read distinctly, as
  `StagingUnavailable`, `ImageTooLarge`, or `StoreExhausted`. See
  [Storage shortages](docs/troubleshooting/checkpoints.md#a-checkpoint-fails-with-imagetoolarge-stagingunavailable-or-storeexhausted).
- A failed CRIU dump records the CRIU version that produced it, which the agent
  also logs at startup.
- Triton Inference Server recipe: checkpoint and restore the stock Triton image,
  with no entrypoint program, on one GPU or on eight B200 GPUs. See
  [Prepare a Triton Inference Server Workload](docs/using-snapshot/supported-frameworks/triton.md).
- `seccomp.applyToSourcePods=false` stops the operator from adding the
  block-iouring seccomp profile to a SnapshotJob source Pod. A profile that the
  `podTemplate` sets itself stays. The default, `true`, is unchanged. On
  OpenShift the profile needs an SCC that allows it (#1002). See
  [Install on OpenShift](docs/get-started/installation.md#install-on-openshift).
- `snapshotctl checkpoint --apply-seccomp-profile=false` and
  `snapshotctl restore --apply-seccomp-profile=false` leave the manifest's
  seccomp settings unchanged. The default, `true`, is unchanged (#1002). See
  [`snapshotctl` CLI](docs/reference/cli.md#checkpoint).
- Restore retry: `config.restore.defaultRetryLimit` (default `0`), or the
  restore Pod's `nvidia.com/restore-retry-limit`, gives each destination
  container more restore attempts after the first fails. All attempts share
  `config.restore.timeoutSeconds`. Each failed attempt gets a
  `RestoreAttemptFailed` event, and `nvidia.com/restore-retry-status` holds the
  last failure. Only a failure that left the container untouched is retried,
  in the same container. See
  [Restore Retry](docs/design/restore-retry/README.md).
- Warmed-serving benchmarks compare io_uring restrictions and restored serving
  across three model sizes. See [Serving Performance With io_uring Restrictions
  and Restore](benchmarks/io-uring/REPORT.md).
- With `rbac.create`, the chart creates a ValidatingAdmissionPolicy and its
  binding, `<fullname>-agent-content-users`. The new
  `status.boundPodSnapshots` of a `PodSnapshotContent` records which
  `PodSnapshot` objects can restore from it, and only the operator writes it.
  The policy refuses a status write from the agent's service account that
  changes this list or `status.sharedSnapshots`. With `rbac.create: false`,
  create an equal policy yourself. See
  [Helm Values](docs/reference/helm-values.md). With `rbac.create`, the chart
  does not render when the agent and the operator have the same service
  account name, because the policy would then refuse writes from the operator.
- `SharedSnapshot` (short name `sharedsnap`) is a new cluster-scoped kind. With
  it, a namespace or a cluster restores a snapshot that it did not take, with
  no new checkpoint and no copy of the data. For a snapshot of the cluster, an
  administrator names its `PodSnapshot` and the namespaces that can use it.
  For a snapshot of another cluster, the administrator names a `SnapshotStore`
  at the location of the snapshot, its artifact handle, and the namespaces
  that can use it. A `PodSnapshot` in one of those namespaces names the
  `SharedSnapshot` in `source.sharedSnapshotRef`, and a Pod restores from it
  as from any other `PodSnapshot`. For a snapshot of another cluster, both
  clusters need `operator.bindNewContents`, and the store of the cluster that
  took the snapshot needs `reclaimPolicy: Retain`. **CRD change:** with
  `crdUpgrade.enabled=false`, apply the new CRDs before the upgrade. With
  `rbac.create: false`, add the `sharedsnapshots` rules to the role of the
  operator, or the operator does not start. See
  [Share Snapshots Across Namespaces and Clusters](docs/operate/share-snapshots.md).
- CuInterpose checkpoints and restores GPU memory and multicast objects that
  processes share through CUDA FABRIC handles. Sharing in one Pod is supported.
  Sharing across the Pods of a group needs pod groups, which are experimental
  and not ready for use. FABRIC restore needs CUDA user-mode driver 620.58 or
  newer. A standalone checkpoint refuses a FABRIC import from another Pod during
  inspection. **Breaking:** the shim and coordinator now speak protocol version
  2. Restart a Pod that runs the older shim before you checkpoint it again;
  until then, inspection refuses the checkpoint and leaves the Pod running. A
  restore still needs both CuInterpose libraries at their original paths, with
  the SHA-256 hashes that the snapshot's manifest records, and a coordinator
  that supports them. See
  [Checkpoint files and compatibility](docs/design/multi-gpu/README.md#checkpoint-files-and-compatibility).
- **CRD change:** the alpha `nvidia.com/v1alpha1` kinds `PodGroupSnapshot`,
  `PodGroupSnapshotContent` and `PodGroupRestore`, for coordinated checkpoint
  and restore. `PodSnapshot` and `PodSnapshotContent` get an optional,
  immutable `spec.podGroup`, which makes the object a member of a group
  checkpoint; omitted, it is standalone. The chart installs the CRDs with the
  default `podGroups.enabled: false`. These kinds are experimental and still
  under development: install the CRDs, but do not build on the group APIs yet.
  If you manage the CRDs yourself, apply the new ones before the upgrade. See
  [Pod Group Membership](docs/reference/api.md#pod-group-membership) and
  [Manage the CRDs Yourself](docs/operate/upgrade.md#manage-the-crds-yourself).

### Changed

- A node agent that stops during a restore attempt, as in a DaemonSet roll, no
  longer fails the restore. The next agent on the node runs the attempt again.
  With a retry limit above 0, the attempt keeps its deadline. See
  [Restore Retry](docs/design/restore-retry/README.md#agent-restarts).
- `pageBroker.transferEngine.modelStreamer.restorePreparationSlots` now limits
  the S3 restore batches of PageBroker as a whole, not of each restore. Restores
  that run at the same time share the slots, so raise the value if they slow
  each other down.
- Restore now fails early with a clear error when the agent detects a
  cgroup v1-only destination. See
  [Prerequisites](docs/get-started/prerequisites.md#baseline-prerequisites).
- **Breaking:** restore sentinels live in each destination container's own
  filesystem. The node agent writes `restore-complete` and `restore-failed` in
  `/tmp/snapshot-status`, not in the `snapshot-control` volume. A restore Pod
  with a probe that reads `/snapshot-control/restore-complete` fails with
  reason `RestoreFailed`; build it again with `podcontract.Build`. An image that
  waits on `$SNAPSHOT_CONTROL_DIR/restore-complete` does not resume: move it to
  a `lifecycle.postRestore` action or the new path, and take its snapshots
  again. See
  [Workload Contract](docs/reference/workload-contract.md#restore-restored-workload).
- The workload writes `ready-for-snapshot` in `/tmp/snapshot-status`, in the
  source container's own filesystem, next to the restore sentinels. A source
  container that starts again finds no `ready-for-snapshot` from its earlier
  run. Until v0.7.0, the readiness probe that a `SnapshotJob` adds accepts the
  file at either path. See
  [Workload Contract](docs/reference/workload-contract.md#coordinating-with-the-agent).
- Restore semantics: a destination container that starts again after the Pod's
  restore ended is restored again from the same `PodSnapshot`, in the same Pod,
  with or without the restore proxy. The `nvidia.com/Restored` condition goes
  back to `RestoreInProgress` with a `RestoreRepeated` event, and the agent
  records each destination's container in the new
  `nvidia.com/restore-container-ids` annotation. Restore Pods no longer need
  `restartPolicy: Never`. A file `postRestore` action must write in the
  container's own filesystem, or the workload deletes the file after it reads
  it. A container that starts again and finds the file, or whose `/tmp` is a
  volume, is not restored again. With the restore proxy, it exits with code
  112. See
  [Restoring Again](docs/reference/restore-pod-contract.md#restoring-again).
  When a container of a Pod restored before the upgrade starts again, the
  restore fails with a message that says to delete the Pod. See
  [Supported Upgrades](docs/operate/upgrade.md#supported-upgrades).
- `pageBroker.s3.limits` and `pageBroker.transferEngine.modelStreamer` also apply
  with `storage.type: pvc`, to the S3 stores that requests name. See
  [Storage](docs/operate/configure-storage.md#other-backends).
- **Breaking for Go code that imports the `api` module:** three fields are
  now pointers: `PodSnapshotSource.PodRef`,
  `PodSnapshotContentSpec.PodSnapshotRef` and `PodSnapshotContentSpec.Source`.
  A `PodSnapshot` can now name a `SharedSnapshot` and not a pod, and a
  `PodSnapshotContent` for an imported snapshot has no source (#740). Check
  each pointer for `nil` before you read it. The YAML of these objects does
  not change, so objects in a cluster need no action on upgrade.
- A deleted `PodSnapshot` no longer stays `Terminating` until its
  `PodSnapshotContent` is gone. The operator starts the delete of the content
  and removes the `PodSnapshot`. The content then removes the snapshot from
  the store as before. A cleanup that cannot finish shows on the
  `PodSnapshotContent` (#740).
- `podcontract.ClassifyRestoreOutcome` returns `Pending` for the reasons
  `SnapshotPending`, `ContentPending` and `GroupPending`. Code that read them as
  `Unknown` must read them as `Pending`. An unknown reason still returns
  `Unknown`. See
  [Restore Pod Contract](docs/reference/restore-pod-contract.md).

### Deprecated

- Waiting on `restore-complete` (`podcontract.RestoreCompleteFile`): use a
  `lifecycle.postRestore` action to learn that the restore ended. The file
  stays at `/tmp/snapshot-status/restore-complete`.
- `ready-for-snapshot` in the `snapshot-control` volume
  (`podcontract.LegacyReadyForSnapshotPath`): write
  `/tmp/snapshot-status/ready-for-snapshot` (`podcontract.ReadyForSnapshotPath`)
  instead. The readiness probe that a `SnapshotJob` adds stops accepting the
  old path in v0.7.0.

### Fixed

- Checkpoint errors now identify whether the agent failed to read security
  labels or update the manifest after a successful CRIU dump. See
  [Checkpoint troubleshooting](docs/troubleshooting/checkpoints.md#reading-security-labels-from-the-dump).
- A restore failure caused by a busy `/dev/shm` is now actionable: the error
  lists possible holders found through file descriptors, working or root
  directories, and memory mappings. On nodes without the restore proxy, it also
  points to the requirement for an inert destination command. Restore still
  fails rather than leaving a cold-started workload running beside the
  restored one. See
  [Restore troubleshooting](docs/troubleshooting/restores.md#restoring-with-criu).
- A node agent that restarts during a checkpoint no longer takes it again,
  which could publish a damaged snapshot. It fails the checkpoint with
  `CheckpointInterrupted` and stops only the source container, which the new
  `status.startedContainerID` records. CRD change: deploy the matching CRDs
  and node agent together. See
  [A Checkpoint Fails with `CheckpointInterrupted`](docs/troubleshooting/checkpoints.md#a-checkpoint-fails-with-checkpointinterrupted).
- PageBroker can reach an S3 store that runs in the cluster by its Service
  name, such as a `storage.s3.endpoint` on `minio.minio.svc`. The agent pod
  runs on the host network and resolved names through the node, which does not
  know Service names, while the operator did resolve them. The agent pod now
  uses cluster DNS, which forwards every other name.
- GPU discovery no longer rejects marker-directory `NVIDIA_VISIBLE_DEVICES`
  values used by the NVIDIA device plugin's `volume-mounts` strategy. See
  [Checkpoint troubleshooting](docs/troubleshooting/checkpoints.md#inspecting-source-container).
- A `SnapshotJob` whose `spec.podTemplate` the API server rejects as invalid,
  such as a `volumeMounts` entry that names no volume, now fails with
  `Failed=True` and reason `InvalidSpec`, and the condition message carries the
  rejected field. It used to keep an empty status and retry without end. Create
  a new `SnapshotJob` with the template fixed.
- A `helm upgrade` that changes only an agent setting, a `config.*` value or
  `pageBroker.restoreMode`, now restarts the agent pod on each node. The agent
  reads these settings at startup, so the change used to reach the ConfigMap
  and no running agent. See
  [Helm Chart Values](docs/reference/helm-values.md#agent-config-config).
- A checkpoint no longer starts on a target container while another checkpoint
  of that container runs. The node agent could start a second checkpoint of the
  container when two `PodSnapshot` objects that name it were created in the same
  second. It could also do so when a `PodSnapshot` was deleted during its
  checkpoint and another one for that container was pending. Both checkpoints
  could then fail with `CheckpointFailed`, and no snapshot was stored.
- The operator can now create a SnapshotJob's source Job on OpenShift, and on
  any cluster that enables the `OwnerReferencesPermissionEnforcement` admission
  plugin. The operator ClusterRole grants `update` on `snapshotjobs/finalizers`,
  which the plugin requires before the operator can create the source Job
  (#1002). An install with `rbac.create=false` must add this rule to its own
  operator ClusterRole. Before, the SnapshotJob kept an empty status and
  repeated a `SourceJobCreateFailed` event.
- Checkpoint and restore work on SELinux nodes, such as OpenShift (#1221). The
  node agent Pod runs at SELinux level `s0`, and CRIU now sees SELinux, so a
  snapshot records each process's label. Snapshots taken on SELinux nodes by
  earlier agent versions have no labels, and a restore refuses them under
  `lsm-labels`: take them again.
- On an SELinux node, a restored process can use its `/dev/shm` when the
  restore Pod has other SELinux categories than the source Pod. Before, CRIU
  made `/dev/shm` again with the source Pod's label. The restore succeeded, but
  each read or write of `/dev/shm` failed with `Permission denied`. Plain
  Kubernetes gives each Pod its own categories. On OpenShift, the Pods of a
  namespace share them, unless an SCC or `seLinuxOptions.level` sets others
  (#1221). The fix is in the restore, so it also applies to snapshots taken
  before the upgrade.
- A standalone checkpoint leaves the source Pod running when CuInterpose
  preparation fails before it removes the process tree's shared GPU mappings.
  After they are removed, nothing puts them back, and the source can only be
  terminated.
- A `SnapshotJob` fails with `InvalidSpec` when the operator refuses its
  `spec.podSnapshotTemplate` before it creates the `PodSnapshot`. It used to
  retry without end. Correct the template and create a new `SnapshotJob`. A
  `SnapshotJob` also does not adopt a `PodSnapshot` whose group membership
  differs from the one its template asks for.

## [0.3.2](https://github.com/ai-dynamo/snapshot/releases/tag/v0.3.2) - 2026-12-08

### Added

- Refresh environment: before it restores into a container, the node agent
  writes the container's environment to `refresh-environment` in the control
  directory, readable only by the user the container's process starts as. A
  restored process keeps the source Pod's environment, and reads this file for
  values that must follow the restore Pod, such as its name. A restore into a
  container with `hostUsers: false` is now refused under the new
  `user-namespace` check, which the compatibility bypass does not waive.
  `podcontract.Build` now creates the control volume with `medium: Memory`. Set
  it on a control volume that you write yourself: the agent emits a
  `ControlVolumeOnDisk` warning event without it.
  See
  [Refreshing the Environment](docs/reference/workload-contract.md#refreshing-the-environment).

## [0.3.1](https://github.com/ai-dynamo/snapshot/releases/tag/v0.3.1) - 2026-12-08

### Added

- S3 stores work without static keys. With `storage.s3.credentialsSecretRef`
  empty, PageBroker and the operator use the workload identity of their service
  accounts, and credentials refresh without a restart. Instance metadata is
  excluded, so the node's role is never used.
  `operator.serviceAccount.annotations` is new, and
  `storage.s3.credentialEndpoint` covers platforms that issue credentials from an
  endpoint in exchange for a service-account token. Nothing changes when a
  Secret is set. See
  [Use Workload Identity for S3](docs/operate/configure-storage.md#use-workload-identity-for-s3).

### Changed

- PageBroker reads S3 restores with Model Streamer 0.18.1 instead of 0.17.0. On
  a restore, the request to a credential endpoint now uses the CA bundle from
  `storage.s3.caBundleConfigMapRef`, as the S3 requests do. No action is
  necessary on upgrade. See
  [Use workload identity for S3](docs/operate/configure-storage.md#use-workload-identity-for-s3).

## [0.3.0](https://github.com/ai-dynamo/snapshot/releases/tag/v0.3.0) - 2026-11-08

### Added

- Lifecycle hooks: `PodSnapshot.spec.containers` and
  `SnapshotJob.spec.podSnapshotTemplate.containers` can set a
  `checkpointReadinessProbe`, which decides when to checkpoint instead of the
  container's Ready condition, and a `lifecycle.postRestore` action, which
  notifies the restored application by file or HTTP. A restore succeeds only
  once its action succeeds. `PodSnapshotContent.spec.containers` keeps the
  settings for every restore. CRD change: deploy the matching CRDs, operator and
  node agent together. See
  [Lifecycle hooks](docs/reference/workload-contract.md#lifecycle-hooks).
- S3 restore tuning accepts
  `pageBroker.transferEngine.modelStreamer.restoreBatchBytes` to control batch
  and shared admission bytes. The default remains 10 GB; restart PageBroker
  after changing it.
- `SnapshotJob.spec.nonTargetArtifacts` lets callers declare shared-PVC writers
  and opt into cleanup after failure; omission or `Retain` preserves output.
  CRD change: deploy the matching CRD and operator together.
- S3 connection and transfer settings for `storage.type: s3`:
  `storage.s3.addressing`, `storage.s3.allowHttp`, a CA bundle
  (`storage.s3.caBundleConfigMapRef`), `pageBroker.s3.limits` and
  `pageBroker.transferEngine.modelStreamer`. Changing one restarts PageBroker.
  An install that sets none of them is unchanged. See
  [Storage](docs/operate/configure-storage.md#other-backends).
- `daemonset.affinity` accepts `nodeAffinity` instead of failing the install.
  The chart adds the agent's supported architectures to every non-empty
  required node selector term, so a term such as
  `example.com/pool DoesNotExist` keeps the agent off those nodes. An install
  that sets none is unchanged. See
  [Agent DaemonSet and Access](docs/reference/helm-values.md#agent-daemonset-and-access).
- `PodSnapshotContent.status.source.node.cpuFeatures` records the instruction
  sets that the CPU of the source node offers. CRD change; a content already
  `Ready` before the upgrade is not backfilled.

### Changed

- **Breaking:** the agent timeout values lost their redundant prefixes.
  `config.checkpoint.checkpointTimeoutSeconds` is now
  `config.checkpoint.timeoutSeconds`, and `config.restore.restoreTimeoutSeconds`
  is now `config.restore.timeoutSeconds`. Defaults are unchanged, so an install
  that never set either one needs no action. Rename any value you do set: Helm
  drops an unknown value silently and would leave you on the default, so the
  chart refuses to render while an old name is still present. The rendered
  ConfigMap carries both spellings for this release, so a v0.2.0 agent that
  restarts before the DaemonSet roll reaches its node still finds the key it
  reads; the old pair goes away in v0.3.0+.
- The user-facing documentation, the CRD field descriptions (`kubectl explain`)
  and the condition and failure messages follow the naming guide: the phase is
  a **checkpoint** (the verb) and what it writes is a **snapshot** (the noun).
  No condition type, reason or label changed, so nothing that matches on those
  strings needs updating; only the two values above were renamed.
- S3 restores prepare up to two batches ahead of downloads by default. Configure
  `pageBroker.transferEngine.modelStreamer.restorePreparationSlots` in Helm
  values, or `restorePreparationSlots` in the tuning JSON (1–20, default 3),
  to bound the batches that PageBroker retains. Restart PageBroker after changing it.
  Shared native admission limits remain unchanged; oversized files run alone.
- PageBroker defaults to a 512 MiB S3 read window per client, increased from
  128 MiB. Explicit `s3Reader.maxInflightMiB` and
  `RUNAI_STREAMER_S3_MAX_INFLIGHT_MIB` overrides still take precedence.
  See [Model Streamer configuration](agent/pagebroker/MODEL_STREAMER.md).
- Checkpoint and restore failure messages open with the step they came from,
  as `while <step>: <cause>`, on the pod's `nvidia.com/Restored` condition, the
  `PodSnapshotContent` `Failed` condition, the restore events and the agent
  log, which also carries the step as a structured `step` key. Alerts or log
  filters that match on the previous wrap text need updating. The
  troubleshooting guide has one entry per step, including the steps inside
  nsrestore.
- Restoring into a container that has an AppArmor profile or SELinux label now
  requires a snapshot that saved the processes' labels. The checkpoint records
  whether it did in the manifest, and a restore without that record is refused
  up front under the new `lsm-labels` check, which the compatibility bypass does
  not waive. Checkpoints taken by earlier agent versions don't have the record
  and must be taken again.
- A restore onto a node whose CPU lacks an instruction set Snapshot knows the
  source CPU offered, such as AVX-512 on x86_64 or SVE2 on arm64, is refused up
  front under the new `cpu-features` check rather than restoring a process that
  dies with `SIGILL`. A snapshot taken before the upgrade recorded no CPU
  flags and is not checked. See
  [Runtime compatibility](docs/reference/workload-contract.md#runtime-compatibility).
- A checkpoint or restore on a MIG slice is refused up front, under the new
  `mig-slice` check, because Snapshot supports whole GPUs only. A checkpoint
  fails before anything is locked, leaving the source process running, with the
  slice named on the `PodSnapshotContent` `Failed` condition; a restore is
  refused as incompatible at the inspect gate, and
  `nvidia.com/snapshot-skip-compat-check` waives it like any other check.
  Previously nothing named MIG: under
  DRA, GPU discovery failed with `DRA GPU allocation has no resolvable UUIDs`,
  and elsewhere a slice was recorded as its parent card.
- Restore semantics: Snapshot replaces the command of every restore destination
  container with its restore proxy, `/snapshot-control/snapshot-restore-proxy`.
  The proxy is the container's PID 1: it waits for the restore, forwards signals
  to the restored process, and exits with its exit code, so the container ends
  when the restored workload does. The node agent sets the command through NRI
  when the container is created, and fails the restore if the proxy is not
  PID 1. The proxy needs NRI v0.10 or newer, enabled in the container runtime:
  containerd 2.2 or newer. On a node without it, the agent restores without the
  proxy, as before, and restore Pods need an inert command there. Restore Pods
  on nodes with the proxy keep the source's command, which never
  runs, and are expected to use `restartPolicy: Never`: a restored container
  that starts again ends in `CrashLoopBackOff`. The agent mounts the runtime's
  NRI socket directory, `/var/run/nri`, and the new chart value
  `daemonset.nriHostNamespace` limits it to one host namespace, for clusters
  that share nodes, such as vCluster tenants: each installation sets its own.
- Restore semantics: a restored process sees a `/proc` of its own PID
  namespace rather than the restore container's (#593), so lookups by PID,
  such as UCX shared-memory endpoints (#802), work after a restore. Only
  checkpoints taken after the upgrade get it; take older ones again.
- `PodSnapshotContent.status.source` records the GPU model nvidia-smi reports
  on nodes whose driver procfs names the GPU `Unknown`, such as DGX Spark (GB10)
  with driver 580 (#921). It keeps `Unknown` when nvidia-smi in the container
  cannot name the GPU. The `gpu-model` restore check compares no models, not
  even named ones, when any GPU on either side has an empty name or reads
  `Unknown`. It therefore does not refuse existing checkpoints that recorded
  `Unknown`. Other restore checks still apply.

### Deprecated

- `SNAPSHOT_RESTORE_STANDBY` (`podcontract.RestoreStandbyModeEnv`): restore
  containers no longer run their own command, so nothing needs to stay inert.
  Snapshot never injected it. The `DYN_SNAPSHOT_RESTORE_STANDBY` alias is still
  removed in the next release.

## [0.2.0](https://github.com/ai-dynamo/snapshot/releases/tag/v0.2.0) - 2026-10-18

### Added

- `PodSnapshotContent.status.source` records what a checkpoint was captured on:
  the source node's name, architecture and kernel version, the captured
  container's image, image digest and CPU and memory limits, and the NVIDIA
  driver version and GPU models the capture could see. Informational only —
  restore compatibility still compares the artifact's manifest. CRD change;
  populated for captures that reach `Ready` after the upgrade, so a content
  already `Ready` before it is not backfilled.
- `config.checkpoint.checkpointTimeoutSeconds` (default `3600`) fails a
  checkpoint that outruns it.

### Changed

- The agent drives checkpoints from a workqueue rather than per-checkpoint
  `coordination.k8s.io` Leases, so the `LeaseCancelled` failure reason no longer
  occurs and the agent `ClusterRole`'s now-unused `leases` rule is kept for one
  more release before removal in v0.3.0+.

## [0.1.0] - 2026-09-06

First release. Snapshot checkpoints a fully initialized GPU pod — running
process, CPU and GPU memory — and restores that state on another compatible
node, cutting cold-start time for large inference workloads.

### Added

- `PodSnapshot`, `PodSnapshotContent`, and `SnapshotJob` custom resources, and
  the `restore-from` annotation for programmatic restore.
- Cluster operator that reconciles the custom resources, and a node-level agent
  DaemonSet that drives CRIU and `cuda-checkpoint` against live processes.
- `snapshotctl` for lower-level checkpoint and restore from a pod manifest.
- Helm chart published as an OCI artifact to GHCR, with CRDs upgraded from an
  init container so a chart upgrade cannot leave them stale.
- Restore Pod contract covering the control volume, startup gate, seccomp
  profile, and the `SNAPSHOT_CONTROL_DIR` environment variable.
- Framework guides with runnable manifests for vLLM, SGLang, and TensorRT-LLM.
- Corresponding source and third-party attribution shipped inside both images
  under `/legal`.

### Known limitations

Checkpoint and restore require compatible GPU and driver versions between the
source and target node. See [Limitations](docs/overview/limitations.md) for the current
boundaries.

## [0.1.0-rc2] - 2026-09-03

Release candidate for 0.1.0.

## [0.1.0-rc.1] - 2026-09-01

Release candidate for 0.1.0.

## [0.1.0-alpha.1] - 2026-08-16

First tagged build, published to validate the release pipeline.

[Unreleased]: https://github.com/ai-dynamo/snapshot/tree/main/changelog.d/unreleased
[0.1.0]: https://github.com/ai-dynamo/snapshot/releases/tag/v0.1.0
[0.1.0-rc2]: https://github.com/ai-dynamo/snapshot/releases/tag/v0.1.0-rc2
[0.1.0-rc.1]: https://github.com/ai-dynamo/snapshot/releases/tag/v0.1.0-rc.1
[0.1.0-alpha.1]: https://github.com/ai-dynamo/snapshot/releases/tag/v0.1.0-alpha.1
