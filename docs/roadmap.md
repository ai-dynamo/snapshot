<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Snapshot Roadmap

Snapshot checkpoints a running GPU workload and restores it on any compatible
node, so a new replica is ready in seconds instead of minutes. This page shows
where the project is heading, one quarter at a time. It stays high level on
purpose. Where a tracking issue or design proposal exists, the item links to it
for the details, discussion, and progress.

> [!NOTE]
> This roadmap states intent, not commitment. Plans change with community
> feedback, with the schedules of the projects Snapshot works with (inference
> engines, NVIDIA drivers), and with what we learn from real deployments. Last
> updated: 2026-12-08.

## How to Read This Roadmap

Three things help when you read the roadmap.

- **Quarters, not versions.** Snapshot releases about once a month (see [Release
  Process](../RELEASE.md)), so work is grouped by calendar quarter. Any release
  in a quarter can carry some of that quarter's items. The
  [CHANGELOG](../CHANGELOG.md) lists what each release contains.
- **Confidence drops with distance.** Q4 2026 is mostly work already under way.
  Q1 2027 is planned. Q2 2027 is the direction we expect to take. Long-term
  items are ideas we are exploring, with no date.
- **Details live in the issues.** Follow the links for scope, design, and status
  where an item has one. Larger changes are proposed as Snapshot Enhancement
  Proposals ([SNEPs](design/README.md)).

## Q4 2026 (October to December)

### Delivered

Releases [v0.2.0](https://github.com/ai-dynamo/snapshot/releases/tag/v0.2.0),
[v0.3.0](https://github.com/ai-dynamo/snapshot/releases/tag/v0.3.0), and
[v0.3.1](https://github.com/ai-dynamo/snapshot/releases/tag/v0.3.1) shipped this
quarter. They delivered the following items.

- **Multi-GPU workloads on one node.** Checkpoint and restore a workload that
  uses several GPUs on a single node
  ([#627](https://github.com/ai-dynamo/snapshot/issues/627)).
- **Arm64 support.** Snapshot runs on arm64 nodes as well as x86_64
  ([#127](https://github.com/ai-dynamo/snapshot/issues/127)).
- **Object storage.** Keep snapshots in any S3-compatible object store, in
  addition to the snapshot volume
  ([#562](https://github.com/ai-dynamo/snapshot/issues/562)).
- **Safer restores.** A restore that cannot work on the destination node is
  refused up front, with a clear reason
  ([#231](https://github.com/ai-dynamo/snapshot/issues/231)).
- **Lifecycle hooks.** A workload tells Snapshot when it is ready to checkpoint
  and when a restore has finished, without a custom entrypoint. vLLM has merged
  its own support, which will be available in vLLM v0.34
  ([#411](https://github.com/ai-dynamo/snapshot/issues/411),
  [vllm-project/vllm#62570](https://github.com/vllm-project/vllm/pull/62570)).
- **S3 without static keys.** Use workload identity for S3 instead of stored
  keys ([#987](https://github.com/ai-dynamo/snapshot/issues/987),
  [#988](https://github.com/ai-dynamo/snapshot/issues/988)).

### In Progress

The following items are under way.

- **Coordinated multi-Pod checkpoint and restore (alpha).** Checkpoint and
  restore a group of cooperating Pods as one unit. This is the building block
  for prefill/decode serving and for models that span nodes
  ([#324](https://github.com/ai-dynamo/snapshot/issues/324)).
- **Prefill/decode serving.** Restore prefill and decode workers independently
  or together ([#847](https://github.com/ai-dynamo/snapshot/issues/847),
  [#324](https://github.com/ai-dynamo/snapshot/issues/324)).
- **Multi-node on NVLink.** Restore a model that spans nodes connected by
  multi-node NVLink. This needs NVIDIA driver support for sharing GPU memory
  across nodes ([#611](https://github.com/ai-dynamo/snapshot/issues/611),
  [#759](https://github.com/ai-dynamo/snapshot/issues/759)).
- **Retries and fallback.** A failed checkpoint or restore is retried, and a
  restore that cannot succeed falls back to a normal cold start instead of
  leaving the workload stuck
  ([#319](https://github.com/ai-dynamo/snapshot/issues/319),
  [#244](https://github.com/ai-dynamo/snapshot/issues/244),
  [#247](https://github.com/ai-dynamo/snapshot/issues/247), design proposals
  [#836](https://github.com/ai-dynamo/snapshot/pull/836) and [#800](https://github.com/ai-dynamo/snapshot/pull/800)).
- **Reuse snapshots.** Restore a workload from a snapshot that already exists,
  across workloads, namespaces, and clusters, so the same model is not
  checkpointed over and over
  ([#604](https://github.com/ai-dynamo/snapshot/issues/604),
  [#740](https://github.com/ai-dynamo/snapshot/issues/740),
  [#809](https://github.com/ai-dynamo/snapshot/pull/809), design proposal
  [#1028](https://github.com/ai-dynamo/snapshot/pull/1028)).
- **Stock vLLM out of the box.** Use the upstream vLLM image with no wrapper
  script or custom image
  ([#44](https://github.com/ai-dynamo/snapshot/issues/44),
  [#234](https://github.com/ai-dynamo/snapshot/issues/234); help wanted).
- **Faster restores.** Overlap loading GPU state with the rest of the restore,
  and start the restore sooner ([#710](https://github.com/ai-dynamo/snapshot/issues/710),
  [#943](https://github.com/ai-dynamo/snapshot/issues/943),
  [#936](https://github.com/ai-dynamo/snapshot/issues/936),
  [#946](https://github.com/ai-dynamo/snapshot/issues/946)).
- **Faster restores with ModelExpress (vLLM).** Running replicas hand model
  weights to new replicas over the network, so a new replica restores faster
  from a smaller snapshot. The first recipes, for one GPU and for eight GPUs,
  are in
  [Prepare a vLLM Workload with ModelExpress](using-snapshot/supported-frameworks/vllm-modelexpress.md)
  ([#927](https://github.com/ai-dynamo/snapshot/issues/927)).
- **Node-local copies.** A restore reads a copy of the snapshot on the node's
  fast local storage, such as NVMe, when there is one, and reads the snapshot
  store when there is not. Administrators place the copies with their own tools
  ([#1001](https://github.com/ai-dynamo/snapshot/issues/1001),
  [#644](https://github.com/ai-dynamo/snapshot/issues/644), design proposal
  [#918](https://github.com/ai-dynamo/snapshot/pull/918)).
- **Storage per workload (object storage).** A workload can use its own
  S3-compatible bucket as its snapshot store instead of the cluster default
  ([#248](https://github.com/ai-dynamo/snapshot/issues/248), design proposal
  [#889](https://github.com/ai-dynamo/snapshot/pull/889)).

## Q1 2027 (January to March)

These items are planned. Scope and order may shift as Q4 work lands.

- **Coordinated multi-Pod checkpoint and restore (beta).** Harden it using
  feedback from the alpha
  ([#984](https://github.com/ai-dynamo/snapshot/issues/984)).
- **SGLang and TensorRT-LLM out of the box.** The same no-wrapper experience as
  vLLM ([#45](https://github.com/ai-dynamo/snapshot/issues/45),
  [#236](https://github.com/ai-dynamo/snapshot/issues/236); help wanted).
- **ModelExpress for SGLang and TensorRT-LLM.** The same faster restore as vLLM:
  a new replica restores from a smaller snapshot and gets its weights from a
  running replica ([#1417](https://github.com/ai-dynamo/snapshot/issues/1417),
  [#1418](https://github.com/ai-dynamo/snapshot/issues/1418)).
- **Pre-warm nodes.** An administrator distributes a snapshot to selected nodes
  ahead of a scale-up, so even the first restore on those nodes is fast.
  Snapshot status shows which nodes hold a copy and whether each one succeeded,
  and a copy can be deleted on specific nodes
  ([#1048](https://github.com/ai-dynamo/snapshot/issues/1048)).
- **Labels for pre-warmed nodes.** Snapshot labels the nodes that hold a copy of
  a snapshot, so schedulers and workloads can prefer them for restores
  ([#1419](https://github.com/ai-dynamo/snapshot/issues/1419)).
- **Choose the fastest restore path.** A tool that measures a cluster's storage
  and network and recommends restoring from the snapshot, loading weights with
  ModelExpress, or both ([#922](https://github.com/ai-dynamo/snapshot/issues/922)).
- **NUMA-aware restore.** Restored workers get CPU affinity and NUMA placement
  that match their GPUs, as they had before the checkpoint
  ([#548](https://github.com/ai-dynamo/snapshot/issues/548)).
- **Metrics.** Prometheus metrics for checkpoints and restores, so operators can
  see durations and failures
  ([#665](https://github.com/ai-dynamo/snapshot/issues/665),
  [#879](https://github.com/ai-dynamo/snapshot/issues/879)).
- **Multi-node on more networks.** Multi-node restore over RDMA through UCX,
  which covers InfiniBand, RoCE and AWS EFA, in addition to NVLink. It builds on
  coordinated multi-Pod checkpoint and restore
  ([#1426](https://github.com/ai-dynamo/snapshot/issues/1426),
  [#324](https://github.com/ai-dynamo/snapshot/issues/324)).
- **Faster checkpoints.** Take checkpoints faster ([#576](https://github.com/ai-dynamo/snapshot/issues/576),
  [#583](https://github.com/ai-dynamo/snapshot/issues/583),
  [#521](https://github.com/ai-dynamo/snapshot/issues/521)).
- **Node-local store.** Keep snapshots on each node's own disk, with no shared
  store ([#1007](https://github.com/ai-dynamo/snapshot/issues/1007)).
- **More guides.** Walkthroughs for llm-d, Argo CD, vCluster, and DGX Spark
  ([#990](https://github.com/ai-dynamo/snapshot/issues/990),
  [#654](https://github.com/ai-dynamo/snapshot/issues/654),
  [#840](https://github.com/ai-dynamo/snapshot/issues/840),
  [#624](https://github.com/ai-dynamo/snapshot/issues/624); some are good first
  issues).
- **Automatic checkpoint and restore with Grove.** Turn on Snapshot in a Grove
  workload. Grove checkpoints the first replica once and restores new replicas
  from it as the workload scales. Grove manages the Pods, and Snapshot does the
  checkpoint and restore
  ([ai-dynamo/grove#1020](https://github.com/ai-dynamo/grove/issues/1020),
  design proposal [ai-dynamo/grove#1021](https://github.com/ai-dynamo/grove/pull/1021)).
- **PyTorch training workers.** A training worker restores from a snapshot
  taken after initialization and graph capture, then loads the latest weights,
  so new and restarted workers join a job faster
  ([#1314](https://github.com/ai-dynamo/snapshot/issues/1314)).
- **Agent Sandbox.** Suspend an
  [Agent Sandbox](https://github.com/kubernetes-sigs/agent-sandbox) and resume
  it later from a snapshot, or start new sandboxes from a prepared one, on the
  standard container runtime
  ([#1420](https://github.com/ai-dynamo/snapshot/issues/1420)).

## Q2 2027 (April to June)

These items are the direction we expect to take. Expect this list to be refined
as Q1 progresses.

- **Smaller, faster snapshots.** Optional compression of snapshots, with
  hardware-assisted decompression where available
  ([#573](https://github.com/ai-dynamo/snapshot/issues/573),
  [#938](https://github.com/ai-dynamo/snapshot/issues/938)).
- **llm-d built in.** Restored replicas work with the llm-d router and
  autoscaler without custom glue
  ([#992](https://github.com/ai-dynamo/snapshot/issues/992)).
- **NVIDIA Government-Ready.** FIPS mode, hardened images, and validated
  publishing, for regulated environments. Signed releases and SBOMs are already
  in place ([#993](https://github.com/ai-dynamo/snapshot/issues/993)).

## Long Term

These are directions we are exploring. They have no date, and most have no issue
yet. An issue is opened when the work is scheduled.

- **Automatic checkpoint and restore for more workload APIs.** The same
  experience as Grove for LeaderWorkerSet, DisaggregatedSet, and KServe
  ([#1321](https://github.com/ai-dynamo/snapshot/issues/1321),
  [#1322](https://github.com/ai-dynamo/snapshot/issues/1322)).
- **Recovery.** Come back quickly after an application failure, preemption, or
  eviction, and fail over to a restored replica (design proposal for application
  failures: [#884](https://github.com/ai-dynamo/snapshot/pull/884)).
- **More workload types.** GPU instances, interactive notebooks, GPU sandboxes,
  and training (fast and incremental checkpoints, spot instances, reinforcement
  learning).
- **Heterogeneous GPUs.** Restore on a different GPU model than the one a
  snapshot came from.
- **Protected snapshots.** Signing and encryption of snapshots, and confidential
  computing ([#563](https://github.com/ai-dynamo/snapshot/issues/563)).
- **Sandboxed runtimes.** Run snapshotted workloads under gVisor or Kata
  Containers ([#1033](https://github.com/ai-dynamo/snapshot/issues/1033) for
  Kata Containers).
- **Storage per workload (PVC).** The same for a workload's own PVC
  ([#248](https://github.com/ai-dynamo/snapshot/issues/248)).
- **More storage options.** Different storage for different parts of a snapshot,
  direct storage-to-GPU paths, and peer-to-peer checkpoints.

## Shape the Roadmap

You can take part in three ways.

- **A use case that is not here?** Start a
  [Discussion](https://github.com/ai-dynamo/snapshot/discussions). Issues are
  for work the project intends to do.
- **Want to build one of these?** Pick an item marked help wanted or a good
  first issue, or open a [feature
  request](https://github.com/ai-dynamo/snapshot/issues/new/choose). A
  maintainer labels accepted issues `approved` before significant work starts.
  See [CONTRIBUTING.md](../CONTRIBUTING.md#start-with-an-issue).
- **Talk to the team.** Join the [ai-dynamo Slack](https://ai-dynamo.org/slack)
  and find us in `#snapshot-dev`.

Snapshot is also used by [NVIDIA Dynamo](https://github.com/ai-dynamo/dynamo).
See the [Dynamo roadmap
issues](https://github.com/ai-dynamo/dynamo/issues?q=is%3Aissue+label%3Aroadmap)
for how it fits.
