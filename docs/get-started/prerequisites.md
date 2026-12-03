<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Prerequisites

Every Snapshot installation needs the baseline prerequisites. Some features need
more than the baseline, such as a newer driver or container runtime. They are
listed per feature. If a feature is not listed, the baseline is all it needs.

## Baseline Prerequisites

- A Kubernetes cluster with NVIDIA GPU nodes on x86_64 or arm64, running Linux
  kernel 5.13 or newer.
- containerd or CRI-O as the container runtime. The chart defaults to
  containerd. For CRI-O and OpenShift, see [Installation](installation.md).
- [NVIDIA GPU Operator](https://github.com/NVIDIA/gpu-operator) 26.3 or newer,
  with MIG disabled.
- NVIDIA kernel-mode driver 580 or newer. A restore on a node with an older
  kernel-mode driver is refused with the `driver-minimum` check.
- A `ReadWriteMany` storage class, or an existing `ReadWriteMany` claim, for the
  snapshot volume. See
  [Configure Storage](../operate/configure-storage.md).
- A cluster that allows a privileged DaemonSet with `hostPID`, `hostIPC`, and
  `hostNetwork` for the node agent. See
  [Allow the Privileged Node Agent](installation.md#allow-the-privileged-node-agent).
- The [Helm](https://helm.sh/docs/intro/install) CLI.

## Prerequisites by Feature

### S3 Snapshot Store

Requires a Snapshot release newer than v0.2.0, with the chart, agent, and
PageBroker images from the same release. The v0.2.0 images do not include the
S3 backend. The chart ships the agent and PageBroker as a pair, so
`image.agent.tag` selects both. With S3, you do not need a `ReadWriteMany`
storage class. See [Other Backends](../operate/configure-storage.md#other-backends).

### GPU CustomStorage

Requires CUDA driver API 13.4 or newer, which is user-mode driver (`libcuda.so`)
615 or newer, in each process listed in
[Which Library Each Process Loads](../operate/cuda-driver.md#which-library-each-process-loads).

If PageBroker is below the minimum, a checkpoint uses the driver-managed format.
See [PageBroker GPU Engine](../reference/helm-values.md#pagebroker-gpu-engine). If
PageBroker meets the minimum but the workload does not, the checkpoint stops
responding in `cuCheckpointProcessLock`. When it times out, it fails with
`CUDA_ERROR_OPERATING_SYSTEM` at the
[checkpointing GPU state](../troubleshooting/checkpoints.md#checkpointing-gpu-state)
step. It does not switch to the driver-managed format. A CustomStorage snapshot
restores only on a node where PageBroker meets the minimum. On other nodes, the
restore fails at
[validating checkpoint manifest against the restore request](../troubleshooting/restores.md#validating-checkpoint-manifest-against-the-restore-request).

### Multi-GPU Workloads

Requires [GPU CustomStorage](#gpu-customstorage), so CUDA user-mode driver
(`libcuda.so`) 615 or newer. Without CustomStorage, a multi-GPU restore takes
too long and uses too much memory to be practical. To select a newer user-mode
driver, see
[Check the CUDA User-Mode Driver](../operate/cuda-driver.md). See also
[Multi-GPU Workloads](../reference/workload-contract.md#multi-gpu-workloads).

### FABRIC Memory Sharing

Requires [Multi-GPU Workloads](#multi-gpu-workloads), and CUDA user-mode driver
(`libcuda.so`) 620.58 or newer in each process that imports memory through a
`CU_MEM_HANDLE_TYPE_FABRIC` handle. An older user-mode driver does not recreate
the import's fabric event after CUDA restore, so the restore fails when it
imports the memory again, with `CUDA_ERROR_INVALID_VALUE` on an r620 driver
older than 620.58. To select a newer user-mode driver, see
[Select a Newer User-Mode Driver](../operate/cuda-driver.md#select-a-newer-user-mode-driver).

CUDA shares FABRIC memory only between processes that use the same IMEX
channel, a device file under `/dev/nvidia-caps-imex-channels/`. The driver uses
the lowest-numbered channel that a process can access, so give each Pod one
channel, and give the Pods that share memory the same one. This holds for the
restore Pods as it does for the source Pods: a restored process exports its
memory again and its importers import it again. Give the restore Pods of
members that share FABRIC memory, directly or through other members, the same
channel, the way the source Pods got theirs, for example a ComputeDomain
channel claim with the NVIDIA DRA driver. Sets of members that share no memory
with each other, directly or through other members, may use different
channels. Snapshot does not check channels at
admission. With different channels, CUDA refuses the import, for which its
documentation names `CUDA_ERROR_NOT_PERMITTED`, and the restore fails.

At restore, the members of a pod group that share FABRIC memory, directly or
through other members, must have their GPUs in one NVLink clique of one cluster.
This covers every GPU of their destination containers, including GPUs that do
not use the shared memory, and each must be ready on its NVLink fabric.
Members that share a multicast object must also have their GPUs in one
multicast clique, so their NVLink partition needs multicast teams.
Otherwise the restore is refused at
[admitting the pod group](../troubleshooting/restores.md#admitting-the-pod-group).
The agent can check the multicast clique only where the node's `nvidia-smi` is
v615 or newer. The GPUs of a node with an older one are left out of that
check, so a placement that puts them outside the others' multicast clique
passes admission and fails later in the restore.
For how FABRIC sharing is checkpointed and restored, see
[Multi-GPU support](../design/multi-gpu/README.md#fabric-handles).

### Restore Proxy

Requires a container runtime with NRI v0.10 or newer, enabled: containerd 2.2 or
newer.

On a node without NRI, or with an older runtime, the agent restores without the
proxy. Restore pods then need an inert command, and the container does not
follow the restored workload. See
[Nodes Without the Restore Proxy](../reference/restore-pod-contract.md#nodes-without-the-restore-proxy).
