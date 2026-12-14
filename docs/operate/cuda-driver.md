<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Check the CUDA User-Mode Driver

This page shows how to find which CUDA user-mode driver (`libcuda.so`) each
Snapshot process loads, and how to select a newer one. For the version
requirements, see [Prerequisites](../get-started/prerequisites.md).

## Which Library Each Process Loads

`nvidia-smi` reports the kernel-mode driver. The user-mode driver can differ for
each process:

- The workload loads the library that its `LD_LIBRARY_PATH` selects.
- PageBroker loads the library that the `pagebroker` container's
  `LD_LIBRARY_PATH` selects. By default, this is the host driver's library.
- `cuda-checkpoint-helper` runs only during a checkpoint or a restore. It uses
  the `agent` container's `LD_LIBRARY_PATH`. At restore, it runs inside the
  restore Pod, so the library path is resolved in that Pod.

## Check the Library

On the node, find the host PIDs. For the workload, list the processes that use a
GPU:

```bash
nvidia-smi --query-compute-apps=pid,process_name --format=csv
```

For PageBroker:

```bash
pgrep -f '^/usr/local/bin/pagebroker'
```

For each PID, print the loaded library:

```bash
sudo sed -n '/libcuda\.so/s/^[^/]*//p' /proc/<host-pid>/maps | sort -u
```

The version is in the file name. For example, `libcuda.so.615.71.09` is
user-mode driver 615.71.09.

`cuda-checkpoint-helper` exits after each operation, so it has no PID to
inspect. Check the `agent` container's library path instead:

```bash
kubectl -n <snapshot-namespace> get pods -o wide -l app.kubernetes.io/component=snapshot-agent
kubectl -n <snapshot-namespace> exec <agent-pod> -c agent -- printenv LD_LIBRARY_PATH
```

At restore, the helper searches those directories inside the restore Pod, and
loads the first `libcuda.so` it finds. List each directory in the restore Pod's
destination container:

```bash
kubectl -n <workload-namespace> exec <restore-pod> -c <restore-container> -- ls <directory>
```

The command needs a running container. If a failed restore stopped the
container, check the restore Pod's spec instead: each directory must come from
the image or from a volume mounted in the destination container.

The workload, PageBroker, and the `agent` container must use the same version.

## Select a Newer User-Mode Driver

On arm64, such as NVIDIA GB10 (DGX Spark), check the
[driver-managed checkpoint requirement](../get-started/prerequisites.md#prerequisites-by-feature)
even for a single GPU. If the workload loads an older `libcuda.so`, changing
only the library for `cuda-checkpoint-helper` does not fix the checkpoint.

For example, on a system that supports
[CUDA forward compatibility](https://docs.nvidia.com/deploy/cuda-compatibility/latest/forward-compatibility.html),
you can use `cuda-compat-13-2` for driver-managed checkpoints. If the package
is in the workload image, a shell entrypoint can select it before it starts
the workload. Pass the workload command and its arguments to this script.

```sh
#!/bin/sh
set -eu
compat=/usr/local/cuda-13.2/compat
test -r "$compat/libcuda.so.1" || exit 1
export LD_LIBRARY_PATH="$compat${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
exec "$@"
```

Use the same library directory for the other containers in the steps below.
[Check the library](#check-the-library) in the restarted workload before you
take a new checkpoint. GPU CustomStorage and multi-GPU workloads need a newer
driver.

On a compatible older kernel-mode driver, the `cuda-compat-13-4` package
provides user-mode driver 615. It installs the libraries in
`/usr/local/cuda-13.4/compat`. Installing the package alone does not select it.

Alternatively, download a compatible NVIDIA Data Center GPU driver runfile from
NVIDIA's website. Extract it with `sh <driver>.run -x`, then copy the user-mode
libraries listed in
[Forward Compatibility](https://docs.nvidia.com/deploy/cuda-compatibility/latest/forward-compatibility.html#manually-installing-from-runfile)
to a directory accessible to each container. This does not install the
kernel-mode driver. Use that directory instead of `/usr/local/cuda-13.4/compat`
in the commands below.

In each container below, make that directory available, in the image or through
a volume. Then put it first in `LD_LIBRARY_PATH`, followed by the existing
entries:

- The workload container. Set it in the Pod spec:

  ```yaml
  env:
    - name: LD_LIBRARY_PATH
      value: /usr/local/cuda-13.4/compat:<existing entries>
  ```

- The `pagebroker` container. Set
  `LD_LIBRARY_PATH=/usr/local/cuda-13.4/compat:/usr/local/lib`.
  The first directory selects the newer CUDA driver. The second supplies
  PageBroker's other dependencies, including `libnixl.so`. With only the
  compatibility directory, PageBroker cannot find those dependencies and
  fails to start.
- The `agent` container, for `cuda-checkpoint-helper`. At restore, the directory
  must also exist in the restore Pod.

The chart has no setting for the `agent` and `pagebroker` environment. Find the
agent DaemonSet, and set it there, for example:

```bash
kubectl -n <snapshot-namespace> get daemonset -l app.kubernetes.io/component=snapshot-agent
kubectl -n <snapshot-namespace> set env daemonset/<agent-daemonset> -c pagebroker \
  LD_LIBRARY_PATH=/usr/local/cuda-13.4/compat:/usr/local/lib
```

The DaemonSet then restarts its Pods. A later `helm upgrade` may remove the
change, so check it after each upgrade.

Forward compatibility applies only to some GPUs. See
[Forward Compatibility](https://docs.nvidia.com/deploy/cuda-compatibility/latest/forward-compatibility.html).

## Triton Inference Server Recipe

The Triton image has a CUDA forward-compatibility copy of `libcuda` in
`/usr/local/cuda/compat`. On a node with an older kernel-mode driver, Triton
loads this copy, but `cuda-checkpoint-helper` loads the library of the node.
With two versions, the restore does not complete. The pinned Triton image has
the copy for NVIDIA driver 620, so this applies on a node with a kernel-mode
driver older than 620.

The recipe mounts an empty `cuda-compat` volume at `/usr/local/cuda/compat` in
the source and restore Pods. The volume hides the copy, so Triton loads the
library of the node, the same as PageBroker and `cuda-checkpoint-helper`. On a
node with a newer kernel-mode driver, the volume has no effect.

The eight-GPU recipe requires the user-mode driver minimum of
[Multi-GPU Workloads](../get-started/prerequisites.md#multi-gpu-workloads). On a
node with an older driver, the volume gives Triton that older driver, so the
eight-GPU recipe does not meet the minimum. Give Triton, PageBroker, and the
`agent` container the same newer user-mode driver, as
[Select a Newer User-Mode Driver](#select-a-newer-user-mode-driver) describes.
This is not validated with Triton.

If only PageBroker gets the newer user-mode driver, the checkpoint of Triton
stops responding, on one GPU or on eight. See [If It Fails](#if-it-fails).

## If It Fails

If PageBroker meets the CustomStorage minimum but the workload does not, a
checkpoint stops responding in `cuCheckpointProcessLock`. When it times out, it
fails with `CUDA_ERROR_OPERATING_SYSTEM`. See
[checkpointing GPU state](../troubleshooting/checkpoints.md#checkpointing-gpu-state).
