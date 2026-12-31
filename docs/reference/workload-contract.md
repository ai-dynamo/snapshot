<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Workload Contract

Snapshot checkpoints a running GPU workload and restores it later. Checkpointing
a workload before it is ready produces a wrong, oversized, or unrestorable
snapshot, so the workload must cooperate with the checkpoint and restore
lifecycle: reach a state that is safe to checkpoint, signal when it does, and
resume correctly once restored. That cooperation, not any particular image,
is the requirement. This page defines it.

The framework pages in [Using Snapshot](../using-snapshot/README.md) package workloads as a self-contained
custom image. Other packaging methods work too, for example mounting the
entrypoint into a stock image and overriding the command, as long as the
container's entrypoint satisfies this contract; see
[Packaging Methods](#packaging-methods).

A snapshot-ready workload has two parts:

- **checkpoint and restore steps** the workload process implements, and
- **pod requirements** that give the process the shared directory and the
  runtime conditions CRIU needs.

## Coordinating with the Agent

The workload and the Snapshot node agent coordinate through a shared directory: a
per-pod `emptyDir` the agent mounts into the container. The workload finds it
through an environment variable and signals across it with sentinel files.

| Name | Direction | Meaning |
|------|-----------|---------|
| `SNAPSHOT_CONTROL_DIR` | agent → workload | Path to the shared directory (mounted at `/snapshot-control`). The workload reads it here rather than hard-coding the path. |
| `ready-for-snapshot` | workload writes | The workload is quiesced and safe to checkpoint. Without a `checkpointReadinessProbe`, the source pod's readiness probe gates on this file. The workload writes it in the container's own filesystem, at `/tmp/snapshot-status/ready-for-snapshot`, not in the shared directory, and creates the directory when it is missing. Until v0.7.0, the readiness probe that a `SnapshotJob` adds also accepts the deprecated `/snapshot-control/ready-for-snapshot`. |
| `restore-complete` | agent writes, workload waits | Deprecated: use a [`lifecycle.postRestore` action](#lifecycle-hooks). The workload's state is restored; it may resume. The agent writes it in the container's own filesystem, at `/tmp/snapshot-status/restore-complete`, not in the shared directory. |
| `refresh-environment` | agent writes, workload reads | The destination container's environment, for the workload to refresh values that must follow the restore Pod. It exists before `restore-complete`; see [Refreshing the Environment](#refreshing-the-environment). |
| `SNAPSHOT_RESTORE_STANDBY` | deprecated | Restore containers no longer run their own command, so nothing has to stay inert. Snapshot never set it. |
| `<framework>-restore-ready` | workload writes | A workload-chosen sentinel meaning "restored and serving." The restore pod's readiness probe gates on it. The workload writes it in the container's own filesystem, such as `/tmp/vllm-restore-ready`, not in the shared directory: a file on a volume stays when the container starts again, so the probe would pass before the restored workload serves. |

`/tmp/snapshot-status` is for Snapshot's files only. The checkpoint leaves out
everything in it, so a file that the workload keeps there is missing after a
restore, with no error. The workload **MUST NOT** keep its own files there.

The agent-owned side of this shared directory (and its `cuda-checkpoint-job`
file) is described in
[The snapshot-control volume](api.md#the-snapshot-control-volume).
The restore-pod side (annotations, the restore proxy, startup gate) is the
[Restore Pod Contract](restore-pod-contract.md).

## The Checkpoint and Restore Steps

These steps are built from the sentinels above. A sentinel the workload writes
(`ready-for-snapshot`, `<framework>-restore-ready`) is a *promise that a
precondition already holds*. A sentinel the workload waits on
(`restore-complete`) must not be crossed early. The whole contract reduces to
one rule:

> Raise a sentinel only once its precondition is true, and do not proceed past a
> wait until the agent's signal is observed.

Steps marked **MUST** are load-bearing for correctness. Violating one produces a
wrong, oversized, or failed snapshot. Steps marked **SHOULD** keep a correct
workload useful and operable.

### Checkpoint (Source Workload)

1. **MUST** clear a stale `ready-for-snapshot` before initializing when the file
   can stay from a previous run, for example when `/tmp` is a volume. A leftover
   file would signal readiness before the engine is ready. A container that
   starts again gets a new root filesystem, with no `ready-for-snapshot` in it.
2. **SHOULD** initialize the engine before signaling readiness.
3. **SHOULD** run at least one real generation to warm the engine up before
   signaling readiness. Lazy CUDA context, autotuning, and graph capture happen
   on first use; a snapshot taken before them omits that state, so the
   restored replica re-pays the cold start the checkpoint was meant to skip.
   Neither of steps 2-3 is load-bearing for correctness. A snapshot of a cold
   engine still restores, but skipping them defeats the purpose of
   checkpointing.
4. **MUST** ensure no generation is in flight before signaling: pause it, or
   rely on a synchronous engine having returned.
5. **SHOULD** bring GPU memory to a checkpoint-safe state (park it) before
   signaling, once step 4 holds. Skipping this still produces a working
   snapshot. It just saves more GPU memory than necessary, making the
   snapshot larger and slower to restore.
6. **SHOULD** roll back to a running state if the memory release in step 5
   fails, rather than signal readiness.
7. **MUST** write `ready-for-snapshot` only once step 4 holds. This is the
   promise the rest of the system trusts; without a
   `checkpointReadinessProbe`, the agent checkpoints the process as soon as the
   pod reports Ready. With one, that probe must pass only once step 4 holds
   instead; see [Lifecycle Hooks](#lifecycle-hooks).

### Restore (Restored Workload)

8. **MUST NOT** rely on its entrypoint running in the restore container.
   Snapshot replaces the restore container's command with its restore proxy,
   which waits for the restore and then follows the restored process. The
   restored process continues from the snapshot; nothing the entrypoint does
   at startup happens again. On nodes without the restore proxy, the restore
   Pod's own inert command runs instead; see
   [Nodes Without the Restore Proxy](restore-pod-contract.md#nodes-without-the-restore-proxy).
9. **MUST** wait until the restore ends before touching the engine. Use an HTTP
   `lifecycle.postRestore` action, which tells the workload when the restore
   ends; see [Lifecycle Hooks](#lifecycle-hooks). Waiting on
   `/tmp/snapshot-status/restore-complete` also works, but is deprecated.
10. **MUST** bring the engine back to a serving-ready state in this order: let
    `cuda-checkpoint` restore GPU memory (CUDA contexts, streams, and device
    allocations) before resuming generation, then validate the engine responds
    correctly before serving traffic. Resuming generation before GPU memory is
    restored runs against freed memory.
11. **SHOULD** write the `<framework>-restore-ready` sentinel in the container's
    own filesystem, and only after the API socket is actually listening, so
    readiness reflects true serving capacity.

### Refreshing the Environment

A restored process keeps the environment variables of the source Pod, because
they are part of the process memory that CRIU restores. A value that must follow
the restore Pod, such as `POD_NAME` from the Downward API, still has the source
Pod's value. Snapshot does not change the restored process's environment, and
the workload may also hold copies of these values that it read at startup.

To refresh them, the workload reads `refresh-environment` from the control
directory after `restore-complete`. Before it restores, the agent writes the
environment from the destination container's runtime spec to this file. The
file:

- exists before `restore-complete`, on nodes with and without the restore proxy.
- has the format of `/proc/<pid>/environ`: `NAME=value` entries, each followed
  by a NUL byte.
- belongs to the user and group that the container's process starts as. Only
  that user can read it (mode `0600`), because the environment can hold Secret
  values. A restored process that runs as a different user cannot read it, for
  example when the image starts as root and its entrypoint changes to another
  user. To read the file, start the container as the user that the workload
  runs as: set `runAsUser` and `runAsGroup` to that user in the source Pod and
  in the restore Pod. An image that must start as root to change user cannot
  read the file.
- stays in the control volume until the Pod is deleted. Use a control volume
  with `medium: Memory`, as the [Restore Pod Contract](restore-pod-contract.md)
  describes.

The restored process runs in its own PID namespace, so it cannot read this
environment from the container's other processes through `/proc`.

### Matching Configuration, Per-Engine Calls

**MUST** keep the checkpointed and restored processes configured identically.
The restored process *is* the checkpointed process; a different configuration is
undefined. This is easy to overlook for loader flags that change what gets
loaded or how, for example vLLM's
[`trust_remote_code`](https://docs.vllm.ai/en/v0.27.1/configuration/engine_args.html#-trust-remote-code-no-trust-remote-code),
which permits executing a model repo's custom Python code during load.

Steps 3-6 (checkpoint: warm up, quiesce) and step 10 (restore: bring the engine
back to serving) each break down into the same sub-requirements across
engines. The table below lists what each engine calls to meet them.
Different frameworks expose different function names for the same
requirement, which is why these steps define the contract in terms of *what
must happen*, not any one engine's API. Tiers carry over from their parent
step: skipping a **MUST** row breaks the checkpoint or the restore outright (for
example, checkpointing with a generation in flight, or resuming before GPU
memory is restored, fails); skipping the **SHOULD** row still produces a
working snapshot, just a larger or colder one.

| Requirement | Tier | vLLM | TensorRT-LLM | SGLang | Triton |
|------------|------|------|--------------|--------|--------|
| Warm up | SHOULD | one `generate` | `LLM.generate` (two prompts) | one `generate` | `model_warmup` in the model's `config.pbtxt` |
| Stop in-flight work | MUST | `pause_generation()` | synchronous `generate` returns idle | `pause_generation()` | no pause call: send the source Pod no requests |
| Park GPU memory | SHOULD | `release_kv_cache_memory()` (sleep mode) | `_collective_rpc("sleep", (["kv_cache"],))` + `gc.collect()` | `release_memory_occupation(tags=["kv_cache"])` (memory saver) | none |
| Restore GPU memory | MUST | `wake_up()` | `_collective_rpc("wakeup", (["kv_cache"],))` | `resume_memory_occupation(tags=["kv_cache"])` | nothing parked, so nothing to call |
| Resume | MUST | `resume_generation()` + `check_health()` | next `generate` | `continue_generation()` | none: the restored server serves the next request |

For Triton, the last three rows do not apply. Triton parks no GPU memory, so it
has nothing to wake up, and the restored server needs no call to resume.

The four are the engines the guides document, not the limit of what the
contract admits. Any inference server that fills in its own column of the table
and meets the pod and runtime requirements below is snapshot-ready. See
[Support a New Inference Server](#support-a-new-inference-server).

## Lifecycle Hooks

Instead of the readiness gate and `restore-complete`, a workload can name its
own signals in the `PodSnapshot`'s
[container settings](api.md#container-settings):

- `checkpointReadinessProbe`: a file, or an HTTP GET that returns a 2xx, that
  says the workload is safe to checkpoint. It replaces the Ready condition for
  this purpose, so the readiness probe can mean "ready to serve". Step 7 applies
  to it: succeed only once step 4 holds.
- `lifecycle.postRestore`: after the restore, Snapshot creates a file, or sends
  a POST with an empty body, that tells the workload it may resume. It replaces
  step 9's wait on `restore-complete`.

A workload that uses them:

- **MUST** have a shell in the image for a file hook: `/bin/sh`,
  `/usr/bin/sh`, `/bin/busybox`, or `/busybox/sh`. Snapshot reads and
  creates the file by running a shell command in the container, as the
  container's user, so the file can be anywhere that user can reach, volumes
  included.
- **MUST** put the `postRestore` file in the container's own filesystem, such
  as under `/tmp`, or delete it after it reads it, and **MUST NOT** create it
  before the restore. Snapshot takes an existing file as the notification, so
  the application is never notified. A container that starts again with the
  file is not restored again. A snapshot taken by an earlier release can hold
  the file when its source was itself restored and notified; take it again.
  When several destination containers of a restore Pod keep the file on a
  shared volume, give each its own path, for example with `subPath`. See
  [Restoring Again](restore-pod-contract.md#restoring-again).
- **MUST** answer HTTP on all of the container's addresses, not only the source
  Pod's IP: requests go to the Pod IP, which changes on restore. A NetworkPolicy
  must let the node agent reach the port.
- **MUST** answer the `postRestore` POST with a 2xx and handle it more than
  once. Snapshot retries until it gets one, and repeats it after an agent
  restart. Snapshot does not follow redirects, so answer at the configured path.

## Pod Requirements

The source pod gives the workload the shared directory and the conditions
checkpointing needs. The framework capture manifests referenced from the
framework pages in [Using Snapshot](../using-snapshot/README.md) are the complete reference; the load-bearing
fields are:

- the `snapshot-control` `emptyDir`, mounted at `/snapshot-control` with `subPath`
  equal to the container name, and `SNAPSHOT_CONTROL_DIR` set to that mount;
- a seccomp profile that blocks io_uring (`profiles/block-iouring.json`), which
  CRIU cannot checkpoint (see [Security](../get-started/installation.md#allow-the-privileged-node-agent)); and
- without a `checkpointReadinessProbe`, a readiness gate on
  `/tmp/snapshot-status/ready-for-snapshot`, so the pod reports Ready only once
  it is safe to checkpoint. With one, the probe decides when to checkpoint, and
  the pod keeps its own readiness probe; see
  [Lifecycle Hooks](#lifecycle-hooks).

A liveness probe on the checkpointed container must not fail during the dump,
when the workload does not answer. If it fails `failureThreshold` times, the
kubelet restarts the container and the checkpoint fails. Keep
(`failureThreshold` - 1) times `periodSeconds` above the longest checkpoint, or
remove the probe. A `SnapshotJob` removes it from the container it checkpoints.
If another source pod has one, the agent emits a
`LivenessProbeDuringCheckpoint` Warning event.

Restore pods carry different requirements: the `nvidia.com/restore-from`
annotation, the source's command (Snapshot replaces it with its restore proxy),
and the optional startup gate.
Producing them programmatically is the
[Restore Pod Contract](restore-pod-contract.md).

Snapshot saves writable `emptyDir` volumes with `medium: Memory` mounted
directly under `/dev/shm`, such as `/dev/shm/prom`. Mount each volume once
at the same path in both Pods. Do not use `subPath`, share the volume with
other containers, or mount anything inside it.

Restore requires the same effective tmpfs capacity on both Pods. Snapshot
rejects a smaller or larger destination volume. For predictable restores
across nodes, set the same explicit `emptyDir.sizeLimit` in both Pods.
Without it, the effective capacity can vary by node or Pod memory limit.

## Multi-GPU Workloads

A workload that uses several GPUs meets the same contract, with its GPUs on a
single node; multi-node workloads are not supported. Which multi-GPU workloads
can be restored depends on the CUDA user-mode driver version; see
[Compatibility](../get-started/prerequisites.md#multi-gpu-workloads). The source Pod also enables multi-GPU support
with the `nvidia.com/snapshot-multi-gpu: enabled` annotation. On a
`SnapshotJob`, set it on `spec.podTemplate.metadata.annotations`.

The annotation is the only addition. When an opted-in Pod starts, the Snapshot
agent prepares each container that mounts `/snapshot-control`, init containers
included:

- It mounts Snapshot's multi-GPU libraries read-only at `/tmp/snapshot-cuda`.
- It starts the container's process, from `command` and `args` or from the
  image's entrypoint, through the launcher in that directory. The arguments and
  environment are unchanged.

Containers without the `/snapshot-control` mount, such as helpers, start
unchanged. The agent also leaves alone a container that mounts a volume at
`/tmp/snapshot-cuda`. A container whose process already starts with the whole
launcher prefix shown in [Without NRI](#without-nri), followed by a workload,
but mounts nothing there, gets the libraries and keeps its process. A process
that starts the launcher with any other arguments is prefixed again, so match
the prefix exactly. A Pod that delivers the libraries
itself keeps working if its `command` starts with the full launcher prefix,
as shown in [Without NRI](#without-nri). If the agent cannot prepare a
container, the container does not start, and kubelet retries it. A container
created while the agent is not running on the node, for example during an agent
upgrade, starts unprepared, and its checkpoint fails at
[inspecting cuinterpose](../troubleshooting/checkpoints.md#inspecting-cuinterpose).

### Without NRI

The agent prepares containers through NRI, which needs the runtime in
[Prerequisites](../get-started/prerequisites.md#multi-gpu-workloads). On nodes
without it, the source Pod installs the libraries with an init container:

- **A `SnapshotJob`** - Set `config.checkpoint.multiGpuPreparation` to
  `initContainer` in the Helm values. The operator adds the init container and
  starts the target through the launcher. The target container must set
  `command`, and must not mount a volume at `/tmp/snapshot-cuda`: the operator
  rejects a target that delivers the libraries itself in this mode.
- **A Pod that Snapshot does not create** - Add the init container, the volume,
  and the launcher prefix yourself. The init container uses the image of the
  `snapshot-agent` DaemonSet's `agent` container, and its security context
  meets the Restricted Pod Security Standard. This example is the Pod template
  of a controller such as a Deployment:

  ```yaml
  template:
    metadata:
      annotations:
        nvidia.com/snapshot-multi-gpu: enabled
    spec:
      initContainers:
        - name: snapshot-cuda-install
          image: ${SNAPSHOT_AGENT_IMAGE}
          securityContext:
            runAsUser: 65532
            runAsNonRoot: true
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop:
                - ALL
            seccompProfile:
              type: RuntimeDefault
          command:
            - /bin/cp
          args:
            - --preserve=mode
            - --
            - /usr/local/lib/snapshot/libcuinterpose.so
            - /usr/local/lib/snapshot/libcuinterpose_core.so
            - /usr/local/bin/cuinterpose-launch
            - /tmp/snapshot-cuda/
          env:
            # The CUDA-based agent image requests every GPU, which this copy does not need.
            - name: NVIDIA_VISIBLE_DEVICES
              value: void
          volumeMounts:
            - name: snapshot-cuda
              mountPath: /tmp/snapshot-cuda
      containers:
        - name: main
          command:
            - /tmp/snapshot-cuda/cuinterpose-launch
            - --library
            - /tmp/snapshot-cuda/libcuinterpose.so
            - --
            - python3
            - /snapshot-app/app.py
          volumeMounts:
            - name: snapshot-cuda
              mountPath: /tmp/snapshot-cuda
              readOnly: true
      volumes:
        - name: snapshot-cuda
          emptyDir: {}
  ```

The eight-GPU recipes in [Using Snapshot](../using-snapshot/README.md#choose-your-recipe)
are complete examples.

## Runtime Compatibility

CRIU restores a process only if everything in it is checkpointable, so the
workload's *environment*, not just its logic, has to cooperate. In the
reference images this is why the build starts from the framework's tested runtime
image and sets a few environment variables. A packaging method that skips the
custom image still has to meet these:

- **glibc floor and architecture.** The restore bundle requires a recent glibc,
  which the reference runtime images already clear. The workload image must
  match the node architecture (x86_64 or arm64).
- **A target CPU with every instruction set the source had.** A process picks
  its code paths for the CPU it starts on. If the restored process runs on a CPU
  without one of those instructions, it dies with `SIGILL`. The agent records
  the instruction sets the source node offers, its CPU flags on x86_64 and its
  hwcaps on arm64, and refuses a restore onto a node missing any of them, naming
  the missing flags (`cpu-features: source avx512f, target missing`). A target
  that offers more is fine. Only the instruction sets in Snapshot's list are
  compared, so a restore onto a CPU missing one it does not list, such as
  `waitpkg` on x86_64, goes ahead. The check needs both lists, so a snapshot
  taken before the agent recorded them, or a restore onto a node whose agent
  could not read its own, is admitted unchecked.
- **All file handles must be reopenable.** Disable caches that leave handles CRIU
  cannot reopen after restore, for example `HF_HUB_DISABLE_XET=1`, and loading
  models from a local cache with `HF_HUB_OFFLINE=1`.
- **All device mappings must be restorable.** Turn off transports CRIU cannot
  restore, for example TensorRT-LLM's `TLLM_NCCL_SYMMETRIC_ZERO_COPY=0` and
  `UCX_TLS=tcp,self`.
- **`spawn`, not `fork`.** Multiprocess engines start workers with `spawn` (for
  example `VLLM_WORKER_MULTIPROC_METHOD=spawn`). This is a CUDA limitation:
  forking a process that already holds a CUDA context produces a child with an
  unreliable copy of that context, so a worker forked before checkpoint may not
  restore correctly.

## Packaging Methods

- **Custom image (reference).** Start from the framework runtime image, add a
  small entrypoint that implements the checkpoint and restore steps, and set it as
  the command. The framework pages in [Using Snapshot](../using-snapshot/README.md) walk through this for
  vLLM, SGLang, and TensorRT-LLM.
- **Stock image without an entrypoint.** A server whose own command, readiness
  endpoint and settings meet this contract needs no entrypoint program. The
  [Triton Inference Server](../using-snapshot/supported-frameworks/triton.md)
  page walks through this.
- **Any equivalent.** Mounting the entrypoint into a stock image and overriding
  the command, or a framework that implements these steps natively, is equally
  valid, provided the running container satisfies this contract and the runtime
  compatibility constraints above.

## Support a New Inference Server

The documented engines are examples, not the boundary: any inference server that
satisfies this contract is snapshot-ready, and the node agent checkpoints and
restores it with no Snapshot-side change. To bring one:

1. **Map each requirement to the engine's API.** Fill in its own column of the
   [table](#matching-configuration-per-engine-calls): warm up, stop in-flight
   work, park and restore GPU memory, resume. Any mechanism qualifies as long as
   it meets the requirement; an engine with no explicit memory-park call can
   rely on a synchronous request returning idle, as TensorRT-LLM does.
2. **Implement the checkpoint and restore steps over the shared directory.** Read
   `SNAPSHOT_CONTROL_DIR`, write `/tmp/snapshot-status/ready-for-snapshot` once
   quiesced, wait until the restore ends as in step 9, and write a
   `<framework>-restore-ready` sentinel once the API is serving.
3. **Meet the requirements in [Runtime Compatibility](#runtime-compatibility)
   and [Pod Requirements](#pod-requirements)**, then package it by either
   method above.

Nothing about the engine's identity is special to Snapshot; satisfying the
contract is the whole requirement.

## See Also

- [Using Snapshot](../using-snapshot/README.md) - A worked example per framework.
- [Restore Pod Contract](restore-pod-contract.md) - The restore-pod interface for
  programmatic restore.
- [API Reference](api.md#the-snapshot-control-volume) - The control volume and
  sentinel files.
