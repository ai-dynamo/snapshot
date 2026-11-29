# Limitations and Known Issues

Snapshot currently focuses on inference cold-start; further use cases are on the
[roadmap](../roadmap.md).

## Current Limitations

- Linux nodes on x86_64 or arm64.
- Workloads, including multi-GPU workloads, must run on a single node.
  Multi-node is on the [roadmap](../roadmap.md).
- vGPU is not supported.
- Runs only on NVIDIA GPUs supported by the required CUDA driver.
- The checkpointed workload must not have tools that intercept `libcuda.so`
  calls (e.g. Datadog GPU monitoring). CUDA calls may fail or hang after
  restore, with undefined results. Disable such interception for workloads
  that will be snapshotted.
- The restore proxy needs a container runtime with NRI v0.10 or newer, enabled:
  containerd 2.2 or newer. The node agent uses NRI to make the proxy PID 1 in
  restore containers. On a node without NRI, or with an older runtime, the
  agent restores without the proxy: restore Pods need an inert command there,
  and the container does not follow the restored workload. See
  [Nodes Without the Restore Proxy](../reference/restore-pod-contract.md#nodes-without-the-restore-proxy).
- A Pod gets one restore. If a restored container starts again, for example
  under `restartPolicy: Always` after the restored process exits, it ends in
  `CrashLoopBackOff`. Delete the Pod to restore again. Retrying a restore in
  the same Pod is on the [roadmap](../roadmap.md).
- Several Snapshot installations whose clusters share nodes, such as vCluster
  tenants, work only when each sets `daemonset.nriHostNamespace` to its own host
  namespace. An installation with it empty acts on every restore Pod on its
  nodes.
- [Lifecycle Hooks](../reference/workload-contract.md#lifecycle-hooks) support a
  file or plain HTTP, without authentication or redirects. File hooks need
  a shell in the image.
- An S3 store that uses [workload identity](../operate/configure-storage.md#use-workload-identity-for-s3)
  supports a platform token service behind a private CA for uploads and
  cleanup only. Restores cannot reach such a service. A credential endpoint
  set with `storage.s3.credentialEndpoint` is not affected.

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:bed0623d1717c2a9853d478ab8ef9522b9414dbe3870797addcb51dd2ec72745 -->

A CRIU dump can continue after the checkpoint timeout. If it does not return,
another `PodSnapshot` for the same target container can stay pending while the
source Pod and node agent remain in place. See
[A Snapshot Never Becomes Ready](../troubleshooting/checkpoints.md#a-snapshot-never-becomes-ready).

<!-- /coderabbit-ai-generated:v1 -->

## GPU Device Selection and Restore Paths

Explicit `NVIDIA_VISIBLE_DEVICES` index or full-UUID lists take precedence over
allocation discovery. Indices refer to the host inventory, not CUDA ordinals.
Absent values and `all` retain normal discovery. Empty, `none`, and `void` disable
legacy injection; Snapshot checks only actual container GPU visibility in these
cases, so independently injected CDI devices can still be discovered. It does
not fall back to host or allocation UUIDs for disabled legacy selections.
`CUDA_VISIBLE_DEVICES` is not rewritten.

Restoring onto a different physical `/dev/nvidiaN` path requires a fresh
snapshot containing UUID-to-device-path metadata. Older snapshots retain
their existing behavior; Snapshot does not infer missing device mappings.
This path remapping does not relax hardware, driver, or CUDA-state compatibility
requirements, nor establish multi-GPU workload support.
