# Limitations and Known Issues

Snapshot currently focuses on inference cold-start; further use cases are on the
[roadmap](../roadmap.md).

## Current Limitations

- Linux nodes on x86_64 or arm64.
- Workloads, including multi-GPU workloads, must run on a single node.
  Multi-node is on the [roadmap](../roadmap.md).
- A `PodGroupSnapshot` has at most 256 members. Its spec and status share one
  object and must fit the cluster's object size limit (1.5 MiB with etcd's
  defaults). If every member has a template and failure message at their
  maximum lengths, the object can exceed that limit.
- A group restore Pod keeps its claim for its lifetime. To retry a failed
  group restore, the workload owner replaces every Pod in the group. An
  attempt marked for deletion stays in use while any Pod carries its claim,
  including released Pods. Automatic cleanup keeps a finished attempt until
  all its recorded Pods are gone.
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
- Snapshot supports Pods in the node's user namespace only. A Pod that sets
  `hostUsers: false` can be checkpointed, but its snapshot cannot be restored.
  The node agent refuses a restore into a container that has its own user
  namespace, with reason `RestoreIncompatible` (check `user-namespace`). A
  restore of such a snapshot into a Pod without `hostUsers: false` fails in
  CRIU, which cannot join the restore Pod's network namespace from the source
  Pod's user namespace.
- A restored container that starts again is restored again each time, with no
  limit. A restore that always fails repeats at each start, at kubelet's
  restart back-off. To give a Pod one restore only, use `restartPolicy: Never`.
  A container that starts
  again and finds its `lifecycle.postRestore` file or an earlier restore
  result, such as on a volume, is not restored again. See
  [Restoring Again](../reference/restore-pod-contract.md#restoring-again).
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
- Grouped TCP checkpointing needs distinct IPv4 Pod addresses. The node agent
  refuses `hostNetwork` members when `config.criu.tcpEstablished` is enabled
  (the default), even if the application can reconnect. If the initial
  scan finds only one end of a connection, the checkpoint can succeed.
  The application must reconnect after restore. If the scan selects both
  ends and a dump loses either end, the group checkpoint fails.
  While the agent holds a connection's traffic, a short `TCP_USER_TIMEOUT` on that
  connection can expire and close it. The image check then fails the group
  attempt. See
  [Holding the Source Container's Traffic](../troubleshooting/checkpoints.md#holding-the-source-containers-traffic).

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

### Grouped FABRIC Restore

For a cuInterpose group checkpoint that contains a shared multicast object,
the agent checks whether its destination GPUs share a multicast clique.
The full placement check requires `nvidia-smi` 615 or newer on each destination
node. This version reports the unicast and multicast cliques separately.
See “Changes between nvidia-smi v615 Update and v610” in the
[NVIDIA System Management Interface release notes](https://docs.nvidia.com/deploy/nvidia-smi/index.html).

On a node with `nvidia-smi` 580, CUDA compatibility libraries from driver 620
can enable FABRIC restore. The node tool still reports only the legacy unicast
clique. The agent logs that it could check only the legacy clique and proceeds
if the other placement checks pass. Restore can then fail if the destination
GPUs lack a common multicast clique.

## CPU Placement

`config.checkpoint.cpuAffinity` applies to CUDA processes in each target
container. The default is `none`. Existing snapshots keep their old behavior.
Upgrade all restore agents before you enable this option. Older agents
ignore the saved masks.

- `preserve` keeps thread masks relative to the GPUs the container receives.
  If the GPU moves from NUMA node 0 to node 1, the agent maps each CPU to
  the same position in the sorted list of allowed CPUs on node 1. A thread
  that could use the entire source CPU set gets the destination CPU set.
  Snapshot cannot tell which of those threads used to share a socket.
- `coLocate` puts all CUDA threads in the container on one NUMA node.
  Use it only when every CUDA thread can use the entire source CPU set.
  Snapshot rejects a checkpoint with narrower masks in this mode.

Both modes require the container's effective CPU set. On a host with more
than one CPU NUMA node the agent also needs the PCI NUMA node of each GPU. With pinned threads, restore fails
if the GPU assignment splits or merges NUMA nodes, or a requested CPU
has no corresponding CPU. The agent checks each mask before the restored
processes run, even when you skip compatibility checks.

Neither option reserves cores, moves host pages, restores Linux memory
policies, or changes CUDA host allocation properties.
