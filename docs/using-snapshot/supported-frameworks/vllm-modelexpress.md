<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Prepare a vLLM Workload with ModelExpress

This guide makes a vLLM workload snapshot-ready without its model weights in
the snapshot. A restored replica reloads the weights through
[ModelExpress](https://github.com/ai-dynamo/modelexpress): from a running
replica over RDMA, or from the model cache when no replica is running.

With the Qwen3-Next 80B recipe on one B200, the snapshot is 12.1 GiB instead
of 160.6 GiB, and a replica after the first is ready in 11.3 s instead of
18.3 s. The first replica takes 21.5 s instead of 18.3 s, because it reads the
weights from the model cache. See
[Restore with ModelExpress](../../overview/performance.md#restore-with-modelexpress).

The recipes run Qwen3-Next 80B on one GPU or on eight GPUs. They follow the
vLLM recipes, with the changes that this page lists. Read
[Prepare a vLLM Workload](vllm.md) first.

Before you start, complete [Before You Start](../README.md#before-you-start) and
[Choose Your Recipe](../README.md#choose-your-recipe) with a
`vllm-modelexpress` row. Run the commands from `docs/using-snapshot`.

The one-GPU recipe needs a GPU with at least 180 GB of memory, such as a B200
or B300. Both recipes need nodes with RDMA devices that Pods can request.
Without RDMA, ModelExpress cannot copy the weights between replicas. See
[Check the RDMA Resource](#check-the-rdma-resource).

> [!NOTE]
> This example uses Snapshot v0.3.0, ModelExpress 0.8.0, and
> [vLLM 0.35.0](https://github.com/vllm-project/vllm/releases/tag/v0.35.0).
> It needs vLLM 0.35.0 or later: older releases do not have the model loader
> hooks that the example uses.

## How the Example Works

### What Changes from the vLLM Recipe

The files are in `vllm-modelexpress/`. This table lists the differences from
the files in `vllm/`.

| File | Change |
|------|--------|
| `Dockerfile` | Adds the ModelExpress client to the vLLM 0.35.0 image. |
| `app.py` | Before the checkpoint, calls `sleep(level=2)`. After the restore, reloads the weights. See the next two sections. |
| The manifests in `capture/` | Set `load_format` to `modelexpress`, and set `MX_SERVER_ADDRESS` and `UCX_TLS`. |
| `restore/1-gpu.yaml`, `restore/8-gpu.yaml` | Request the RDMA devices. |

### Before the Checkpoint

The program calls `sleep(level=2)` in place of `release_kv_cache_memory()`. It
releases the model weights and the KV cache, so the checkpoint holds neither.
The rest is the same as in the vLLM recipe.

### After the Restore

The restored process wakes the weights, calls `reload_weights`, and wakes the
KV cache. ModelExpress copies the weights from a running replica over RDMA. When
no replica is running, it reads them from the model cache. The process then
continues as in the vLLM recipe and writes `vllm-restore-ready`.

### Image and Settings

The manifests run an image that you build from the `Dockerfile`: the vLLM 0.35.0
image with the ModelExpress client. Two environment variables configure the
client:

- `MX_SERVER_ADDRESS` is the address of the ModelExpress server.
- `UCX_TLS` leaves out a UCX transport that stops the second and later copies
  from one replica.

A restored process keeps the environment of the source Pod. The capture
manifests set these variables, and the restore profile does not.

### Eight-GPU Recipes

The JSON argument sets `tensor_parallel_size` to the GPU count. Qwen3-Next 80B
is a MoE model, so it also sets `enable_expert_parallel`, as the MoE recipes of
vLLM do. After the restore, each worker reloads its part of the weights.

## Check the RDMA Resource

The restore profile requests the RDMA devices of the node as `rdma/shared_ib`.
The capture manifests do not need them. List the resources of a GPU node to
find the name on your cluster:

```bash
kubectl get nodes --selector nvidia.com/gpu.present=true \
  --output jsonpath='{.items[0].status.allocatable}'
```

Look for a resource with `rdma` in its name. If it is not `rdma/shared_ib`,
change it in the restore profile of your recipe:
`vllm-modelexpress/restore/1-gpu.yaml` or `8-gpu.yaml`. If there are several,
ask your cluster administrator which one to use.

## Install the ModelExpress Server

Install the ModelExpress server from the ModelExpress repository:

```bash
git clone --branch v0.8.0 --depth 1 \
  https://github.com/ai-dynamo/modelexpress.git /tmp/modelexpress

helm install modelexpress /tmp/modelexpress/helm \
  --namespace modelexpress --create-namespace \
  --set env.MX_METADATA_BACKEND=kubernetes \
  --set serviceAccount.automount=true \
  --set serviceAccount.rbac.enabled=true
```

The capture manifests reach the server at `modelexpress.modelexpress:8001`. If
you use another release name or namespace, change `MX_SERVER_ADDRESS` in them.

## Build the Image

Build the image from the `Dockerfile` and push it to a registry that your
cluster can pull from:

```bash
export VLLM_MODELEXPRESS_IMAGE=<registry>/vllm-modelexpress:<tag>

docker build --tag "$VLLM_MODELEXPRESS_IMAGE" vllm-modelexpress
docker push "$VLLM_MODELEXPRESS_IMAGE"
```

If the machine that builds the image has another CPU architecture than your GPU
nodes, add `--platform` with the platform of the nodes to the build command,
for example `--platform linux/amd64`.

Replace every `${VLLM_MODELEXPRESS_IMAGE}` with your image in the manifests of
your recipe: the two manifests in `vllm-modelexpress/capture/` and the restore
profile in `vllm-modelexpress/restore/`.

## Create the app.py ConfigMap

Create the ConfigMap that the capture manifests mount `app.py` from:

```bash
kubectl create configmap vllm-modelexpress-app \
  --namespace "$WORKLOAD_NAMESPACE" \
  --from-file=app.py=vllm-modelexpress/app.py
```

## Deploy the Source Pod

This section is for checkpointing with a `PodSnapshot`. It deploys the source
pod that the `PodSnapshot` checkpoints. You need its name for the `PodSnapshot`
that you create in [Checkpoint a Pod](../checkpoint.md).

If you checkpoint with a `SnapshotJob`, skip this section: the job creates the
source replica itself. Continue with
[Checkpoint, Option 2](../checkpoint.md#option-2---snapshotjob-checkpoint-a-throwaway-pod).

1. Apply the source manifest of your recipe. The commands on this page are for
   the one-GPU recipe. For the eight-GPU recipe, use its manifest and its
   source name (`$SOURCE_NAME`, from [Set the Names](../README.md#set-the-names)).

   ```bash
   kubectl apply \
     --namespace "$WORKLOAD_NAMESPACE" \
     --filename vllm-modelexpress/capture/qwen3-next-80b.yaml
   ```

   **Eight-GPU recipe.** First set the agent image in the manifest, as
   [Eight-GPU Recipes](../README.md#eight-gpu-recipes) describes: replace
   `${SNAPSHOT_AGENT_IMAGE}` in the `snapshot-cuda-install` init container. Then
   apply that manifest instead of the one above:

   ```bash
   kubectl apply \
     --namespace "$WORKLOAD_NAMESPACE" \
     --filename vllm-modelexpress/capture/qwen3-next-80b-tp8.yaml
   ```

2. Wait until the replica is safe to checkpoint. The first run downloads the
   model, so allow up to an hour:

   ```bash
   kubectl rollout status \
     --namespace "$WORKLOAD_NAMESPACE" \
     deployment/vllm-modelexpress-qwen3-next-80b-source \
     --timeout=60m
   ```

3. List the generated pod. Use its name in the `PodSnapshot` that you create in
   [Checkpoint a Pod](../checkpoint.md):

   ```bash
   kubectl get pods \
     --namespace "$WORKLOAD_NAMESPACE" \
     --selector app=vllm-modelexpress-qwen3-next-80b-source
   ```

## Confirm the RDMA Transfer

After you start more replicas in
[Restore More Replicas](../restore.md#restore-more-replicas), check that a new
replica copied the weights from a running replica:

```bash
kubectl logs \
  --namespace "$WORKLOAD_NAMESPACE" \
  --selector app="$RESTORED_NAME" \
  --tail=-1 | grep "RDMA transfer complete"
```

It prints one line for each worker of a replica that copied the weights: one
line with the one-GPU recipe, eight with the eight-GPU recipe. Each line ends
with the size and speed of the copy, such as:

```text
[TIMING] RDMA transfer complete: 737 tensors, 159.38 GB, 5.561s, 229.3 Gbps
```

## Next Steps

- [Checkpoint a Pod](../checkpoint.md) - Create a snapshot of the source replica
- [Restore a Pod](../restore.md) - Start a new pod from the snapshot
- [Restore More Replicas](../restore.md#restore-more-replicas) - Start replicas
  that copy the weights from a running replica
