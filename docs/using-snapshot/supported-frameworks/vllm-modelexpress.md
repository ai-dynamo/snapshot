# Reload vLLM Weights with ModelExpress

This guide checkpoints a vLLM replica without its model weights. A restored
replica reloads the weights through
[ModelExpress](https://github.com/ai-dynamo/modelexpress): from a running
replica over RDMA, or from the model cache when no replica is running. The
snapshot is much smaller, because it does not hold the weights.

This guide is based on the vLLM Qwen3 0.6B recipe. Read
[Prepare a vLLM Workload](vllm.md) first. Run the commands from
`docs/using-snapshot`.

> [!NOTE]
> This example is validated on Snapshot v0.3.0, ModelExpress 0.8.0, and the vLLM
> nightly image of commit `94e09ea`. vLLM 0.34.0 and older releases do not have
> the model loader hooks that the example uses. The hooks are expected in vLLM
> 0.35.0.

## What Changes from the vLLM Recipe

The files are in `vllm-modelexpress/`. This table lists the differences from
the files in `vllm/`.

| File | Change |
|------|--------|
| `Dockerfile` | Adds the ModelExpress client to a vLLM nightly image. |
| `app.py` | Before the checkpoint, calls `sleep(level=2)`, which releases the weights and the KV cache. After the restore, wakes the weights, calls `reload_weights`, and wakes the KV cache. |
| `capture/qwen3-0.6b.yaml` | Sets `load_format` to `modelexpress`, sets `MX_SERVER_ADDRESS` and `UCX_TLS`, and requests the RDMA devices. |
| `restore/1-gpu.yaml` | Requests the RDMA devices. |

## Before You Start

- Complete the setup in [Using Snapshot](../README.md#before-you-start).
- Use GPU nodes that have RDMA devices. The manifests request them as
  `rdma/shared_ib`. If your cluster uses another resource name, change it in
  both manifests.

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

The capture manifest reaches the server at `modelexpress.modelexpress:8001`. If
you use another release name or namespace, change `MX_SERVER_ADDRESS` in it.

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

Replace every `${VLLM_MODELEXPRESS_IMAGE}` with your image in both manifests:
`vllm-modelexpress/capture/qwen3-0.6b.yaml` and
`vllm-modelexpress/restore/1-gpu.yaml`.

## Checkpoint the Source Pod

1. Create the ConfigMap that the manifests mount `app.py` from:

   ```bash
   kubectl create configmap vllm-modelexpress-app \
     --namespace "$WORKLOAD_NAMESPACE" \
     --from-file=app.py=vllm-modelexpress/app.py
   ```

2. Deploy the source pod:

   ```bash
   kubectl apply \
     --namespace "$WORKLOAD_NAMESPACE" \
     --filename vllm-modelexpress/capture/qwen3-0.6b.yaml
   ```

3. Wait until the replica is safe to checkpoint:

   ```bash
   kubectl rollout status \
     --namespace "$WORKLOAD_NAMESPACE" \
     deployment/vllm-modelexpress-qwen3-0-6b-source \
     --timeout=30m
   ```

4. Find the name of the source pod:

   ```bash
   kubectl get pods \
     --namespace "$WORKLOAD_NAMESPACE" \
     --selector app=vllm-modelexpress-qwen3-0-6b-source
   ```

5. Save a `PodSnapshot` as `vllm-modelexpress-qwen3-0-6b-snapshot.yaml`. Replace
   `<pod-id>` with the suffix of the pod name from step 4:

   ```yaml
   apiVersion: nvidia.com/v1alpha1
   kind: PodSnapshot
   metadata:
     name: vllm-modelexpress-qwen3-0-6b-snapshot
   spec:
     source:
       podRef:
         name: vllm-modelexpress-qwen3-0-6b-source-<pod-id>
         containers:
           - main
   ```

6. Apply it and wait until the `PodSnapshot` is ready:

   ```bash
   kubectl apply \
     --namespace "$WORKLOAD_NAMESPACE" \
     --filename vllm-modelexpress-qwen3-0-6b-snapshot.yaml

   kubectl wait \
     --namespace "$WORKLOAD_NAMESPACE" \
     --for=condition=Ready \
     podsnapshot/vllm-modelexpress-qwen3-0-6b-snapshot \
     --timeout=30m
   ```

7. Delete the source Deployment. If you keep it, it starts the source
   container again, and that container loads the model from the start:

   ```bash
   kubectl delete deployment vllm-modelexpress-qwen3-0-6b-source \
     --namespace "$WORKLOAD_NAMESPACE"
   ```

For how a checkpoint works, see [Checkpoint a Pod](../checkpoint.md).

## Restore Replicas

1. Open `vllm-modelexpress/restore/1-gpu.yaml` and replace `${SNAPSHOT_NAME}`
   with `vllm-modelexpress-qwen3-0-6b-snapshot`, then save the file.

2. Restore the first replica:

   ```bash
   kubectl apply \
     --namespace "$WORKLOAD_NAMESPACE" \
     --filename vllm-modelexpress/restore/1-gpu.yaml
   ```

3. Wait until it is ready. No replica is running, so it reads the weights from
   the model cache:

   ```bash
   kubectl rollout status \
     --namespace "$WORKLOAD_NAMESPACE" \
     deployment/vllm-modelexpress-1gpu-restored \
     --timeout=30m
   ```

4. Restore a second replica:

   ```bash
   kubectl scale deployment vllm-modelexpress-1gpu-restored \
     --namespace "$WORKLOAD_NAMESPACE" \
     --replicas=2
   ```

5. Wait until it is ready. It copies the weights from the first replica:

   ```bash
   kubectl rollout status \
     --namespace "$WORKLOAD_NAMESPACE" \
     deployment/vllm-modelexpress-1gpu-restored \
     --timeout=30m
   ```

6. Confirm that the second replica received the weights over RDMA:

   ```bash
   kubectl logs \
     --namespace "$WORKLOAD_NAMESPACE" \
     --selector app=vllm-modelexpress-1gpu-restored \
     --tail=-1 | grep "RDMA transfer complete"
   ```

   It prints one line, from the second replica, such as:

   ```text
   [TIMING] RDMA transfer complete: 340 tensors, 1.20 GB, 0.068s, 141.3 Gbps
   ```

For how a restore works, see [Restore a Pod](../restore.md).

## Benchmark

These numbers are from one test cluster. Your numbers depend on your GPUs,
network, and storage.

The test used this setup:

- Model: `Qwen/Qwen3-Next-80B-A3B-Instruct`, with 148 GiB of weights
- GPU: one NVIDIA B200 for each replica
- Storage: NFS, for the model cache and the snapshots
- Versions: the versions in the note at the top of this page
- Engine: `VLLM_GPU_MEMORY_UTILIZATION` set to `0.95`

Figure 1 shows the time until a new replica can serve requests. With
ModelExpress, the first replica reads the weights from the model cache, and
the next replicas copy them from a running replica.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/vllm-modelexpress-replica-start-dark.png">
  <img alt="Time until a replica is ready, for the first replica and the next replicas." src="img/vllm-modelexpress-replica-start.png">
</picture>

*Figure 1. Time until a replica is ready.*

| Start of the replica | First replica | Next replicas |
|----------------------|---------------|---------------|
| Cold start with ModelExpress, no snapshot | 216 s | 204 s |
| Restore with the weights in the snapshot | 18.3 s | 18.3 s |
| Restore with ModelExpress, without the weights | 21.5 s | 11.3 s |

Figure 2 shows the snapshot size: 160.6 GiB for the snapshot of the
[vLLM recipe](vllm.md), which keeps the weights, and 12.1 GiB for the snapshot
of this guide.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/vllm-modelexpress-snapshot-size-dark.png">
  <img alt="Snapshot size with the weights and without the weights." src="img/vllm-modelexpress-snapshot-size.png">
</picture>

*Figure 2. Snapshot size with the weights and without the weights.*

## Next Steps

- [Troubleshoot Restores](../../troubleshooting/restores.md) - Find why a
  restore did not complete
- [Restore Pod Contract](../../reference/restore-pod-contract.md) - Create
  restore pods from your own controller
