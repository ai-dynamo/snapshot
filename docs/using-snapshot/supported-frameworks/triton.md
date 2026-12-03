# Prepare a Triton Inference Server Workload

This guide makes a Triton Inference Server workload snapshot-ready. You do not
add a program to the container. Triton runs from its stock image with its own
command. Snapshot reads the readiness endpoint of Triton to know when to
checkpoint.

Before you start, complete [Before You Start](../README.md#before-you-start) and
[Choose Your Recipe](../README.md#choose-your-recipe). Run the commands from
`docs/using-snapshot`.

> [!NOTE]
> This example is validated on Triton Inference Server 2.75.0 (the pinned
> `nvcr.io/nvidia/tritonserver:26.11-py3` image). It serves one ONNX model on
> one GPU, and on eight B200 GPUs.

## How the Example Works

### Before the Checkpoint

Triton loads the models in its model repository. Then it answers
`GET /v2/health/ready` with a 200 status. The recipe uses this endpoint as the
signal that the server is safe to checkpoint. It is the readiness probe of the
source Deployment, and the `checkpointReadinessProbe` of the `SnapshotJob`. A
`SnapshotJob` without this probe waits for a `ready-for-snapshot` file, which
Triton does not write. See
[Lifecycle Hooks](../../reference/workload-contract.md#lifecycle-hooks).

Before Triton reports the model as ready, it runs one inference from the
`model_warmup` entry in the `config.pbtxt` file of the model.

Triton has no call that pauses inference. Do not send requests to the source
Pod, so that no inference is in flight at the checkpoint.

### After the Restore

In a restore container, Snapshot runs its restore proxy in place of the Triton
command. Snapshot then restores the checkpointed server with its models loaded.
Triton needs no call to resume. For this reason, the recipe sets no
`postRestore` hook.

The restore Pod has two probes. A startup probe waits for the
`restore-complete` file, which Snapshot writes when the restore is complete.
The readiness probe, on `/v2/health/ready`, starts only after that. As a
result, the Pod is Ready when the server is restored and answers. To make sure
that the restore worked, see
[Verify the Restored Pod](../restore.md#verify-the-restored-pod).

### Image and Settings

The manifests run the Triton `26.11-py3` image without changes, and pin it by
digest. Triton starts with its own command, `tritonserver`. Its
`--allow-gpu-metrics=false` argument turns off the GPU metrics of Triton, which
are on by default. With GPU metrics on, the checkpoint fails at
[dumping with CRIU](../../troubleshooting/checkpoints.md#dumping-with-criu).

The image has a CUDA forward-compatibility copy of `libcuda` for NVIDIA driver
620. On a node with an older driver, the restore does not complete while this
copy is visible. An empty `cuda-compat` volume at `/usr/local/cuda/compat`
hides it. On a node with driver 620 or newer, the volume has no effect.

### Model Cache

An init container downloads the model from Hugging Face into the persistent
[Model Cache](../README.md#model-cache). It also writes the `config.pbtxt` file
of the model. The `--model-repository=/models/triton` argument of Triton points
at the `triton` directory of the model cache, which has this layout:

```text
/models/triton/densenet_onnx/config.pbtxt
/models/triton/densenet_onnx/1/model.onnx
```

### Pod Requirements

Triton writes nothing to the Snapshot control volume. The source and restore
Pods must still mount it at `/snapshot-control`. Snapshot keeps its own files
there, for example the restore proxy.

The Deployments of the recipe already mount the volume, and a `SnapshotJob`
adds it to its source Pod. If you write your own manifest, see
[Pod Requirements](../../reference/workload-contract.md#pod-requirements).

## Choose the Model

The recipe already selects its model, in
[`capture/densenet-onnx.yaml`](../triton/capture/densenet-onnx.yaml). The
`model-cache` init container takes three arguments after its download script.
They are the model URL, the model directory in the model repository, and the
`config.pbtxt` content:

```yaml
initContainers:
  - name: model-cache
    args:
      - <download script>
      - https://huggingface.co/onnxmodelzoo/densenet-7/resolve/<revision>/densenet-7.onnx
      - /models/triton/densenet_onnx
      - |
        model_warmup [
          <one request of zeros for the model input>
        ]
```

Triton fills in the rest of the model configuration from the ONNX file. To
serve a different ONNX model, change the three arguments in a copy of the
manifest.

### Eight-GPU Recipes

The eight-GPU recipe serves the same model. The `config.pbtxt` file sets no
`instance_group`, so Triton loads one instance of the model on each GPU of the
Pod. The recipe has no parallelism setting. For other GPUs, change only the
`nodeSelector`.

In the source Deployment, the multi-GPU launcher of Snapshot starts
`tritonserver`. A `SnapshotJob` adds the launcher itself. See
[Multi-GPU Workloads](../../reference/workload-contract.md#multi-gpu-workloads).

## Deploy the Source Pod

This section is for a checkpoint with a `PodSnapshot`. It deploys the source Pod
that the `PodSnapshot` checkpoints. At the end, you have a running pod that is
ready to checkpoint. You need its name for the `PodSnapshot` that you create in
[Checkpoint a Pod](../checkpoint.md).

If you checkpoint with a `SnapshotJob`, skip this section. The job creates the
source replica itself. Continue with
[Checkpoint, Option 2](../checkpoint.md#option-2---snapshotjob-checkpoint-a-throwaway-pod).

1. Apply the source manifest of your recipe. The commands on this page are for
   the one-GPU recipe. For the eight-GPU recipe, use its manifest and its source
   name (`$SOURCE_NAME`, from [Set the Names](../README.md#set-the-names)).

   ```bash
   kubectl apply \
     --namespace "$WORKLOAD_NAMESPACE" \
     --filename triton/capture/densenet-onnx.yaml
   ```

   **Eight-GPU recipe.** First set the agent image in the manifest, as
   [Eight-GPU Recipes](../README.md#eight-gpu-recipes) describes: replace
   `${SNAPSHOT_AGENT_IMAGE}` in the `snapshot-cuda-install` init container. Then
   apply that manifest instead of the one above:

   ```bash
   kubectl apply \
     --namespace "$WORKLOAD_NAMESPACE" \
     --filename triton/capture/densenet-onnx-8-gpu.yaml
   ```

2. Wait until Triton loads the model and is safe to checkpoint. The readiness
   probe succeeds when Triton answers `/v2/health/ready`:

   ```bash
   kubectl rollout status \
     --namespace "$WORKLOAD_NAMESPACE" \
     deployment/triton-densenet-onnx-source \
     --timeout=30m
   ```

3. List the generated pod. Use its name in the `PodSnapshot` that you create in
   [Checkpoint a Pod](../checkpoint.md):

   ```bash
   kubectl get pods \
     --namespace "$WORKLOAD_NAMESPACE" \
     --selector app=triton-densenet-onnx-source
   ```

## Next Steps

- [Checkpoint a Pod](../checkpoint.md) - Create a snapshot of the source replica
- [Restore a Pod](../restore.md) - Start a new pod from the snapshot
