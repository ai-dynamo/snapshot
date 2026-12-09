# Prepare an SGLang Workload

This guide makes an SGLang workload snapshot-ready by running SGLang's own
server with its checkpoint support turned on, implementing Snapshot's [workload
contract](../../reference/workload-contract.md).

The example runs an SGLang image that includes SGLang, CUDA, and
`torch_memory_saver`, unmodified. The capture manifests pin the exact upstream
image and start `sglang.launch_server`, which prepares SGLang for checkpoint
when it starts. A second container in the restore pod resumes SGLang after
restore. The Snapshot agent injects the restore tooling at runtime.

Before you start, complete [Before You Start](../README.md#before-you-start) and
[Choose Your Recipe](../README.md#choose-your-recipe). Run the commands from
`docs/using-snapshot`.

## How the Example Works

### Before the Checkpoint

The server loads the model selected in the capture manifest, runs one warmup
generation, and then `--checkpoint-prepare-on-startup` pauses generation and
releases the KV cache, as `POST /checkpoint/prepare` does, while keeping model
weights on the GPU. `GET /health` returns a 200 status only after both
operations succeed. The paused server runs no generation until it resumes.

The server enables SGLang's memory saver and keeps CPU weight backup off.
Weights are saved directly from GPU memory without a CPU backup copy.

The recipe uses `/health` as the signal that the server is safe to checkpoint.
It is the readiness probe of the source Deployment, and the
`checkpointReadinessProbe` of the `SnapshotJob`. A `SnapshotJob` without this
probe waits for a `ready-for-snapshot` file, which SGLang does not write. See
[Lifecycle Hooks](../../reference/workload-contract.md#lifecycle-hooks).

### After the Restore

After restore, Snapshot sends the `postRestore` POST to the `resume` container
of the restore pod. That container sends `POST /checkpoint/restore` with the
admin API key, and the server then allocates the KV cache again and continues
generation. `GET /ready` returns a 200 status only after the server resumes.
To check that the restore worked, see
[Verify the Restored Pod](../restore.md#verify-the-restored-pod).

### Image and Settings

The capture manifests run the tested SGLang nightly image unmodified, and read
the admin API key from the `sglang-admin-api-key` Secret created in
[Create the Admin API Key Secret](#create-the-admin-api-key-secret). SGLang
1.0.0 and earlier do not have the `/checkpoint` routes.
`SGLANG_ENABLE_HEALTH_ENDPOINT_GENERATION=false` lets `/health` answer while the
server is paused.

### Model Cache

An init container downloads the selected model into the persistent [Model
Cache](../README.md#model-cache). The source application then loads that cache
with `HF_HUB_OFFLINE=1` so the checkpointed process has no open Hugging Face
connections.

### Pod Requirements

The source and restore pods must use the same immutable image, mount the
Snapshot control volume at `/snapshot-control`, and mount the same model cache
at `/hf-cache`.

SGLang writes nothing to the control volume. Snapshot writes `restore-complete`
there, and the restore pod's startup probe reads it to know when the restore is
complete. The recipe manifests already mount it. If you write your own
manifest, see
[Pod Requirements](../../reference/workload-contract.md#pod-requirements).

## Create the Admin API Key Secret

Create the Secret that the capture and restore manifests read the admin API key
from. The command generates a random key:

```bash
kubectl create secret generic sglang-admin-api-key \
  --namespace "$WORKLOAD_NAMESPACE" \
  --from-literal=key="$(openssl rand -hex 32)"
```

`kubectl create secret` fails if the Secret already exists. All SGLang recipes
in the namespace use the same Secret. Keep the same key in it from the
checkpoint to the restore, because the restored server keeps the key that it
read when it started.

## Choose the Model

The recipes already select their model, for example in
[`capture/qwen3-0.6b.yaml`](../sglang/capture/qwen3-0.6b.yaml). The init container
downloads it into the [Model Cache](../README.md#model-cache), and the main
container's `--model-path` argument loads it:

```yaml
initContainers:
  - name: model-cache
    args:
      - <download script>
      - Qwen/Qwen3-0.6B
containers:
  - name: main
    args:
      - --model-path
      - Qwen/Qwen3-0.6B
```

### Run Another Model

To run another model, change the model name in both places in a copy of the
manifest: the `model-cache` init container, which downloads the model, and the
`main` container's `--model-path` argument. The main container runs offline from the
model cache, so it can only load a model the init container has downloaded.

### Engine Sizing

The example configures a context length of 10240 tokens for a 24 GiB NVIDIA A10
GPU. Reduce `--context-length` for a smaller GPU or increase it only after
validating the resulting memory use. The KV cache page size is set through
`--page-size` (`16`).

### Engine Arguments

`sglang.launch_server` gets its arguments from `args` in the `main` container.
To add other `sglang.launch_server` arguments, such as `--trust-remote-code`,
add them to `args` in a copy of the manifest. Keep `--enable-memory-saver` and
`--checkpoint-prepare-on-startup`. Other runtime settings are supplied through
SGLang's
[environment variables](https://docs.sglang.ai/references/environment_variables.html)
set in the Deployment's Pod template.

### Eight-GPU Recipes

The arguments set `--tp-size` and `--ep-size` to the GPU count. Set `--dp-size`
in the same list for other layouts. Both places pin a `revision` of the model.

## Deploy the Source Pod

This section is for checkpointing with a `PodSnapshot`. It deploys the source pod
that the `PodSnapshot` checkpoints. When you finish, you have a running pod that is
ready to checkpoint. You need its name for the `PodSnapshot` that you create in
[Checkpoint a Pod](../checkpoint.md).

If you checkpoint with a `SnapshotJob`, skip this section: the job creates the
source replica itself. Continue with
[Checkpoint, Option 2](../checkpoint.md#option-2---snapshotjob-checkpoint-a-throwaway-pod).

1. Apply the source manifest of your recipe. The commands on this page are for
   the SGLang Qwen3 0.6B recipe. For another recipe, use its manifest and its
   source name (`$SOURCE_NAME`, from [Set the Names](../README.md#set-the-names)).

   ```bash
   kubectl apply \
     --namespace "$WORKLOAD_NAMESPACE" \
     --filename sglang/capture/qwen3-0.6b.yaml
   ```

   The init container reuses cached model files and downloads missing files. The
   main container then starts SGLang from the offline cache.

   **Eight-GPU recipes.** First set the agent image in the manifest, as
   [Eight-GPU Recipes](../README.md#eight-gpu-recipes) describes: replace
   `${SNAPSHOT_AGENT_IMAGE}` in the `snapshot-cuda-install` init container. Then
   apply that manifest instead of the one above. For example, GLM 5.3:

   ```bash
   kubectl apply \
     --namespace "$WORKLOAD_NAMESPACE" \
     --filename sglang/capture/glm-5.3.yaml
   ```

2. Wait until the SGLang replica finishes initialization and becomes safe to
   checkpoint. The readiness probe succeeds after the server is prepared and
   answers `/health`. Allow `--timeout=60m` for an eight-GPU recipe, because
   its first run downloads the model:

   ```bash
   kubectl rollout status \
     --namespace "$WORKLOAD_NAMESPACE" \
     deployment/sglang-qwen3-0-6b-source \
     --timeout=30m
   ```

3. List the generated pod. Use its name in the `PodSnapshot` that you create in
   [Checkpoint a Pod](../checkpoint.md):

   ```bash
   kubectl get pods \
     --namespace "$WORKLOAD_NAMESPACE" \
     --selector app=sglang-qwen3-0-6b-source
   ```

4. In that `PodSnapshot`, add the `postRestore` hook of the `main` container,
   so that Snapshot tells the restored server to resume. The SGLang
   `SnapshotJob` manifests already have it:

   ```yaml
   spec:
     containers:
       - name: main
         lifecycle:
           postRestore:
             httpPost:
               path: /resume
               port: 8001
             timeoutSeconds: 30
   ```

## Next Steps

- [Checkpoint a Pod](../checkpoint.md) - Create a snapshot of the source replica
- [Restore a Pod](../restore.md) - Start a new pod from the snapshot
