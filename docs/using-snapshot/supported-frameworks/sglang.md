# Prepare an SGLang Workload

This guide makes an SGLang workload snapshot-ready. You do not change the image
or add an entrypoint program. SGLang runs its own server,
`sglang.launch_server`, from an SGLang image. The server prepares itself for
the checkpoint when it starts. In the restore Pod, a second container tells the
restored server to resume.

Before you start, complete [Before You Start](../README.md#before-you-start) and
[Choose Your Recipe](../README.md#choose-your-recipe). Run the commands from
`docs/using-snapshot`.

## How the Example Works

### Before the Checkpoint

The server loads the model and runs one warmup generation. Then
`--checkpoint-prepare-on-startup` makes it pause generation and release the KV
cache, as `POST /checkpoint/prepare` does. Model weights stay in GPU memory.
The server does not run requests until it resumes.

`GET /health` returns a 200 status only after the server is prepared. The
recipe uses this endpoint as the signal that the server is safe to checkpoint.
It is the readiness probe of the source Deployment, and the
`checkpointReadinessProbe` of the `SnapshotJob`. A `SnapshotJob` without this
probe waits for a `ready-for-snapshot` file, which SGLang does not write. See
[Lifecycle Hooks](../../reference/workload-contract.md#lifecycle-hooks).

By default, `/health` sends a one-token generation, which a paused server does
not run. The manifests set `SGLANG_ENABLE_HEALTH_ENDPOINT_GENERATION=false`, so
`/health` answers without a generation.

### After the Restore

In the restore container, Snapshot runs its restore proxy in place of the
SGLang command. Snapshot then restores the checkpointed server. The server is
still paused, and it has no KV cache.

The restore Pod has a second container, `resume`. It waits for the
`restore-complete` file, which Snapshot writes when the restore is complete.
Then it sends `POST /checkpoint/restore`, and SGLang allocates the KV cache
again and continues generation. `resume` sends the request again until it gets
a 200 status, and then stays idle. If SGLang reports that the restore failed,
`resume` exits with an error. The recipe sets no `postRestore` hook: SGLang
requires the admin API key on this request, and the hook sends no credentials.

The readiness probe of the restore container, on `GET /ready`, starts after
`restore-complete` exists. `/ready` returns a 200 status only after the server
resumes. As a result, the Pod is Ready when the server is restored and serves
requests. To make sure that the restore worked, see
[Verify the Restored Pod](../restore.md#verify-the-restored-pod).

### Image and Settings

The manifests run the SGLang nightly development image
`lmsysorg/sglang:nightly-dev-20261209-3517ced1` without changes, and pin it by
digest. SGLang 1.0.0 and earlier do not have the `/checkpoint` routes.

The server uses these settings:

- `--enable-memory-saver` lets the server release the KV cache.
- `--checkpoint-prepare-on-startup` prepares the server for the checkpoint
  after warmup.
- `SGLANG_ADMIN_API_KEY` is the admin API key, from the `sglang-admin-api-key`
  Secret. `--checkpoint-prepare-on-startup` requires it, and the `/checkpoint`
  routes accept only requests that send it.
- `SGLANG_ENABLE_HEALTH_ENDPOINT_GENERATION=false` lets `/health` answer while
  the server is paused.
- `--host 0.0.0.0` makes the server answer on the Pod IP, where the probes send
  their requests.

The restored server keeps the admin API key that it read when it started. The
`resume` container reads the key from the same Secret. Do not change the Secret
between the checkpoint and the restore.

### Model Cache

An init container downloads the selected model into the persistent [Model
Cache](../README.md#model-cache). The server then loads that cache with
`HF_HUB_OFFLINE=1` so the checkpointed process has no open Hugging Face
connections.

### Pod Requirements

The source and restore pods must use the same immutable image, mount the
Snapshot control volume at `/snapshot-control`, and mount the same model cache
at `/hf-cache`.

SGLang writes nothing to the control volume. Snapshot keeps its own files
there, for example the restore proxy and `restore-complete`. The `resume`
container reads `restore-complete` from it. The recipe manifests already mount
it, and a `SnapshotJob` adds it to its source Pod. If you write your own
manifest, see
[Pod Requirements](../../reference/workload-contract.md#pod-requirements).

## Create the Admin API Key Secret

Create the Secret that the source and restore pods read the admin API key from.
The command generates a random key:

```bash
kubectl create secret generic sglang-admin-api-key \
  --namespace "$WORKLOAD_NAMESPACE" \
  --from-literal=key="$(openssl rand -hex 32)"
```

All SGLang recipes in the namespace use this Secret.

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
validating the resulting memory use. `--page-size` sets the KV cache page size
(`16`).

### Engine Arguments

The `main` container's `args` are `sglang.launch_server` arguments. Add other
server arguments, such as `--trust-remote-code`, to the same list. Keep
`--enable-memory-saver` and `--checkpoint-prepare-on-startup`. For other
runtime settings, set SGLang's
[environment variables](https://docs.sglang.ai/references/environment_variables.html)
in the Pod template.

### Eight-GPU Recipes

The arguments set `--tp-size` and `--ep-size` to the GPU count. Set `--dp-size`
for other layouts. Both places pin a revision of the model: the init container's
last argument and `--revision`.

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

2. Wait until the SGLang server finishes initialization and becomes safe to
   checkpoint. The readiness probe succeeds when the server answers `/health`
   after it is prepared. Allow `--timeout=60m` for an eight-GPU recipe, because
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

## Next Steps

- [Checkpoint a Pod](../checkpoint.md) - Create a snapshot of the source replica
- [Restore a Pod](../restore.md) - Start a new pod from the snapshot
