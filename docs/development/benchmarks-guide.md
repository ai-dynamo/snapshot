# Reproducing the Benchmarks

Run cold-start, checkpoint and restore measurements for vLLM, SGLang or TensorRT-LLM
with the tool in [`benchmarks/`](../../benchmarks). Each run uses one node, takes
a snapshot and restores it three times by default. Set `--restore-count` to change
the count. The runner uses the engine guide workloads
and saves JSON results and logs. Use the `report` command to build the tables.
See the [published results](../overview/performance.md).

## Prerequisites

- Python 3.12 or newer, `uv` and `kubectl`.
- An installed Snapshot operator, node agent and PageBroker.
- A node with enough free GPUs and host memory for the selected model.
- Permission to clear that node's page cache and create a privileged root init
  container. The init container must be able to write `/proc/sys/vm/drop_caches`.
  Namespace admission policies must allow this container; baseline and restricted
  Pod Security Admission policies reject it unless an exemption applies.
  Clearing the cache affects all workloads on the node. Use `--no-drop-page-cache`
  to skip cache clearing.
- An engine image that supports the selected guide application's APIs.
- A populated model PVC, mounted read-only at `/hf-cache`.
- For `run` and `sweep`, a writable work PVC for compiler caches.
- For `run` and `sweep`, a filesystem snapshot volume, passed with `--pvc-name`.
  Artifact inventory does not support bound or remote stores. For `compare`, see
  [Choosing the Storage](#choosing-the-storage).
- The NVIDIA runtime class, `/dev/net/tun` and the node's
  `profiles/block-iouring.json` seccomp profile, as required by the guide templates.

The agent must log checkpoint and restore timing summaries and the external restore
start marker. The run fails if these records are missing.

> [!NOTE]
> The runner does not install infrastructure, change node reservations or stop
> other users' workloads.

## Reference Setup

The [published setup](../overview/performance.md#benchmarking-setup) used B200 GPUs and driver
615.71.09. It used Snapshot v0.2.0-rc.2, vLLM 0.31.0, SGLang 0.5.21 and TensorRT-LLM
1.3.0rc24. Set `--image` to the image you want to measure. The guide's default image can
differ. The runner records the image and reads its installed engine version.

The VAST client used these NFS mount options:

| Option | Value | Purpose |
| --- | --- | --- |
| `vers`, `proto` | `3`, `tcp` | NFSv3 over TCP |
| `rsize`, `wsize` | `1048576` | Read/write requests up to 1 MiB |
| `nconnect` | `32` | Up to 32 transport connections |
| `spread_reads` | enabled | Spread reads across connections |
| `remoteports` | four storage addresses | Use multiple server addresses |
| `nosharecache`, `nosharetransport` | enabled | Separate cache and transports for this mount |

These mount options require a compatible VAST client. The runner uses existing mounts;
it does not set their options.

> [!NOTE]
> Check the actual `/proc/mounts` records saved in `startup.log`. A PV declaration
> alone does not prove the client uses the requested mount options.

## Quick Start

Run these commands from the repository root.

### 1. Set the Cluster and Workload Values

```bash
export BENCHMARK_CONTEXT=<context>
export WORKLOAD_NAMESPACE=<workload-namespace>
export SNAPSHOT_NAMESPACE=<snapshot-namespace>
export SNAPSHOT_RELEASE=<helm-release>
export CHECKPOINT_PVC=<checkpoint-pvc>
export MODEL_PVC=<model-pvc>
export WORK_PVC=<work-pvc>
export BENCHMARK_NODE=<node>
export ENGINE_IMAGE=<engine-image>
```

### 2. Check the Installation

```bash
uv run --project benchmarks python -m snapshot_benchmarks metadata \
  --context "$BENCHMARK_CONTEXT" --namespace "$WORKLOAD_NAMESPACE" \
  --snapshot-namespace "$SNAPSHOT_NAMESPACE" --release "$SNAPSHOT_RELEASE" \
  --pvc-name "$CHECKPOINT_PVC"
```

### 3. Check the Workload Manifest

This dry run writes manifests without making Kubernetes calls.

```bash
uv run --project benchmarks python -m snapshot_benchmarks run \
  --context "$BENCHMARK_CONTEXT" --namespace "$WORKLOAD_NAMESPACE" \
  --snapshot-namespace "$SNAPSHOT_NAMESPACE" --release "$SNAPSHOT_RELEASE" \
  --pvc-name "$CHECKPOINT_PVC" --node "$BENCHMARK_NODE" \
  --model-pvc "$MODEL_PVC" --work-pvc "$WORK_PVC" \
  --engine vllm --model /hf-cache/Qwen3-0.6B --model-label Qwen3-0.6B \
  --image "$ENGINE_IMAGE" --tp 1 --dry-run
```

### 4. Run the Benchmark

Repeat step 3 without `--dry-run`. Use `--engine sglang` or `--engine trtllm`
with a compatible image for those engines. Run each topology separately.

SGLang benchmarks enable `weight_loader_prefetch_checkpoints` by default, as in the
published results. SGLang 0.5.21 uses four prefetch threads by default. To measure loading
without prefetch, pass `--engine-args '{"weight_loader_prefetch_checkpoints":false}'`.
The source pod records the engine arguments.

### 5. Generate a Report

Each run writes to `benchmarks/results/<date>-<git-sha>-<id>/`. JSON files at
the top level contain results. First-response runs also retain partial results
there. Subdirectories contain manifests, admitted pods, logs, timing records,
inference responses, and failure details.

Restore values show mean ± sample standard deviation across the recorded
attempts. Speedup uses the mean restore time:

```bash
uv run --project benchmarks python -m snapshot_benchmarks report \
  --results-dir benchmarks/results/<invocation> --out tables.md
```

## Comparing Cold Start With Restore

The `compare` command starts one vLLM replica two ways and names the faster
one. It runs a real cold start with the stock `vllm serve` command. It then
restores the same model from a snapshot. Use it to decide whether Snapshot
helps your model on your cluster.

`compare` needs vLLM 0.35.0 or later. It uses the checkpoint routes of the
engine. It runs the stock `vllm serve` command, with no `app.py`.

The command does these steps:

1. It chooses a source node and a measured node. To choose them yourself, pass
   `--node` for the source node and `--restore-node` for the measured node.
2. It starts the cold-start Pod on the measured node. This Pod runs the
   command that you run without Snapshot.
3. It starts a source Pod, creates a `PodSnapshot`, and waits until it is
   `Ready`.
4. It restores a Pod from the snapshot on the measured node.
5. It prints the faster option and the reason.

Before each measured start, a short Pod on the measured node pulls the engine
image and clears the node page cache. This needs the same permissions as
`run`. `--no-drop-page-cache` skips the cache step.

The clock starts when the tool first sees the Pod scheduled. It stops at the
first correct answer. An answer is correct when the reply to a fixed prompt
contains the expected text. The tool polls about four times a second through a
port-forward, so the stop time can be late by one poll. The clock includes
container start. Restore times from `compare` are therefore higher than the
restore times from `run` and the
[published results](../overview/performance.md).

Each count is 1 by default. To measure more starts, set `--cold-start-count`
and `--restore-count`. The report shows the mean and the sample standard
deviation when a count is greater than 1.

These options change what `compare` measures and keeps:

| Option | Meaning |
| --- | --- |
| `--options` | Comma-separated starts to measure. The default is `cold-start,restore`. For the other options, see [Comparing Restores With ModelExpress](#comparing-restores-with-modelexpress). The tool sets the order. With one option, the report names no faster option. |
| `--toleration` | Adds `key=value:effect` to every Pod. Repeat it for more tolerations. Use it when the GPU nodes have a taint. |
| `--runtime-class-name` | Sets the RuntimeClass of the server Pods. The default is `nvidia`. Use an empty string when the cluster has no such class. |
| `--keep` | Skips the final cleanup. The snapshot, its content, the ConfigMap, and a failed Pod stay. A running replica that others copy weights from also stays and keeps its GPUs. The tool still deletes each measured Pod after its attempt. |
| `--timeout` | Seconds to wait for each stage. It does not limit the whole run. The default is 1800. |

### Choosing the Storage

The result depends on your storage. A cold start reads the model weights. A
restore reads the snapshot. Measure with the storage that you plan to use:

- **Model weights:** put the model on a PVC and pass it with `--model-pvc`. The
  PVC can use any storage class that the source node and the measured node can
  mount at the same time. `compare` cannot load weights directly from S3.
- **Snapshot:** without a flag, the snapshot goes to the default store of your
  Snapshot installation. To use another PVC or an S3 bucket,
  [create a `SnapshotStore`](../operate/configure-storage.md#create-a-store) and
  pass its name with `--snapshot-store`. The store must be `Ready`. First, turn
  on two Helm values that are off by default; see
  [Enable Artifact Addressing](../operate/configure-storage.md#enable-artifact-addressing).

To compare two storage systems, run `compare` one time with each. The report
shows the storage of the weights and of the snapshot. For S3, it does not show
the snapshot size, because the tool cannot list the files.

`compare` clears the page cache of the node. It does not clear a cache in the
storage server, so a second read of the same files can be faster.

### Running the Comparison

To write the manifests without Kubernetes calls, add `--dry-run`:

```bash
uv run --project benchmarks python -m snapshot_benchmarks compare \
  --context "$BENCHMARK_CONTEXT" --namespace "$WORKLOAD_NAMESPACE" \
  --snapshot-namespace "$SNAPSHOT_NAMESPACE" --release "$SNAPSHOT_RELEASE" \
  --model-pvc "$MODEL_PVC" \
  --engine vllm --model /hf-cache/Qwen3-0.6B --model-label Qwen3-0.6B \
  --image "$ENGINE_IMAGE" --tp 1 --dry-run
```

Run the same command without `--dry-run` to measure. The `report` command
reads the result file and shows the comparison table, the checkpoint time, the
storage, the nodes, the recommendation, and any warnings.

### Comparing Restores With ModelExpress

A snapshot can leave out the model weights. A restored replica then loads them
through [ModelExpress](https://github.com/ai-dynamo/modelexpress): from a
running replica, or from the model files. These options measure that:

| Option | What starts | Weights come from |
| --- | --- | --- |
| `restore-weights-from-files` | A restore of a snapshot without weights, as the first replica | The model volume |
| `cold-start-weights-from-replica` | A cold start next to a running replica | The running replica |
| `restore-weights-from-replica` | A restore of a snapshot without weights, next to a running replica | The running replica |

Before you use them:

1. Install the ModelExpress server and build the engine image with the
   ModelExpress client, as
   [Prepare a vLLM Workload with ModelExpress](../using-snapshot/supported-frameworks/vllm-modelexpress.md)
   describes. Pass that image with `--image`.
2. If the server has another address than `modelexpress.modelexpress:8001`,
   pass it with `--modelexpress-server`.
3. Pass the name of your cluster's RDMA resource with `--rdma-resource`, for
   example `rdma/shared_ib`. Without it, the copy can use a slower network, and
   the result does not show what ModelExpress can do.

```bash
uv run --project benchmarks python -m snapshot_benchmarks compare \
  --context "$BENCHMARK_CONTEXT" --namespace "$WORKLOAD_NAMESPACE" \
  --snapshot-namespace "$SNAPSHOT_NAMESPACE" --release "$SNAPSHOT_RELEASE" \
  --model-pvc "$MODEL_PVC" \
  --engine vllm --model /hf-cache/Qwen3-0.6B --model-label Qwen3-0.6B \
  --image "$VLLM_MODELEXPRESS_IMAGE" --rdma-resource rdma/shared_ib \
  --options cold-start,restore,restore-weights-from-files,restore-weights-from-replica
```

On a cluster without RDMA, the copy after a restore can fail to connect. To use
only TCP, set these variables in the `env` of the model in your `--models` file,
and select the model with `--model-label`:

```yaml
env:
  UCX_TLS: tcp,cuda_copy
  NIXL_UCX_TLS: tcp,cuda_copy
```

The options that copy from a replica need two GPU nodes. The running replica
stays on the source node, and the measured Pods run on the measured node.
`--cold-start-count` and `--restore-count` apply to each option of their kind.

The result has two recommendations: one for the first replica, and one for a
replica that starts when another one runs. The report also shows the size, time
and rate of the copy. The tool reads them from the ModelExpress log. It fails
when the weights did not come from the place that the option names.

The snapshot without weights uses the `app.py` of the ModelExpress guide,
because the stock vLLM server has no option to leave out the weights. After a
restore, `app.py` looks for the restored state once a second and answers one
prompt before it opens its API. These times are part of the result.

ModelExpress keeps a record of a deleted replica for a while, and a new replica
can lose time on it. The tool deletes the records of its own replicas. For this,
the server must use the Kubernetes metadata backend, and your account must be
able to list and delete `modelmetadatas` objects in the namespace of the server.
If the tool cannot delete the records, the result has a warning.

## Workload Options

| Flag | Meaning |
| --- | --- |
| `--tp` | GPU count for tensor parallelism; for example, `--tp 2` uses two GPUs. |
| `--ep` | Expert parallelism within those GPUs; must divide TP. vLLM supports EP=1 or EP=TP here. |
| `--node` | Node for both source and restore pods. |
| `--engine-args` | JSON constructor arguments using the engine's Python API names. |
| `--restore-count` | Number of restores per checkpoint; positive integer, default 3. |
| `--first-response` | Add client-observed first-response samples for cold and restored workloads. Available for `run` and `sweep`. |
| `--repetitions` | Repeat the full `run` sequence sequentially; positive integer, default 1. |
| `--keep` | Retain resources for debugging after the run. |
| `--detailed-timing` | Enable engine-source patches and import tracing for the cold-start breakdown. Off by default. |
| `--no-drop-page-cache` | Skip node page-cache eviction and weight residency verification. |
| `--toleration` | Repeatable node toleration in `key=value:effect` form. |

Use the model and parallelism flags to set those values. The runner rejects conflicting
keys in `--engine-args`. For example, add these arguments for vLLM Qwen3-14B:

```bash
--tp 2 --engine-args '{"max_model_len":2048,"gpu_memory_utilization":0.85}'
```

Multi-GPU checkpoints use the guide's launcher installer and the agent image from the
selected node. Dry-run manifests keep the `${SNAPSHOT_AGENT_IMAGE}` placeholder. The
runner replaces it before it creates a pod. Before the checkpoint, the runner saves the
admitted command and checks for `cuinterpose-launch`. It also requires per-process
`gpu/<pid>/manifest.txt` files to confirm use of PageBroker CustomStorage.

Use `--model-label` to select an entry from `models.yaml`, or `sweep` to run
the list. Entries can set `tp`, `ep`, `engine_args` and `env`. Use the same
cluster, image and PVC flags with `sweep`, plus `--models FILE` for a custom
list. `--tp` and `--ep` override the list's values.

With `--first-response`, model `env` overrides support the settings below. Other
overrides fail before workload creation. Reports record effective values after
the harness applies its settings, so different runtime settings form separate
groups.

| Settings | Environment Variables |
| --- | --- |
| vLLM sizing | `VLLM_MAX_MODEL_LEN`, `VLLM_GPU_MEMORY_UTILIZATION` |
| SGLang sizing | `SGLANG_CONTEXT_LENGTH`, `SGLANG_PAGE_SIZE` |
| TensorRT-LLM sizing | `TRTLLM_MAX_NUM_TOKENS`, `TRTLLM_MAX_BATCH_SIZE`, `TRTLLM_FREE_GPU_MEMORY_FRACTION` |
| CPU threads | `OMP_NUM_THREADS`, `MKL_NUM_THREADS`, `OPENBLAS_NUM_THREADS`, `NUMEXPR_NUM_THREADS` |
| Offline FlashInfer artifacts | `FLASHINFER_NO_DOWNLOAD`, `FLASHINFER_CUBIN_DIR` |
| Instrumentation | `BENCHMARK_DETAILED_TIMING` (set by `--detailed-timing`) |

## Offline Runs

Copy the model files to the model PVC before the run. The runner mounts it read-only and
enables Hugging Face offline mode.

For a fully offline run, also prepare the kernel artifacts required by your image.
FlashInfer 0.6.16 uses `FLASHINFER_NO_DOWNLOAD=1` and `FLASHINFER_CUBIN_DIR`. Set these
in the model's `env` settings and keep prebuilt artifacts separate from the JIT cache.

## Measurements and Verification

Before each cold start, an unprivileged init container resolves and checks the model files.
A separate helper, using a digest-pinned official Python image, checks write access to
`/proc/sys/vm/drop_caches`, runs `sync`, then writes `1` to clear the node's page cache.
The helper runs as privileged root. This clears caches for the whole node and requires
permission to do so. Admission policies can reject the pod before the helper starts.
The init container also calls `POSIX_FADV_DONTNEED` on the selected model's weight
files and checks residency with `mincore`. The source starts only if all checked
weight pages are nonresident. Permission failures, unsupported weight layouts and
failed eviction stop the run. Cache preparation is outside the cold-start timer.

Weight sizes are measured from the cached model files, including when cache
clearing is disabled. The run saves `cache-control.json`, including file sizes
and page counts, with its results. `resident_pages_after_node_drop` is measured
after the node-wide drop and before per-file eviction. `resident_pages_after` is
measured after per-file eviction. This controls client page cache; it does not
clear storage-server caches. Restore Pods clear the node page cache only with
`--first-response` enabled. Use `--no-drop-page-cache` to skip this preparation.
The run records whether cache preparation was skipped.

See [Measurement Boundaries](../overview/performance.md#measurement-boundaries) for the timing
endpoints and stage definitions. Inference checks are outside the measured
cold-start and restore intervals.

Every restore must keep the source process token and answer three factual prompts. The
run fails if wake events are missing. Timing ends at wake/resume completion, before the
inference checks. Each run saves the restore totals, phase timings and inference results.

Each source uses fresh compiler-cache directories. The checkpoint includes TRT-LLM's
FlashInfer workspace in the container rootfs. FlashInfer can load extension files and
then delete them while they remain in use. Each restore needs its own copy of these
files. Sharing them through NFS can break repeated restores.

Total startup and restore timings are always collected. Use `--detailed-timing` to
collect the cold-start breakdown. This patches engine functions and traces imports.

Timing logs use a 2 GiB memory volume. The runner copies them to the local results
before the checkpoint. Trace transfer uses gzip to handle large multi-GPU logs. Restore pods
start with `sleep infinity` so a second engine does not start before checkpoint injection.

Before the checkpoint, the application pauses requests and asks the engine to release KV
memory. Weights remain on the GPU. SGLang requests KV-only release without a CPU
weight backup. TRT-LLM uses its KV sleep/wakeup RPC.

### First Successful Inference Response

To measure the first HTTP response, add `--first-response --repetitions 3` to
the `run` command. This measures the first complete, non-streaming response for
cold and restored workloads, rather than time to first token.

The cold listener uses `--timeout` as its response deadline. If no successful
response arrives, the cold workload fails before it signals checkpoint readiness.

Both paths use the same image, model, GPU allocation, engine arguments, prompt,
and request handler. Each generates a warm-up answer before the measured
request. The warm-up
prompt is `The capital city of Germany is`. The measured prompt is
`The capital city of France is`.

Use the following controls for comparable results.

- Disable prefix reuse with `--engine-args '{"enable_prefix_caching":false}'`
  for vLLM or `--engine-args '{"disable_radix_cache":true}'` for SGLang. The
  TensorRT-LLM guide disables block reuse.
- Keep page-cache eviction enabled. First-response mode clears the node page
  cache before every restore. Snapshots retain compiled state; cold starts use a
  fresh compilation cache.
- Preload the engine image on the selected node to match image-cache conditions.

The JSON records scheduling, container startup, application readiness, and first
response separately. Restore-side HTTP sampling starts after `RestoreSucceeded`.
HTTP durations use the client's monotonic clock inside the workload container
and exclude exec setup. Intervals using Kubernetes timestamps have second
precision and cross-clock uncertainty.

Reports include partial runs and count failed and timed-out samples. Medians
exclude failed or missing observations. Saved samples include HTTP attempts even
when a later metadata read fails. An exec failure before the final JSON marker
can prevent completed attempts from being saved.

Reports reject comparison ratios when runtime identities or cache controls are
missing or differ. Runs with different controls or instrumentation modes
(`--detailed-timing`) form separate groups. Records with an unknown
instrumentation mode cannot supply a ratio. Inspect the saved model inventory
and manifests before comparing results from different clusters.

## Interpreting Results

Compare your settings with the [reference setup](../overview/performance.md#benchmarking-setup).
Check the GPU, driver, engine image, model precision, parallelism, constructor
arguments, storage and cache conditions. Read the
[Limitations](../overview/performance.md#limitations).

## Reporting a Reproducibility Mismatch

To report unexpected results, include the command and expected and actual results.
Attach the run's JSON, manifests, `startup.log`, restore agent logs, timing files and
`metadata` output.
Include the Snapshot chart version, operator/agent images and engine image. Remove
credentials, private addresses and identifying volume or cluster names before sharing.

## Cleanup

The runner attempts to delete its pods, ConfigMap, PodSnapshot and PodSnapshotContent
after the run. Failed runs keep local evidence. If deletion fails, resources can remain;
the runner saves `cleanup-errors.json`, raises `CleanupError` and stops the sweep. Use `--keep` to keep resources for debugging. The runner
still removes earlier restore pods to free GPUs for the next attempt.

If the final cleanup of `compare` fails after the measurements finish, the tool keeps
the result file for `report`, prints the error and exits with code 1. `compare` does
not wait for Snapshot to delete the snapshot files.

Compiler caches stay on the work PVC under the run ID. Logs and results are saved
locally. The runner does not delete model files or PVCs.
