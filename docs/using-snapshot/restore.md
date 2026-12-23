# Restore a Pod

Restoring starts a new replica from a snapshot instead of cold-starting it. The
restored pods carry the `nvidia.com/restore-from` annotation, which names the
`PodSnapshot` to restore from. During pod startup, the node agent restores the
checkpointed state into the container.

## Before You Start

- You need a Ready `PodSnapshot`, which [Checkpoint a Pod](checkpoint.md) produces
  with either method. Check that it exists:

  ```bash
  kubectl get podsnapshot --namespace "$WORKLOAD_NAMESPACE"
  ```

- Run the commands from [Choose Your Recipe](README.md#choose-your-recipe) in the
  same terminal. The commands on this page use the values they set.

- If you checkpointed with a `PodSnapshot`, the source Deployment still holds its
  GPUs. On a cluster with no other free GPUs, such as a cluster with one GPU, or
  one eight-GPU node for an eight-GPU recipe, the restored pod stays `Pending`.
  Delete the source Deployment first:

  ```bash
  kubectl delete deployment \
    --namespace "$WORKLOAD_NAMESPACE" \
    "$SOURCE_NAME"
  ```

## How the Restore Works

Snapshot replaces the container's command with its restore proxy, as the
[Restore Pod Contract](../reference/restore-pod-contract.md) describes, so the
application does not start from scratch. The proxy waits for the restore, then
follows the restored process. The container ends when the restored process does.

If the workload deleted files from the container image before the checkpoint,
the node agent uses `deleted-files.json` to remove them from the destination
container. The agent skips paths that match `config.overlay.exclusions` when
it records deletions. It does not delete files on mounted volumes.

If the workload removes an image directory and recreates it at the same path,
the original files can reappear after restore. OverlayFS can hide those files
with a single directory marker instead of recording individual deletions.
Snapshot does not replay that marker.

The restored pod also becomes Ready differently from the source pod. The source pod
is Ready when the workload writes the `ready-for-snapshot` file. The restored pod is
Ready when the framework writes its post-restore file, such as `vllm-restore-ready`
for vLLM. Each framework page lists its own under After the Restore:
[vLLM](supported-frameworks/vllm.md#after-the-restore),
[vLLM with ModelExpress](supported-frameworks/vllm-modelexpress.md#after-the-restore),
[SGLang](supported-frameworks/sglang.md#after-the-restore),
[TensorRT-LLM](supported-frameworks/tensorrt-llm.md#after-the-restore), and
[Triton](supported-frameworks/triton.md#after-the-restore). Triton writes no
file. Its restored pod is Ready when the restore is complete and its readiness
endpoint answers.

## Choose the Restore Profile

A restore profile is a Deployment manifest that creates the restored pod. It keeps
the source pod's image, resources, node selection, volumes and security settings. It
leaves out what only the source pod needs: the init containers (the model download
and, for eight GPUs, the copy of Snapshot's multi-GPU libraries), the container
arguments and engine settings, and the multi-GPU launcher and annotation.

Each framework ships its profiles under `restore/`, one for each GPU count of
its recipes. Your recipe already chose one: `$RESTORE_MANIFEST`, set in
[Set the Names](README.md#set-the-names) from your `FRAMEWORK` and `GPUS`. The table
lists all of them:

| Framework | 1 GPU | 8 GPUs |
|-----------|-------|--------|
| vLLM | [1-gpu.yaml](vllm/restore/1-gpu.yaml) | [8-gpu.yaml](vllm/restore/8-gpu.yaml) |
| vLLM with ModelExpress | [1-gpu.yaml](vllm-modelexpress/restore/1-gpu.yaml) | [8-gpu.yaml](vllm-modelexpress/restore/8-gpu.yaml) |
| SGLang | [1-gpu.yaml](sglang/restore/1-gpu.yaml) | [8-gpu.yaml](sglang/restore/8-gpu.yaml) |
| TensorRT-LLM | [1-gpu.yaml](tensorrt-llm/restore/1-gpu.yaml) | [8-gpu.yaml](tensorrt-llm/restore/8-gpu.yaml) |
| Triton | [1-gpu.yaml](triton/restore/1-gpu.yaml) | [8-gpu.yaml](triton/restore/8-gpu.yaml) |

A profile works for every model of its framework and GPU count, because the
model configuration comes from the snapshot. It also works after either
checkpoint method, `PodSnapshot` or `SnapshotJob`. Keep the container `image` the
same as the source's.

## Set the Snapshot to Restore From

Every profile carries the annotation `nvidia.com/restore-from: ${SNAPSHOT_NAME}`,
a placeholder for the `PodSnapshot` to restore from.

Open your profile (`$RESTORE_MANIFEST`) and replace `${SNAPSHOT_NAME}` with your
recipe's snapshot name, then save the file. `echo "$SNAPSHOT_NAME"` prints it, for
example `vllm-qwen3-0-6b-snapshot`.

`$SNAPSHOT_NAME` is the name of the `PodSnapshot` you made when you checkpointed,
whichever method you used:

- **`SnapshotJob`:** the `PodSnapshot` has the same name as the job
- **`PodSnapshot`:** it is the name you gave it in
  [Checkpoint, Option 1](checkpoint.md#option-1---podsnapshot-checkpoint-a-running-pod)

### Nodes Without the Restore Proxy

On nodes without NRI v0.10 or newer, there is no restore proxy. Before applying the
profile, edit it:

- Change the container's command to `["sleep", "infinity"]`
- Remove its `args`
- Add a liveness probe on the framework's API

For details, see the
[Restore Pod Contract](../reference/restore-pod-contract.md#nodes-without-the-restore-proxy).

## Restore

1. Apply the profile you edited:

   ```bash
   kubectl apply \
     --namespace "$WORKLOAD_NAMESPACE" \
     --filename "$RESTORE_MANIFEST"
   ```

2. Wait for the rollout to finish:

   ```bash
   kubectl rollout status \
     --namespace "$WORKLOAD_NAMESPACE" \
     deployment/"$RESTORED_NAME" \
     --timeout="$WAIT"
   ```

## Verify the Restored Pod

The node agent adds a `nvidia.com/Restored` condition to the pod once the restore
completes. Watch it, along with pod readiness, to confirm:

```bash
kubectl get pods --namespace "$WORKLOAD_NAMESPACE" \
  --selector app="$RESTORED_NAME" \
  --output jsonpath='{.items[0].status.conditions[?(@.type=="nvidia.com/Restored")].status}'
```

It prints `True`. If the restore does not complete, see
[Troubleshoot Restores](../troubleshooting/restores.md).

## Restore More Replicas

Every pod of the restored Deployment restores from the same snapshot. To start
more replicas, scale the Deployment. Each new replica needs as many free GPUs
as your recipe uses.

1. Scale the Deployment to two replicas:

   ```bash
   kubectl scale deployment "$RESTORED_NAME" \
     --namespace "$WORKLOAD_NAMESPACE" \
     --replicas=2
   ```

2. Wait for the rollout to finish:

   ```bash
   kubectl rollout status \
     --namespace "$WORKLOAD_NAMESPACE" \
     deployment/"$RESTORED_NAME" \
     --timeout="$WAIT"
   ```

3. Check the `nvidia.com/Restored` condition of each pod:

   ```bash
   kubectl get pods --namespace "$WORKLOAD_NAMESPACE" \
     --selector app="$RESTORED_NAME" \
     --output jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.conditions[?(@.type=="nvidia.com/Restored")].status}{"\n"}{end}'
   ```

   Each line ends with `True`.

With the vLLM with ModelExpress recipe, a new replica copies the weights from a
running replica. To check it, see
[Confirm the RDMA Transfer](supported-frameworks/vllm-modelexpress.md#confirm-the-rdma-transfer).

## Restoring Again

The supported frameworks use a Deployment, which restarts containers. If the
restored process exits, its container starts again and is restored again from
the same snapshot, in the same pod. See
[Restoring Again](../reference/restore-pod-contract.md#restoring-again).

## Generate Restore Pods Programmatically

In practice, higher-level systems create these restored Deployments rather than
applying them by hand. To generate restore pods from a controller, operator or
serving platform, implement the
[Restore Pod Contract](../reference/restore-pod-contract.md). It specifies the
required annotations, control volume and `SNAPSHOT_CONTROL_DIR`, plus the optional
startup gate and seccomp profile a restored pod may carry.

To deploy model revisions through Argo CD, follow
[Deploy Model Revisions With Argo CD](../operate/argocd.md).
