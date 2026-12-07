# Checkpoint a Pod

Checkpointing saves an initialized replica's state as a snapshot. When you finish,
you have a Ready `PodSnapshot` with a name. You use that name in
[Restore a Pod](restore.md) to start a new pod from the snapshot.

## Before You Start

- Run the commands from [Choose Your Recipe](README.md#choose-your-recipe) in the
  same terminal. The commands on this page use the values they set.
- Prepare the workload on the page for your framework
  ([vLLM](supported-frameworks/vllm.md), [SGLang](supported-frameworks/sglang.md),
  [TensorRT-LLM](supported-frameworks/tensorrt-llm.md), or
  [Triton](supported-frameworks/triton.md)). What you need from it depends on
  the method you choose.
- The examples on this page use the vLLM Qwen3 0.6B recipe. For another recipe,
  change the names to match yours: in the YAML, in the file name and in the
  commands.

## Choose a Method

| Method | Choose it when… | What it does | What you need |
|--------|-----------------|--------------|---------------|
| **`PodSnapshot`** | The running replica can be controlled and tracked | Checkpoints a replica you run yourself. You orchestrate it: bring the replica up, wait until it is ready, then trigger the checkpoint. | The source replica that the framework page deployed |
| **`SnapshotJob`** | The running pod cannot be tracked directly | Snapshot runs the whole flow: it creates the replica, checkpoints it and tears it down. The source is discarded, so every replica, including the first, comes up via [restore](restore.md). | The ConfigMap from the framework page, if it has one, and the [Model Cache](README.md#model-cache) |

## Option 1 - `PodSnapshot` (Checkpoint a Running Pod)

### What the Pod Needs

Point at the source replica that is already up and ready. Snapshot does not
create this pod, so the pod must already have what checkpointing needs: a
`/snapshot-control` volume where the workload signals Snapshot, the seccomp profile
that checkpointing requires, and a readiness gate that holds the pod until it is
safe to checkpoint. The source Deployment of every recipe already has all three.
See the [Workload Contract](../reference/workload-contract.md#pod-requirements) if
you use your own pod.

Eight-GPU recipes need nothing different here. Their source Deployment also carries
the multi-GPU annotation, init container and launcher that
[Multi-GPU Workloads](../reference/workload-contract.md#multi-gpu-workloads)
describes.

### Run the Checkpoint

1. Find the name of the source pod you deployed on the framework page
   ([Deploy the Source Pod](supported-frameworks/vllm.md#deploy-the-source-pod)):

   ```bash
   kubectl get pods \
     --namespace "$WORKLOAD_NAMESPACE" \
     --selector app="$SOURCE_NAME"
   ```

2. Save a `PodSnapshot` as `vllm-qwen3-0-6b-snapshot.yaml`. It names the source pod
   and the container to checkpoint. Replace `<pod-id>` with the suffix of the pod
   name from step 1:

   ```yaml
   apiVersion: nvidia.com/v1alpha1
   kind: PodSnapshot
   metadata:
     name: vllm-qwen3-0-6b-snapshot
   spec:
     source:
       podRef:
         name: vllm-qwen3-0-6b-source-<pod-id>
         containers:
           - main
   ```

   The `PodSnapshot` name matches `$SNAPSHOT_NAME`, the name a `SnapshotJob` uses
   for your recipe, so the restore step finds it whichever method you use.

3. Apply it and wait until the `PodSnapshot` is ready:

   ```bash
   kubectl apply \
     --namespace "$WORKLOAD_NAMESPACE" \
     --filename vllm-qwen3-0-6b-snapshot.yaml

   kubectl wait \
     --namespace "$WORKLOAD_NAMESPACE" \
     --for=condition=Ready podsnapshot/vllm-qwen3-0-6b-snapshot \
     --timeout=30m
   ```

The operator binds a cluster-scoped `PodSnapshotContent` and records the artifact.
The source replica is terminated once the checkpoint completes, so it does not keep
serving.

## Option 2 - `SnapshotJob` (Checkpoint a Throwaway Pod)

A `SnapshotJob` runs a replica from a pod template and checkpoints it once the
replica is ready. When the resulting `PodSnapshot` is ready, the job completes and
removes the source replica. There is no long-running replica to manage, which fits
pipeline use cases.

### What the Job Contains

- **You provide** the workload's own container spec, in `spec.podTemplate`: the
  image, command, resources and any volumes it mounts.
- **The controller adds** the rest before it creates the source pod: the
  `/snapshot-control` volume and mount, `SNAPSHOT_CONTROL_DIR`, the
  `ready-for-snapshot` readiness probe and the seccomp profile.

The framework recipes do not need `/dev/net/tun`. If the device is absent, CRIU can
log a nonfatal TUN capability-probe error. See
[TUN probe errors](../troubleshooting/agent.md#criu-reports-unable-to-create-tun).

Each recipe ships a ready-to-apply `SnapshotJob`. Its shape is:

```yaml
apiVersion: nvidia.com/v1alpha1
kind: SnapshotJob
metadata:
  name: vllm-qwen3-0-6b-snapshot
spec:
  podSnapshotTemplate:
    targetContainers:
      - main
  podTemplate:
    spec:
      containers:
        - name: main
          # The workload's own container spec: image, command, args,
          # resources, and the volumes it mounts, such as the app.py ConfigMap.
```

### Eight-GPU Recipes

The recipe's `SnapshotJob` carries the `nvidia.com/snapshot-multi-gpu: enabled`
annotation on `spec.podTemplate`, and the controller prepares the source pod for
multi-GPU checkpoints. If you write your own `SnapshotJob`, add the annotation the same
way:

```yaml
spec:
  podTemplate:
    metadata:
      annotations:
        nvidia.com/snapshot-multi-gpu: enabled
```

### Run the Checkpoint

1. Apply the `SnapshotJob` of your recipe:

   ```bash
   kubectl apply \
     --namespace "$WORKLOAD_NAMESPACE" \
     --filename "$SNAPSHOTJOB_MANIFEST"
   ```

2. Wait for it to complete:

   ```bash
   kubectl wait \
     --namespace "$WORKLOAD_NAMESPACE" \
     --for=condition=Completed snapshotjob/"$SNAPSHOT_NAME" \
     --timeout="$WAIT"
   ```

3. Read the name of the resulting `PodSnapshot` to restore from:

   ```bash
   kubectl get snapshotjob "$SNAPSHOT_NAME" \
     --namespace "$WORKLOAD_NAMESPACE" \
     --output jsonpath='{.status.podSnapshotName}'
   ```

The `PodSnapshot` has the same name as its `SnapshotJob`. On success, Snapshot
deletes the source replica. Every serving replica, including the first, starts
through [Restore a Pod](restore.md).

### Recover a Failed SnapshotJob

A failed `SnapshotJob` can leave its source Job and Pods running. The source
Job has the same name as the `SnapshotJob`. If it exists, inspect its status
and Pod logs with these commands.

```bash
kubectl --namespace "$WORKLOAD_NAMESPACE" get job "$SNAPSHOT_NAME" --output yaml
kubectl --namespace "$WORKLOAD_NAMESPACE" logs job/"$SNAPSHOT_NAME" --all-containers=true
```

Before cleanup, read the `SnapshotJob` identity with the following command.
Compare it with the Job YAML printed above.

```bash
kubectl --namespace "$WORKLOAD_NAMESPACE" get snapshotjob "$SNAPSHOT_NAME" --output yaml
```

Verify both ownership checks before deleting the Job:

- The Job's `metadata.ownerReferences` must contain a controlling reference
  (`controller: true`) whose `uid` matches the `SnapshotJob`'s `metadata.uid`.
- If the `SnapshotJob` records `status.sourceJobUID`, it must match the Job's
  `metadata.uid`.

If either check fails, leave the Job untouched. Matching names alone do not
prove ownership. If the Job is absent, skip Job deletion. Keep the failed
`SnapshotJob` for investigation and artifact cleanup. It does not recreate
its source Job after terminal failure.

Check `spec.nonTargetArtifacts.onFailure` before deleting an owned source Job:

- `Retain`, the default, preserves the attempt's non-target artifacts.
  Deleting the source Job does not delete these files.
- `Cleanup` lets the operator reclaim the attempt's non-target artifacts after
  all source containers stop. Keep the source Job and Pod records until
  reclamation completes. Deleting them first removes the operator's evidence
  of writer termination and leaves the attempt directory on the PVC.

These policies cover managed non-target output on the shared PVC. They do
not delete snapshot images or model-cache files.

After a failed dump with no retry, the agent tries to terminate the target
process. Non-target writers must also stop before reclamation. A source Job
has a time limit only when `spec.activeDeadlineSeconds` is set on the
`SnapshotJob`; the operator supplies no default. See
[After a Failed Checkpoint, Is the Workload Still Running?](../troubleshooting/checkpoints.md#after-a-failed-checkpoint-is-the-workload-still-running)
for source Pod events, including `SourcePodTerminationFailed`.

If containers remain running or suspended, ask the node administrator to stop
the original runtime containers. Use their IDs from the source Pod's
`status.containerStatuses` and `status.initContainerStatuses`. Keep the Job
and Pod objects. Confirm all source containers report termination before
waiting for reclamation. If a Job deadline or another action removes the Pod
records, use the manual cleanup procedure below after confirming the
original processes have stopped.

For `Cleanup`, preserve the Job and Pod records while checking reclamation.
Record the failed attempt's UID and inspect its events with these commands.
Keep this UID until cleanup is complete.

```bash
FAILED_SNAPSHOT_JOB_UID=$(kubectl --namespace "$WORKLOAD_NAMESPACE" \
  get snapshotjob "$SNAPSHOT_NAME" --output jsonpath='{.metadata.uid}')
kubectl --namespace "$WORKLOAD_NAMESPACE" get events \
  --field-selector "involvedObject.uid=$FAILED_SNAPSHOT_JOB_UID"
```

In the paths below, `<failed-uid>` is the recorded `FAILED_SNAPSHOT_JOB_UID`.
Confirm a `NonTargetArtifactsReclaimed` event for that UID, or verify that
`non-target-artifacts/<failed-uid>` is absent from the same PVC. No cleanup is
needed if the attempt wrote no files. An empty event list alone does not
confirm reclamation. A `NonTargetArtifactsRetained` event directs you to the
manual cleanup procedure below. See
[Advanced: Non-Target Artifacts](../reference/api.md#advanced-non-target-artifacts)
for the storage contract.

For `Retain`, or after confirmed `Cleanup` reclamation, delete the owned
source Job with this command. Wait for its Pods to terminate before retrying.

```bash
kubectl --namespace "$WORKLOAD_NAMESPACE" delete job "$SNAPSHOT_NAME" \
  --ignore-not-found --cascade=foreground --wait=true
```

If you delete the source Job before `Cleanup` reclaims its files, perform
manual cleanup after the original source Pod processes have stopped:

1. Record the failed `SnapshotJob` UID before deleting the `SnapshotJob`.
2. Mount the same artifact PVC in a maintenance Pod or on an administrative
   host. Locate `non-target-artifacts/<failed-uid>` relative to the PVC root.
3. Verify the directory uses the recorded UID and belongs to the failed
   attempt. Remove only that attempt directory after confirming all writers
   have stopped. Keep other attempts and successful artifacts.

A `NonTargetArtifactsRetained` warning means automatic cleanup lacks the
required evidence. Use the same verified manual procedure. Successful output
and files kept under `Retain` remain caller-managed.

### Retry a Failed SnapshotJob

After source Pods terminate, update all three attempt references:

1. Copy the `SnapshotJob` manifest and give its `metadata.name` a new, unique
   value. Set `SNAPSHOTJOB_MANIFEST` to the edited copy. Set
   `spec.activeDeadlineSeconds` to bound initialization, checkpointing, and
   writer shutdown.
2. Set and export `SNAPSHOT_NAME` to that exact `metadata.name` value.
3. In `$RESTORE_MANIFEST`, set
   `spec.template.metadata.annotations["nvidia.com/restore-from"]` to the new
   `SNAPSHOT_NAME`. Replace any previous literal value too.

Apply the edited manifest, then wait and read the result with the updated
`SNAPSHOT_NAME`. Use these commands.

```bash
kubectl --namespace "$WORKLOAD_NAMESPACE" apply --filename "$SNAPSHOTJOB_MANIFEST"
kubectl --namespace "$WORKLOAD_NAMESPACE" wait \
  --for=condition=Completed snapshotjob/"$SNAPSHOT_NAME" --timeout="$WAIT"
kubectl --namespace "$WORKLOAD_NAMESPACE" get snapshotjob "$SNAPSHOT_NAME" \
  --output jsonpath='{.status.podSnapshotName}'
```

Continue with [Restore a Pod](restore.md) using those updated variables and
the edited restore profile. Keep the failed attempt's identity separate from
the new attempt's name and artifacts.

## Next Steps

- [Restore a Pod](restore.md) - Start a new pod from the snapshot, using the
  `PodSnapshot` name from this page
- [Troubleshoot Checkpoints](../troubleshooting/checkpoints.md#a-snapshot-never-becomes-ready) -
  Fix a checkpoint that does not become Ready
