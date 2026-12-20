<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Deploy Model Revisions With Argo CD

When you ship a model through Argo CD, checkpoint each revision once. Each new
replica restores from that snapshot, including when you scale up or replace a
`Pod`. See [Performance](../overview/performance.md) for restore times.

Put every resource in one `Application` and sync it as a whole. Argo CD creates
resources in numbered sync waves and waits for each wave to become healthy
before starting the next. The custom health check waits for `Completed=True`
before it marks the `SnapshotJob` `Healthy`. This keeps restore in the next wave
until the checkpoint completes.

## Before You Start

Clone the repository and open `docs/using-snapshot`, as step 2 of Before You
Start in [Using Snapshot](../using-snapshot/README.md#before-you-start)
describes. Skip its namespace and model cache steps. This guide creates both.
Install Snapshot as described in
[Installation](../get-started/installation.md). Set up the snapshot store as
described in [Configure Storage](configure-storage.md).
Install Argo CD as specified in
[Prerequisites](../get-started/prerequisites.md#argo-cd-guide). Use an Argo CD
administrator account to configure resource health.

Point `kubectl` at the cluster that runs Argo CD. Sign in to that Argo CD
instance with the `argocd` CLI.

Use a local clone of a Git repository you can push to and Argo CD can read.
This repository holds the generated manifests.

Choose a recipe with `FRAMEWORK` set to `vllm`, `sglang`, `tensorrt-llm`, or
`triton`. Set its variables as described in [Using
Snapshot](../using-snapshot/README.md#choose-your-recipe). Replace
`<namespace>` with the name of a new workload namespace.

```bash
export WORKLOAD_NAMESPACE='<namespace>'
```

For nodes without the restore proxy, edit the restore profile before you
generate the Argo CD files. Follow [Restore a
Pod](../using-snapshot/restore.md#nodes-without-the-restore-proxy).

## 1. Configure the Health Check

Merge the `data` entries from [`argocd-cm.yaml`](argocd/argocd-cm.yaml) into the
administrator-owned `argocd-cm`. Preserve its other keys. Keep this configuration
outside the workload `Application`.

If Helm or GitOps manages the `ConfigMap`, merge the entries into its source.
For a manually managed `ConfigMap`, apply this patch.

```bash
kubectl patch configmap argocd-cm --namespace argocd --type merge \
  --patch-file ../operate/argocd/argocd-cm.yaml
```

Check that the installed `ConfigMap` contains the health script.

```bash
kubectl get configmap argocd-cm --namespace argocd \
  --output go-template='{{index .data "resource.customizations.health.nvidia.com_SnapshotJob"}}{{"\n"}}'
```

The health script maps `SnapshotJob` conditions to Argo CD health and checks
failure first.

| `SnapshotJob` conditions                            | Argo CD Health |
| --------------------------------------------------- | -------------- |
| No terminal condition, including `Captured=True`    | `Progressing`  |
| `Completed=True`, without `Failed=True`             | `Healthy`      |
| `Failed=True`, including alongside `Completed=True` | `Degraded`     |

## 2. Create the Application

The sync waves order the resources as follows.

| Wave | Resources                                         |
| ---- | ------------------------------------------------- |
| `-1` | Model-cache PVC and recipe `ConfigMap`, when used |
| `0`  | `SnapshotJob`                                     |
| `1`  | Restore `Deployment`                              |

The restore reference is the `nvidia.com/restore-from` annotation. It names the
same-namespace `PodSnapshot` created by the `SnapshotJob`. Use these steps to
prepare the `Application`.

1. Generate the Argo CD files from the selected recipe with these commands.
   Triton recipes need no application `ConfigMap`.

   ```bash
   WORKLOAD_DIR=$(mktemp -d /tmp/snapshot-argocd-workload.XXXXXX)
   kubectl annotate --local --filename "$SNAPSHOTJOB_MANIFEST" \
     argocd.argoproj.io/sync-wave=0 \
     argocd.argoproj.io/sync-options=Prune=false,Delete=false --output yaml \
     > "$WORKLOAD_DIR/checkpoint.yaml"
   kubectl patch --local --filename "$RESTORE_MANIFEST" --type merge \
     --patch "{\"spec\":{\"template\":{\"metadata\":{\"annotations\":{\"nvidia.com/restore-from\":\"$SNAPSHOT_NAME\"}}}}}" \
     --output yaml \
     | kubectl annotate --local --filename - \
       argocd.argoproj.io/sync-wave=1 --output yaml \
     > "$WORKLOAD_DIR/restore.yaml"
   kubectl annotate --local --filename model-cache-pvc.yaml \
     argocd.argoproj.io/sync-wave=-1 --output yaml \
     > "$WORKLOAD_DIR/model-cache.yaml"
   if [ -f "$FRAMEWORK/app.py" ]; then
     kubectl create configmap "$FRAMEWORK-app" \
       --from-file="app.py=$FRAMEWORK/app.py" --dry-run=client --output yaml \
       | kubectl annotate --local --filename - \
         argocd.argoproj.io/sync-wave=-1 --output yaml \
       > "$WORKLOAD_DIR/app.yaml"
   fi
   printf '%s\n' "$WORKLOAD_DIR"
   ```

   The `Prune=false,Delete=false` sync options keep the `SnapshotJob` when
   Argo CD prunes resources or deletes the `Application`.

2. Edit the size and storage class in `$WORKLOAD_DIR/model-cache.yaml`. The
   recipe requests 2 TiB. Use a storage class that supports `ReadWriteMany` and
   binds without a consumer `Pod`. For a retry or rollout, use the size and
   storage class from the previous model-cache manifest.

3. Copy the generated files into `snapshot-argocd-workload` in the Git clone
   for your manifests. Replace `<path-to-clone>` with its absolute path.

   ```bash
   GIT_WORKLOAD_DIR='<path-to-clone>/snapshot-argocd-workload'
   mkdir -p "$GIT_WORKLOAD_DIR"
   cp "$WORKLOAD_DIR"/*.yaml "$GIT_WORKLOAD_DIR/"
   ```

4. Commit the files in `snapshot-argocd-workload`.
5. Push the commit to the branch that Argo CD tracks. The example uses
   `targetRevision: HEAD` to track the repository's default branch.
6. Replace `<repository-url>` and `<namespace>` in the following manifest with
   the URL of the repository you pushed to and the value of `WORKLOAD_NAMESPACE`.

   ```yaml
   apiVersion: argoproj.io/v1alpha1
   kind: Application
   metadata:
     name: snapshot-workload
     namespace: argocd
   spec:
     project: default
     source:
       repoURL: <repository-url>
       targetRevision: HEAD
       path: snapshot-argocd-workload
     destination:
       server: https://kubernetes.default.svc
       namespace: <namespace>
   ```

7. Save the manifest as `application.yaml` in the Snapshot clone's
   `docs/using-snapshot` directory. Run the remaining commands from there.
8. Create the new namespace with this command.

   ```bash
   kubectl create namespace "$WORKLOAD_NAMESPACE"
   ```

9. Create the `Application` with this command.

   ```bash
   kubectl apply --filename application.yaml
   ```

10. Set the `Application` name for later commands.

    ```bash
    export APP=snapshot-workload
    ```

## 3. Sync and Check the Restore

Start a full sync with the following command.

```bash
argocd app sync "$APP"
```

`argocd app sync` waits for every wave, including checkpoint completion.
On the first sync, expect `NotFound` for resources Argo CD has yet to create.
In another terminal, set the recipe variables, `WORKLOAD_NAMESPACE`, and `APP`
to the same values. Then run these checks.

```bash
argocd app get "$APP"
kubectl --namespace "$WORKLOAD_NAMESPACE" get snapshotjob "$SNAPSHOT_NAME" --output yaml
kubectl --namespace "$WORKLOAD_NAMESPACE" get deployment "$RESTORED_NAME"
```

On the first sync, the restore `Deployment` stays absent while the
`SnapshotJob` shows `Progressing`. When the `SnapshotJob` reports
`Completed=True`, Argo CD marks it `Healthy` and creates the `Deployment`.

### Verify the Restore

After a retry or rollout, the CLI can report `resources require pruning` even
when the sync succeeds. If it does, run this command and check that the
operation phase is `Succeeded`.

```bash
argocd app get "$APP" --show-operation
```

After the sync succeeds, wait for the restore rollout to finish.

```bash
kubectl --namespace "$WORKLOAD_NAMESPACE" rollout status \
  deployment/"$RESTORED_NAME" --timeout="$WAIT"
```

Check that the restore `Pod` reports `nvidia.com/Restored=True`. Use the command
in [Restore a Pod](../using-snapshot/restore.md#verify-the-restored-pod).

### Retry a Failed Checkpoint

On the first sync, a failed checkpoint shows `Degraded` health. Argo CD leaves
the restore `Deployment` absent. To retry, give the `SnapshotJob` a new
`metadata.name` and set `SNAPSHOT_NAME` to match. Repeat steps 1–5 in
[Create the Application](#2-create-the-application) to regenerate the restore
reference and publish the files. Sync the whole `Application` again.

Expect `OutOfSync` after the retry because Argo CD retains the earlier
`SnapshotJob`. That failed `SnapshotJob` can also keep the `Application`
`Degraded`. Check the new `SnapshotJob` by name, then follow
[Verify the Restore](#verify-the-restore).

## 4. Roll Out a New Revision

Keep the completed `SnapshotJob` unchanged. Recreating it with the same name
fails with `PodSnapshotNameConflict` because the `PodSnapshot` still exists.

The new revision needs free compatible GPUs because wave `0` checkpoints it
while the current revision serves. An eight-GPU recipe needs eight free GPUs on
another node. Serving stops when wave `1` updates the recipe `Deployment`,
which uses `Recreate`.

Deploy the revision with these steps.

1. Edit `$SNAPSHOTJOB_MANIFEST` for the new model or image. For a new Triton
   model, use a separate model repository root. Set the init container's model
   path inside that root and set `--model-repository` to the root. See
   [Prepare a Triton Inference Server
   Workload](../using-snapshot/supported-frameworks/triton.md#run-another-model).
2. Give `metadata.name` a new, unique value.
3. Export that exact name for file generation with this command.

   ```bash
   export SNAPSHOT_NAME='<new-snapshot-name>'
   ```

4. Set the container image in `$RESTORE_MANIFEST` to match the new
   `SnapshotJob`. A model-only change keeps the existing image.
5. Repeat [Create the Application](#2-create-the-application), steps 1–5, to
   publish the generated files for the new revision.
6. Sync the whole `Application` with this command.

   ```bash
   argocd app sync "$APP"
   ```

7. Check the new revision as described in
   [Verify the Restore](#verify-the-restore).

Expect `OutOfSync` after the rollout because Argo CD retains the earlier
`SnapshotJob`.

## Retire the Application

Delete the `Application` without cascading to its resources.

```bash
argocd app delete "$APP" --cascade=false
```

This preserves the `PodSnapshot` objects and their snapshots, the recipe
`ConfigMap` if present, and model-cache data for serving or rollback.
Deleting the namespace or PVC, or using `kubectl` to delete a resource, bypasses
Argo CD retention.

## Next Steps

- [Restore a Pod](../using-snapshot/restore.md) - Review restore profiles and
  `Pod` requirements
- [Troubleshoot Restores](../troubleshooting/restores.md) - Diagnose a restore
  that does not become Ready
