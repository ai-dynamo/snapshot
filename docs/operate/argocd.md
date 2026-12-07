<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Deploy Model Revisions With Argo CD

When you ship a model through Argo CD, checkpoint each revision once. Every
replica, scale-up, and replacement restores from that snapshot instead of
loading the model from scratch. See [Performance](../overview/performance.md)
for restore times.

Put every resource in one Application and sync it as a whole. Argo CD creates
resources in numbered sync waves and waits for each wave to become healthy
before starting the next. A custom health check makes the `SnapshotJob` healthy
only after `Completed=True`, so restore waits for checkpoint completion.

## Before You Start

This guide builds on
[Prepare a vLLM Workload](../using-snapshot/supported-frameworks/vllm.md) and
reuses the recipe manifests from [Using Snapshot](../using-snapshot/README.md).
Install Snapshot and configure the snapshot store as described in
[Configure Storage](configure-storage.md). Install Argo CD as specified in
[Prerequisites](../get-started/prerequisites.md#argo-cd-guide).
Use an Argo administrator account to configure resource health.

Use a clean workload namespace. A previous recipe run leaves the same resource
names behind. Run the commands from `docs/using-snapshot`.

Select a recipe and set its variables as described in
[Choose Your Recipe](../using-snapshot/README.md#choose-your-recipe).
Set `WORKLOAD_NAMESPACE` to the clean namespace. Argo CD creates the model
cache, workload resources, and the recipe ConfigMap when the recipe uses one.

## 1. Configure the Health Check

Merge the `data` entries from [argocd-cm.yaml](argocd/argocd-cm.yaml) into the
administrator-owned `argocd-cm`, preserving its other keys. The following
command patches the existing ConfigMap in the `argocd` namespace.

```bash
kubectl patch configmap argocd-cm --namespace argocd --type merge \
  --patch-file ../operate/argocd/argocd-cm.yaml
kubectl get configmap argocd-cm --namespace argocd \
  --output go-template='{{index .data "resource.customizations.health.nvidia.com_SnapshotJob"}}{{"\n"}}'
```

The second command prints the installed health script. If Helm or GitOps owns
that ConfigMap, apply the same entries to its source so subsequent updates
preserve them. Keep this configuration outside the workload Application.

The health script checks failure first, regardless of condition order.

| `SnapshotJob` conditions                            | Argo Health |
| -------------------------------------------------- | ----------- |
| No terminal condition, including `Captured=True`     | Progressing |
| `Completed=True`, without `Failed=True`              | Healthy     |
| `Failed=True`, including alongside `Completed=True` | Degraded    |

### Check Resource Differences

These recipes need no `ignoreDifferences` rule for Snapshot's changes. The
[SnapshotJob builder](../../operator/internal/controller/snapshotjob_job.go)
copies the pod template before configuring the child Job. It leaves
`SnapshotJob.spec.podTemplate` unchanged. The
[NRI plugin](../../agent/internal/nri/plugin.go) adjusts runtime container
arguments and mounts; it leaves the Deployment template unchanged.

The ConfigMap's `knownTypeFields` entry normalizes equivalent PodSpec values,
such as resource quantities. See
[Known Kubernetes Types in CRDs](https://argo-cd.readthedocs.io/en/release-3.0/user-guide/diffing/#known-kubernetes-types-in-crds-resource-limits-volume-mounts-etc).
Admission webhooks that change a managed `SnapshotJob` or Deployment template
can still cause diff noise. Inspect those changes with `argocd app diff`
before configuring field-specific exceptions. These recipes add no such
webhook.

## 2. Create the Application

Put the ConfigMap and model-cache PVC in wave `-1`. Put the `SnapshotJob` in
wave `0` and the restore Deployment in wave `1`. The following commands write
the recipe files to a new temporary directory.
The ConfigMap command runs only for recipes with an `app.py`; Triton needs none.

For nodes without the restore proxy, edit the input `$RESTORE_MANIFEST`
before generating files. Follow
[Nodes Without the Restore Proxy](../using-snapshot/restore.md#nodes-without-the-restore-proxy).
Keep the inert command and liveness probe in that input profile. Regeneration
then preserves those changes for retries and new revisions.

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

Adjust the model-cache PVC's size and storage class; the recipe requests 2 TiB
RWX. Use a storage class that binds without a consumer Pod. This lets wave `-1`
finish before the workload starts.

The restore reference names the same-namespace `PodSnapshot` created by the
`SnapshotJob`. Configure injected non-target containers to finish with the
source workload. Set the serving Service selector to `app: <restored-name>`.
Replace `<restored-name>` with the value of `RESTORED_NAME`.
This routes requests to restore Pods.

Commit the generated files from `$WORKLOAD_DIR` to a directory named
`snapshot-argocd-workload` in an Argo-readable Git repository.
Replace `<repository-url>` and `<namespace>` in the Application below.
Save it as `application.yaml` outside that directory.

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

Create the clean namespace and the Application with the following commands.

```bash
kubectl create namespace "$WORKLOAD_NAMESPACE"
kubectl apply --filename application.yaml
export APP=snapshot-workload
```

## 3. Sync and Check the Restore

Start a full sync with the following command.

```bash
argocd app sync "$APP"
```

From another terminal with the same recipe values, inspect resource health and
checkpoint completion with the following commands.

```bash
argocd app get "$APP"
kubectl --namespace "$WORKLOAD_NAMESPACE" get snapshotjob "$SNAPSHOT_NAME" --output yaml
kubectl --namespace "$WORKLOAD_NAMESPACE" get deployment "$RESTORED_NAME"
```

Before completion, the `SnapshotJob` shows Progressing and the restore
Deployment is absent. After `Completed=True`, it shows Healthy and Argo CD
creates the Deployment. Inspect resource health with `argocd app get`.
Argo CD 3.0 omits resource health from the Application CR by default. See
[Health Status in the Application CR](https://argo-cd.readthedocs.io/en/release-3.0/operator-manual/upgrading/2.14-3.0/#health-status-in-the-application-cr).

Check that the restore Pod has `nvidia.com/Restored=True` and becomes Ready.
Then forward the API port with the following commands.

```bash
kubectl --namespace "$WORKLOAD_NAMESPACE" get pods \
  --selector "app=$RESTORED_NAME" --output yaml
kubectl --namespace "$WORKLOAD_NAMESPACE" rollout status \
  deployment/"$RESTORED_NAME" --timeout="$WAIT"
kubectl --namespace "$WORKLOAD_NAMESPACE" port-forward \
  deployment/"$RESTORED_NAME" 8000:8000
```

From another terminal, send an inference request using your framework's API.

A failed checkpoint shows Degraded health and leaves the restore Deployment
absent. Before retrying, inspect the source Job and follow its artifact policy
before deletion, as described in
[Recover a Failed SnapshotJob](../using-snapshot/checkpoint.md#recover-a-failed-snapshotjob).
Keep the `SnapshotJob` while you investigate.

Remove the failed `SnapshotJob` from the Application's desired manifests.
Commit and push that removal before deleting the live object.
`Prune=false` preserves the live object, which remains tracked. Its
`Failed=True` condition keeps the Application Degraded.
`IgnoreExtraneous` changes sync status only; it does not change health. See
[Compare Options](https://argo-cd.readthedocs.io/en/release-3.0/user-guide/compare-options/).

After investigation, delete the retained `SnapshotJob` with these commands.
Refresh the Application first so Argo CD reads the committed removal.

```bash
argocd app get "$APP" --hard-refresh
kubectl --namespace "$WORKLOAD_NAMESPACE" delete snapshotjob "$SNAPSHOT_NAME"
```

Prepare the new attempt as described in
[Retry a Failed SnapshotJob](../using-snapshot/checkpoint.md#retry-a-failed-snapshotjob).
Update the `SnapshotJob` manifest, export its new name as `SNAPSHOT_NAME`, and
update the restore profile's `nvidia.com/restore-from` annotation. Regenerate
the Argo workload files from these edited manifests, then commit and push
them. Sync the whole Application. Repeat the checks above with the updated
`SNAPSHOT_NAME`; run restore commands against the edited profile.

Each restore Pod restores once. To restore again, replace the Pod.

## 4. Roll Out a New Revision

Reserve spare compatible GPUs for the new `SnapshotJob` while the existing
revision serves requests. For a one-GPU recipe, reserve one additional
compatible GPU.
For an eight-GPU recipe, reserve eight compatible GPUs on one additional node.
The wave-`0` checkpoint must complete before wave `1` updates the restore
Deployment. Setting replicas to zero only in wave `1` does not release GPUs
for that checkpoint.

Keep the completed `SnapshotJob` unchanged. For a new image or model, create a
job with a new name. Update the restore reference to use that name. If the
source image changes, set the restore Deployment's container `image` to the
same image. A model-only change keeps the existing image.

For Triton model revisions, use a separate model repository directory and
retain the previous directory for rollback. Follow
[Run Another Model](../using-snapshot/supported-frameworks/triton.md#run-another-model).

The recipe Deployment uses `Recreate`. It terminates old Pods before creating
new ones, which interrupts serving even when spare checkpoint GPUs are
available. For continuous serving, use a separate rollout strategy, such as
blue-green Deployments. Keep the old Deployment serving until the new restore
Pods are Ready, then switch the Service selector to the new Deployment.
See [Deployments](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/#strategy).

Commit and push the new revision, then sync the whole Application again.

A recreated `SnapshotJob` with the same name encounters the existing snapshot
and fails with `PodSnapshotNameConflict`. The `PodSnapshot` has no
`ownerReference` to the `SnapshotJob`, so deleting the job does not delete the
snapshot.

Resyncing, scaling to zero and back, and replacing restore Pods reuse the
snapshot. The `Prune=false,Delete=false` annotation retains the `SnapshotJob`
during pruning and Application deletion. Removing a retained job from Git leaves
the Application OutOfSync.

For Application retirement, use non-cascading deletion. Keep snapshots needed
for serving or rollback, along with their ConfigMaps, model-cache data, and
snapshot artifacts. Non-cascading deletion preserves these resources; namespace,
PVC, and direct API deletion bypass Argo retention.

## Next Steps

- [Restore a Pod](../using-snapshot/restore.md) - Review restore profiles and Pod requirements
- [Troubleshoot Restores](../troubleshooting/restores.md) - Diagnose a restore that does not become Ready
