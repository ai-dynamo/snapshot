<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Upgrade Snapshot and the CRDs

Upgrade Snapshot with `helm upgrade`. The operator updates Snapshot's custom
resource definitions (CRDs) for you as part of the upgrade.

## Upgrade Snapshot

Replace `<version>` with the release you want from the
[releases page](https://github.com/ai-dynamo/snapshot/releases). Then upgrade in
one of two ways:

- **Pass your values again.** Run `helm upgrade` with the same `--set` values
  you installed with:

  ```bash
  helm upgrade snapshot oci://ghcr.io/ai-dynamo/snapshot/snapshot \
    --version <version> \
    --namespace snapshot
  ```

- **Keep your existing values.** Add `--reset-then-reuse-values`. Helm keeps the
  values of your current install and takes new defaults from the new chart:

  ```bash
  helm upgrade snapshot oci://ghcr.io/ai-dynamo/snapshot/snapshot \
    --version <version> \
    --namespace snapshot \
    --reset-then-reuse-values
  ```

For the defaults a new chart version can change, see
[Helm Chart Values](../reference/helm-values.md).

During the upgrade:

- The node agent restarts on each GPU node. Let running checkpoints finish
  before you upgrade. A checkpoint that the restart interrupts fails with
  `CheckpointInterrupted`.
- The operator restarts and updates the CRDs. See
  [How the CRDs Are Updated](#how-the-crds-are-updated).
- Snapshots taken with an older version still restore. If one cannot, the
  restore fails with a clear error.

If you use a private node agent image, set its pull secret in the same
`helm upgrade`. Otherwise the new chart defaults remove the image access the
agent needs.

### Pod Groups

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:64ae340946085ca16a436c720c245a1cd5620703ba5adee5ed593c0aa208fd8c -->

Pod groups require one node agent per node. The default DaemonSet rolling
update uses `maxSurge: 0`, so the old agent stops before its replacement
starts. You can also hold the agents with `OnDelete`. Keep `maxSurge` at zero
if you set the agent's rolling update strategy yourself.

When you upgrade from pod group protocol `v2` to `v3`, the
[operator checks each member's node](../../operator/internal/controller/podgroup_reconciler.go#L191).
Every agent Pod on those nodes must be Ready, must not be terminating, and must
advertise the protocol version the operator requires. A `v2` agent blocks group
checkpoint admission with `AgentNotReady` and group restore formation with
`NodeNotGroupCapable`. Finish the agent rollout before starting new group work.
See [Pod Group Conditions](../reference/api.md#pod-group-conditions).

<!-- /coderabbit-ai-generated:v1 -->

With `podGroups.enabled`, the coordinator DaemonSet rolls out independently
of the agent. Helm can finish before all coordinator Pods are ready, even with
`--wait`. After the upgrade, check the rollout with your DaemonSet name and
namespace.

```bash
kubectl rollout status daemonset/snapshot-coordinator --namespace snapshot
```

See [A Coordinator Pod Stays Unready](../troubleshooting/agent.md#a-coordinator-pod-stays-unready).

Changing values used only by the coordinator, such as `coordinator.resources`,
rolls the coordinator Pods. Switching between
built-in and external TLS also rolls the operator. Agents with pod group
support use `coordinator.port` and the trust settings to connect.

When a coordinator shuts down, its open sessions fail with `CoordinatorLost`.
Let group work finish before you upgrade or change values that roll the
coordinator Pods.

The coordinator listens on its Pod's IP, so other services on the node can
use the same port numbers.

### Shared Snapshots

The `SharedSnapshot` kind has its own CRD, `sharedsnapshots.nvidia.com`. The
operator watches the kind in every installation. When you upgrade from a
release that does not have the kind:

- With `crdUpgrade.enabled=false`, apply the CRDs of the new chart before the
  upgrade. See [Manage the CRDs Yourself](#manage-the-crds-yourself).
- With `rbac.create: false`, add the `sharedsnapshots` rules to the role of
  the operator. See
  [Install with `rbac.create: false`](configure-storage.md#install-with-rbaccreate-false).
- Create a `SharedSnapshot` only after the operator and every node agent run
  the new release. A node agent of an older release refuses a restore from a
  `PodSnapshot` that names a `SharedSnapshot`.

See [Share Snapshots Across Namespaces and Clusters](share-snapshots.md).

## Supported Upgrades

<!--
Review: Oz and Dan to confirm. These points come from the upgrade e2e tests
(e2e/README.md, .github/workflows/e2e-upgrade.yaml), not from existing docs.
-->

- You can upgrade directly from the newest patch release of each of the last
  three minor versions.
- The order in which the parts finish does not matter. The new operator works
  with the old node agents, and the new node agents work with the old operator
  and CRDs, while the rollout completes. Until the CRDs are updated, an agent
  that fails an interrupted checkpoint cannot stop its source container. If
  that container stays stopped, delete the source Pod.
- An upgraded node agent does not restore again a Pod that an older node agent
  restored. If a destination container of that Pod starts again,
  `nvidia.com/Restored` becomes `False` with reason `RestoreFailed`, and the
  message says to delete the Pod. The same occurs when an older node agent
  restored a Pod built with this release's `podcontract.Build`. Delete the Pod.
  Its owner creates a new Pod, which restores on an upgraded node agent.
- An upgraded node agent refuses a restore Pod with a probe that reads
  `/snapshot-control/restore-complete`, with reason `RestoreFailed`. Build the
  Pod again with `podcontract.Build`.
- A container that started before its node agent was upgraded can lose one
  restore. If the upgraded node agent restores it, the container does not stop
  when the restored process stops. A liveness probe or a failed restore stops
  it, and its next container is restored.

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:55ce90a3968efc0a92d989641a205f118395cea9a117358efe09cf4001e4a4dd -->

During a mixed version rollout, [Pod Groups](#pod-groups) wait for compatible
agents on their member nodes.

<!-- /coderabbit-ai-generated:v1 -->

## How the CRDs Are Updated

Helm creates the CRDs on a fresh install, then never updates them. To close that
gap, the operator runs a `crd-installer` init container before it starts. It
applies the CRDs that match the running operator, so every upgrade brings the
CRDs up to date. Nothing is written when nothing changed.

The `crd-installer` init container runs as UID and GID `65532` and requires a
non-root user. It disallows privilege escalation and drops all Linux
capabilities. It uses the `RuntimeDefault` seccomp profile on Kubernetes
and omits the profile when `openshift.enabled=true`.

To check what it did:

```bash
kubectl logs deployment/snapshot-operator --namespace snapshot --container crd-installer
```

```text
Applied CRD  {"name": "podgrouprestores.nvidia.com", "action": "unchanged"}
Applied CRD  {"name": "podgroupsnapshotcontents.nvidia.com", "action": "unchanged"}
Applied CRD  {"name": "podgroupsnapshots.nvidia.com", "action": "unchanged"}
Applied CRD  {"name": "podsnapshotcontents.nvidia.com", "action": "unchanged"}
Applied CRD  {"name": "podsnapshots.nvidia.com", "action": "unchanged"}
Applied CRD  {"name": "sharedsnapshots.nvidia.com", "action": "unchanged"}
Applied CRD  {"name": "snapshotjobs.nvidia.com", "action": "unchanged"}
Applied CRD  {"name": "snapshotstores.nvidia.com", "action": "unchanged"}
CRDs already up to date, no changes applied  {"count": 8}
```

The installer runs whenever the operator pod is recreated. A `helm upgrade`
recreates it when the operator image tag changes, and every release changes the
tag. If you pin a tag that does not change, such as `latest`, restart the
operator yourself to pick up new CRDs:

```bash
kubectl rollout restart deployment/snapshot-operator --namespace snapshot
```

With `rbac.create=true`, the operator gets permission to read and update the
Snapshot CRDs, and to create a CRD. It cannot change a CRD it does not
own.

## Manage the CRDs Yourself

If a GitOps tool or a cluster admin manages the CRDs, set
`crdUpgrade.enabled=false`. This removes the init container and its extra
permissions. You then update the CRDs yourself after every chart upgrade:

```bash
helm pull oci://ghcr.io/ai-dynamo/snapshot/snapshot --version <version> --untar
kubectl apply --server-side --force-conflicts --filename snapshot/crds/
```
