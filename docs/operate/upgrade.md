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

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:29e890e70c8ab9bf75bc6e14bf201eb4b06ce875cb819eef35825a648c59bd98 -->

### Multi-GPU Workloads

When you upgrade from CuInterpose control protocol version 1 to version 2,
restart source Pods with the updated shim before you checkpoint them.
The [protocol version check](../../agent/cmd/cuinterpose/rust/protocol/src/lib.rs)
rejects a shim that still uses version 1 during inspection. This failure leaves
the source Pod unchanged. See
[Checkpoint Files and Compatibility](../design/multi-gpu/README.md#checkpoint-files-and-compatibility)
for restore requirements.

<!-- /coderabbit-ai-generated:v1 -->

### Pod Groups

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

## How the CRDs Are Updated

Helm creates the CRDs on a fresh install, then never updates them. To close that
gap, the operator runs a `crd-installer` init container before it starts. It
applies the CRDs that match the running operator, so every upgrade brings the
CRDs up to date. Nothing is written when nothing changed.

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
Applied CRD  {"name": "snapshotjobs.nvidia.com", "action": "unchanged"}
Applied CRD  {"name": "snapshotstores.nvidia.com", "action": "unchanged"}
CRDs already up to date, no changes applied  {"count": 7}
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
