<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Troubleshoot the Agent

Use this page when the node agent, a component it runs, or the pod group
coordinator fails. It covers an agent or restore Pod that will not start, a GPU that fails with
`target GPU is unavailable`, PageBroker that does not start after an S3 settings
change, CRIU reporting `Unable to create tun`, and a coordinator Pod that
stays unready with pod groups enabled.

## The Agent or a Restore Pod Will Not Start

The `snapshot-agent` runs privileged with `hostPID`, `hostIPC`, and `hostNetwork`.
If the namespace enforces a restrictive Pod Security level, the agent or a
restore pod can be rejected. See [Allow the Privileged Node Agent](../get-started/installation.md#allow-the-privileged-node-agent).

When using AWS EFS, make sure a reused static PV references a real EFS file
system ID and has mount targets reachable from every GPU node. A placeholder
such as `fs-xxxx` can bind a PVC but the snapshot agent will not start because
the node cannot mount it.

## A GPU Checkpoint or Restore Fails with `target GPU is unavailable`

When the driver supports CustomStorage, PageBroker sets up every GPU on the
node when it starts. A GPU that fails setup, for example a faulted GPU or one
with too little free memory, is skipped, and work on the node's other GPUs
continues. Only checkpoints and restores that use the skipped GPU fail. The
PageBroker log names it:

```bash
kubectl logs <agent-pod> -n <ns> -c pagebroker | grep '^skip GPU'
```

Once the GPU is healthy and has free memory again, restart the agent pod so
PageBroker sets it up.

## PageBroker Does Not Start After an S3 Settings Change

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:212ab6c04d21f44e5ad15d3da3ca126dd8ed07ea40a4da0a5a2627954bf973f4 -->

With an S3 default store, a PageBroker pod can start before the operator rewrites
its configuration for a CA bundle change. PageBroker refuses to start while the
bundle path in its configuration differs from the path in its environment. The
pod recovers after the operator updates the configuration and PageBroker
restarts. For either default store type, check that the CA bundle ConfigMap and
key exist. See [Optional S3 Settings](../operate/configure-storage.md#optional-s3-settings).

<!-- /coderabbit-ai-generated:v1 -->

PageBroker also refuses to start on a key it does not know in
`pageBroker.transferEngine.modelStreamer`, so a misspelled key shows up as a
failing pod, not as a rendering error. Read the PageBroker container log for the
rejected setting.

## CRIU Reports `Unable to create tun`

`Error (criu/tun.c:85): tun: Unable to create tun: No such file or directory`
comes from a nonfatal TUN capability probe and can appear on successful
restores. Workloads that do not use TUN devices do not need a `/dev/net/tun`
mount. For a failed restore, look past this line to the final CRIU errors and
the agent's `CRIU restore tail` diagnostics.

## Group Restore Waits for Agent Authorization

If the agent log shows a `403 Forbidden` or `401 Unauthorized` error while
listing `podgrouprestores.nvidia.com`, group restores that need an attempt
wait for the agent's informer to sync. The agent retries the list and
continues standalone work.

Check that the agent uses the service account and RBAC installed by the
Snapshot chart with `podGroups.enabled`. Restore its cluster-wide permission
to get, list, and watch `podgrouprestores` and its credentials, then check the
agent log again.

## A Coordinator Pod Stays Unready

If the coordinator Pod on the rank-0 member's node is missing or unready,
new groups wait for it until their deadline. A checkpoint that fails during
this wait leaves the source Pods untouched. A failed restore ends the claimed
destinations it has yet to release.

Check the following in order. `<fullname>` is `snapshot` for a release named
`snapshot`. For upgrades, see [Pod Groups](../operate/upgrade.md#pod-groups).

1. The serving Secret, `<serving-secret>`: `coordinator.tls.serving.secretName`,
   or `<fullname>-coordinator-tls` when that is empty. Until it exists, the
   coordinator waits for it, unready, and logs
   `Waiting for the serving certificate`. After the Secret appears, the kubelet
   can take about a minute to fill the coordinator's volume. With the
   operator's issuer, the operator log says why the Secret is missing:

   ```bash
   kubectl get secret <serving-secret> -n <namespace>
   kubectl logs deployment/<fullname>-operator -n <namespace> | grep coordinator-tls
   ```

2. Check the coordinator's permissions. Its ServiceAccount needs to get,
   list, and watch `PodGroupSnapshot`, `PodGroupRestore`, and
   `PodGroupSnapshotContent` resources across the cluster. It also needs to
   create TokenReviews. Read the ServiceAccount from the coordinator DaemonSet
   and check its rights:

   ```bash
   COORDINATOR_SA=$(kubectl get daemonset <fullname>-coordinator --namespace <namespace> --output jsonpath='{.spec.template.spec.serviceAccountName}')
   kubectl auth can-i list podgroupsnapshots.nvidia.com --all-namespaces --as=system:serviceaccount:<namespace>:$COORDINATOR_SA
   kubectl auth can-i watch podgroupsnapshots.nvidia.com --all-namespaces --as=system:serviceaccount:<namespace>:$COORDINATOR_SA
   kubectl auth can-i list podgrouprestores.nvidia.com --all-namespaces --as=system:serviceaccount:<namespace>:$COORDINATOR_SA
   kubectl auth can-i watch podgrouprestores.nvidia.com --all-namespaces --as=system:serviceaccount:<namespace>:$COORDINATOR_SA
   kubectl auth can-i list podgroupsnapshotcontents.nvidia.com --as=system:serviceaccount:<namespace>:$COORDINATOR_SA
   kubectl auth can-i watch podgroupsnapshotcontents.nvidia.com --as=system:serviceaccount:<namespace>:$COORDINATOR_SA
   kubectl auth can-i create tokenreviews.authentication.k8s.io --as=system:serviceaccount:<namespace>:$COORDINATOR_SA
   ```

   With the operator's issuer, the operator's ServiceAccount,
   `<fullname>-operator`, also needs these rights in the release namespace:

   - `create` on `secrets` and `configmaps`.
   - `get` and `update` on the Secrets `<fullname>-coordinator-ca` and
     `<fullname>-coordinator-tls`.
   - `get` and `update` on the ConfigMap `<fullname>-coordinator-ca-bundle`.

   These commands check them:

   ```bash
   kubectl auth can-i create secrets -n <namespace> --as=system:serviceaccount:<namespace>:<fullname>-operator
   kubectl auth can-i create configmaps -n <namespace> --as=system:serviceaccount:<namespace>:<fullname>-operator
   kubectl auth can-i get secrets/<fullname>-coordinator-ca -n <namespace> --as=system:serviceaccount:<namespace>:<fullname>-operator
   kubectl auth can-i get secrets/<fullname>-coordinator-tls -n <namespace> --as=system:serviceaccount:<namespace>:<fullname>-operator
   kubectl auth can-i get configmaps/<fullname>-coordinator-ca-bundle -n <namespace> --as=system:serviceaccount:<namespace>:<fullname>-operator
   kubectl auth can-i update secrets/<fullname>-coordinator-ca -n <namespace> --as=system:serviceaccount:<namespace>:<fullname>-operator
   kubectl auth can-i update secrets/<fullname>-coordinator-tls -n <namespace> --as=system:serviceaccount:<namespace>:<fullname>-operator
   kubectl auth can-i update configmaps/<fullname>-coordinator-ca-bundle -n <namespace> --as=system:serviceaccount:<namespace>:<fullname>-operator
   ```

   With `rbac.create=false`, the chart grants none of these rights. Grant them
   yourself.

3. The coordinator's log, which names what it failed to do:

   ```bash
   kubectl logs <coordinator-pod> --namespace <namespace>
   ```
