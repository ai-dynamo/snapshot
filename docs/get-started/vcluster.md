<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Try Snapshot in a vCluster

Use a virtual Kubernetes cluster (vCluster) to try Snapshot on an existing
GPU cluster. You install Snapshot in the vCluster, checkpoint a vLLM replica
that serves Qwen3 0.6B, and check that the restored replica generates text.

## Before You Start

The vCluster has its own Kubernetes API but shares the host's GPU nodes.
Check these requirements with the host administrator.

- Meet the [Prerequisites](prerequisites.md), including the
  [Restore Proxy](prerequisites.md#restore-proxy) requirements for containerd
  and NRI. Use the `nvidia` runtime class and a free GPU with MIG disabled.
- Check that every Snapshot installation on these nodes sets
  `daemonset.nriHostNamespace` to its own host namespace. An empty value lets
  that installation act on every restore Pod on the node.
- Allow the node agent and the vCluster HostPath Mapper to mount host paths.
  See
  [Allow the Privileged Node Agent](installation.md#allow-the-privileged-node-agent).
- On the host, you need permission to manage namespaces, install vCluster
  and its HostPath Mapper, and forward ports. In the vCluster, you need
  permission to install CRDs and cluster-wide RBAC.
- Choose a storage class that can provision two `ReadWriteMany` claims.
  Allow the workload to download the model from Hugging Face.

Install Git, `uv`, `kubectl`, Helm, and the vCluster CLI. The Snapshot tests
use vCluster CLI `v0.38.0-alpha.2`. Keep local port `8443` free. Run the
commands in one Bash session.

## 1. Check the Host Cluster

Clone the release that matches the Helm chart in step 3. The vLLM example
waits for the node agent to write a file when the restore completes.
The path to that file depends on the release.

```bash
git clone --branch v0.4.1 --depth 1 https://github.com/ai-dynamo/snapshot.git
cd snapshot
```

Set `HOST_KUBECONFIG` to the host cluster's kubeconfig file. Check the
context before you create any resources.

```bash
export HOST_KUBECONFIG="$HOME/.kube/config"
export KUBECONFIG="$HOST_KUBECONFIG"
kubectl config current-context
kubectl get storageclasses
uv run --locked --project e2e python -m snapshot_e2e.infra.setup --phase host-preflight
```

Continue only if the runtime class, GPU Operator, and GPU node checks pass.

## 2. Create and Connect to the vCluster

Use a new host namespace. The cleanup step deletes this entire namespace.
Continue only if the last command succeeds and lists no namespace.

```bash
HOST_NAMESPACE="snapshot-demo-$(date +%s)"
RUN_DIR=$(mktemp -d)
kubectl get namespace "$HOST_NAMESPACE" --ignore-not-found
```

Use the Snapshot test setup to sync nodes, runtime classes, and storage
classes. It installs the HostPath Mapper so the node agent can reach the
host's container runtime. It also starts a port forward and writes a separate
kubeconfig for the vCluster.

```bash
uv run --locked --project e2e python -m snapshot_e2e.infra.setup \
  --mode vcluster --phase vcluster --host-namespace "$HOST_NAMESPACE" \
  --vcluster-name "$HOST_NAMESPACE" --workspace "$RUN_DIR" \
  --target-kubeconfig "$RUN_DIR/kubeconfig"
```

Switch to the vCluster. Check that the API address is
`https://127.0.0.1:8443` and that you see the GPU node and storage class.

```bash
export KUBECONFIG="${RUN_DIR:?}/kubeconfig"
kubectl config view --minify --output jsonpath='{.clusters[0].cluster.server}{"\n"}'
kubectl get nodes --selector nvidia.com/gpu.present=true
kubectl get storageclasses
```

## 3. Install Snapshot

Replace `<storage-class>` with the name of your `ReadWriteMany` storage class.
Set `daemonset.nriHostNamespace` to the host namespace that contains the
vCluster. The Helm release runs in the separate `snapshot` namespace inside
the vCluster.

```bash
RWX_CLASS='<storage-class>'
helm install snapshot oci://ghcr.io/ai-dynamo/snapshot/snapshot \
  --kubeconfig "${RUN_DIR:?}/kubeconfig" \
  --version 0.4.1 --namespace snapshot --create-namespace \
  --set-string daemonset.nriHostNamespace="${HOST_NAMESPACE:?}" \
  --set-string storage.pvc.storageClass="$RWX_CLASS" \
  --set storage.pvc.size=64Gi --wait --timeout 15m
kubectl get pods,pvc --namespace snapshot
```

Check that the operator and node agent Pods are ready and `snapshot-pvc` is
`Bound`.

## 4. Checkpoint and Restore the Replica

In v0.4.1, the examples are in `docs/using-snapshot`. Create a workload namespace
and a model cache. The local patch requests 10 GiB for this small model
and leaves the example file unchanged.

```bash
cd docs/using-snapshot
export WORKLOAD_NAMESPACE=vllm-demo
kubectl create namespace "$WORKLOAD_NAMESPACE"
kubectl patch --local --filename model-cache-pvc.yaml --type merge \
  --patch "spec:
    storageClassName: $RWX_CLASS
    resources:
      requests:
        storage: 10Gi" --output yaml \
  | kubectl apply --namespace "$WORKLOAD_NAMESPACE" --filename -
```

Run steps 2 through 4 of
[Quickstart: Checkpoint and Restore One Pod](quickstart.md#2-prepare-the-workload)
from this directory. They create the ConfigMap, wait for the `SnapshotJob`
to complete, and start a replica from the snapshot.

Check that `nvidia.com/Restored` is `True`. Then read the text that vLLM
generated after it resumed.

```bash
kubectl exec --namespace "$WORKLOAD_NAMESPACE" deployment/vllm-1gpu-restored \
  -- cat /tmp/vllm-restore-ready
```

## 5. Clean Up

Remove the workload before you uninstall Snapshot. Each command uses the
vCluster kubeconfig so that you can repeat the step from the host context.
Helm retains the snapshot volume, so delete its claim separately.

```bash
kubectl delete namespace "${WORKLOAD_NAMESPACE:?}" \
  --kubeconfig "${RUN_DIR:?}/kubeconfig" --ignore-not-found
helm uninstall snapshot --namespace snapshot --wait \
  --kubeconfig "${RUN_DIR:?}/kubeconfig" --ignore-not-found
kubectl delete pvc snapshot-pvc --namespace snapshot \
  --kubeconfig "${RUN_DIR:?}/kubeconfig" --ignore-not-found
```

Switch back to the host and check the context and namespace.

```bash
export KUBECONFIG="${HOST_KUBECONFIG:?}"
kubectl config current-context
kubectl get namespace "${HOST_NAMESPACE:?}"
```

Delete only the vCluster and host namespace you created in step 2. The port
forward stops when the vCluster Pod exits. Remove the temporary files.

```bash
helm uninstall vcluster-hpm --namespace "${HOST_NAMESPACE:?}"
vcluster delete "${HOST_NAMESPACE:?}" --namespace "${HOST_NAMESPACE:?}"
kubectl delete namespace "${HOST_NAMESPACE:?}" --ignore-not-found
rm -f "${RUN_DIR:?}/kubeconfig" \
  "$RUN_DIR"/.snapshot-e2e-vcluster-port-forward.{log,pid}
rmdir "$RUN_DIR"
```

## Next Steps

Use these guides for other workloads or restore failures.

- [Using Snapshot](../using-snapshot/README.md) - Choose another workload.
- [Troubleshoot Restores](../troubleshooting/restores.md) - Check a failed restore.
