# Snapshot E2E

This directory contains the Python helpers and pytest tests used to run Snapshot
end-to-end checks against a Kubernetes cluster.

## Requirements

- `uv`
- `kubectl` and Helm with `--reset-then-reuse-values` (provided by the pinned toolchain)
- For CI/vCluster mode: `vcluster`
- A GPU Kubernetes cluster with `RuntimeClass/nvidia`, GPU Operator `26.3.0+`,
  MIG disabled on the target GPU nodes, kernel-mode driver `580+`, CUDA
  user-mode driver (`libcuda.so`) `615+`, and a storage class
  that can provision `ReadWriteMany` volumes

Set `SNAPSHOT_E2E_STORAGE_CLASS` when the cluster default cannot provision RWX
claims. The AKS workflow uses `azurefile-csi`; local runs default to the
cluster's default storage class.

Set `SNAPSHOT_E2E_AVOID_MIG=true` on clusters that serve both MIG-capable
and non-MIG GPU pools, so workload pods pin the non-MIG pool the way host
preflight does. Clusters with one GPU pool do not expose
`nvidia.com/mig.config` at all, and selecting on a label the nodes lack leaves
every workload pod unschedulable — so this stays off by default.

Pass `--helm-set KEY=VALUE` to `setup.py` (repeatable, or
`SNAPSHOT_E2E_HELM_SET` with one assignment per line) to override chart values
the installer does not set itself, such as image repositories for images that
were built locally rather than published. Assignments reach `helm --set`
unchanged and follow its syntax, so a literal comma in a value has to be
escaped as `\,`.

## Policy-managed node cache tests

Run one suite at a time. These tests change Helm settings and node labels,
restart agents and delete test-owned objects. Use a disposable cluster with
the candidate CRDs, chart and images installed together. Use the installer
that records the chart. Each node needs its own cache filesystem. The
fixture configures the release once for the module. Each test starts only
when the cluster has no cache policy and no managed copy. The fixture saves
the original values in memory and creates a unique cache root. It never logs
the saved values.

On a prepared single-node CPU cluster with a PVC, run the serial cases.

```bash
export SNAPSHOT_E2E_DISPOSABLE_RELEASE=true SNAPSHOT_E2E_STORAGE=pvc SNAPSHOT_E2E_CPU_ONLY=true
uv run --locked --project e2e pytest e2e/tests/test_node_cache_policy.py -m "cpu and serial" -vv
```

For two-node CPU tests, install with `storage.nodeCache.enabled=false`.
Set `SNAPSHOT_E2E_K3D_CLUSTER` to the actual disposable k3d cluster name.
The pause helper verifies the node names before it wraps CRIU.

```bash
export SNAPSHOT_E2E_DISPOSABLE_RELEASE=true SNAPSHOT_E2E_STORAGE=pvc SNAPSHOT_E2E_CPU_ONLY=true
export SNAPSHOT_E2E_POD_GROUPS=true SNAPSHOT_E2E_PAUSE_CRIU=true
uv run --locked --project e2e pytest e2e/tests/test_node_cache_policy.py -m pod_group -vv
```

For S3, use a separate shell and the multi-store installation with MinIO
from the S3 workflow. The import test needs a named store with `Retain`.
Inspection Pods mount only the local cache. A PR runs the last-policy,
imported-copy, and fill-with-restore cases. Nightly and manual runs include
all eight S3 cache cases, with the capacity case last.

```bash
export SNAPSHOT_E2E_DISPOSABLE_RELEASE=true SNAPSHOT_E2E_STORAGE=s3 SNAPSHOT_E2E_MULTI_STORE=true
uv run --locked --project e2e pytest \
  e2e/tests/test_node_cache_policy.py::test_the_last_policy_removes_an_s3_node_cache_copy \
  e2e/tests/test_node_cache_policy.py::test_an_s3_node_cache_copy_survives_disable_and_refills_after_object_reset \
  e2e/tests/test_node_cache_policy.py::test_a_deleted_s3_copy_is_missing_and_restores_read_the_store \
  e2e/tests/test_node_cache_policy.py::test_an_s3_copy_withdrawn_during_its_fill_is_gone_after_an_agent_restart \
  e2e/tests/test_node_cache_policy.py::test_an_s3_fill_and_a_store_restore_on_one_node_both_succeed \
  e2e/tests/test_node_cache_policy.py::test_a_manual_s3_copy_is_cleared_before_the_first_fill \
  e2e/tests/test_node_cache_policy.py::test_imported_s3_snapshots_use_the_local_content_directory \
  e2e/tests/test_node_cache_policy.py::test_an_s3_copy_over_the_size_limit_fails_and_the_other_copy_stays -vv
```

The two-node cases change node labels and observe Store grants through
release. An empty directory on one node blocks the first fill. The other node
uses the slot before the first gets a fresh grant and restores from its copy.
The tests also pause a reader during removal and check the source of a
second restore with and without reselection. They create both restore Pods
before releasing CRIU, then check each restored application after release. Each restore must recover the
application state and report the expected source for that Pod UID.
The workflows fail on skipped or deselected required cases.

JUnit records the observed withdrawal timing. A fill can finish before
withdrawal. The S3 case checks a store restore and a fill but cannot force
overlap or exhaust the broker's local slots. Component tests cover late
grant writes, restart during removal, reselection before removal confirmation
and forced S3 contention. Collection alone does not exercise a cluster.

Cleanup releases CRIU before it deletes restore Pods. It deletes the helper and
restore Pods only by the UID that it created. It restores management if
necessary, withdraws policies, and checks that the managed files are gone.
It cleans run-owned residue and restores labels. After the module, it rolls
back Helm and verifies the original settings. If the runner is killed, tear
down that disposable cluster. Never erase another cache to recover a test.

Cache tests opt into bounded Pod requests for setup, restores, restart, and
cleanup. Other suites keep their request defaults. Connection and read time are
bounded separately. Waits inside the CRIU gate share one deadline. Exec streams
bound socket read inactivity after they connect. The installed Kubernetes SDK
does not pass the per-call timeout to the WebSocket handshake. That handshake,
DNS resolution, and credential refresh, transport retries, and a peer that
continually sends a partial frame can outlast a polling deadline. The job
timeout remains the final bound for those transport limits.

## Modes

### CI Mode

The GitHub workflow creates a temporary vCluster, installs the Snapshot chart
there, runs the environment check, then runs the snapshot lifecycle tests.

The workflow resolves the latest published Snapshot operator/agent image tag and
passes it through `SNAPSHOT_E2E_SNAPSHOT_TAG`.

The GPU suites share one host cluster, and each installs a Snapshot agent on
every GPU node. Before a GPU, framework, or upgrade suite creates its vCluster,
`snapshot_e2e.infra.suite_slot` creates the suite's host namespace and waits
for a suite slot. Suites start in the order their host namespaces were created.
The slot count is how many suites fit in the room other workloads leave on the
tightest GPU node and in the free GPUs on the nodes the suite's workloads can
use. Once two or more fit, one is kept as headroom. When the count cannot be
worked out, because the nodes or Pods cannot be read, no GPU node qualifies, or
a request cannot be parsed, the suite keeps its last count, or uses 6 slots if
it has none yet. A suite waiting for a slot logs how the count was worked out.
A suite that finds no slot in 175 minutes fails with a `No suite slot` error
that names the suites holding the slots. A suite that
cannot list the host namespaces keeps waiting and tries again. A suite that is
not allowed to list them runs without a slot and warns
`Running without a suite slot`.

To see the suites in line, oldest first, run this against the host cluster:

```bash
kubectl get namespaces -l snapshot-e2e=true --sort-by=.metadata.creationTimestamp
```

A suite frees its slot when its cleanup deletes its host namespace, even when
the suite fails or is cancelled. A run that loses its runner keeps its slot
until a later suite deletes host namespaces older than 12 hours.

Each suite's vCluster control plane requests 500m CPU and 1 GiB of memory. The
scheduler puts it on a node with no other suite's control plane when it can.
The slot count uses only the room on the GPU nodes.

### Pull requests

Pull requests are tested by `e2e-pr.yaml` on their copy-pr-bot mirror branch
(`pull-request/<number>`), because the GPU runners accept push events but not
`pull_request`. A pull request from a trusted author with signed commits is
mirrored automatically; any other needs a maintainer's `/ok to test <sha>`.

On each mirror push the workflow first checks whether the pull request touches
the images, chart, CRDs, harness, or these workflows, comparing against where it
branched from `main`. If it does, the operator, agent, and pagebroker images
are built from the mirrored commit and pushed to GHCR as
`v0.0.0-pull-request-<number>-g<sha8>`. The CPU suite installs those images
rather than main's. The GPU suite in `e2e.yaml` and the framework suites in
`e2e-frameworks.yaml` run only once the CPU suite succeeds, and install the
same images. The snapshot store tests in `e2e-cpu-stores.yaml` install the
same images on a k3d cluster, and the GPU and framework suites also wait for
them. The suites install them under a tag that
the `Verify candidate images` job adds for each run attempt,
`v0.0.0-pull-request-<number>-g<sha8>-<run_id>-<run_attempt>`. A re-run pushes
new images under the per-commit tag, and a node that resolved that tag in an
earlier attempt can keep returning the earlier images. Each suite receives the
build recorded in `SNAPSHOT_E2E_IMAGE_DIGESTS`, a JSON object keyed `operator`,
`agent`, and `pagebroker`. With it set, `setup.py` uses `imagePullPolicy: Always` and verifies the running content against the recorded image's platform manifest. Registry mirrors and provenance-only differences do not cause a mismatch. Registry reads allow three attempts for transient failures; different content or a failed lookup fails setup.

The native GPU workflow runs independent lifecycle tests with two workers, then runs `serial` tests alone. Both phases report test durations and upload JUnit results.

The `PR E2E` check passes only when every suite the change needed passed, or
when the change needed none of them. The scheduled registry prune deletes
pull request images seven days after they are pushed.

### CPU Mode (k3d)

On a pull request, `e2e-cpu.yaml` builds no image. The k3d node pulls the candidate agent and PageBroker images from GHCR, and the installer checks their digests. The CPU tests need an operator with the test hooks, which the candidate operator does not have. The `Build operator image with test hooks` job of `e2e-pr.yaml` builds it from the start of the run and passes it as a workflow artifact. The CPU job imports that image into the node. The `Verify agent restore bundle` job of `e2e-pr.yaml` checks the restore bundle against an older userspace.

A manual run of `e2e-cpu.yaml` builds the operator, agent, and PageBroker images while creating a k3d cluster. It pushes the images to the cluster's disposable registry and waits for all four tasks before installing the chart. `hack/ci-prepare-cpu-e2e.sh` reports a failed worker's name and exit status, stops its peers, and retains logs on failure or cancellation. The phase summary counts preparation once and lists overlapping image builds separately. Image builds share `hack/ci-build-image.sh` with the build action and only read the standard image caches.

The single-node job runs `pytest -m cpu`. Ordinary CPU tests use three workers; serial tests run alone. Older-runtime tests without the restore proxy run afterwards.

The CPU workflow and local runner set `SNAPSHOT_E2E_CPU_ONLY=true`. This
mode requires direct setup and ready, schedulable nodes.
Workloads do not select GPU-labelled nodes, and the chart overrides clear the
agent's GPU-node selector. GPU workloads are rejected in this mode.

The single-node job uses a `ReadWriteOnce` claim. The two-node job sets
`SNAPSHOT_E2E_POD_GROUPS=true`, enables pod groups in the chart, and uses a
`ReadWriteMany` claim. Its hostPath PV points at the same host directory on both
k3d nodes. To run this job manually, select `pod_groups` in the CPU workflow.
The job restores both members on swapped nodes. Its TCP cases check queued
data, port changes, sidecar reconnection, and cleanup after a member fails.
The workflow sets `SNAPSHOT_E2E_PAUSE_CRIU=true` to delay CRIU workers on the
disposable agents. The tests temporarily wrap the CRIU binaries and run one
case at a time. Enable this only on the disposable two-node CPU cluster named
by `SNAPSHOT_E2E_K3D_CLUSTER`.

The job also checks coordinator
reconnection after kubelet token rotation, and refusal of wrong-node,
wrong-audience, and expired tokens. Allow about ten minutes for token expiry.

The agent chart still defaults to `RuntimeClass/nvidia`, so the disposable k3d
helper maps that class to `runc`. Removing this runtime-class shim is separate
work.

The script stops there. It does not install Snapshot and does not create the
checkpoint claim — `setup.py` does both, the same way it does for a GPU cluster.
What the script does contribute is `hack/k3d-cpu-e2e.sh helm-set`, which prints
the chart values this cluster needs (k3s keeps containerd outside the
conventional paths, and a single node has to fit the workload pods) in the
newline-separated form `SNAPSHOT_E2E_HELM_SET` accepts.

The single-node job starts with the manual node cache enabled on the directory
that k3d bind-mounts into the node. The existing manual-copy tests use that
directory. The two-node workflow overrides caching to off at installation;
policy tests then enable their own node-local directories. The shared checkpoint
PV is separate from these cache directories.

`make cpu-e2e` runs the whole sequence on a linux/amd64 Docker host — build,
cluster, install, tests — and deletes the cluster afterwards:

```bash
make cpu-e2e                                     # the whole thing
SNAPSHOT_E2E_KEEP_CLUSTER=true make cpu-e2e      # leave the cluster up to debug
SNAPSHOT_E2E_SKIP_BUILD=true bash hack/cpu-e2e.sh -m cpu -k restores
```

`SNAPSHOT_E2E_SKIP_BUILD` reuses the images a previous run pushed to the local
registry, so it needs a run that left that registry behind: the
`SNAPSHOT_E2E_KEEP_CLUSTER=true` line above, since a plain `make cpu-e2e`
deletes it along with the cluster. A skip-build run leaves it up in turn, so you
can iterate on one set of images; `k3d registry delete k3d-snapshot-registry`
discards them.

The suite builds the agent for linux/amd64 and needs an amd64 Docker daemon, so
it does not work on an Apple Silicon Mac.

When running the stages separately against the k3d helper cluster, also export
`SNAPSHOT_E2E_MODE=direct` and `SNAPSHOT_E2E_CPU_ONLY=true` for installation,
environment checks, and tests.

Each stage stands alone. Against a cluster that already runs Snapshot, set
`KUBECONFIG` and run `pytest -m cpu` on its own; against a clean cluster, run
the `setup.py` phases below and then the tests.

`SNAPSHOT_E2E_REQUIRED_TESTS` names the cases the job exists to prove, as a
comma-separated list of test names. Any name the run deselects, or that skips,
fails the run; a parametrized function can be named bare, which requires every
one of its cases, or by case ID to require just that one. Without it, dropping
a `cpu` marker would leave the check green while it tested no round trip at
all, because pytest exits 0 for a suite that ran nothing it was asked for. It
is unset for local runs, where skipping is legitimate.

### CPU restore-failure qualification

The existing damaged-checkpoint test normally passes when restore reports
`RestoreFailed` while the snapshot remains Ready. It is a required CPU case.
To prove an unexpected restore failure also makes the actual check red, use
`workflow_dispatch` with `qualify_restore_failure=true` on a disposable
candidate run. This changes that test's expectation to `RestoreSucceeded`
after corrupting only its own checkpoint inventory; the success wait is
limited to 60 seconds. The CPU job must fail, retain its failure diagnostics,
and still delete the k3d cluster. Its separate qualification step reads the
pytest JUnit report and accepts only the damaged-checkpoint case failing with
the unexpected terminal `RestoreFailed` assertion, with no other test failures
or errors. A missing report, a different failure, or an unexpectedly green
pytest run does not qualify failure propagation.
Normal PR runs always disable the probe.

For a separately authorized disposable local CPU cluster, set
`SNAPSHOT_E2E_CPU_ONLY=true` and
`SNAPSHOT_E2E_RESTORE_FAILURE_PROBE=true` when running the same test. The probe
rejects non-CPU mode and invalid boolean values before capture. Do not use it
against customer or shared checkpoint data. It does not add a second runner
or change the normal restored-state assertions.

### Snapshot store tests

`tests/test_snapshot_stores.py` checks `SnapshotStore` objects on two claims.
It needs an install that lists a second claim and binds new contents to stores.
Set `SNAPSHOT_E2E_MULTI_STORE=true` for the `snapshot-install` phase and for
the pytest run. The flag `--multi-store` of the installer creates the claim but
does not set the variable, so pytest skips the tests unless you export it. The
installer then creates a second claim,
`snapshot-pvc-extra` (`SNAPSHOT_E2E_EXTRA_PVC_NAME`), with the same size,
storage class and access mode as the first claim. It also sets
`storage.pvc.claimNames`, `operator.bindNewContents=true` and
`pageBroker.artifactAddressing=true`. The k3d helper creates the volume of the
second claim. The installer waits for the second claim to be `Bound` and fails
when its storage class has `volumeBindingMode: WaitForFirstConsumer`. Without
the variable, the tests skip. The `e2e-cpu-stores.yaml` workflow and the GPU
workflow set it.

On a pull request, the `CPU / Snapshot stores` job runs these tests. It is the
`e2e-cpu-stores.yaml` workflow. The job creates the same k3d cluster as the CPU
checkpoint/restore job, but it builds no image and starts no registry. The node
pulls the candidate images of the commit from GHCR, and the installer checks
their digests. The job runs the tests that are not `serial` with three workers,
then the `serial` tests alone. It lists every test of the file as required. The
CPU checkpoint/restore job does not set the variable, so the tests skip there.

The tests create their own stores, named after the test run, each in its own
directory of a claim. They remove them at the end. The tests that change chart
values with `helm upgrade --reuse-values` (the default store, binding off) or
wait for the operator's sweep are `serial`. The default store
is `default`; set `SNAPSHOT_E2E_DEFAULT_STORE_NAME` when the install names it
differently. `SNAPSHOT_E2E_CHART_REF` and `SNAPSHOT_E2E_CHART_VERSION` name the
chart that those upgrades use, the same as for the installer. When the installer
ran with `--chart-ref`, the upgrades use that chart.

`tests/test_shared_snapshot_import.py` checks the import of a snapshot with a
`SharedSnapshot`. It needs the same install, and the job runs it in the pass
that is not `serial` and lists it as required. The test takes a snapshot into a
store with `reclaimPolicy: Retain` and deletes the `PodSnapshot`, so only the
store holds the snapshot. It imports the snapshot by its artifact handle and
restores it in a namespace that the `SharedSnapshot` allows. A `PodSnapshot`
in a namespace that is not allowed stays not `Ready`. At the end the test
deletes the `SharedSnapshot` and checks that the store kept its files. The
test creates one namespace, named after the test run, and removes it at the
end. A second store on the same location is refused, so the test cannot use
two stores as two clusters do.

`tests/test_shared_snapshot_namespaces.py` checks a `SharedSnapshot` that names
a `PodSnapshot` of the cluster. The job runs it in the same pass and lists it
as required. The test restores the snapshot in another namespace. Then it
deletes the `PodSnapshot` that took the checkpoint and restores again. At the
end it deletes the last user and waits until the store removed the data.

No test checks that an agent rollout stops at the first pod when a listed claim
cannot mount. The check needs a cluster with more than one agent node, because
on one node the first pod is the only pod.

The E2E install sets `operator.artifactCleanup.scanInterval=5s`. A content
deletion removes the recorded artifacts and leaves the rest of the directory to
the next sweep, so the tests that wait for a directory to go allow for a sweep.

On a cluster with more than one agent node, the second store's restore runs on
another node than its checkpoint. The k3d cluster has one node, so both run on
it.

### Framework tests over S3 (GPU)

The `vllm-s3` job of `e2e-frameworks.yaml` runs the vLLM guide workload on the
GPU cluster with Snapshot installed against an S3-compatible store instead of the
checkpoint volume. It runs in parallel with the three checkpoint-volume jobs. It is
the same test as theirs (`test_frameworks.py`) with `SNAPSHOT_E2E_STORAGE=s3`, and
it records its benchmark result under the case `vllm-s3`, so it does not replace
the checkpoint-volume vLLM result. The `framework` input selects it with `vllm-s3`.

The store runs in the vCluster as a pod. `python -m snapshot_e2e.s3 deploy` creates
it with the credentials Secret and a default bucket, then prints the chart values, one
`KEY=VALUE` per line, with the node address the chart reaches the store at. It needs
`SNAPSHOT_E2E_S3_ACCESS_KEY` and `SNAPSHOT_E2E_S3_SECRET_KEY`, because the store listens
on the node network and must not use a default login; the workflow generates both per job.
The store runs on the host
network, where the agent pod, which hosts PageBroker, runs too and reaches it at
the node address. The job derives `SNAPSHOT_E2E_S3_PORT` and
`SNAPSHOT_E2E_S3_CONSOLE_PORT` from the run id, so two runs on one node do not collide. In S3 mode
the test needs no S3 client of its own: it checks the descriptor in the
PodSnapshotContent status and that nothing was written to the checkpoint volume.

### Snapshot store tests over S3 (GPU)

The `e2e-s3-stores` job of `e2e.yaml` installs Snapshot against the in-cluster S3
store, like the `vllm-s3` job, and also sets `SNAPSHOT_E2E_MULTI_STORE=true`.
It runs `tests/test_snapshot_stores_s3.py` and
`tests/test_shared_snapshot_import_s3.py`, which skip unless
`SNAPSHOT_E2E_STORAGE=s3`. The tests create stores in prefixes of the bucket of
the default store. The job lists them as required.

- `test_two_s3_stores_and_a_pvc_store_each_checkpoint_and_restore`: two S3 stores
  and a PVC store on the second claim. One S3 store uses the bucket and the
  Secret of the install. The other uses a bucket and a MinIO user of its own, so
  its restores need another session of the native reader. Each store takes a
  checkpoint and restores on another node when the cluster has one. Then each
  snapshot is deleted, and the test waits until its data is gone from its store.

- `test_an_imported_s3_snapshot_restores_in_a_namespace_that_the_import_allows`:
  the import test of `tests/test_shared_snapshot_import.py`, with a store in a
  prefix of the bucket.

The S3 store of the fixture has no workload identity and no credential endpoint,
so a store without a Secret is not tested here. The CA bundle check does not
need the fixture: `test_an_s3_store_whose_ca_bundle_differs_from_the_startup_bundle_is_refused`
runs in the CPU job.

### Local Direct Mode

Use direct mode when `KUBECONFIG` already points at the cluster where Snapshot
should be installed and tested.

Direct mode uses the real cluster, so an existing Snapshot Helm release with the
same release name must either be reused or uninstalled first. The chart owns
cluster-scoped RBAC names such as `snapshot-operator`, and Helm cannot import
those from a release in another namespace.

```bash
export SNAPSHOT_E2E_MODE=direct
export SNAPSHOT_E2E_TEST_NAMESPACE=snapshot-e2e
export SNAPSHOT_E2E_SNAPSHOT_TAG=<published-snapshot-tag>
unset SNAPSHOT_E2E_TARGET_KUBECONFIG

uv run --project e2e python -m snapshot_e2e.infra.setup --phase host-preflight
uv run --project e2e python -m snapshot_e2e.infra.setup --phase snapshot-install
uv run --project e2e python -m snapshot_e2e.infra.setup --phase snapshot-ready

uv run --project e2e pytest e2e/tests -m environment -vv
uv run --project e2e pytest e2e/tests/test_snapshot_lifecycle.py -vv -s
uv run --project e2e pytest e2e/tests/test_snapshotjob.py -vv -s
```

When finished, uninstall the Snapshot release and delete the checkpoint PVC:

```bash
uv run --project e2e python -m snapshot_e2e.infra.setup --phase snapshot-uninstall
```

The uninstall phase leaves the namespace in place. Delete it explicitly if it is
only used for this e2e run.

### Local vCluster Mode

Use vCluster mode to reproduce the CI layout from your own kubeconfig. Keep the
host kubeconfig and generated vCluster kubeconfig separate: the host kubeconfig
is used to create/connect to the vCluster, and `SNAPSHOT_E2E_TARGET_KUBECONFIG`
is the generated kubeconfig used by pytest.

```bash
export SNAPSHOT_E2E_MODE=vcluster
export SNAPSHOT_E2E_HOST_KUBECONFIG="$HOME/.kube/config"
export KUBECONFIG="$SNAPSHOT_E2E_HOST_KUBECONFIG"
export SNAPSHOT_E2E_HOST_NAMESPACE=snapshot-e2e-manual-$(date +%s)
export SNAPSHOT_E2E_VCLUSTER_NAME="$SNAPSHOT_E2E_HOST_NAMESPACE"
export SNAPSHOT_E2E_TEST_NAMESPACE=snapshot-e2e
export SNAPSHOT_E2E_TARGET_KUBECONFIG="$(mktemp -t snapshot-e2e-kubeconfig.XXXXXX)"
export SNAPSHOT_E2E_SNAPSHOT_TAG=<published-snapshot-tag>

uv run --project e2e python -m snapshot_e2e.infra.setup --phase host-preflight
uv run --project e2e python -m snapshot_e2e.infra.setup --phase vcluster
uv run --project e2e python -m snapshot_e2e.infra.setup --phase snapshot-install
uv run --project e2e python -m snapshot_e2e.infra.setup --phase snapshot-ready

KUBECONFIG="$SNAPSHOT_E2E_TARGET_KUBECONFIG" kubectl get pods -n "$SNAPSHOT_E2E_TEST_NAMESPACE"

export KUBECONFIG="$SNAPSHOT_E2E_TARGET_KUBECONFIG"
uv run --project e2e pytest e2e/tests -m environment -vv
uv run --project e2e pytest e2e/tests/test_snapshot_lifecycle.py -vv -s
uv run --project e2e pytest e2e/tests/test_snapshotjob.py -vv -s
```

If the generated target kubeconfig is missing or points at the host context,
regenerate it from the host kubeconfig:

```bash
export KUBECONFIG="$SNAPSHOT_E2E_HOST_KUBECONFIG"
kubectl port-forward \
  -n "$SNAPSHOT_E2E_HOST_NAMESPACE" \
  "svc/$SNAPSHOT_E2E_VCLUSTER_NAME" \
  8443:443 \
  > .snapshot-e2e-vcluster-port-forward.log 2>&1 &

vcluster connect "$SNAPSHOT_E2E_VCLUSTER_NAME" \
  --namespace "$SNAPSHOT_E2E_HOST_NAMESPACE" \
  --server https://127.0.0.1:8443 \
  --print > "$SNAPSHOT_E2E_TARGET_KUBECONFIG"
chmod 0600 "$SNAPSHOT_E2E_TARGET_KUBECONFIG"
```

When finished with a local vCluster run, clean up explicitly:

```bash
uv run --project e2e python -m snapshot_e2e.infra.setup --phase snapshot-uninstall

export KUBECONFIG="$SNAPSHOT_E2E_HOST_KUBECONFIG"
helm uninstall vcluster-hpm -n "$SNAPSHOT_E2E_HOST_NAMESPACE" --ignore-not-found
vcluster delete "$SNAPSHOT_E2E_VCLUSTER_NAME" -n "$SNAPSHOT_E2E_HOST_NAMESPACE"
kubectl delete namespace "$SNAPSHOT_E2E_HOST_NAMESPACE" --ignore-not-found
rm -f "$SNAPSHOT_E2E_TARGET_KUBECONFIG"
```

## Installing a Published Version

`snapshot-install` installs the local `./charts/snapshot` by default. To install
a published release or main build instead, point it at the chart in GHCR:

```bash
export SNAPSHOT_E2E_SNAPSHOT_TAG=v0.1.0
export SNAPSHOT_E2E_CHART_REF=oci://ghcr.io/ai-dynamo/snapshot/snapshot
export SNAPSHOT_E2E_CHART_VERSION=0.1.0

uv run --project e2e python -m snapshot_e2e.infra.setup --phase snapshot-install
```

The chart version is the image tag without the leading `v`. Main builds use
`v0.0.0-g<sha8>` images and chart version `0.0.0-g<sha8>`.

`hack/resolve-snapshot-image-tag.py` resolves which versions to upgrade from
and checks that their operator and agent images and chart are published. It
prints a JSON list of `{tag, chart_version}` and drops the version under test:

```bash
# Latest published release
python3 hack/resolve-snapshot-image-tag.py --from ""
# Newest published patch release of each of the last 3 minor versions
python3 hack/resolve-snapshot-image-tag.py --from-minor-versions 3
# Specific release tags and main commits
python3 hack/resolve-snapshot-image-tag.py --from v0.1.0,1a2b3c4d
```

Only main and release-branch commits are published, so a feature-branch commit
cannot be used. Set `GH_TOKEN` to avoid GitHub API rate limits.

A version you name with `--from` must be published, or the script fails. When
the script picks the releases itself, it passes over a release that has no
images or chart in GHCR and prints a warning. It then takes the next patch
release down in the same minor version, and leaves out a minor version that has
no published release.

## Upgrade Tests

`tests/test_upgrade.py` checks that state created on an older Snapshot version
survives an upgrade. Install the older version from GHCR first, then run the
test. The test performs the upgrade itself, to the chart in this checkout.

`SNAPSHOT_E2E_SNAPSHOT_TAG` names the version being installed, so it is the old
version for `snapshot-install` and the new version for the test:

```bash
export SNAPSHOT_E2E_UPGRADE_FROM_TAG=v0.1.0
export UPGRADE_TO_TAG=<published-main-tag>

# 1. Install the old version from GHCR
SNAPSHOT_E2E_SNAPSHOT_TAG="$SNAPSHOT_E2E_UPGRADE_FROM_TAG" \
SNAPSHOT_E2E_CHART_REF=oci://ghcr.io/ai-dynamo/snapshot/snapshot \
SNAPSHOT_E2E_CHART_VERSION="${SNAPSHOT_E2E_UPGRADE_FROM_TAG#v}" \
  uv run --project e2e python -m snapshot_e2e.infra.setup --phase snapshot-install
SNAPSHOT_E2E_SNAPSHOT_TAG="$SNAPSHOT_E2E_UPGRADE_FROM_TAG" \
  uv run --project e2e python -m snapshot_e2e.infra.setup --phase snapshot-ready

# 2. Create state, upgrade to the new version, and validate
SNAPSHOT_E2E_SNAPSHOT_TAG="$UPGRADE_TO_TAG" \
  uv run --project e2e pytest e2e/tests/test_upgrade.py -m upgrade -vv -s
```

A run has three phases:

1. **PreUpgrade:** each selected scenario creates its state on the old version,
   such as a source pod and a ready `PodSnapshot`.
2. **Upgrade:** `helm upgrade` to the new version using the local chart.
   `test_upgrade_completed` checks the release is deployed, the operator and
   agent run the new images with no restarts or panics, pagebroker runs next
   to every upgraded agent exactly when the new chart deploys it, the CRD
   installer succeeded, and the served CRDs match `api/v1alpha1/crds`.
3. **PostUpgrade:** `test_global_invariants` checks every pre-upgrade snapshot
   is still Ready and still has its artifacts on the PVC. Then each scenario
   validates its own state in `test_post_upgrade[<scenario>]`.

The store scenarios check the default store and the snapshot stores:

| Scenario | Profile | What it checks after the upgrade |
| --- | --- | --- |
| `default-store-after-upgrade` | `basic` | The default store exists, is `Ready`, and names the claim of the old install. The operator sets the default store name, no listed claims, and no store binding |
| `pre-upgrade-snapshot-gets-origin` | `basic` | A snapshot from before the upgrade gets `.origin`, restores, and its directory stays after its content is deleted when a `.retained` file made by hand exists |
| `named-store-after-upgrade` | `all` | After a full upgrade, a store in a directory of the default claim takes a snapshot that restores. The scenario turns on `operator.bindNewContents` and `pageBroker.artifactAddressing` first |
| `old-agent-fails-closed-on-a-store` | `all` | With the agent held back (`operator-first`), a snapshot for a named store does not become `Ready` and writes nothing to the default store. After the agents roll, a new attempt works. It needs an agent from `v0.3.0` or later |

`reset-then-reuse-values` runs `default-store-after-upgrade`, so it checks that
a release upgraded with its old values gets the new chart defaults. The last two
scenarios run after all others, because they turn on store binding.

Optional settings:

| Variable | Default | Meaning |
| --- | --- | --- |
| `SNAPSHOT_E2E_UPGRADE_PROFILE` | `basic` | `basic` runs the core scenarios; `all` runs every scenario |
| `SNAPSHOT_E2E_UPGRADE_SCENARIOS` | empty | Comma-separated scenario names; overrides the profile |
| `SNAPSHOT_E2E_UPGRADE_CONFIG` | `full` | How the upgrade is performed, see below |

Upgrade configs:

| Config | What it does |
| --- | --- |
| `full` | `helm upgrade` with the same values the install used |
| `reset-then-reuse-values` | `helm upgrade --reset-then-reuse-values` with only the image tags set: keeps the old install's values and takes new defaults from the chart. This is the documented upgrade command for users who don't pass their values again |
| `operator-first` | Sets the agent DaemonSet to `OnDelete`, then upgrades: the new operator runs against the old agents, as in a rollout where the operator finishes first |
| `agent-first` | Pauses the operator Deployment, then upgrades: the new agents run against the old operator, and the CRDs stay at the old version |

Each phase's duration is printed at the end, and appended to
`GITHUB_STEP_SUMMARY` in CI.

### Upgrade runs in CI

The **E2E Upgrade Tests** workflow (`.github/workflows/e2e-upgrade.yaml`) runs
this test once per pair of version to upgrade from, upgrade config, and scenario
profile. Each pair gets its own vCluster, installs the old version from GHCR,
and upgrades to the version under test.

The versions to upgrade from are the newest patch release of each of the last
`UPGRADE_FROM_MINOR_VERSIONS` (3) minor versions, prereleases excluded. With
fewer minor versions, the newest patch release of each existing minor version
is tested. The run passes over a release that has no images or chart in GHCR.
See [Installing a Published Version](#installing-a-published-version).

| Trigger | Profile | Configs | Skipping |
| --- | --- | --- | --- |
| Nightly (`0 8 * * *`) | `basic` | `full` | A pair is skipped when nothing under `agent`, `operator`, `api`, `charts`, `e2e`, the workflow, its actions, or the gate and resolver scripts changed since its last pass on `main` |
| Weekly (`0 13 * * 6`) | `all` | every config | None |
| Manual | `upgrade_profile` input | `upgrade_config` input; `default` uses the profile's configs | None |

The workflow-level `env` block holds these settings. `hack/upgrade-e2e-gate.py`
decides which pairs run and lists every decision in the job summary. If it
cannot read the run history from the GitHub API, every pair runs.
Only scheduled runs count toward the nightly skip rule; manual runs can test
a different target image or a reduced scenario set under the same job name.

Manual runs accept `upgrade_from` as a comma-separated list of release tags or
main commit hashes, and `snapshot_tag` for a version to upgrade to other than
the checked-out commit.

To add a scenario, subclass `UpgradeScenario` in
`snapshot_e2e/upgrade/scenarios.py`. Implement `pre_upgrade` and `post_upgrade`,
and register it in `SCENARIOS` with the profiles it belongs to.

## Restore Verification

The success tests prove restore with explicit source and restore state tokens.
The source pod starts with a source token and stores it in three places:

- CPU memory, as the worker process' in-memory token.
- Filesystem state, in `/tmp/e2e-state/file-token`.
- GPU memory, for GPU tests, in a small CUDA device allocation.

The restore pod starts with a different restore token. After restore completes,
the test verifies that the restored process and files report the source token,
not the restore token. The worker also appends periodic observations to
`/tmp/e2e-state/observations.log`; the observation count is only a liveness
check that the restored process continues running after restore.

## Framework Tests

`tests/test_frameworks.py` checkpoints and restores each framework guide
workload (`vllm`, `sglang`, `tensorrt-llm`) with the guide's own program and
manifests: source pod Ready (`ready-for-snapshot`, written only after a
pre-capture generation) → `PodSnapshot` → restore pod pinned to the source node
→ `nvidia.com/Restored=RestoreSucceeded` → `<framework>-restore-ready` →
`POST /generate` answers → the placeholder never loaded a model itself.
`triton` runs the one-GPU stock Triton recipe, which has no guide program: Pod
readiness replaces the sentinel files, and a KServe v2 inference that gives the
source's output replaces `/generate`. The eight-GPU Triton recipe has no e2e
case: `SNAPSHOT_E2E_RECIPE` accepts only `glm-5.3` and `deepseek-v4.1-flash`.

Any guide that runs a stock server has no program, so its `FrameworkSpec`
sets no restore files and names the server's API in `inference_api`, such as
the OpenAI-compatible `POST /v1/completions`. Its source pod is Ready when the
server's own readiness probe passes. The test creates the Secrets that the
framework's `FrameworkSpec` names, with random values, and copies the hooks of
the guide's `PodSnapshot` if the guide has one. The restored pod's readiness
takes the place of the restore-ready file, and the `inference_api` route
takes the place of `POST /generate`.

```bash
# one framework (CI runs one per matrix job); omit the variable for all of them
SNAPSHOT_E2E_FRAMEWORK=vllm \
  uv run --project e2e pytest e2e/tests/test_frameworks.py -vv -s

# test a different image instead of the guide's own pinned image
SNAPSHOT_E2E_FRAMEWORK=vllm SNAPSHOT_E2E_FRAMEWORK_IMAGE=<registry>/vllm-snapshot:dev \
  uv run --project e2e pytest e2e/tests/test_frameworks.py -vv -s
```

To test an [eight-GPU recipe](../docs/using-snapshot/README.md#choose-your-recipe),
set `SNAPSHOT_E2E_RECIPE` to its manifest filename without `.yaml`:

```bash
SNAPSHOT_E2E_FRAMEWORK=vllm SNAPSHOT_E2E_RECIPE=<recipe> \
  uv run --project e2e pytest e2e/tests/test_frameworks.py -vv -s
```

Use the GPU count declared in the manifest. Set `SNAPSHOT_E2E_WORKLOAD_IMAGE`
to the installed Snapshot agent image, or use the matching
`SNAPSHOT_E2E_SNAPSHOT_TAG`. The library checks require `/usr/bin/python3` on the
worker node.

Model weights come from one of two places:

- **Shared model cache** (CI): set `SNAPSHOT_E2E_MODEL_CACHE_SERVER` and
  `SNAPSHOT_E2E_MODEL_CACHE_PATH` to an NFS export holding a Hugging Face cache
  in `HF_HOME` layout (`hub/models--<org>--<model>/...`). The test creates a
  static `PersistentVolume`/`PersistentVolumeClaim` (`SNAPSHOT_E2E_MODEL_CACHE_PVC`,
  default `shared-model-cache`, distinct from the guides' own `model-cache` claim),
  mounts it at `/models` on every framework container,
  sets `HF_HOME=/models` and `HF_HUB_OFFLINE=1`, and drops the guide's download
  init container. In vCluster mode the setup enables `sync.toHost.persistentVolumes`
  so the NFS mount options reach the node. The model must already be in the cache.
  Triton reads its model repository from the `triton` directory of the cache
  (`triton/densenet_onnx/config.pbtxt` and `triton/densenet_onnx/1/model.onnx`).
- **Guide download** (default without the variables): the guides' own plumbing
  runs unchanged. Every recipe's init container downloads into the guides'
  [model cache](../docs/using-snapshot/README.md#model-cache), the `model-cache` PVC, which
  the test creates from `docs/using-snapshot/model-cache-pvc.yaml` if missing (with
  `SNAPSHOT_E2E_STORAGE_CLASS` when set) and leaves in place. This needs working
  DNS and egress from the pods. A partial or stale model cache (for example after
  a killed run) is reset by deleting that PVC; the next run recreates and refills
  it.

`tests/test_framework_manifests.py` pins the guide manifests, and the cache
rewrite, to the restore-pod contract without a cluster.

### Framework benchmark results

Every selected framework test prints a benchmark summary and writes one
versioned JSON result. CI uploads the JSON as a 30-day artifact even when the
functional test fails. Set `SNAPSHOT_E2E_BENCHMARK_DIR` to choose the local
output directory; without it, results go under the system temporary directory.

The required durations use these stable boundaries:

- `checkpoint.duration`: immediately before the `PodSnapshot` create request
  until both `PodSnapshot` and its bound `PodSnapshotContent` report Ready.
- `restore.to_traffic.duration`: the Snapshot agent's timestamp for the
  `RestoreRequested` event until the framework writes its restore-ready
  sentinel, which happens after its API is listening and its first
  post-restore generation completes. For a stock server, the end is when the
  restored pod is Ready.
- `restore.pod_create_to_traffic.duration`: immediately before restore pod
  creation until the same traffic-ready sentinel. This secondary measurement
  includes scheduling and target discovery.
- `test.total.duration` (`Full E2E test` in the console): entry into the test
  body through restored inference verification and the no-cold-start
  assertion. Failure diagnostics, fixture cleanup, and post-test benchmark
  metadata collection are excluded.

The same result separates system work from test-observation overhead with the
agent's structured durations. `checkpoint.agent.duration` and
`restore.agent.duration` are the agent totals; every reported agent phase is
also emitted as `<operation>.<phase>.duration`, including
`checkpoint.criu_dump.duration` and `restore.criu_restore.duration`.
`restore.agent_complete_to_traffic.duration` shows framework wake-up time after
the agent completes. Restore success and the traffic sentinel are watched in
one one-second polling loop. The sentinel check execs into the restore pod, so
it starts only after the `nvidia.com/Restored` condition reports
`RestoreSucceeded`: the agent restores the checkpointed process tree with its
original PIDs, and an exec session in that PID namespace during the restore
could collide with one of them. The one-second poll bounds the delay this adds.

`source.image_pull.duration` and `restore.image_pull.duration` come from the
kubelet's `Pulled` events. The companion `*_including_wait.duration` includes
kubelet queueing. A content-addressed image already present on the node is
recorded as a zero-second cache hit in `environment.imagePulls`, rather than as
a network pull.

Most durations use the test runner's monotonic clock. The restore start is
backdated once from the Kubernetes event timestamp to remove event-observation
delay, and the agent-to-traffic gap compares the agent log timestamp with the
observed traffic-ready timestamp. Both cross the boundary between the cluster's
clock and the runner's clock. The agent stamps its events with a microsecond
`eventTime`, and the `restore.requested` event in the result records
`observationDelaySeconds`, the signed gap between the agent's timestamp and the
runner's observation; a negative value means the cluster clock is ahead of the
runner, and the console summary warns when the gap is negative or larger than
a few seconds. The result also keeps the underlying events, test outcome,
source revision, framework image tag and resolved digest, model, cache mode,
and storage metadata (CSI provisioner, storage class, requested size, bound
capacity, access modes, and volume mode). Source and restore GPU model and
driver are recorded separately because restore may receive a different
physical GPU; whether it did is kept as `gpuAffinity` and `nodeAffinity`
(`same`, `different`, or `unknown`) rather than as GPU UUIDs or node names,
which are stable infrastructure identifiers and never enter a published
result: the test registers the node and agent pod names it learns with the
recorder, which replaces them with `<source-node>`, `<restore-node>`, and
`<agent-pod>` in the durable `error.message` and in every recorded collection
error (the full text still goes to the job log). The node's
`nvidia.com/gpu.product` label is recorded too and stands
in for the model when `nvidia-smi` is unavailable. Missing
boundaries remain explicit incomplete measurements and are never serialized as
zero.

Outcomes are `passed`, `failed`, `timed_out`, `skipped`, and
`infrastructure_failed`. A lifecycle wait that exhausts its budget, or a pytest
run interrupted by the workflow's timeout, is `timed_out`; other assertion
failures are `failed`; a run that never produced a pytest call report is
`infrastructure_failed`. The durable `error.message` holds only the final
exception line. Full tracebacks stay in the pytest log and the short-lived
diagnostics artifact because results are retained outside the cluster.

`snapshot_e2e.benchmark.BenchmarkSession` is intentionally independent of the
framework schema: another E2E suite can name its own case, events, and duration
measurements while producing the same result envelope.

### Benchmark history and comparison

After the matrix finishes, one CPU-only job downloads all selected framework
results and compares every completed measurement with the previous compatible
successful run and the median of the previous seven. The comparison, including
GPU, storage, image-cache state, commit, outcome, and workflow links, is written
to the GitHub Actions step summary and uploaded as another 30-day artifact.
Failed and timed-out results remain visible but do not contribute values to a
baseline. A missing or invalid matrix artifact becomes an explicit
`infrastructure_failed` result instead of disappearing from history. The
aggregation reads the artifacts of every attempt of the workflow run and keeps
the newest attempt per framework, so "Re-run failed jobs" does not turn the
frameworks that already passed into missing artifacts. A synthesized result
takes its Snapshot tag from a sibling framework result of the same run when the
aggregation job itself does not know it.

Only the scheduled workflow on `main` can publish. Pull-request mirror,
ordinary branch, and manually dispatched runs use a separate read-only job and
cannot mutate durable history. Both jobs check the history branch out through
the `.github/actions/fetch-benchmark-history` composite action, which uses the
job's own token so it works for private repositories and GitHub Enterprise
hosts. The publisher serializes updates, commits all frameworks from one
workflow in one commit, and bootstraps the data-only orphan branch
`e2e-benchmark-history` on its first successful invocation.

After a pull-request mirror or manual run completes, the trusted dashboard
workflow validates its comparison artifact and publishes a 14-day preview.
Pull requests use the stable path `/previews/pr-<number>/`; other manual runs
use `/previews/run-<workflow-run-id>/`. Each preview combines that run with a
read-only copy of nightly history. Generated preview indexes are isolated on
the `e2e-benchmark-previews` branch and never enter `e2e-benchmark-history`.
The dashboard deployment summary links to the resulting Pages URL.

#### Viewing a pull request's benchmark preview

1. Get an `E2E Framework Tests` run against your PR. The framework suites in
   `PR E2E` do not publish a preview: dispatch
   `.github/workflows/e2e-frameworks.yaml` (`workflow_dispatch`, `ref`: your
   PR's `pull-request/<number>` mirror branch, created by `copy-pr-bot`) with
   `snapshot_tag` set to the `v0.0.0-pull-request-<number>-g<sha8>` tag that
   `PR E2E` built for the commit. Dispatching against the
   `pull-request/<number>` branch (not your source branch) is what keys the
   benchmark preview to your PR.
2. Wait for it to finish, then open the **E2E Benchmark Dashboard** workflow
   run it triggers (`.github/workflows/e2e-benchmark-pages.yaml`, via
   `workflow_run`) -- filter the Actions tab to that workflow and your PR's
   commit if it's not the latest run.
3. Open that run's `deploy` job and read its summary (or the `url` shown for
   the `github-pages` environment): that's the Pages URL for
   `/previews/pr-<number>/`.
4. The preview page overlays your PR's results on the read-only nightly
   history baseline -- a "Temporary preview" banner at the top says how many
   results are yours versus durable history, and links back to the source
   workflow run. It's the same dashboard as the durable one, so the
   Measurements/Cases filters, stage breakdown charts, and run-details
   dialog all work the same way; nothing here mutates `e2e-benchmark-history`,
   and the preview expires after 14 days.

This needs GitHub Pages enabled once for the repository (**Settings → Pages →
Build and deployment → Source → GitHub Actions**) and the `E2E Benchmark
Dashboard` workflow to already exist on `main` -- `workflow_run` triggers are
evaluated from the default branch's copy of the workflow file, not the PR's,
so a preview pipeline added in the same PR it's meant to preview won't fire
until that PR merges.

Raw results are the source of truth. They are stored under:

```text
results/v1/<suite>/<case>/<test>/<year>/<month>/<day>/<run-id>-<attempt>.json
```

Derived monthly indexes live at `index/v1/<year>-<month>.ndjson`; the small
`index/manifest.json` lists chunks newest-first. Every index line carries the
raw path, the result, and a `comparisonKey`: the canonical JSON of the
comparison dimensions below, so readers group compatible results by that
string instead of re-deriving the rules. Identity is the GitHub run ID,
attempt, suite, case, and test, so publishing the same attempt again recognizes
the immutable record instead of duplicating it.

Compatible baselines have the same suite, case, test, schema and benchmark
versions, measurement unit, GPU models, framework image (the resolved digest
when the test recorded one, otherwise the tag), model, storage configuration,
model-cache mode, image-cache state, and GPU-monitoring mode. GPU UUID, node,
Snapshot commit, and Snapshot image tag stay diagnostic: they do not split the
baseline. Future suites can add stable suite-specific values under
`environment.comparisonDimensions`.

The monthly indexes and manifest can be reconstructed from a checked-out
history branch without modifying any raw result:

```bash
PYTHONPATH=e2e python3 -m snapshot_e2e.benchmark_history rebuild \
  --history-dir /path/to/e2e-benchmark-history
```

After inspecting the diff, commit and push the rebuilt `index/` directory. If
the history branch is lost, restore the raw `results/` tree from a backup or
retained workflow artifacts and run the same rebuild command; indexes alone
cannot reconstruct the raw records.

### Benchmark dashboard

The static dashboard source lives under `dashboard/`. It graphs the latest 90
days by default, exposes suite, case, GPU, outcome, channel, and measurement
filters, and compares completed points with the previous compatible run and
seven-run median. Failed and timed-out measurements remain visible as explicit
gaps instead of zero values.

The `E2E Benchmark Dashboard` workflow builds the TypeScript application from
`main` and combines it with the data-only `e2e-benchmark-history` branch plus
any unexpired pre-merge previews. A completed framework run triggers a new
Pages deployment without merging generated benchmark data into `main`. See
[`dashboard/README.md`](../dashboard/README.md) for local development and the
one-time GitHub Pages configuration.

## Framework Images

The framework e2e workloads use the programs and manifests under
`docs/using-snapshot/<framework>/` (`vllm`, `sglang`, `tensorrt-llm`). Each
framework runs the upstream image unmodified. The exact image reference is
`spec.template.spec.containers[0].image` in that framework's own
capture manifest. A guide with a program has its `app.py` mounted from a
ConfigMap (`kubectl create configmap <framework>-app --from-file=app.py -n
"${SNAPSHOT_E2E_TEST_NAMESPACE:-snapshot-e2e}"`) rather than baked into a
Snapshot-built image. `frameworks.framework_image()` reads the engine image
straight from that capture manifest, and
`framework_workloads.app_configmap()` builds the ConfigMap from the same
`app.py`.

Point `SNAPSHOT_E2E_FRAMEWORK_IMAGE` at a different image to test an
unpublished change (a fork of `vllm/vllm-openai`, for example) without
editing the capture manifest.
