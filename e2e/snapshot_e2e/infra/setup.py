# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Reusable setup orchestration for Snapshot e2e environments."""

from __future__ import annotations

import argparse
from functools import cache
import hashlib
import http.client
import json
import os
import re
import shlex
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass
from pathlib import Path
from collections.abc import Sequence
from typing import Any, Callable

import yaml
from kubernetes import client
from kubernetes.client import ApiException
from packaging.version import Version
from urllib3.exceptions import HTTPError

from snapshot_e2e import k8s, workloads
from snapshot_e2e.frameworks import SharedModelCache
from snapshot_e2e.infra import preflight


DEFAULT_MODE = "direct"
DEFAULT_TEST_NAMESPACE = "snapshot-e2e"
DEFAULT_SNAPSHOT_RELEASE = "snapshot"
DEFAULT_PVC_NAME = "snapshot-pvc"
DEFAULT_PVC_SIZE = "2Gi"
DEFAULT_EXTRA_PVC_NAME = "snapshot-pvc-extra"
DEFAULT_STORAGE_CLASS = ""
DEFAULT_VCLUSTER_K8S_VERSION = "v1.32.13"
DEFAULT_VCLUSTER_LOCAL_PORT = 8443
DEFAULT_HELM_TIMEOUT = "6m"
DEFAULT_CHART = "./charts/snapshot"
CHART_RECORD_NAME = "snapshot-e2e-chart-{release}-{namespace}-{cluster}.json"
DEFAULT_READY_TIMEOUT_SECONDS = 900
PROGRESS_INTERVAL_SECONDS = 30

SNAPSHOT_LABEL = "app.kubernetes.io/name=snapshot"
AKS_USER_NODE_LABEL = "kubernetes.azure.com/mode"
AKS_USER_NODE_VALUE = "user"
RUN_ID_LABEL = "snapshot.github/run-id"
RUN_ATTEMPT_LABEL = "snapshot.github/run-attempt"
RUNNER_NAME_ANNOTATION = "snapshot.github/runner-name"


class SetupError(RuntimeError):
    """Raised when setup cannot continue."""


@dataclass(frozen=True)
class SetupResult:
    """Setup outputs consumed by the workflow and local commands.

    target_kubeconfig is always the kubeconfig tests should use. In direct mode
    it points at the configured cluster; in vCluster mode it points at the
    generated vCluster kubeconfig.
    """

    mode: str
    host_namespace: str
    vcluster_name: str
    test_namespace: str
    target_kubeconfig: str
    snapshot_release: str
    pvc_name: str


@dataclass(frozen=True)
class SetupContext:
    workspace: Path
    host_namespace: str
    vcluster_name: str
    target_kubeconfig_value: str


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        result = setup(args) if args.phase == "all" else setup_phase(args)
    except SetupError as exc:
        print(f"ERROR {exc}", file=sys.stderr)
        return 1

    if result is None:
        return 0

    write_setup_result(args, result)
    return 0


def write_setup_result(args: argparse.Namespace, result: SetupResult) -> None:
    result_data = asdict(result)
    if args.result_file:
        result_path = Path(args.result_file)
        result_path.parent.mkdir(parents=True, exist_ok=True)
        result_path.write_text(json.dumps(result_data, indent=2) + "\n", encoding="utf-8")

    log("Snapshot e2e setup result:")
    for key, value in result_data.items():
        log(f"  {key}: {value}")


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Prepare a Snapshot e2e target cluster."
    )
    parser.add_argument(
        "--phase",
        choices=(
            "all",
            "host-preflight",
            "vcluster",
            "snapshot-install",
            "snapshot-ready",
            "snapshot-uninstall",
        ),
        default=os.environ.get("SNAPSHOT_E2E_SETUP_PHASE", "all"),
        help="Run one setup phase. Default: all.",
    )
    parser.add_argument(
        "--mode",
        choices=("direct", "vcluster"),
        default=os.environ.get("SNAPSHOT_E2E_MODE", DEFAULT_MODE),
        help="Use the current cluster directly or create a vCluster first.",
    )
    parser.add_argument(
        "--kubeconfig",
        default=os.environ.get("KUBECONFIG"),
        help="Host kubeconfig. Defaults to KUBECONFIG or standard kubeconfig lookup.",
    )
    parser.add_argument("--context", default=None, help="Optional host kube context.")
    parser.add_argument(
        "--host-namespace",
        default=os.environ.get("SNAPSHOT_E2E_HOST_NAMESPACE"),
        help="Host namespace for vCluster mode.",
    )
    parser.add_argument(
        "--vcluster-name",
        default=os.environ.get("SNAPSHOT_E2E_VCLUSTER_NAME"),
        help="vCluster release name. Defaults to the host namespace.",
    )
    parser.add_argument(
        "--test-namespace",
        default=os.environ.get("SNAPSHOT_E2E_TEST_NAMESPACE", DEFAULT_TEST_NAMESPACE),
        help=f"Namespace where Snapshot is installed. Default: {DEFAULT_TEST_NAMESPACE}.",
    )
    parser.add_argument(
        "--snapshot-release",
        default=os.environ.get("SNAPSHOT_E2E_SNAPSHOT_RELEASE", DEFAULT_SNAPSHOT_RELEASE),
        help=f"Snapshot Helm release name. Default: {DEFAULT_SNAPSHOT_RELEASE}.",
    )
    parser.add_argument(
        "--snapshot-tag",
        default=os.environ.get("SNAPSHOT_E2E_SNAPSHOT_TAG"),
        help="Operator and agent image tag for the Snapshot chart.",
    )
    parser.add_argument(
        "--chart-ref",
        default=os.environ.get("SNAPSHOT_E2E_CHART_REF") or DEFAULT_CHART,
        help=f"Snapshot chart to install: a local path or an oci:// reference. Default: {DEFAULT_CHART}.",
    )
    parser.add_argument(
        "--chart-version",
        default=os.environ.get("SNAPSHOT_E2E_CHART_VERSION") or None,
        help="Chart version for an oci:// --chart-ref, e.g. 0.1.0. Default: none.",
    )
    parser.add_argument(
        "--pvc-name",
        default=os.environ.get("SNAPSHOT_E2E_PVC_NAME", DEFAULT_PVC_NAME),
        help=f"Checkpoint PVC name. Default: {DEFAULT_PVC_NAME}.",
    )
    parser.add_argument(
        "--pvc-size",
        default=os.environ.get("SNAPSHOT_E2E_PVC_SIZE", DEFAULT_PVC_SIZE),
        help=f"Checkpoint PVC size. Default: {DEFAULT_PVC_SIZE}.",
    )
    parser.add_argument(
        "--multi-store",
        action=argparse.BooleanOptionalAction,
        default=k8s.bool_env("SNAPSHOT_E2E_MULTI_STORE"),
        help=(
            "Create a second claim and list it in the chart, bind new contents "
            "to stores, and address artifacts, so tests can use more than one "
            "snapshot store. Falls back to SNAPSHOT_E2E_MULTI_STORE."
        ),
    )
    parser.add_argument(
        "--extra-pvc-name",
        default=os.environ.get("SNAPSHOT_E2E_EXTRA_PVC_NAME", DEFAULT_EXTRA_PVC_NAME),
        help=f"Second claim for --multi-store. Default: {DEFAULT_EXTRA_PVC_NAME}.",
    )
    parser.add_argument(
        "--storage-class",
        default=os.environ.get(
            "SNAPSHOT_E2E_STORAGE_CLASS", DEFAULT_STORAGE_CLASS
        ),
        help="RWX storage class for the checkpoint PVC. Default: cluster default.",
    )
    parser.add_argument(
        "--vcluster-k8s-version",
        default=os.environ.get(
            "SNAPSHOT_E2E_VCLUSTER_K8S_VERSION", DEFAULT_VCLUSTER_K8S_VERSION
        ),
        help=f"Kubernetes version for vCluster mode. Default: {DEFAULT_VCLUSTER_K8S_VERSION}.",
    )
    parser.add_argument(
        "--vcluster-local-port",
        type=int,
        default=int(
            os.environ.get(
                "SNAPSHOT_E2E_VCLUSTER_LOCAL_PORT", DEFAULT_VCLUSTER_LOCAL_PORT
            )
        ),
        help=f"Local port for the vCluster API port-forward. Default: {DEFAULT_VCLUSTER_LOCAL_PORT}.",
    )
    parser.add_argument(
        "--target-kubeconfig",
        default=os.environ.get("SNAPSHOT_E2E_TARGET_KUBECONFIG"),
        help="Where to write the vCluster kubeconfig. In direct mode, defaults to --kubeconfig.",
    )
    parser.add_argument(
        "--helm-timeout",
        default=os.environ.get("SNAPSHOT_E2E_HELM_TIMEOUT", DEFAULT_HELM_TIMEOUT),
        help=f"Helm install timeout. Default: {DEFAULT_HELM_TIMEOUT}.",
    )
    parser.add_argument(
        "--ready-timeout-seconds",
        type=int,
        default=int(
            os.environ.get(
                "SNAPSHOT_E2E_READY_TIMEOUT_SECONDS", DEFAULT_READY_TIMEOUT_SECONDS
            )
        ),
        help=f"Readiness timeout. Default: {DEFAULT_READY_TIMEOUT_SECONDS}.",
    )
    parser.add_argument(
        "--workspace",
        default=os.environ.get("GITHUB_WORKSPACE", os.getcwd()),
        help="Workspace used for generated files. Defaults to GITHUB_WORKSPACE or cwd.",
    )
    parser.add_argument(
        "--result-file",
        default=os.environ.get("SNAPSHOT_E2E_RESULT_FILE"),
        help="Optional JSON file to write setup outputs.",
    )
    parser.add_argument(
        "--helm-set",
        action="append",
        metavar="KEY=VALUE",
        help=(
            "Extra Helm --set assignment for the Snapshot chart, repeatable. "
            "Applied after the defaults, so it can override them. Falls back to "
            "SNAPSHOT_E2E_HELM_SET, one assignment per line."
        ),
    )
    parser.add_argument(
        "--skip-host-preflight",
        action="store_true",
        help="Skip GPU Operator and GPU node preflight checks.",
    )
    return parser.parse_args(argv)


def setup_context(args: argparse.Namespace) -> SetupContext:
    """Resolve run-scoped names and kubeconfig paths before any cluster mutation."""
    if k8s.cpu_only_mode() and args.mode != "direct":
        raise SetupError("CPU-only E2E requires direct mode")
    workspace = Path(args.workspace).resolve()
    run_id = os.environ.get("GITHUB_RUN_ID", "manual")
    run_attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    default_run_name = f"snapshot-e2e-{run_id}-{run_attempt}"

    host_namespace = args.host_namespace or default_run_name
    vcluster_name = args.vcluster_name or host_namespace

    if args.mode == "vcluster":
        target_kubeconfig = Path(
            args.target_kubeconfig or workspace / ".kubeconfig-snapshot-e2e"
        ).resolve()
        target_kubeconfig_value = str(target_kubeconfig)
    else:
        # SNAPSHOT_E2E_TARGET_KUBECONFIG is vCluster-only. Ignore it in direct
        # mode so a stale localhost vCluster kubeconfig cannot shadow KUBECONFIG.
        target_kubeconfig_value = args.kubeconfig or ""

    return SetupContext(
        workspace=workspace,
        host_namespace=host_namespace,
        vcluster_name=vcluster_name,
        target_kubeconfig_value=target_kubeconfig_value,
    )


def setup(args: argparse.Namespace) -> SetupResult:
    context = setup_context(args)

    run_timed("host preflight", lambda: setup_host_preflight(args))
    if args.mode == "vcluster":
        run_timed("vCluster", lambda: setup_vcluster(args, context))
    run_timed("Snapshot install", lambda: setup_snapshot_install(args, context))
    run_timed("Snapshot readiness", lambda: setup_snapshot_readiness(args, context))
    return setup_result(args, context)


def setup_phase(args: argparse.Namespace) -> SetupResult | None:
    context = setup_context(args)
    if args.phase == "host-preflight":
        run_timed("host preflight", lambda: setup_host_preflight(args))
        return None
    if args.phase == "vcluster":
        if args.mode != "vcluster":
            raise SetupError("--phase vcluster requires --mode vcluster")
        run_timed("vCluster", lambda: setup_vcluster(args, context))
        return None
    if args.phase == "snapshot-install":
        run_timed("Snapshot install", lambda: setup_snapshot_install(args, context))
        return None
    if args.phase == "snapshot-ready":
        run_timed("Snapshot readiness", lambda: setup_snapshot_readiness(args, context))
        return setup_result(args, context)
    if args.phase == "snapshot-uninstall":
        run_timed("Snapshot uninstall", lambda: setup_snapshot_uninstall(args, context))
        return None
    raise SetupError(f"unsupported setup phase: {args.phase}")


def setup_host_preflight(args: argparse.Namespace) -> None:
    log("Loading host kubeconfig")
    preflight.load_config(args.kubeconfig, args.context)
    if args.skip_host_preflight:
        log("Skipping host preflight")
        return
    run_host_preflight()


def setup_vcluster(args: argparse.Namespace, context: SetupContext) -> None:
    """Create the virtual test cluster and write the kubeconfig used by later phases."""
    log("Loading host kubeconfig")
    preflight.load_config(args.kubeconfig, args.context)
    target_kubeconfig = Path(context.target_kubeconfig_value)
    create_host_namespace(context.host_namespace)
    ensure_vcluster_unused(context.host_namespace, context.vcluster_name)
    create_vcluster(
        context.host_namespace,
        context.vcluster_name,
        args.vcluster_k8s_version,
        model_cache=SharedModelCache.from_env(),
    )
    install_hostpath_mapper(
        context.host_namespace,
        context.vcluster_name,
        args.helm_timeout,
    )
    connect_vcluster(
        host_namespace=context.host_namespace,
        vcluster_name=context.vcluster_name,
        target_kubeconfig=target_kubeconfig,
        local_port=args.vcluster_local_port,
        workspace=context.workspace,
    )


def setup_snapshot_install(args: argparse.Namespace, context: SetupContext) -> None:
    log("Loading target kubeconfig")
    if not args.snapshot_tag:
        raise SetupError("--snapshot-tag or SNAPSHOT_E2E_SNAPSHOT_TAG is required")
    preflight.load_config(context.target_kubeconfig_value or None, None)
    config = k8s.E2EConfig.from_env(mode=args.mode)
    config.check_cpu_nodes()
    ensure_snapshot_release_can_own_cluster_resources(
        args.test_namespace,
        args.snapshot_release,
    )
    ensure_target_namespace(args.test_namespace)
    ensure_checkpoint_pvc(
        namespace=args.test_namespace,
        name=args.pvc_name,
        size=args.pvc_size,
        storage_class=args.storage_class,
        access_mode=config.pvc_access_mode,
    )
    helm_overrides = snapshot_helm_overrides(
        args.mode, context.host_namespace, args.helm_set
    )
    if args.multi_store:
        ensure_checkpoint_pvc(
            namespace=args.test_namespace,
            name=args.extra_pvc_name,
            size=args.pvc_size,
            storage_class=args.storage_class,
            access_mode=config.pvc_access_mode,
        )
        wait_for_pvc_bound(args.test_namespace, args.extra_pvc_name, args.storage_class)
        # First, so the user's overrides still win.
        helm_overrides[:0] = multi_store_overrides(args.extra_pvc_name)
    install_snapshot_chart(
        kubeconfig=context.target_kubeconfig_value or None,
        namespace=args.test_namespace,
        release=args.snapshot_release,
        image_tag=args.snapshot_tag,
        pvc_name=args.pvc_name,
        timeout=args.helm_timeout,
        chart=args.chart_ref,
        chart_version=args.chart_version,
        helm_overrides=helm_overrides,
    )


def multi_store_overrides(extra_pvc_name: str) -> list[str]:
    """Helm --set assignments that let tests use more than one snapshot store."""
    return [
        f"storage.pvc.claimNames={{{extra_pvc_name}}}",
        "operator.bindNewContents=true",
        "pageBroker.artifactAddressing=true",
    ]


def snapshot_helm_overrides(
    mode: str, host_namespace: str, helm_set: Sequence[str] | None
) -> list[str]:
    """Helm --set assignments for every install and upgrade of the chart."""
    overrides = parse_helm_overrides(helm_set, os.environ.get("SNAPSHOT_E2E_HELM_SET"))
    if expected_image_digests():
        # A rebuild can republish a tag, and a node that still caches the old
        # image would run it under IfNotPresent. Pull every image so the digest
        # check after rollout compares against what the registry serves now.
        overrides[:0] = [f"{value}.pullPolicy=Always" for value in IMAGE_VALUES.values()]
    if mode == "vcluster" and host_namespace:
        # Other clusters may share the vCluster's nodes: restore only this
        # vCluster's Pods. First, so the user's overrides still win.
        overrides.insert(0, f"daemonset.nriHostNamespace={host_namespace}")
        if not os.environ.get("SNAPSHOT_E2E_UPGRADE_FROM_TAG"):
            # The chart requests 8 CPUs for PageBroker on every GPU node, sized
            # for production. That request, not GPUs, set the number of GPU
            # suite slots. The GPU suites passed with PageBroker capped at 2
            # CPUs, at the same speed. Only the request is lowered; the chart's
            # limit stays. An upgrade suite first installs a released chart, so
            # it keeps that chart's values. SUITE_CPU in suite_slot.py is the
            # agent request plus this value.
            overrides.insert(0, "pageBroker.resources.requests.cpu=2")
    # Run agents only on nodes the workloads can use, such as the non-MIG pool
    # with SNAPSHOT_E2E_AVOID_MIG. An agent on a node that preflight rejects
    # can crash-loop and break tests that exec into it. --set merges into the
    # chart's selector, which already sets gpu.present, so skip that key.
    # Helm splits --set keys on dots, so escape the dots in the label key.
    selector = workloads.workload_scheduling().get("nodeSelector", {})
    overrides[:0] = [
        "daemonset.nodeSelector." + key.replace(".", r"\.") + f"={value}"
        for key, value in selector.items()
        if key != "nvidia.com/gpu.present"
    ]
    return overrides


# Chart value prefix of each image the Snapshot release runs, keyed by the last
# path component of its repository.
IMAGE_VALUES = {
    "operator": "image.operator",
    "agent": "image.agent",
    "pagebroker": "image.pageBroker",
}
DIGEST_PATTERN = re.compile(r"^sha256:[0-9a-f]{64}$")


def expected_image_digests() -> dict[str, str]:
    """Digests the installed images must have, from SNAPSHOT_E2E_IMAGE_DIGESTS.

    A JSON object keyed by image name, as e2e-pr.yaml records its candidate.
    Empty when unset: the suite then trusts the tag.
    """
    raw = os.environ.get("SNAPSHOT_E2E_IMAGE_DIGESTS", "").strip()
    if not raw:
        return {}
    try:
        digests = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise SetupError(f"SNAPSHOT_E2E_IMAGE_DIGESTS is not JSON: {exc}") from exc
    if not isinstance(digests, dict) or not digests:
        raise SetupError("SNAPSHOT_E2E_IMAGE_DIGESTS must be a non-empty JSON object")
    for image, digest in digests.items():
        if image not in IMAGE_VALUES:
            raise SetupError(
                f"SNAPSHOT_E2E_IMAGE_DIGESTS names unknown image {image!r}; "
                f"expected one of {', '.join(IMAGE_VALUES)}"
            )
        if not isinstance(digest, str) or not DIGEST_PATTERN.match(digest):
            raise SetupError(f"SNAPSHOT_E2E_IMAGE_DIGESTS[{image!r}] is not a sha256 digest")
    return digests


def image_name(image: str) -> str:
    """Last path component of an image reference, without its tag or digest."""
    name = image.split("@", 1)[0].rsplit("/", 1)[-1]
    return name.split(":", 1)[0]


def running_image_mismatches(
    pods: Sequence[client.V1Pod], expected: dict[str, str],
    *,
    equivalent: Callable[[client.V1Pod, str, str, str], bool] | None = None,
) -> list[str]:
    """Describe every way the running containers differ from the expected digests."""
    problems = []
    seen = set()
    for pod in pods:
        if pod.spec is None:
            problems.append(f"{pod.metadata.name} has no Pod spec to identify running images")
            continue
        groups = (
            (pod.status.init_container_statuses or [], pod.spec.init_containers or []),
            (pod.status.container_statuses or [], pod.spec.containers or []),
        )
        for statuses, containers in groups:
            for status in statuses:
                matches = [container for container in containers if container.name == status.name]
                if len(matches) != 1 or not matches[0].image:
                    problems.append(
                        f"{pod.metadata.name}/{status.name} needs one matching container image "
                        f"in the Pod spec, found {len(matches)}"
                    )
                    continue
                # Runtime image names can be stale or rewritten by a registry
                # mirror. The Pod spec names the requested repository; only
                # image_id supplies evidence of the content actually running.
                image = matches[0].image
                name = image_name(image)
                if name not in expected:
                    continue
                seen.add(name)
                running = (status.image_id or "").rsplit("@", 1)[-1]
                if running != expected[name]:
                    detail = ""
                    if equivalent is not None:
                        try:
                            if equivalent(pod, image, running, expected[name]):
                                continue
                        except SetupError as exc:
                            detail = f"; could not verify platform image: {exc}"
                    problems.append(
                        f"{pod.metadata.name}/{status.name} runs {name} {running or 'unknown'}, "
                        f"expected {expected[name]}{detail}"
                    )
    for name in sorted(set(expected) - seen):
        problems.append(f"no running container uses the {name} image")
    return problems


def platform_image_digest(
    image: str, digest: str, platform: tuple[str, str],
    read_manifest: Callable[[str, str], dict],
) -> str:
    """Resolve an immutable GHCR reference to its runnable platform manifest."""
    repository = image.split("@", 1)[0].rsplit(":", 1)[0]
    if not repository.startswith("ghcr.io/"):
        raise SetupError(f"cannot resolve image outside GHCR: {image}")
    repository = repository.removeprefix("ghcr.io/")
    if not re.fullmatch(r"[a-z0-9._-]+(?:/[a-z0-9._-]+)+", repository):
        raise SetupError(f"invalid GHCR repository: {repository}")
    seen = set()
    while True:
        if not isinstance(digest, str) or not DIGEST_PATTERN.fullmatch(digest):
            raise SetupError(f"invalid manifest digest: {digest!r}")
        if digest in seen:
            raise SetupError("manifest index contains a cycle")
        seen.add(digest)
        manifest = read_manifest(repository, digest)
        media_type = manifest.get("mediaType")
        if media_type in (
            "application/vnd.oci.image.manifest.v1+json",
            "application/vnd.docker.distribution.manifest.v2+json",
        ):
            return digest
        if media_type not in (
            "application/vnd.oci.image.index.v1+json",
            "application/vnd.docker.distribution.manifest.list.v2+json",
        ):
            raise SetupError(f"unsupported manifest type: {media_type!r}")
        entries = manifest.get("manifests")
        if not isinstance(entries, list) or any(not isinstance(entry, dict) for entry in entries):
            raise SetupError(f"invalid manifest entries in {digest}")
        candidates = []
        for entry in entries:
            target = entry.get("platform") or {}
            annotations = entry.get("annotations") or {}
            if not isinstance(target, dict) or not isinstance(annotations, dict):
                raise SetupError(f"invalid platform descriptor in {digest}")
            if (target.get("os"), target.get("architecture")) == platform and (
                annotations.get("vnd.docker.reference.type") != "attestation-manifest"
            ):
                candidates.append(entry)
        if len(candidates) != 1:
            raise SetupError(f"expected one {'/'.join(platform)} image in {digest}, found {len(candidates)}")
        digest = candidates[0].get("digest")


def verify_running_images(*, namespace: str, release: str, expected: dict[str, str]) -> None:
    selector = ",".join([SNAPSHOT_LABEL, f"app.kubernetes.io/instance={release}"])
    pods = client.CoreV1Api().list_namespaced_pod(
        namespace=namespace, label_selector=selector
    ).items

    def registry_read(request: str | urllib.request.Request) -> bytes:
        # Retry transient read failures. Digest and JSON checks stay outside
        # this loop so invalid content fails immediately.
        for attempt in range(3):
            try:
                with urllib.request.urlopen(request, timeout=30) as response:
                    return response.read()
            except (urllib.error.URLError, TimeoutError, ConnectionError, http.client.IncompleteRead) as exc:
                permanent_http_error = isinstance(exc, urllib.error.HTTPError) and exc.code not in (
                    408, 429, 500, 502, 503, 504
                )
                if permanent_http_error or attempt == 2:
                    raise
            log(f"Retrying image registry read after transient failure, attempt {attempt + 2}/3")
            time.sleep(attempt + 1)
        raise AssertionError("registry read exhausted without a result")

    @cache
    def registry_token(repository: str) -> str:
        query = urllib.parse.urlencode({"service": "ghcr.io", "scope": f"repository:{repository}:pull"})
        return json.loads(registry_read(f"https://ghcr.io/token?{query}"))["token"]

    @cache
    def read_manifest(repository: str, digest: str) -> dict:
        request = urllib.request.Request(
            f"https://ghcr.io/v2/{repository}/manifests/{digest}",
            headers={
                "Authorization": f"Bearer {registry_token(repository)}",
                "Accept": ", ".join([
                    "application/vnd.oci.image.index.v1+json",
                    "application/vnd.docker.distribution.manifest.list.v2+json",
                    "application/vnd.oci.image.manifest.v1+json",
                    "application/vnd.docker.distribution.manifest.v2+json",
                ]),
            },
        )
        raw = registry_read(request)
        if "sha256:" + hashlib.sha256(raw).hexdigest() != digest:
            raise SetupError(f"registry manifest bytes do not match {digest}")
        manifest = json.loads(raw)
        if not isinstance(manifest, dict):
            raise SetupError(f"manifest {digest} is not an object")
        return manifest

    @cache
    def node_platform(name: str) -> tuple[str, str]:
        node = k8s.read_node(name)
        labels = (node.metadata.labels or {}) if node.metadata else {}
        platform = (labels.get("kubernetes.io/os", ""), labels.get("kubernetes.io/arch", ""))
        if not all(platform):
            raise SetupError(f"node {name} has no OS/architecture labels")
        return platform

    lookup_errors: dict[tuple[str, str, str], SetupError] = {}

    def equivalent(pod: client.V1Pod, image: str, running: str, recorded: str) -> bool:
        # containerd can report an older index for the same runnable image.
        # Compare platform manifests and keep the recorded provenance index.
        key = (image, running, recorded)
        if key in lookup_errors:
            raise lookup_errors[key]
        try:
            if pod.spec is None or not pod.spec.node_name:
                raise SetupError(f"pod {pod.metadata.name} has no assigned node")
            platform = node_platform(pod.spec.node_name)
            return platform_image_digest(image, running, platform, read_manifest) == platform_image_digest(
                image, recorded, platform, read_manifest
            )
        except (OSError, ValueError, KeyError, TypeError, ApiException, http.client.IncompleteRead) as exc:
            error = SetupError(f"image identity lookup failed: {exc}")
            lookup_errors[key] = error
            raise error from exc

    problems = running_image_mismatches(pods, expected, equivalent=equivalent)
    if problems:
        raise SetupError("Snapshot is not running the expected images: " + "; ".join(problems))
    for name, digest in sorted(expected.items()):
        log(f"Snapshot {name} matches recorded image {digest}")


def setup_snapshot_readiness(args: argparse.Namespace, context: SetupContext) -> None:
    log("Loading target kubeconfig")
    preflight.load_config(context.target_kubeconfig_value or None, None)
    wait_for_snapshot_readiness(
        namespace=args.test_namespace,
        release=args.snapshot_release,
        timeout_seconds=args.ready_timeout_seconds,
    )
    expected = expected_image_digests()
    if expected:
        verify_running_images(
            namespace=args.test_namespace,
            release=args.snapshot_release,
            expected=expected,
        )


def setup_snapshot_uninstall(args: argparse.Namespace, context: SetupContext) -> None:
    log("Loading target kubeconfig")
    preflight.load_config(context.target_kubeconfig_value or None, None)
    failures = []
    try:
        uninstall_snapshot_chart(
            kubeconfig=context.target_kubeconfig_value or None,
            namespace=args.test_namespace,
            release=args.snapshot_release,
            timeout=args.helm_timeout,
        )
    except SetupError as exc:
        failures.append(f"chart uninstall: {exc}")

    try:
        delete_checkpoint_pvc(namespace=args.test_namespace, name=args.pvc_name)
    except SetupError as exc:
        failures.append(f"PVC deletion: {exc}")

    if args.multi_store:
        try:
            delete_checkpoint_pvc(namespace=args.test_namespace, name=args.extra_pvc_name)
        except SetupError as exc:
            failures.append(f"extra PVC deletion: {exc}")

    if failures:
        raise SetupError("snapshot uninstall incomplete: " + "; ".join(failures))


def setup_result(args: argparse.Namespace, context: SetupContext) -> SetupResult:
    return SetupResult(
        mode=args.mode,
        host_namespace=context.host_namespace if args.mode == "vcluster" else "",
        vcluster_name=context.vcluster_name if args.mode == "vcluster" else "",
        test_namespace=args.test_namespace,
        target_kubeconfig=context.target_kubeconfig_value,
        snapshot_release=args.snapshot_release,
        pvc_name=args.pvc_name,
    )


def log(message: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {message}", flush=True)


def run_timed(label: str, fn: Callable[[], Any]) -> Any:
    start = time.monotonic()
    log(f"Starting {label}")
    try:
        result = fn()
    except Exception:
        log(f"Failed {label} after {elapsed(start)}")
        raise
    log(f"Finished {label} in {elapsed(start)}")
    return result


def elapsed(start: float) -> str:
    return f"{time.monotonic() - start:.1f}s"


def run_host_preflight() -> None:
    log("Running host preflight")
    checks = [
        preflight.check_runtime_class(preflight.DEFAULT_RUNTIME_CLASS),
        preflight.check_gpu_operator(
            namespace=preflight.DEFAULT_GPU_OPERATOR_NAMESPACE,
            min_version=Version(preflight.DEFAULT_MIN_GPU_OPERATOR_VERSION),
        ),
        preflight.check_gpu_nodes(
            min_cuda_driver_major=preflight.DEFAULT_MIN_CUDA_DRIVER_MAJOR,
            required_labels=preflight.DEFAULT_NODE_SELECTOR,
        ),
    ]

    failed = False
    for result in checks:
        status = "PASS" if result.ok else "FAIL"
        log(f"{status} {result.name}: {result.detail}")
        failed = failed or not result.ok
    if failed:
        raise SetupError("host preflight failed")


def create_host_namespace(namespace: str) -> None:
    labels = {
        "snapshot-e2e": "true",
        RUN_ID_LABEL: os.environ.get("GITHUB_RUN_ID", "manual"),
        RUN_ATTEMPT_LABEL: os.environ.get("GITHUB_RUN_ATTEMPT", "1"),
    }
    # With the run labels, the runner name identifies the GitHub job that owns
    # the namespace. suite_slot uses it to find namespaces whose job is over.
    runner = os.environ.get("RUNNER_NAME")
    annotations = {RUNNER_NAME_ANNOTATION: runner} if runner else None
    ensure_namespace(namespace, labels=labels, annotations=annotations)


def ensure_namespace(
    namespace: str,
    labels: dict[str, str] | None = None,
    annotations: dict[str, str] | None = None,
) -> None:
    api = client.CoreV1Api()
    body = client.V1Namespace(
        metadata=client.V1ObjectMeta(
            name=namespace, labels=labels or {}, annotations=annotations or {}
        )
    )
    try:
        api.create_namespace(body)
        log(f"Created namespace {namespace}")
    except ApiException as exc:
        if exc.status != 409:
            raise SetupError(f"failed to create namespace {namespace}: {exc}") from exc
        log(f"Namespace {namespace} already exists")

    metadata = {
        key: value for key, value in (("labels", labels), ("annotations", annotations)) if value
    }
    if metadata:
        try:
            api.patch_namespace(namespace, {"metadata": metadata})
        except ApiException as exc:
            raise SetupError(f"failed to label namespace {namespace}: {exc}") from exc


def ensure_vcluster_unused(namespace: str, name: str) -> None:
    apps = client.AppsV1Api()
    try:
        apps.read_namespaced_stateful_set(name=name, namespace=namespace)
    except ApiException as exc:
        if exc.status != 404:
            raise SetupError(
                f"failed to check vCluster StatefulSet {namespace}/{name}: {exc}"
            ) from exc
    else:
        raise SetupError(f"vCluster StatefulSet {namespace}/{name} already exists")

    completed = subprocess.run(
        ["helm", "status", name, "-n", namespace],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    )
    if completed.returncode == 0:
        raise SetupError(f"vCluster Helm release {namespace}/{name} already exists")
    log(f"vCluster name {namespace}/{name} is available")


def create_vcluster(
    namespace: str,
    name: str,
    k8s_version: str,
    *,
    model_cache: SharedModelCache | None = None,
) -> None:
    log(f"Creating vCluster {namespace}/{name}")
    synced_nodes = {
        "enabled": True,
        "clearImageStatus": True,
        "selector": {
            "all": True,
        },
    }
    node_selector = vcluster_node_sync_selector_labels()
    if node_selector:
        synced_nodes["selector"]["labels"] = node_selector

    values: dict[str, Any] = {
        "controlPlane": {
            "hostPathMapper": {
                "enabled": True,
            },
            # The chart requests 256Mi but allows 4Gi, so with its defaults the
            # scheduler packs every suite's control plane onto one node.
            "statefulSet": {
                "resources": {
                    "requests": {
                        "cpu": "500m",
                        "memory": "1Gi",
                    },
                },
                "scheduling": {
                    "affinity": {
                        "podAntiAffinity": {
                            "preferredDuringSchedulingIgnoredDuringExecution": [
                                {
                                    "weight": 100,
                                    "podAffinityTerm": {
                                        "labelSelector": {"matchLabels": {"app": "vcluster"}},
                                        "namespaceSelector": {
                                            "matchLabels": {"snapshot-e2e": "true"}
                                        },
                                        "topologyKey": "kubernetes.io/hostname",
                                    },
                                },
                            ],
                        },
                    },
                },
            },
        },
        "sync": {
            "fromHost": {
                "nodes": synced_nodes,
                "runtimeClasses": {
                    "enabled": True,
                },
                "storageClasses": {
                    "enabled": True,
                },
            },
        },
    }
    if model_cache is not None:
        # The framework tests create a static NFS PersistentVolume for the
        # shared model cache. Sync it to the host so its mount options are
        # honored by the node; without this vCluster rewrites the claim to a
        # host-provisioned volume and the NFS spec is lost.
        values["sync"]["toHost"] = {"persistentVolumes": {"enabled": True}}
    values_file = write_temp_yaml("snapshot-vcluster-values-", values)
    try:
        run(
            [
                "vcluster",
                "create",
                name,
                "--namespace",
                namespace,
                "--connect=false",
                "--set",
                "controlPlane.distro.k8s.enabled=true",
                "--set",
                f"controlPlane.distro.k8s.version={k8s_version}",
                "--values",
                str(values_file),
            ]
        )
    finally:
        values_file.unlink(missing_ok=True)

    wait_for_pods_ready(
        namespace=namespace,
        label_selector=f"app=vcluster,release={name}",
        timeout_seconds=900,
        description=f"vCluster pod {namespace}/{name}",
    )


def vcluster_node_sync_selector_labels() -> dict[str, str]:
    """Keep the AKS CI node filter when available; local clusters usually lack it."""
    try:
        nodes = client.CoreV1Api().list_node().items
    except ApiException as exc:
        raise SetupError(f"failed to list nodes for vCluster node sync: {exc}") from exc

    selector = node_sync_selector(nodes)
    if selector:
        log(
            "Using AKS user-node selector for vCluster node sync: "
            f"{AKS_USER_NODE_LABEL}={AKS_USER_NODE_VALUE}"
        )
    else:
        log("No AKS user-node label found; vCluster will sync all host nodes")
    return selector


def node_sync_selector(nodes: Sequence[client.V1Node]) -> dict[str, str]:
    for node in nodes:
        if (node.metadata.labels or {}).get(AKS_USER_NODE_LABEL) == AKS_USER_NODE_VALUE:
            # Matches the current AKS CI runner layout. If that cluster layout
            # changes, revisit which host nodes the vCluster should sync.
            return {AKS_USER_NODE_LABEL: AKS_USER_NODE_VALUE}
    return {}


def install_hostpath_mapper(namespace: str, vcluster_name: str, helm_timeout: str) -> None:
    """Install HostPath Mapper so vCluster hostPath volumes map to real host paths.

    Snapshot agents mount kubelet/containerd host paths; without this mapper,
    vCluster rewrites those paths under /tmp/vcluster and the DaemonSet cannot start.
    """
    log(f"Installing vCluster HostPath Mapper in {namespace}")
    values = {
        "nodeSelector": {
            "nvidia.com/gpu.present": "true",
        },
        "tolerations": [
            {
                "operator": "Exists",
            },
        ],
    }
    values_file = write_temp_yaml("snapshot-vcluster-hpm-values-", values)
    try:
        run(
            [
                "helm",
                "upgrade",
                "--install",
                "vcluster-hpm",
                "vcluster-hpm",
                "--repo",
                "https://charts.loft.sh",
                "--namespace",
                namespace,
                "--wait",
                "--timeout",
                helm_timeout,
                "--set",
                f"VclusterReleaseName={vcluster_name}",
                "--values",
                str(values_file),
            ]
        )
    finally:
        values_file.unlink(missing_ok=True)

    wait_for_daemonset_rollout(
        namespace=namespace,
        name="vcluster-hpm-hostpath-mapper",
        timeout_seconds=600,
    )


# Keeps the vCluster API tunnel up for the rest of the job. A dropped stream
# ends `kubectl port-forward`, and nothing else would start it again. Each
# restart runs a new kubectl, so it reads the host kubeconfig again and gets
# the renewed client certificate. The generated vCluster kubeconfig stays
# valid: same local address, and the server certificate is the vCluster's.
# A shell loop is enough. Like the bare kubectl it replaces, it runs detached
# and the runner stops it at job end. It also stops when the vCluster Service
# is gone (teardown deleted it), and after 30 short runs in a row (about 5
# min) so it cannot spin forever. SIGTERM stops the loop and its kubectl.
# A first kubectl that ends in under 10 s stops the loop too, so a tunnel
# that cannot start (a taken port, no permission) still fails setup at once.
PORT_FORWARD_SUPERVISOR = r"""
ns=$1 svc=$2 ports=$3
child=
trap '[ -n "$child" ] && kill "$child" 2>/dev/null; exit 0' TERM INT HUP
delay=1
short_runs=0
up=0
while :; do
  started=$(date +%s)
  kubectl port-forward -n "$ns" "svc/$svc" "$ports" &
  child=$!
  wait "$child"
  code=$?
  child=
  echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) port-forward exited with code $code"
  ran=$(($(date +%s) - started))
  if [ "$ran" -ge 10 ]; then
    up=1
  fi
  if [ "$up" -eq 0 ]; then
    echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) port-forward never came up; stopping"
    exit 1
  fi
  if [ "$ran" -ge 60 ]; then
    delay=1
    short_runs=0
  fi
  short_runs=$((short_runs + 1))
  if [ "$short_runs" -gt 30 ]; then
    echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) port-forward failed 30 times; giving up"
    exit 1
  fi
  if kubectl get service -n "$ns" "$svc" -o name --request-timeout=10s 2>&1 |
    grep -q NotFound; then
    echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) vCluster service is gone; stopping"
    exit 0
  fi
  sleep "$delay"
  delay=$((delay * 2))
  if [ "$delay" -gt 10 ]; then
    delay=10
  fi
done
"""


def connect_vcluster(
    *,
    host_namespace: str,
    vcluster_name: str,
    target_kubeconfig: Path,
    local_port: int,
    workspace: Path,
) -> None:
    """Create a local API tunnel and render a kubeconfig that points at the vCluster."""
    log(f"Connecting to vCluster {host_namespace}/{vcluster_name}")
    target_kubeconfig.parent.mkdir(parents=True, exist_ok=True)

    log_path = workspace / ".snapshot-e2e-vcluster-port-forward.log"
    pid_path = workspace / ".snapshot-e2e-vcluster-port-forward.pid"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_file = log_path.open("w", encoding="utf-8")

    process = subprocess.Popen(
        [
            "sh",
            "-c",
            PORT_FORWARD_SUPERVISOR,
            "port-forward-supervisor",
            host_namespace,
            vcluster_name,
            f"{local_port}:443",
        ],
        stdout=log_file,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    pid_path.write_text(f"{process.pid}\n", encoding="utf-8")

    try:
        wait_for_https(f"https://127.0.0.1:{local_port}/healthz", process, log_path)
        temp_kubeconfig = None
        try:
            with tempfile.NamedTemporaryFile(
                "w",
                encoding="utf-8",
                dir=target_kubeconfig.parent,
                prefix=f".{target_kubeconfig.name}.",
                suffix=".tmp",
                delete=False,
            ) as output:
                temp_kubeconfig = Path(output.name)
                run(
                    [
                        "vcluster",
                        "connect",
                        vcluster_name,
                        "--namespace",
                        host_namespace,
                        "--server",
                        f"https://127.0.0.1:{local_port}",
                        "--print",
                    ],
                    stdout=output,
                )
            if temp_kubeconfig.stat().st_size == 0:
                raise SetupError("vcluster connect produced an empty kubeconfig")
            temp_kubeconfig.replace(target_kubeconfig)
        except Exception:
            if temp_kubeconfig:
                temp_kubeconfig.unlink(missing_ok=True)
            raise
        target_kubeconfig.chmod(0o600)
    except Exception:
        terminate_process(process)
        raise
    finally:
        log_file.close()


def terminate_process(process: subprocess.Popen[Any]) -> None:
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=10)


def wait_for_https(url: str, process: subprocess.Popen[Any], log_path: Path) -> None:
    context = ssl.create_default_context()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    last_report = 0.0
    for _ in range(60):
        if process.poll() is not None:
            raise SetupError(
                "vCluster port-forward exited early; tail:\n" + tail_file(log_path)
            )
        try:
            with urllib.request.urlopen(url, timeout=2, context=context):
                log(f"vCluster API reachable at {url}")
                return
        except (urllib.error.URLError, TimeoutError):
            last_report = progress(
                "vCluster API",
                f"waiting for {url}; port-forward pid={process.pid}",
                last_report,
            )
            time.sleep(2)
    raise SetupError(
        "vCluster API was not reachable through the local port-forward; tail:\n"
        + tail_file(log_path)
    )


def ensure_target_namespace(namespace: str) -> None:
    ensure_namespace(namespace)


def ensure_snapshot_release_can_own_cluster_resources(
    namespace: str,
    release: str,
) -> None:
    """Fail clearly when another Snapshot Helm release owns cluster-scoped RBAC.

    Direct-cluster mode can share a real cluster with older manual installs.
    Snapshot creates ClusterRoles/ClusterRoleBindings, so Helm cannot install a
    second release with the same names in a different namespace.
    """
    api = client.RbacAuthorizationV1Api()
    fullname = snapshot_chart_fullname(release)
    resources = [
        ("ClusterRole", f"{fullname}-operator", api.read_cluster_role),
        ("ClusterRole", f"{fullname}-agent-podsnapshotcontents", api.read_cluster_role),
        ("ClusterRole", f"{fullname}-agent", api.read_cluster_role),
        ("ClusterRoleBinding", f"{fullname}-operator", api.read_cluster_role_binding),
        (
            "ClusterRoleBinding",
            f"{fullname}-agent-podsnapshotcontents",
            api.read_cluster_role_binding,
        ),
        ("ClusterRoleBinding", f"{fullname}-agent", api.read_cluster_role_binding),
    ]

    conflicts = []
    for kind, name, read in resources:
        try:
            resource = read(name)
        except ApiException as exc:
            if exc.status == 404:
                continue
            raise SetupError(f"failed to check {kind} {name}: {exc}") from exc

        annotations = resource.metadata.annotations or {}
        owner_name = annotations.get("meta.helm.sh/release-name")
        owner_namespace = annotations.get("meta.helm.sh/release-namespace")
        if owner_name == release and owner_namespace == namespace:
            continue

        owner = (
            f"Helm release {owner_namespace}/{owner_name}"
            if owner_name or owner_namespace
            else "no Helm owner annotations"
        )
        conflicts.append(f"{kind}/{name} owned by {owner}")

    if conflicts:
        raise SetupError(
            "Snapshot cluster-scoped resources already exist for this release name. "
            "Uninstall the old Snapshot Helm release, or run direct mode with the "
            "same SNAPSHOT_E2E_TEST_NAMESPACE/SNAPSHOT_E2E_SNAPSHOT_RELEASE. "
            "Conflicts: "
            + "; ".join(conflicts[:5])
        )


def snapshot_chart_fullname(release: str) -> str:
    name = release if "snapshot" in release else f"{release}-snapshot"
    return name[:63].rstrip("-")


def ensure_checkpoint_pvc(
    namespace: str,
    name: str,
    size: str,
    storage_class: str,
    *,
    access_mode: str = "ReadWriteMany",
) -> None:
    api = client.CoreV1Api()
    body = client.V1PersistentVolumeClaim(
        metadata=client.V1ObjectMeta(name=name, namespace=namespace),
        spec=client.V1PersistentVolumeClaimSpec(
            access_modes=[access_mode],
            resources=client.V1ResourceRequirements(requests={"storage": size}),
            storage_class_name=storage_class or None,
        ),
    )
    try:
        pvc = api.create_namespaced_persistent_volume_claim(namespace, body)
        log(
            f"Created PVC {namespace}/{name}: phase={pvc.status.phase} "
            f"storageClass={pvc.spec.storage_class_name}"
        )
    except ApiException as exc:
        if exc.status != 409:
            raise SetupError(f"failed to create PVC {namespace}/{name}: {exc}") from exc
        pvc = api.read_namespaced_persistent_volume_claim(name, namespace)
        requested = (pvc.spec.resources.requests or {}).get("storage")
        access_modes = list(pvc.spec.access_modes or [])
        actual_storage_class = pvc.spec.storage_class_name or ""
        detail = (
            f"phase={pvc.status.phase} storageClass={pvc.spec.storage_class_name}"
        )
        mismatches = []
        if requested != size:
            mismatches.append(f"requested storage={requested}, configured size={size}")
        # CPU k3d must not reuse the old fake-RWX claim. Preserve the GPU
        # installer's existing contract: a claim may offer RWX alongside RWO.
        matches_access_mode = (
            access_modes == [access_mode]
            if access_mode == "ReadWriteOnce"
            else access_mode in access_modes
        )
        if not matches_access_mode:
            expected = (
                f"[{access_mode}]"
                if access_mode == "ReadWriteOnce"
                else f"to contain {access_mode}"
            )
            mismatches.append(
                f"accessModes={access_modes}, expected {expected}"
            )
        if storage_class and actual_storage_class != storage_class:
            mismatches.append(
                f"storageClassName={actual_storage_class!r}, expected {storage_class!r}"
            )
        if mismatches:
            raise SetupError(
                f"PVC {namespace}/{name} already exists with incompatible spec: "
                + ", ".join(mismatches)
            )
        log(f"PVC {namespace}/{name} already exists: {detail}")


def wait_for_pvc_bound(
    namespace: str,
    name: str,
    storage_class: str,
    *,
    timeout_seconds: int = 120,
    interval_seconds: float = 2,
) -> None:
    """The chart render needs a bound claim, so setup waits for the phase Bound.

    A claim of a WaitForFirstConsumer class stays Pending until a pod uses it,
    so setup refuses it at once.
    """
    api = client.CoreV1Api()
    pvc = api.read_namespaced_persistent_volume_claim(name, namespace)
    class_name = pvc.spec.storage_class_name or storage_class
    if class_name:
        try:
            mode = client.StorageV1Api().read_storage_class(class_name).volume_binding_mode
        except ApiException as exc:
            if exc.status != 404:
                raise SetupError(f"failed to read storage class {class_name}: {exc}") from exc
            mode = None
        if mode == "WaitForFirstConsumer" and pvc.status.phase != "Bound":
            raise SetupError(
                f"PVC {namespace}/{name} is Pending and storage class {class_name} has "
                "volumeBindingMode WaitForFirstConsumer; the extra claim needs a class "
                "with immediate binding"
            )
    deadline = time.monotonic() + timeout_seconds
    while pvc.status.phase != "Bound":
        if time.monotonic() >= deadline:
            raise SetupError(
                f"PVC {namespace}/{name} is not bound after {timeout_seconds}s: "
                f"phase={pvc.status.phase}"
            )
        time.sleep(interval_seconds)
        pvc = api.read_namespaced_persistent_volume_claim(name, namespace)


def parse_helm_overrides(
    values: Sequence[str] | None, env_value: str | None = None
) -> list[str]:
    """Validate extra Helm --set assignments.

    CLI flags win over the newline-separated environment fallback. Assignments
    reach helm verbatim, so they follow helm's own --set syntax: a comma starts
    the next assignment unless it is escaped as `\\,`.
    """
    raw = list(values) if values else (env_value or "").splitlines()
    overrides = []
    for item in raw:
        entry = item.strip()
        if not entry:
            continue
        key, separator, _ = entry.partition("=")
        if not separator or not key:
            raise SetupError(f"--helm-set expects KEY=VALUE, got {entry!r}")
        overrides.append(entry)
    return overrides


def snapshot_chart_command(
    *,
    namespace: str,
    release: str,
    image_tag: str,
    pvc_name: str,
    timeout: str,
    chart: str = DEFAULT_CHART,
    chart_version: str | None = None,
    operator_tag: str | None = None,
    agent_tag: str | None = None,
    reset_then_reuse_values: bool = False,
    helm_overrides: Sequence[str] = (),
) -> list[str]:
    command = [
        "helm",
        "upgrade",
        "--install",
        release,
        chart,
        "--namespace",
        namespace,
        "--create-namespace",
        "--timeout",
        timeout,
    ]
    if chart_version:
        command += ["--version", chart_version]
    if reset_then_reuse_values:
        command.append("--reset-then-reuse-values")
    command += [
        "--set",
        f"image.operator.tag={operator_tag or image_tag}",
        "--set",
        f"image.agent.tag={agent_tag or image_tag}",
    ]
    if not reset_then_reuse_values:
        command += [
            "--set",
            "storage.pvc.create=false",
            "--set",
            f"storage.pvc.name={pvc_name}",
            "--set",
            "operator.artifactCleanup.scanInterval=5s",
            "--set-json",
            "daemonset.imagePullSecrets=[]",
        ]
    # Appended last so a caller can override any of the defaults above. Clusters
    # without published images need this for image repositories, pull policy,
    # and the container runtime paths.
    for override in helm_overrides:
        command.extend(["--set", override])
    return command


def install_snapshot_chart(
    *,
    kubeconfig: str | None,
    namespace: str,
    release: str,
    image_tag: str,
    pvc_name: str,
    timeout: str,
    chart: str = DEFAULT_CHART,
    chart_version: str | None = None,
    operator_tag: str | None = None,
    agent_tag: str | None = None,
    reset_then_reuse_values: bool = False,
    helm_overrides: Sequence[str] = (),
) -> None:
    source = f"{chart} {chart_version}" if chart_version else chart
    log(f"Installing Snapshot chart release {namespace}/{release} from {source}")
    command = snapshot_chart_command(
        namespace=namespace,
        release=release,
        image_tag=image_tag,
        pvc_name=pvc_name,
        timeout=timeout,
        chart=chart,
        chart_version=chart_version,
        operator_tag=operator_tag,
        agent_tag=agent_tag,
        reset_then_reuse_values=reset_then_reuse_values,
        helm_overrides=helm_overrides,
    )
    env = os.environ.copy()
    if kubeconfig:
        env["KUBECONFIG"] = kubeconfig
    run(command, env=env)
    record_installed_chart(namespace, release, chart, chart_version, kubeconfig)


def chart_record_path(namespace: str, release: str, kubeconfig: str | None = None) -> Path:
    """One record per cluster, release and namespace; the kubeconfig names the cluster."""
    cluster = hashlib.sha256((kubeconfig or "").encode()).hexdigest()[:12]
    return Path(tempfile.gettempdir()) / CHART_RECORD_NAME.format(
        release=release, namespace=namespace, cluster=cluster
    )


def record_installed_chart(
    namespace: str,
    release: str,
    chart: str,
    chart_version: str | None,
    kubeconfig: str | None = None,
) -> None:
    """Keeps the chart of the release, so later value changes upgrade from it."""
    chart_record_path(namespace, release, kubeconfig).write_text(
        json.dumps({"chart": chart, "version": chart_version}), encoding="utf-8"
    )


def installed_chart(
    namespace: str, release: str, kubeconfig: str | None = None
) -> tuple[str, str | None] | None:
    try:
        record = json.loads(
            chart_record_path(namespace, release, kubeconfig).read_text(encoding="utf-8")
        )
    except (OSError, ValueError):
        return None
    return record["chart"], record.get("version")


def uninstall_snapshot_chart(
    *,
    kubeconfig: str | None,
    namespace: str,
    release: str,
    timeout: str,
) -> None:
    log(f"Uninstalling Snapshot chart release {namespace}/{release}")
    command = [
        "helm",
        "uninstall",
        release,
        "--namespace",
        namespace,
        "--ignore-not-found",
        "--wait",
        "--timeout",
        timeout,
    ]
    env = os.environ.copy()
    if kubeconfig:
        env["KUBECONFIG"] = kubeconfig
    run(command, env=env)


def delete_checkpoint_pvc(namespace: str, name: str) -> None:
    api = client.CoreV1Api()
    try:
        api.delete_namespaced_persistent_volume_claim(name=name, namespace=namespace)
        log(f"Deleted PVC {namespace}/{name}")
    except ApiException as exc:
        if exc.status == 404:
            log(f"PVC {namespace}/{name} does not exist")
            return
        raise SetupError(f"failed to delete PVC {namespace}/{name}: {exc}") from exc


def wait_for_snapshot_readiness(
    *,
    namespace: str,
    release: str,
    timeout_seconds: int,
) -> None:
    operator_selector = ",".join(
        [
            SNAPSHOT_LABEL,
            f"app.kubernetes.io/instance={release}",
            "app.kubernetes.io/component=operator",
        ]
    )
    agent_selector = ",".join(
        [
            SNAPSHOT_LABEL,
            f"app.kubernetes.io/instance={release}",
            "app.kubernetes.io/component=snapshot-agent",
        ]
    )
    wait_for_pods_ready(
        namespace=namespace,
        label_selector=operator_selector,
        timeout_seconds=timeout_seconds,
        description="Snapshot operator",
    )
    wait_for_daemonset_rollout_by_selector(
        namespace=namespace,
        label_selector=agent_selector,
        timeout_seconds=timeout_seconds,
        description="Snapshot agent",
    )
    if k8s.pod_groups_mode():
        wait_for_daemonset_rollout_by_selector(
            namespace=namespace,
            label_selector=(
                f"{SNAPSHOT_LABEL},app.kubernetes.io/instance={release},"
                "app.kubernetes.io/component=snapshot-coordinator"
            ),
            timeout_seconds=timeout_seconds,
            description="Snapshot coordinator",
        )
    print_pods(namespace, SNAPSHOT_LABEL)


def wait_for_pods_ready(
    *,
    namespace: str,
    label_selector: str,
    timeout_seconds: int,
    description: str,
) -> None:
    api = client.CoreV1Api()
    deadline = time.monotonic() + timeout_seconds
    last_report = 0.0
    last_detail = "not checked"
    pods: list[client.V1Pod] = []
    while time.monotonic() < deadline:
        pods = api.list_namespaced_pod(
            namespace=namespace, label_selector=label_selector
        ).items
        last_detail = pod_progress(pods)
        if pods and all(pod_ready(pod) for pod in pods):
            log(f"{description} ready: {last_detail}")
            return
        last_report = progress(description, last_detail, last_report)
        time.sleep(5)
    print_pods(namespace, label_selector)
    raise readiness_timeout(
        f"timed out waiting for {description}; last state: {last_detail}",
        namespace,
        pods,
    )


def wait_for_daemonset_rollout_by_selector(
    *,
    namespace: str,
    label_selector: str,
    timeout_seconds: int,
    description: str,
) -> None:
    apps_api = client.AppsV1Api()
    core_api = client.CoreV1Api()
    deadline = time.monotonic() + timeout_seconds
    last_report = 0.0
    last_detail = "not checked"
    pods: list[client.V1Pod] = []
    while time.monotonic() < deadline:
        daemonsets = apps_api.list_namespaced_daemon_set(
            namespace=namespace, label_selector=label_selector
        ).items
        pods = core_api.list_namespaced_pod(
            namespace=namespace, label_selector=label_selector
        ).items
        last_detail = f"{daemonset_progress(daemonsets)}; pods: {pod_progress(pods)}"
        if (
            daemonsets
            and all(k8s.daemonset_scheduled(item) for item in daemonsets)
            and pods
            and all(pod_ready(pod) for pod in pods)
        ):
            log(f"{description} daemonset ready: {last_detail}")
            return
        last_report = progress(f"{description} daemonset", last_detail, last_report)
        time.sleep(5)
    raise readiness_timeout(
        f"timed out waiting for {description} daemonset; last state: {last_detail}",
        namespace,
        pods,
    )


def readiness_timeout(
    message: str, namespace: str, pods: list[client.V1Pod]
) -> SetupError:
    reason = report_unready_pod_events(namespace, pods)
    if reason:
        message = f"{message}; scheduler: {reason}"
    return SetupError(message)


def report_unready_pod_events(namespace: str, pods: list[client.V1Pod]) -> str:
    unready = [pod for pod in pods if not pod_ready(pod)][:10]
    if not unready:
        return ""
    log(f"Warning events of unready pods in {namespace}:")
    scheduling = ""
    for pod in unready:
        name = pod.metadata.name
        try:
            events = k8s.list_events(
                namespace,
                field_selector={"involvedObject.name": name, "type": "Warning"},
            )
        except ApiException as exc:
            log(f"  {name}: could not list events: {exc.status} {exc.reason}")
            continue
        except HTTPError as exc:
            log(f"  {name}: could not list events: {exc}")
            continue
        if not events:
            log(f"  {name}: no Warning events")
        for event in events:
            log(f"  {name}: {event.reason} (x{event.count or 1}): {event.message}")
            if not scheduling and event.reason == "FailedScheduling" and event.message:
                scheduling = event.message.strip()
    return scheduling


def wait_for_daemonset_rollout(
    *,
    namespace: str,
    name: str,
    timeout_seconds: int,
) -> None:
    api = client.AppsV1Api()
    deadline = time.monotonic() + timeout_seconds
    last_report = 0.0
    last_detail = "not checked"
    while time.monotonic() < deadline:
        try:
            daemonset = api.read_namespaced_daemon_set(name=name, namespace=namespace)
        except ApiException as exc:
            if exc.status != 404:
                raise SetupError(
                    f"failed to read daemonset {namespace}/{name}: {exc}"
                ) from exc
            last_detail = "not found"
            last_report = progress(
                f"daemonset {namespace}/{name}",
                last_detail,
                last_report,
            )
            time.sleep(5)
            continue
        last_detail = daemonset_progress([daemonset])
        if k8s.daemonset_ready(daemonset):
            log(f"DaemonSet {namespace}/{name} ready: {last_detail}")
            return
        last_report = progress(
            f"daemonset {namespace}/{name}",
            last_detail,
            last_report,
        )
        time.sleep(5)
    raise SetupError(
        f"timed out waiting for daemonset {namespace}/{name}; last state: {last_detail}"
    )


def progress(description: str, detail: str, last_report: float) -> float:
    now = time.monotonic()
    if last_report == 0.0 or now - last_report >= PROGRESS_INTERVAL_SECONDS:
        log(f"Waiting for {description}: {detail}")
        return now
    return last_report


def pod_progress(pods: list[client.V1Pod]) -> str:
    if not pods:
        return "no pods found"
    details = []
    for pod in pods[:10]:
        statuses = []
        for status in pod.status.container_statuses or []:
            statuses.append(f"{status.name}:{status.ready}")
        if not statuses:
            statuses.append("no container statuses")
        details.append(
            f"{pod.metadata.name} phase={pod.status.phase} "
            f"ready={pod_ready(pod)} node={pod.spec.node_name or '<none>'} "
            f"containers={','.join(statuses)}"
        )
    remaining = len(pods) - len(details)
    if remaining > 0:
        details.append(f"... {remaining} more pod(s)")
    return "; ".join(details)


def daemonset_progress(daemonsets: list[client.V1DaemonSet]) -> str:
    if not daemonsets:
        return "no daemonsets found"
    return "; ".join(daemonset_detail(item) for item in daemonsets)


def daemonset_detail(daemonset: client.V1DaemonSet) -> str:
    status = daemonset.status
    desired = status.desired_number_scheduled or 0
    ready = status.number_ready or 0
    updated = status.updated_number_scheduled or 0
    unavailable = status.number_unavailable or 0
    return (
        f"{daemonset.metadata.name} desired={desired} ready={ready} "
        f"updated={updated} unavailable={unavailable} "
        f"ready_status={k8s.daemonset_ready(daemonset)}"
    )


def pod_ready(pod: client.V1Pod) -> bool:
    statuses = list(pod.status.container_statuses or [])
    if statuses:
        return all(status.ready for status in statuses)

    for condition in pod.status.conditions or []:
        if condition.type == "Ready":
            return condition.status == "True"
    return False


def print_pods(namespace: str, label_selector: str) -> None:
    api = client.CoreV1Api()
    try:
        pods = api.list_namespaced_pod(
            namespace=namespace, label_selector=label_selector
        ).items
    except ApiException as exc:
        print(f"Could not list pods in {namespace}: {exc}")
        return
    log(f"Pods in {namespace} matching {label_selector}:")
    for pod in pods:
        ready = "True" if pod_ready(pod) else "False"
        log(
            f"  {pod.metadata.name}\tphase={pod.status.phase}\t"
            f"ready={ready}\tnode={pod.spec.node_name or ''}"
        )


def write_temp_yaml(prefix: str, data: dict[str, Any]) -> Path:
    fd, path = tempfile.mkstemp(prefix=prefix, suffix=".yaml")
    with os.fdopen(fd, "w", encoding="utf-8") as output:
        yaml.safe_dump(data, output, sort_keys=False)
    return Path(path)


def run(
    command: list[str],
    *,
    env: dict[str, str] | None = None,
    stdout: Any | None = None,
) -> subprocess.CompletedProcess[str]:
    log("+ " + shlex.join(command))
    try:
        return subprocess.run(
            command,
            env=env,
            stdout=stdout,
            text=True,
            check=True,
        )
    except FileNotFoundError as exc:
        raise SetupError(f"command not found: {command[0]}") from exc
    except subprocess.CalledProcessError as exc:
        raise SetupError(
            f"command failed with exit code {exc.returncode}: {shlex.join(command)}"
        ) from exc


def tail_file(path: Path, lines: int = 100) -> str:
    try:
        content = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except FileNotFoundError:
        return f"{path} does not exist"
    return "\n".join(content[-lines:])


if __name__ == "__main__":
    raise SystemExit(main())
