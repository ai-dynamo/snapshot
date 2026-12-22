#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Import an image tarball into every node of a k3d cluster, and check that
# each node has it.
#
# `k3d image import` (v5.8.3) sometimes returns at once with status 0 and
# imports nothing. The pod that needs the image then fails much later with
# ErrImagePull. So this checks each node's containerd image store after the
# import, retries the import, and fails here with the image and node names.
#
# Usage: k3d-import-image.sh <tarball> <image-reference>
#
# The image reference is the name the tarball holds and the pod pulls, for
# example localhost:5000/operator:cpu-e2e.

set -euo pipefail

if [ "$#" -ne 2 ]; then
  echo "usage: $0 <tarball> <image-reference>" >&2
  exit 2
fi

tarball="$1"
image="$2"
cluster="${SNAPSHOT_E2E_K3D_CLUSTER:?SNAPSHOT_E2E_K3D_CLUSTER must name the cluster}"
attempts=3

# The server and agent node containers. k3d labels each container with its
# cluster and role; the load balancer and the registry run no pods.
nodes="$(docker ps --filter "label=k3d.cluster=${cluster}" \
  --format '{{.Names}} {{.Label "k3d.role"}}' |
  awk '$2 == "server" || $2 == "agent" {print $1}')"
if [ -z "${nodes}" ]; then
  echo "::error::found no server or agent node of k3d cluster ${cluster}" >&2
  exit 1
fi

for attempt in $(seq 1 "${attempts}"); do
  # A failed import is retried like an import that did nothing: the check
  # below decides.
  k3d image import "${tarball}" --cluster "${cluster}" ||
    echo "attempt ${attempt} of ${attempts}: k3d image import failed" >&2
  missing=""
  for node in ${nodes}; do
    # Read into a variable before the match: grep -q stops reading early, and
    # under pipefail the closed pipe could fail ctr and so the check.
    listed="$(docker exec "${node}" ctr -n k8s.io images ls -q)" || listed=""
    if ! grep -qxF "${image}" <<<"${listed}"; then
      missing="${missing} ${node}"
    fi
  done
  if [ -z "${missing}" ]; then
    exit 0
  fi
  echo "attempt ${attempt} of ${attempts}: ${image} is not on node(s):${missing}" >&2
  if [ "${attempt}" -lt "${attempts}" ]; then
    sleep 5
  fi
done

echo "::error::${image} is not on k3d node(s):${missing} after ${attempts} imports of ${tarball}" >&2
exit 1
