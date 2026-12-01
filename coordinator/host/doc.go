// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package host runs SNEP-324's Snapshot coordinator in its own Pod. Run
// wires package groups, package agentauth, and package server together in a
// controller-runtime manager and serves the Pod's health endpoint. The
// coordinator runs as non-root on the Pod network and serves sessions for
// attempts whose rank-0 member runs on its node.
//
// The host needs:
//
//   - RBAC: the coordinator's own ServiceAccount needs get, list, and watch
//     on PodGroupSnapshots, PodGroupRestores, and PodGroupSnapshotContents,
//     cluster-wide, and create on TokenReviews. Kubernetes's default
//     system:service-account-issuer-discovery binding grants access to the
//     API server's issuer discovery endpoints. Config.ServiceAccount names
//     the agents' separate ServiceAccount, whose tokens the coordinator admits.
//   - Files: tls.crt and tls.key in Config.TLSDir, the client listener's
//     serving certificate and its key, as the volume of a kubernetes.io/tls
//     Secret holds them. Run waits for both to exist, as when the Secret
//     appears after the Pod starts, and its health endpoint reports it live
//     but not ready meanwhile. A certificate replaced there is served to new
//     connections without a restart.
//   - Ports: Config.Port for the agents and Config.HealthPort for the health
//     endpoint, both on Config.Host, the coordinator Pod's IP. TLS and the
//     token check guard the client port. The /healthz probe succeeds while
//     the process runs. The /readyz probe succeeds once the coordinator
//     has ensured its node's sessions and admits clients. Run opens only
//     those two ports.
//   - A writable temporary directory, $TMPDIR or else /tmp: the sessions'
//     control buckets live in a file store in its snapshot-coordinator
//     subdirectory, which Config.MaxBytes bounds, and which Run empties when
//     it starts and removes when it stops.
//
// The ClusterRole:
//
//	rules:
//	- apiGroups: ["nvidia.com"]
//	  resources: ["podgroupsnapshots", "podgrouprestores", "podgroupsnapshotcontents"]
//	  verbs: ["get", "list", "watch"]
//	- apiGroups: ["authentication.k8s.io"]
//	  resources: ["tokenreviews"]
//	  verbs: ["create"]
package host
