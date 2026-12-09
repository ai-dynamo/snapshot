<!-- coderabbit-ai-generated:v1 -->

<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Snapshot Coordinator

The Snapshot Coordinator hosts the sessions that agents use to coordinate
a group checkpoint or restore. The coordinator on the rank-0 member's node
serves the group's session. See [Architecture](../../overview/architecture-overview.md)
for where the coordinator fits.

<!-- toc -->
- [Host Requirements](#host-requirements)
- [Startup and Shutdown](#startup-and-shutdown)
- [Process Settings](#process-settings)
- [Code Map](#code-map)
- [Next Steps](#next-steps)
<!-- /toc -->

## Host Requirements

The agent image includes `/usr/local/bin/snapshot-coordinator`. The Helm chart
in this version does not deploy the coordinator or provision its serving
certificate.

The coordinator needs these inputs:

- Kubernetes API access through in-cluster configuration or `--kubeconfig`.
  The API server must serve discovery and signing keys for its ServiceAccount
  token issuer.
- An identity with `get`, `list`, and `watch` on `podgroupsnapshots`,
  `podgrouprestores`, and `podgroupsnapshotcontents` in the `nvidia.com` API
  group across the cluster, and `create` on `tokenreviews` in
  `authentication.k8s.io`.
- A specific IP address for both listeners, normally the coordinator Pod IP.
  The coordinator accepts neither hostnames nor wildcard addresses.
- A directory containing the serving certificate `tls.crt` and its matching
  key `tls.key`. Agents connect over TLS 1.3 and present tokens bound to their
  Pods, issued for the configured audience and agent ServiceAccount.
- A writable temporary directory (`$TMPDIR` or `/tmp`). The coordinator clears
  its `snapshot-coordinator` subdirectory at startup and removes it at shutdown.

## Startup and Shutdown

The coordinator first opens the HTTP health listener. `/healthz` succeeds
while the listener serves. `/readyz` succeeds once the coordinator has
attempted to establish the node's existing sessions and can admit clients.
There is no metrics listener.

If discovery of the token issuer or its keys fails or takes longer than
30 seconds, startup fails. After discovery, the coordinator waits for the
serving certificate. While waiting, it stays live, reports that it is unready,
and leaves the client port closed. It retries every two seconds, including
when the files are unreadable, malformed, or do not match. If readiness does
not follow, check the reason in the `Waiting for the serving certificate` log
or check access to the group resources once the certificate loads.

The coordinator serves the reloaded certificate to new connections without a
restart. On graceful shutdown, it fails open sessions with `CoordinatorLost`.

## Process Settings

The [command's flag definitions](../../../coordinator/cmd/snapshot-coordinator/main.go)
and `snapshot-coordinator --help` list all flags and defaults. To run the
process, supply these flags:

| Flag                      | Value                                                  |
| ------------------------- | ------------------------------------------------------ |
| `--node-name`             | The coordinator's Kubernetes node name.                |
| `--agent-namespace`       | The namespace of the agents' ServiceAccount.           |
| `--agent-service-account` | The name of the agents' ServiceAccount.                |
| `--token-audience`        | The audience of the agents' ServiceAccount tokens.     |
| `--listen-address`        | The IP address for agent connections and health probes. |
| `--tls-cert-dir`          | The directory containing `tls.crt` and `tls.key`.      |

The client port (`--port`) defaults to 4224. The health port
(`--health-port`) defaults to 4225. The ports must differ.

`--max-memory-bytes` sets a reservation limit of 1 GiB by default. It applies
separately to session data and to control storage. The
`SNAPSHOT_COORDINATOR_MEMORY_LIMIT_BYTES` environment variable sets the Go
runtime's soft memory limit to approximately 90 percent of a positive
container memory limit in bytes. If unset or zero, it leaves the Go limit
unchanged. A negative value or a value that is not an integer fails startup.

The coordinator writes JSON logs at Info level by default. Use
`--zap-log-level=debug` to include debug messages.

## Code Map

| Source | Responsibility |
| ------ | -------------- |
| [Host startup](../../../coordinator/host/run.go) and [health probes](../../../coordinator/host/health.go) | Start the listeners, read the issuer, load and watch the certificate, report health, and shut down. |
| [Agent authorization](../../../coordinator/agentauth/authorizer.go) | Check the agent's token and authorize access to a session. |
| [Group controller](../../../coordinator/groups/) | Keep sessions in step with group resources. |
| [Session server](../../../coordinator/server/server.go) | Admit clients, enforce session limits, and end sessions at shutdown. |
| [Go memory limit](../../../coordinator/cmd/snapshot-coordinator/memory.go) | Apply the process memory setting. |

## Next Steps

- [Building from Source](../../development/build-from-source.md) - Build the coordinator binary and the agent image.
