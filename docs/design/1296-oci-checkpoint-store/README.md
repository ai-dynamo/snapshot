<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# SNEP-1296: OCI Registry Snapshot Store

Draft for discussion in [#1296](https://github.com/ai-dynamo/snapshot/issues/1296).

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [Limitations, Risks, and Mitigations](#limitations-risks-and-mitigations)
- [Design Details](#design-details)
  - [PageBroker Integration](#pagebroker-integration)
  - [API](#api)
    - [Artifact Format](#artifact-format)
    - [Checkpoint and Publication](#checkpoint-and-publication)
    - [Restore](#restore)
    - [Retention and Cleanup](#retention-and-cleanup)
    - [Rollout and Rollback](#rollout-and-rollback)
  - [Security](#security)
  - [Configuration](#configuration)
  - [Performance and Scalability](#performance-and-scalability)
  - [Monitoring](#monitoring)
  - [Dependencies](#dependencies)
  - [Test Plan](#test-plan)
  - [Graduation Criteria](#graduation-criteria)
- [Implementation History](#implementation-history)
- [Alternatives](#alternatives)
- [Review Questions](#review-questions)
<!-- /toc -->

## Summary

Add an OCI registry storage backend to Snapshot. PageBroker publishes checkpoint files as an OCI artifact and restores them into a verified staging directory. It uses the OCI Distribution API for both operations. Alibaba Cloud Container Registry (ACR) is the first registry tested. The artifact format and required transport are vendor-independent. Dragonfly is an optional blob transport.

## Motivation

Snapshot already binds checkpoint artifacts to a filesystem or S3 store. Deployments that use OCI registries can reuse their registry access controls, distribution infrastructure, and blob storage for snapshots. A raw blob per file lets identical checkpoint files share a digest across snapshots in the same repository.

### Goals

- Publish and restore a checkpoint through the existing Agent and PageBroker staged RPCs.
- Use a versioned OCI artifact format that preserves the file tree and verifies content before restore.
- Make direct registry transfer the baseline. Evaluate peer-assisted downloads separately with the same artifact format.
- Keep existing filesystem and S3 checkpoints usable throughout an OCI rollout.

### Non-Goals

- Executable container images, runtime unpacking, custom file chunking, or changes to CRIU and CUDA formats.
- Automatic migration or copying of existing checkpoints between stores.
- Cross-cluster snapshot ownership, automated registry cleanup, and changes to the Dragonfly daemon.

## Proposal

Register an OCI transfer engine in PageBroker and select it through the existing storage binding. Publish one OCI artifact per container checkpoint. Use a manifest digest as the durable artifact handle. Resolve repository and credentials from the bound store configuration. The Agent coordinates capture and restore and records snapshot status. PageBroker handles storage I/O, publication confirmation, validation, and staging cleanup. [SNEP-237](../237-s3-storage/README.md) · [Storage Configuration](../../operate/configure-storage.md)

### Limitations, Risks, and Mitigations

| Risk | Mitigation |
| --- | --- |
| OCI tag updates can overwrite the result for a logical checkpoint. | Require write-once protection for the proposed logical tags. Confirm the exact manifest digest before returning success. |
| Large artifacts can exhaust staging space or exceed registry limits. | Set limits for bytes, file count, and concurrent staging. Test real checkpoint sizes before expanding the rollout. |
| Registry retention can remove a manifest or a required blob. | Keep live references protected by registry policy. Surface an unavailable artifact as a restore error. |
| An accelerated download can return stale or out-of-scope data. | Authenticate access to the bound repository before blob retrieval. Scope acceleration by trust domain and verify each blob before use. |

## Design Details

### PageBroker Integration

The current broker uses `PosixCopyEngine` for filesystem paths and `ModelStreamerTransferEngine` for S3 artifacts. Add an `OCITransferEngine` that implements the staged transfer interface. Register it at startup when the resolved store is OCI. Route bound operations to the configured artifact engine. An explicit I/O engine selection must be compatible with that store. [Broker Dispatch](../../../agent/pagebroker/broker.cpp) · [TransferEngine Interface](../../../agent/pagebroker/transfer/engine/transfer_engine.hpp)

The broker currently calls `ResolveArtifactTarget` for both checkpoint preparation and metadata lookup. Separate target validation for preparation from read-only publication lookup. Keep the OCI identity and tag in the transaction before capture. Construct the digest-based `PublishedArtifact` only after confirmed publication. Reuse the broker's transaction cancellation, staging admission, and cleanup. The OCI engine supplies the inventory, registry operations, and staging materialization.

### API

Reuse `ArtifactTarget`, `PublishedArtifact`, and the staged RPCs. A publish target contains the bound store ID, PodSnapshotContent UID, and container name. The returned `PublishedArtifact` contains the same store ID and an opaque `artifact_handle`. The OCI implementation proposes a `sha256:<hex>` manifest digest as the handle. PageBroker checks the store ID before interpreting the handle or accessing the repository. The Agent persists the handle unchanged in the existing PodSnapshotContent status. The proposal requires no new public CRD fields or RPCs. [PageBroker API](../../../agent/pagebroker/v1/pagebroker.proto)

| Operation | OCI behavior |
| --- | --- |
| `PrepareStagedCheckpoint` | Allocate private transaction staging for the bound target. |
| Checkpoint `Commit` | Publish and verify the OCI artifact. Return the store binding and digest in the existing result. |
| `GetArtifactMetadata` by artifact | Read the OCI manifest and config by digest. Verify and return the checkpoint's `manifest.yaml` in private metadata staging with the original artifact descriptor. |
| `GetArtifactMetadata` by target | Resolve the deterministic target tag and verify its identity. Return the same metadata with the resolved artifact descriptor. |
| `StagedRestore` | Fetch and validate the artifact into private staging. Return the existing staging result after validation. |
| Restore `Commit` or `Abort` | Complete or cancel the transaction and release staging. Registry data and any shared Dragonfly cache follow their own lifecycles. |

#### Artifact Format

- Use an OCI Image Manifest with a Snapshot-specific `artifactType`, a versioned JSON config, and one raw layer descriptor per regular checkpoint file. The proposed media types are `application/vnd.dynamo.snapshot.v1`, `application/vnd.dynamo.snapshot.config.v1+json`, and `application/vnd.dynamo.snapshot.file.v1.raw`.
- Record the target identity and path inventory in the config. Each file record contains a normalized relative path and the expected layer digest, size, and file mode. Record directories and their modes explicitly. Include the checkpoint's existing `manifest.yaml` as a file for the metadata RPC.
- Keep directory and file records in stable path order. Validate descriptor and inventory agreement, including the sizes of repeated digests. Files at different paths may reference the same blob.
- Initial support covers regular files and directories. Reject traversal, duplicate paths, symlinks, and special files. Confirm any additional metadata needed by the restore path, such as ownership or extended attributes, against real checkpoints before declaring support.

The image manifest and blob descriptors follow OCI conventions. The Snapshot config defines the interpretation of the raw files. [OCI Image Manifest](https://github.com/opencontainers/image-spec/blob/v1.1.1/manifest.md)

#### Checkpoint and Publication

1. The Agent captures the checkpoint in the transaction staging directory and calls `Commit`. The engine fixes the inventory and expected manifest digest before publication and checks that the input remains stable during transfer.
2. The engine reuses available blobs by digest, uploads missing blobs and the config, then publishes the manifest under a deterministic tag derived from the target UID and container name.
3. The engine reads the published manifest and confirms that its bytes match the expected digest and that its config identifies the intended target. PageBroker returns `CommitComplete` with the bound handle only after confirmation.
4. Replay the result of a completed commit while PageBroker retains the transaction. A publication with a conflicting digest fails. For an ambiguous registry response, read back before returning success. If the outcome remains uncertain, return `OUTCOME_UNKNOWN` and keep staging under the existing transaction cleanup rules.

The Distribution API defines manifest publication by tag and digest. It provides no portable create-only tag operation. The initial proposal requires the registry to enforce write-once protection for the logical tag namespace. Validate this policy in deployment and test concurrent writers. The manifest digest pins restores even if an operator changes a tag. [OCI Manifest Publication](https://github.com/opencontainers/distribution-spec/blob/v1.1.1/spec.md#pushing-manifests)

An authenticated target lookup can recover a published handle when the original caller lost the commit response. Use `ARTIFACT_NOT_FOUND` for authoritative absence, `ACCESS_DENIED` for denied access, and `STORAGE_UNAVAILABLE` for transient transport failure after bounded retries. Route `OUTCOME_UNKNOWN` to publication reconciliation before any capture retry. Automatic recovery of a lost status write for a bound store requires Agent integration and remains tracked separately. [#1013](https://github.com/ai-dynamo/snapshot/issues/1013)

#### Restore

1. Resolve the bound store and pinned manifest digest. Read and verify the OCI manifest and config through the authenticated registry client. For metadata preflight, fetch and verify only the Snapshot `manifest.yaml` blob. The Agent reads it to check restore compatibility and then releases metadata staging.
2. On `StagedRestore`, validate the pinned inventory and reserve space before fetching data blobs. Return `INSUFFICIENT_STORAGE` if the reservation fails. Direct OCI transfer uses ordinary blob GET requests. An optional transport can fetch individual blobs through `dfget`.
3. Materialize the files in transaction staging under validated relative paths. Check each blob's length and SHA-256 digest, then check the complete staged inventory. Return `ARTIFACT_CORRUPT` for integrity violations and `UNSUPPORTED_ARTIFACT` for an unsupported format. Release incomplete output on failure.
4. Return staging to the Agent after verification. The Agent invokes the existing restore path. It uses `Commit` after successful restore cleanup and `Abort` to release a failed transaction.

```mermaid
sequenceDiagram
    participant Agent
    participant Broker as PageBroker
    participant Registry as OCI Registry
    participant DF as Dragonfly
    Agent->>Broker: PrepareStagedCheckpoint
    Broker-->>Agent: Private staging
    Note over Agent,Broker: Agent captures checkpoint files
    Agent->>Broker: Commit
    Broker->>Registry: Upload missing blobs and config
    Broker->>Registry: Publish and verify manifest
    Broker-->>Agent: CommitComplete with bound digest
    Agent->>Broker: GetArtifactMetadata
    Broker->>Registry: Read OCI manifest, config, and manifest.yaml
    Broker-->>Agent: Verified manifest.yaml for preflight
    Agent->>Broker: Abort metadata transaction
    Agent->>Broker: StagedRestore by bound digest
    alt Direct blob transfer
        Broker->>Registry: GET missing blobs
    else Optional acceleration
        Broker->>DF: Fetch blobs by digest
    end
    Note over Broker: Validate and materialize staging
    Broker-->>Agent: Verified staging
    Note over Agent: Restore with CRIU and CUDA as applicable
    Agent->>Broker: Commit after restore or Abort on failure
```

#### Retention and Cleanup

Propose a retain-only lifecycle for the initial OCI backend. The Operator recognizes OCI-bound content and releases its finalizer after applying the retain policy. If store bindings expose a reclaim policy, require `Retain` for OCI and reject `Delete`. The registry owner protects live manifest references from expiry and manages removal of retained artifacts. The registry garbage collector reclaims unreferenced blobs. Deleting a shared blob would affect every artifact that uses it. [OCI Content Management](https://github.com/opencontainers/distribution-spec/blob/v1.1.1/spec.md#content-management)

#### Rollout and Rollback

Enable OCI in a test or opted-in installation with a compatible Operator and all checkpointing agents upgraded. The current configuration resolves one store per installation. A deployment that needs to serve several bound stores at once depends on multi-store support. Preserve existing bindings and handles. A rollback must leave an OCI-capable reader and the original repository access available for earlier OCI checkpoints.

### Security

- Resolve the repository only from the configured store. Strictly parse digest handles and validate all paths under private staging.
- Require TLS, scoped repository credentials, and a configured CA for private trust roots. Keep credentials out of artifact metadata, process arguments, and logs. Scope authentication to trusted endpoints when a registry redirects blob requests.
- Authenticate the restore's access to the repository before using accelerated data. Limit cache and scheduler access to the approved trust domain. A digest verifies bytes. Authorization comes from the configured store and deployment policy.

### Configuration

Enable the reserved `storage.type: oci` setting and render an OCI block in the resolved `storage.yaml`. Derive the store ID from the OCI backend kind and canonical registry repository. Rotating credentials or the CA must preserve the store ID. Reference a credential Secret and a private CA when required. Configure protected target tags in the repository. The direct registry transport is the default. An optional accelerator has independent endpoint, trust, and concurrency settings. Coordinate request-time configuration with the store-binding work. [Storage Configuration](../../operate/configure-storage.md) · [SNEP-248 Design PR](https://github.com/ai-dynamo/snapshot/pull/889) · [Store Configuration Transport PR](https://github.com/ai-dynamo/snapshot/pull/1264)

### Performance and Scalability

Upload raw checkpoint files directly from staging. The engine can hash and stream files with bounded memory and reuse blobs that the repository already contains. Bound manifest and config size, file count, and active checkpoint and restore operations. Account for staging by materialized bytes even if several files share a cached digest.

For optional acceleration, use stable repository-scoped blob requests and verify every result. Dragonfly can serve a blob from its local cache or peers, then use the registry when necessary. Exercise the deployed client's range, authentication, token refresh, and redirect behavior. The baseline direct path works with full blob GETs. Optional post-commit warming can seed peer downloads independently of `CommitComplete`. A failed warm affects future download performance.

### Monitoring

Track publish and restore latency, bytes transferred, reused blobs, staging bytes and rejections, registry errors, digest mismatches, and unconfirmed commits. Track direct and accelerated download outcomes separately when acceleration is enabled. Avoid artifact identifiers and credentials in metric labels.

### Dependencies

- The baseline requires an OCI Distribution registry that accepts the proposed artifact format and supports the publication policy.
- ORAS is the implementation candidate for OCI artifact packaging and registry I/O. The prototype uses its CLI. Choose a supported CLI or library integration during implementation review. [ORAS Push](https://oras.land/docs/commands/oras_push/)
- Dragonfly is required only when acceleration is enabled.

### Test Plan

| Area | Pass Criteria |
| --- | --- |
| Format and integrity | Two paths can reference one digest. Empty files and supported modes survive restore. Unsafe paths, invalid inventory, wrong sizes, and corrupted bytes fail before staging is exposed. |
| Registry interoperability | ACR and a second independent registry publish and restore the same artifact through direct OCI APIs. Authentication and private CA handling pass. |
| Publication and recovery | Missing blobs upload before manifest publication. A lost reply can be resolved by readback. A competing publication cannot overwrite a protected target. A wrong store ID yields `STORE_MISMATCH`. |
| Snapshot integration | Complete an existing CPU checkpoint/restore and a representative CUDA checkpoint/restore. Verify application output and check sibling operations under stage pressure. |
| Compatibility and cleanup | Existing filesystem and S3 round trips continue to pass. OCI cleanup honors retain behavior. An OCI write-default rollback preserves access to earlier OCI checkpoints. |
| Optional Dragonfly | Verify local hits, peer hits, cold origin fallback, and authorization failures against a private registry. All successful paths return the same bytes. |

### Graduation Criteria

- Initial rollout requires direct OCI tests, end-to-end restoration, protected publication, and documented retention. Scope the rollout to opted-in installations and validated registry configurations.
- Broader rollout requires interoperability on a second registry and representative GPU checkpoint measurements for staging capacity and end-to-end latency.
- Enable Dragonfly separately after its private-registry and peer transfer tests pass.

## Implementation History

In the initial PoC, ORAS 1.4.0 pushed raw per-file blobs directly to ACR and verified the manifest digest. A separate two-node Dragonfly test with a synthetic 20 MiB fixture demonstrated local-cache and peer hits from a controlled origin. Full CRIU/CUDA restore and authenticated registry fallback through Dragonfly remain validation items. [Public PoC Discussion](https://github.com/ai-dynamo/snapshot/issues/1296)

## Alternatives

| Alternative | Trade-off |
| --- | --- |
| Single tar layer | Fewer descriptors and one streamed archive. Any changed file changes the entire layer digest. |
| Custom chunking | Finer reuse within large files. Requires additional format and restore logic. |
| Persistent local OCI layout | Provides a local OCI representation for inspection and replay. Requires additional staging storage. |
| Runtime-compatible image | Uses container runtime tooling. Requires root filesystem layers and unpacking semantics that restore staging does not need. |
| Required Dragonfly transport | Enables peer-assisted transfers by default. Adds deployment and registry authentication dependencies to the basic storage path. |
| Durable target-to-digest mapping | Supports registry deployments without tag protection. Requires a separate durable coordination and recovery mechanism. |

## Review Questions

1. Is protected logical-tag publication acceptable for the initial backend, or should the proposal include a durable target-to-digest mapping?
2. Which file metadata does the artifact config need for workloads in the supported restore matrix, and should the implementation use ORAS through a CLI or a library?
3. How should OCI store configuration and retain-only cleanup fit the upstream store-binding and retention work?
4. Should the optional Dragonfly transport and cache warming have a separate SNEP or implementation PR?
