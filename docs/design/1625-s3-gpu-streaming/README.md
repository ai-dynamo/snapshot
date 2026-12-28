<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# SNEP-1625: Stream GPU Data During S3 Restore

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [Limitations, Risks, and Mitigations](#limitations-risks-and-mitigations)
- [Design Details](#design-details)
  - [API](#api)
    - [Inventory and Validation](#inventory-and-validation)
    - [Ownership and Admission](#ownership-and-admission)
    - [Failure and Cleanup](#failure-and-cleanup)
  - [Security](#security)
  - [Configuration](#configuration)
  - [Performance and Scalability](#performance-and-scalability)
  - [Monitoring](#monitoring)
  - [Dependencies](#dependencies)
  - [Test Plan](#test-plan)
  - [Graduation Criteria](#graduation-criteria)
- [Alternatives](#alternatives)
<!-- /toc -->

## Summary

Let an S3 restore read GPU data in chunks without staging the GPU payload.
CPU images and metadata still use local staging. This option lets a workload
resume when its CPU files fit in staging but its full snapshot does not.
The default remains full staging.

## Motivation

PageBroker currently downloads the complete S3 snapshot before process restore.
The example in [issue #1290](https://github.com/ai-dynamo/snapshot/issues/1290)
has two GPU files totaling about 317 GB in a 338 GB snapshot.
Those files consume staging space in addition to the GPU transfer buffers.
A node can have sufficient device memory and insufficient staging capacity.

[Issue #1625](https://github.com/ai-dynamo/snapshot/issues/1625) tracks this proposal.
It changes the S3 access lifetime specified by
[SNEP-237](../237-s3-storage/README.md), which ends S3 reads before process restore.

### Goals

- Resume the saved workload with staging sized for CPU files and metadata.
- Read S3 GPU ranges through the existing bounded GPU transfer buffers.
- Preserve snapshot formats, device mapping, and CUDA completion order.
- Preserve default S3, PVC, local-copy, checkpoint, and full-copy behavior.
- Measure staging reduction separately from latency and broker memory.

### Non-Goals

- CPU memory providers, memfd pools, or CRIU changes.
- Prefetch during CRIU, additional pools, threads, or tuning controls.
- Direct SDK writes to device memory or a different GPU transfer engine.
- Dependency patches, forks, version changes, compression, or format changes.

## Proposal

An administrator can opt in to streaming GPU data during S3 restore.
Only a bound CustomStorage restore that explicitly accepts streaming is eligible.
CustomStorage is the existing CUDA integration that supplies saved device data.
PageBroker must also have an available GPU engine and resolve an S3 connection.

PageBroker stages CPU images, the root manifest, GPU manifests, and other files.
During the normal GPU phase, it reads recognized GPU payload ranges into its
existing pinned host buffers, then copies completed ranges to device memory.
It creates no placeholder, sparse, or complete staging files for those payloads.

The selected S3 publication and credentials must remain usable through GPU execution.
An S3 failure can therefore occur after CRIU restores the processes.
The restore then fails, drains outstanding work, and cleans up its targets.
It does not retry GPU execution in place or fall back to staged file reads.

### Limitations, Risks, and Mitigations

| Risk | Behavior and mitigation |
| --- | --- |
| S3 fails after process restore | Preserve the storage failure, stop and drain reads and CUDA work, and keep the workload unready. |
| An object changes or disappears | Validate the published index and manifest sizes first. Later range failures fail the operation; index validation does not prove object availability or payload integrity. |
| A read outlives its destination | Retain each buffer until native access ends and its CUDA event completes. Cancellation withdraws pending admission and drains active work. |
| Shared native session fails | An active cancellation can fail peers on the same coordinator. Preserve each caller's own cancellation reason and the original storage failure. |
| Lower staging increases another resource | Keep the existing pool and admission limits. Measure SDK, pinned, and cgroup memory independently. |
| Performance regresses | Keep the option off by default and compare matched off/on runs before making a latency claim. |

## Design Details

### API

No CRD or public workload API changes are proposed. Add an internal
`StagedRestoreRequest.allow_gpu_streaming` capability at protobuf tag 4.
Only `PrepareGPUStagedArtifactRestore` sends it. A pidfd request alone does not
permit PageBroker to omit payloads. CPU, metadata, legacy, and direct clients
retain their current requests.

An old client omits the capability and receives full staging. An old broker
should ignore the unknown field and stage all files. Wire tests and strict
validation inspection must establish this before mixed-version compatibility
is claimed.

#### Inventory and Validation

Keep generic engine preparation complete. Split the inventory only inside the
broker's staged restore path, after full index validation and before reservations.
Eligibility requires the option, an artifact request with the capability,
staged non-metadata mode, a resolved Model Streamer S3 connection, and an
available GPU engine. Check the resolved connection for both startup modes:
a default S3 store and a request-selected S3 store under a PVC default.

Recognize only normalized three-component paths under `gpu`, with a canonical
positive captured PID and the exact existing device filename within its index limit.
Keep manifests, sidecars, nested paths, and unrecognized files staged.
Retain original source locators, sizes, permissions, and directory ordering.

Validate every participant before CUDA work. Local validation retains regular-file,
symlink, nonnegative-size, and exact-size checks. Remote validation uses immutable
index entries keyed by the complete PID-relative path. Reject duplicates,
missing entries, unrepresentable sizes, and manifest/index disagreement.
Keep UUID validation and device remapping unchanged.

#### Ownership and Admission

A neutral `ChunkReader` returns a move-only `ChunkRead` handle for each submission.
Different lanes can concurrently read different offsets from the same reader.
`Read` returns a non-null handle or throws after all destination access stops.
`Withdraw` prevents pending admission; `Wait` drains native access before returning
or throwing. Destruction withdraws and drains without throwing.

The existing pool borrows one reader for a blocking restore. Allocate queue
ownership before publishing a read. Retire each assignment once on every exit.
Drain and release its handle before returning the slot or decrementing active work.
Recheck cancellation and job failure after a wait and before CUDA copying.
Keep file descriptor duplication, checkpoint synchronization, lane depth, FIFO
ordering, NUMA preference, and CUDA completion synchronization unchanged.

The Model Streamer range reader borrows its coordinator. A transaction-owned
GPU source retains that coordinator from staging through the last GPU read.
It uses the validated connection, locator, and length without refetching an index.
Staged downloads and range reads share the existing worker, session gate,
submission count, and byte admission budget. Preserve the oversized-entry rule.
A range holds a pool slot and needs no staging preparation slot.

Charge configured staging and filesystem reservations only for staged files.
Retain the ordinary S3 transaction slot and lifetime. Full-copy and cache-fill
paths retain every payload and its full accounting. Main currently has no
`TransferMode::FullCopy`. Validate compatibility with the unmerged preheat stack
separately, without importing that stack as a dependency.

#### Failure and Cleanup

Map synchronous and asynchronous S3 read errors at the S3 boundary. Preserve
existing storage wire codes and sanitized messages without classifying CUDA
errors as storage failures. A failed read must never copy partial bytes to CUDA.

Preparation failure, lost staging replies, abort, expiry, commit, and shutdown
release the source after all readers drain. Target-conflict retries retain the
same transaction and source. A lost GPU reply replays its stored result without
repeating reads. Directory cleanup remains retryable without retaining an idle
native session. Do not wait for native teardown under transaction or pool locks.

### Security

Existing artifact binding, index validation, store authorization, and target
validation remain authoritative. GPU paths cannot select arbitrary objects;
only validated index entries supply S3 locators. Restrict reads to checked ranges
and keep each destination alive until native ownership ends.

Use the existing credentials and TLS configuration. Keep credentials and object
locators containing sensitive data out of errors, logs, and test artifacts.
No new mounts, privileges, Kubernetes permissions, or credential sources are required.
Storage access lasts longer, so credential revocation or object deletion can
interrupt GPU execution and fail the restore.

### Configuration

The proposed Helm option is
`pageBroker.transferEngine.modelStreamer.restoreStreamGpuData`, default `false`.
Parse it as a strict boolean alongside the existing restore options.
It is owned by PageBroker and does not change the SDK environment.
The existing chart passes and hashes the Model Streamer object for rollout.
Changing the option requires a PageBroker restart through the normal rollout.
Checkpoint staging retains its current capacity requirement.

### Performance and Scalability

The objective is lower peak staging usage. No latency improvement is promised.
GPU pool sizing, shared budgets, worker counts, and admission policy stay unchanged.
Report measured payload staging reduction, peak tmpfs and broker cgroup memory,
staging and GPU durations, time to ready, and S3 bytes and throughput separately.
Do not add overlapping phase durations. Separate first and repeated runs.

### Monitoring

Use existing restore results and storage failure reporting. A failed streamed
restore must remain unready and report its original storage cause.
Validate actual restored status, readiness, and inference rather than cold-start
success. No new metrics or status fields are proposed.

### Dependencies

Use the pinned Model Streamer SDK and existing GPU pool without patches or upgrades.
Existing CustomStorage, S3, driver, and kernel prerequisites still apply;
no new version floor is proposed without evidence.
See [Prerequisites](../../get-started/prerequisites.md).
The preheat stack remains an independent compatibility check.

### Test Plan

Validate the three code deltas in order, each against its direct parent.
Keep the proposal separate from those code PRs.

- Pool tests verify absolute-offset byte patterns, concurrent reads, a short tail,
  submission failure, cancellation, drain-before-reuse, and subsequent recovery.
- Fake SDK tests verify range bytes and guards, out-of-order completion, session
  reuse, invalid inputs, staged/range shared admission, teardown, and failures.
- CPU tests cover configuration, wire vectors, inventory eligibility in both
  startup modes, reservations, participant validation, abort, expiry, and cleanup.
- GPU tests cover data correctness, storage errors through the wire, cancellation
  after one chunk, conflict retry, replay without new reads, and a later transaction.
- Run the existing S3 framework suite with distinct off/on identities. Check
  restored status, readiness, and inference from the saved process state.
- Create one immutable publication with normal checkpoint capacity. With a clean
  destination, test a restore budget above the measured non-GPU need but below
  the full size. Off must fail admission; on must resume and serve correctly.
- Repeat with a correspondingly small staging volume and sufficient container
  memory. Inspect the live staged tree before cleanup: CPU/GPU manifests remain
  local and no GPU device payload is staged.
- Compare matched full-capacity off/on runs. Exercise concurrent restores and
  interrupted reads, then prove cleanup and success of a new transaction.
- Run default S3 and PVC regressions independently and test preheat compatibility
  separately when that branch is available.

Use the existing PageBroker CPU/GPU targets and framework fixtures. Report missing
hardware and measurements explicitly; fake SDK success is not GPU workload proof.

### Graduation Criteria

Keep the feature opt-in until the complete stack passes its component tests and
an authorized GPU target demonstrates reduced-capacity restore and inference.
Before broader use, establish default-path regressions, concurrent failure cleanup,
no repeated reads on replay, and measured resource behavior with the same snapshot.
No release date or default change is proposed.

## Alternatives

Full staging retains the current failure boundary but requires all GPU bytes locally.
Skipping preallocation changes file preparation but still stages all GPU data.
Huge-page staging changes allocation costs and still needs payload capacity.
Prefetch during CRIU changes scheduling and resource lifetime beyond this scope.
Direct SDK writes to device memory would bypass the existing GPU pool contract.
