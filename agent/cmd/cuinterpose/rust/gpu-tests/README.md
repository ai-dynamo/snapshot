<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
SPDX-License-Identifier: Apache-2.0
-->

# cuinterpose GPU tests

These tests run the packaged frontend, core, and coordinator against the installed CUDA
driver on two GPUs. The CPU tests live with each crate and run in `make test`: protocol
framing in `protocol/tests`, topology rules in `coordinator/src/topology.rs`, and
coordinator orchestration against scripted participants in `coordinator/tests`.

## Running

| Needs | Notes |
| --- | --- |
| Artifacts from `make build` | Or set `CUINTERPOSE_BUILD_DIR` |
| Two peer-capable GPUs and a CUDA 13.1+ driver | Missing hardware fails the run instead of skipping it |
| `libcudart.so.13` and a C compiler | For the runtime and loader fixtures |

From `agent/cmd/cuinterpose`:

```sh
make test-gpu
```

On hardware without CUDA multicast or POSIX-shareable HOST_NUMA VMM, skip those tests:

```sh
make test-gpu TEST_ARGS="--skip multicast --skip host_numa"
```

A host without Rust can run a prebuilt binary. `make gpu-tests` writes the artifacts and
`build/cuinterpose-gpu-tests`, which tests the artifacts beside it, from one build. Copy
`build/` to the GPU host and run `build/cuinterpose-gpu-tests --test-threads=1`.

## FABRIC tests

The tests in `tests/fabric` share FABRIC memory and FABRIC multicast objects between
processes. They are a binary of their own, which `make test-gpu` and CI do not run. Run
it by hand on a node whose GPUs are in an NVLink fabric, such as GB300. It needs what the
other tests need, and:

| Needs | Notes |
| --- | --- |
| Two GPUs that support FABRIC handles | Missing support fails the run instead of skipping it |
| An IMEX channel | In Kubernetes, a ComputeDomain channel claim of the test Pod |
| CUDA user-mode driver 620.58 or newer | `libcuda.so` and the matching `libnvidia-ptxjitcompiler.so`, first on `LD_LIBRARY_PATH` |

From `agent/cmd/cuinterpose/rust`:

```sh
cargo test --locked -p cuinterpose-gpu-tests --test fabric -- --test-threads=1
```

`make gpu-tests` also writes `build/cuinterpose-fabric-tests`. On a GPU host without Rust,
run `build/cuinterpose-fabric-tests --test-threads=1`, or only the group tests with
`build/cuinterpose-fabric-tests --test-threads=1 group`.

| Test | Covers |
| --- | --- |
| `memory_mapped_before_any_multicast_call_takes_its_kind_from_the_creator` | One Pod alone: FABRIC memory and a multicast object that two processes share, through a native checkpoint |
| `multicast_object_that_a_process_only_maps_takes_its_kind_from_the_creator` | One Pod alone: a multicast object that the importer only maps |
| `memory_imported_before_any_context_is_current_maps_and_restores` | One Pod alone: memory that the importer imports before it has a current context |
| `memory_restored_into_a_process_with_its_gpus_renumbered_stays_on_its_creators_gpu` | One Pod alone: an importer whose native restore swaps its two GPUs |
| `memory_imported_from_another_process_backs_a_multicast_object` | One Pod alone: whether CUDA binds imported memory to a multicast object, which the test prints, and its restore if so |
| `memory_and_a_multicast_object_shared_by_two_pods_restore_as_a_group` | Two Pods as a group: rank 0 creates and rank 1 imports. Also a rank that is refused without its creator's rank |
| `handle_exported_before_a_group_checkpoint_imports_the_restored_memory` | Two Pods as a group: after the restore, rank 1 imports anew the handles that rank 0 exported before the checkpoint |

A group test runs two Pods on one node without Kubernetes. A Pod is a set of scenario
processes with a control socket directory of its own, and a coordinator of its own that
runs as the relay of the Pod's rank (`--session-fd`, `--rank`, `--relay-ranks 0,1`,
`--deadline`). `coordinator/src/fake_agent.rs` serves the session sockets in the test
process, as the agent does. The test runs `--inspect`, `--prepare`, a native checkpoint
of both Pods' processes, and `--restore` on both ranks. `shim::Pod` and
`shim::coordinate_group` hold the mechanism.

## How a test runs

The frontend must be preloaded before a process resolves any CUDA symbol, so the test
process never runs a scenario itself. A test starts itself again in a fresh process with
the frontend preloaded, and the re-run test function runs the scenario. Tests with
several processes dispatch on a role name. `src/process.rs` describes the mechanism.
`shim::checkpoint` drives the coordinator and, from the test process, the native
`cuCheckpointProcess*` cycle around the scenario processes. It does not run CRIU or
the agent.

| Module | Covers |
| --- | --- |
| `symbol_resolution` | Symbol binding and lookup through the frontend |
| `core_registration` | Core registration and startup with missing driver symbols |
| `control_socket` | Control socket startup, fork, exec, and existing paths |
| `control_replies` | Out-of-order requests, lost replies, and failures after state changes |
| `allocation_tracking` | Tracked VMM handles, converted mallocs, and rejected calls |
| `access_replay` | Access updates and their replay after reconstruction |
| `context_teardown` | Context destruction and primary-context reset or release |
| `foreign_imports` | Imports from processes without the frontend |
| `creator_released_backing` | Shared backing whose creator released every reference |
| `host_numa_backing` | Creator-owned HOST_NUMA backing with CPU aliases |
| `legacy_ipc` | Legacy IPC handles opened by another process |
| `malloc_peer_access` | Peer access grants on converted mallocs, including rollback of a failed grant |
| `multicast_restore` | Multicast bindings, including nonzero offsets, through a native checkpoint |
| `multicast_bind_ordering` | Multicast bind and unbind ordering |
| `multicast_sharing` | A multicast object shared by processes that each bind one GPU |
| `peer_carriers` | Unexported allocations that another GPU can access |
