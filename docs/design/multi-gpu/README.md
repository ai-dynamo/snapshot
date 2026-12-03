<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
SPDX-License-Identifier: Apache-2.0
-->

# Multi-GPU support: checkpoint and restore of shared CUDA memory

<!-- toc -->
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Overview](#overview)
  - [Workload contract](#workload-contract)
  - [Limitations](#limitations)
- [Background](#background)
  - [Unicast mappings](#unicast-mappings)
  - [Multicast mappings](#multicast-mappings)
  - [Preserving CUDA graphs](#preserving-cuda-graphs)
- [Design](#design)
  - [Components](#components)
  - [Interposing VMM sharing](#interposing-vmm-sharing)
    - [Fabric handles](#fabric-handles)
    - [Creator and checkpoint holder](#creator-and-checkpoint-holder)
    - [Multicast tracking](#multicast-tracking)
  - [Adapting legacy allocation and IPC APIs](#adapting-legacy-allocation-and-ipc-apis)
    - [Why allocation must be intercepted before export](#why-allocation-must-be-intercepted-before-export)
    - [IPC and mapping lifetime](#ipc-and-mapping-lifetime)
    - [Peer access and isolation](#peer-access-and-isolation)
    - [Planned deprecation](#planned-deprecation)
  - [Host carriers](#host-carriers)
    - [What is saved](#what-is-saved)
    - [Copying and lifetime](#copying-and-lifetime)
    - [HOST_NUMA allocations](#host_numa-allocations)
  - [Capture](#capture)
  - [Restore](#restore)
  - [Groups of Pods](#groups-of-pods)
  - [Sharing behavior across checkpoint and restore](#sharing-behavior-across-checkpoint-and-restore)
    - [POSIX file descriptor sharing](#posix-file-descriptor-sharing)
    - [FABRIC handle sharing](#fabric-handle-sharing)
    - [Legacy memory IPC sharing](#legacy-memory-ipc-sharing)
    - [Multicast object sharing](#multicast-object-sharing)
    - [Sharing limits](#sharing-limits)
  - [API](#api)
    - [Kubernetes opt-in](#kubernetes-opt-in)
    - [Source Pod shaping](#source-pod-shaping)
    - [Launcher CLI](#launcher-cli)
    - [Coordinator CLI](#coordinator-cli)
    - [Capture requirements](#capture-requirements)
  - [Configuration](#configuration)
  - [Failure behavior](#failure-behavior)
  - [Checkpoint files and compatibility](#checkpoint-files-and-compatibility)
  - [Performance and Scalability](#performance-and-scalability)
    - [Allocation granularity](#allocation-granularity)
    - [Host memory and transfer cost](#host-memory-and-transfer-cost)
  - [Security](#security)
  - [Dependencies](#dependencies)
  - [Monitoring](#monitoring)
- [Alternatives](#alternatives)
- [Appendix](#appendix)
  - [Interception and loader contract](#interception-and-loader-contract)
    - [Keeping backend symbols local](#keeping-backend-symbols-local)
    - [Intercepting symbol lookups](#intercepting-symbol-lookups)
    - [Preserving CUDA's API selection](#preserving-cudas-api-selection)
    - [Loading and compatibility requirements](#loading-and-compatibility-requirements)
    - [Intercepted API reference](#intercepted-api-reference)
  - [Handle and state formats](#handle-and-state-formats)
    - [Decoded state example](#decoded-state-example)
  - [Further reading](#further-reading)
<!-- /toc -->

This page is for contributors. It describes CuInterpose, the component behind Snapshot's multi-GPU support.
To run a multi-GPU workload, see [Using Snapshot](../../using-snapshot/README.md) instead.

CuInterpose enables Snapshot to checkpoint CUDA memory shared by processes in one container and restore those processes together on a compatible node.
It preserves each process's application pointers, the memory contents, and the sharing relationships between processes, so existing CUDA graphs can replay after restore without recapture.
Applications retain their supported CUDA allocation and sharing APIs.

## Motivation

GPU workloads often share memory between processes, for example when inference workers exchange data across GPUs.
A correct checkpoint must preserve both the data and the relationships between the processes using it.
Restoring a separate copy for each process would break subsequent communication through shared memory.

Inference workloads also use CUDA graphs to reduce CPU overhead when submitting recurring GPU operations.
Those graphs refer to memory at specific addresses, so a restore must preserve those addresses as well as the data.
Requiring graph recapture would add work before the restored application could resume serving.

Native CUDA checkpointing has compatibility limits for some shared-memory resources and legacy memory IPC.
CuInterpose addresses those limits while preserving the application's existing allocation and sharing interfaces.

### Goals

- Preserve allocation identity, contents, virtual addresses, access permissions, and supported unicast and multicast relationships.
- Preserve existing CUDA graphs so they can replay after restore without graph recapture or changes to the pointers recorded in their nodes.
- Avoid saving duplicate copies of memory shared by several processes.
- Detect unsupported sharing configurations before capture and verify restoration before allowing the application to resume.
- Define how callers enable the feature, synchronize capture and restore, manage resource lifetimes, and meet compatibility requirements.

### Non-Goals

- Sharing between nodes outside a [group of Pods](#groups-of-pods) that captures and restores together.
  Cross-node restore moves the captured group together to a compatible destination.
- Replacing native CUDA checkpointing, CRIU, or Snapshot's storage interfaces.
- Automatically draining GPU work, changing the participant group during capture, or retrying and rolling back a failed lifecycle operation.
- General support for every CUDA allocation or IPC API.
- Providing isolation between mutually untrusted sharing participants.

## Overview

CuInterpose is enabled when the source workload starts.
It records supported memory allocations and sharing operations while the application runs, then coordinates their preservation across the participating processes.
On restore, it reestablishes shared memory at the original addresses before the application resumes.

Snapshot continues to use native CUDA checkpointing for GPU state and CRIU for process memory and other process state.
CuInterpose supplies the tracking and reconstruction needed for shared memory to work with those existing mechanisms.

### Workload contract

Checkpoint preparation removes mappings that application kernels may use.
The application must first finish outstanding CUDA calls and GPU work, stop CPU writes to shared host allocations, and prevent new work from starting.
It must remain paused through preparation, capture, and restore.
Snapshot calls `cuCheckpointProcessLock` after the shim finishes preparation and `cuCheckpointProcessUnlock` before the shim reconstructs shared memory.
The application may resume only after reconstruction has been verified.

Every process participating in the supported sharing relationships must enable CuInterpose and remain in the same fixed checkpoint group.
Applications remain responsible for synchronization and resource lifetime throughout that group's execution.

CuInterpose is available as an opt-in Beta within this workload contract.

### Limitations

CuInterpose supports memory sharing through CUDA legacy memory IPC and VMM APIs between processes in one container on a single node.
Memory shared across nodes through [Multi-Node NVLink (MNNVL)](https://docs.nvidia.com/multi-node-nvlink-systems/mnnvl-user-guide/overview.html) is captured and restored when the Pods that share it are captured and restored together, as a [group of Pods](#groups-of-pods).

The main operational constraints are:

| Risk or constraint | Contract |
| --- | --- |
| Incomplete participant group | All required sharing processes must be captured and restored together. |
| Fork and exec | Children forked before the parent's `cuInit` may initialize CUDA independently. Children forked after initialization must `exec` or exit before using CUDA or being checkpointed. Forking during initialization is unsupported. |
| Failure during preparation or reconstruction | The attempt is unusable. Terminate the affected workload rather than retrying a lost reply or resuming partial state. |
| Memory overhead | Preserving shared data requires additional host memory, and adapting allocations can increase GPU memory use. See [Performance and Scalability](#performance-and-scalability). |
| Artifact mismatch | Restore requires matching CuInterpose libraries. See [Checkpoint files and compatibility](#checkpoint-files-and-compatibility). |
| Virtual shareable FD | The FD from `cuMemExportToShareableHandle` is a socket that carries an allocation reference. Pass it, duplicate it, and close it as usual, but do not read from it or shut it down. A read removes the reference, and later imports of that FD fail. A `shutdown` of both directions makes the shim treat the FD as closed. See [Interposing VMM sharing](#interposing-vmm-sharing). |
| Creator lifetime | Imports of a virtual shareable FD need the process that created the allocation. Unlike a CUDA export FD, it does not keep the memory importable after that process exits. |
| Checkpoint during a hand-off | If the creator released its allocation before checkpoint, its open virtual shareable FDs cannot be imported after restore. The shim then writes `cuinterpose: checkpoint dropped` and the number of exports to the application's stderr. |
| FABRIC creator | A checkpoint needs the process that created each FABRIC allocation or multicast object, in a Pod of the group and still holding it. Only the creator saves and restores the memory. Inspection refuses an import whose creator has exited, or has released the allocation and its mappings, before anything changes. |
| FABRIC importer outside the group | Every process that imports a group's FABRIC memory or multicast object must be in the group. The coordinator does not detect an importer outside it. After a restore that importer keeps the old memory, the restored creator uses new memory, and neither sees an error. |
| FABRIC handle from before the checkpoint | Only a restored process can import it and get the restored memory. A process that starts after the restore, or runs outside the group, needs a handle that the creator exported after the restore. With the old handle its import fails, or attaches to the old memory while a process on another node, outside the group, still holds it. |

[Sharing behavior across checkpoint and restore](#sharing-behavior-across-checkpoint-and-restore) lists the behavior of each sharing mechanism in full.

## Background

Restoring shared memory requires recovering its contents at the addresses each process already uses.
CUDA virtual memory management (VMM) separates memory allocations from address reservations, allowing CuInterpose to recreate the memory while preserving application pointers.

`cuMemCreate` allocates GPU or host memory and returns a `CUmemGenericAllocationHandle`.
This memory is the allocation's *backing*.
`cuMemAddressReserve` reserves a virtual address range, and `cuMemMap` connects that range to some or all of the backing.
`cuMemSetAccess` sets which devices may access the mapping.

An application pointer (`CUdeviceptr`) identifies a virtual address, while the allocation handle identifies the underlying resource.
Several mappings can refer to the same allocation, and a process can call `cuMemRelease` while a mapping continues to retain the allocation.
CuInterpose tracks these relationships separately so that restoring a pointer also restores the memory it refers to.

### Unicast mappings

A unicast mapping refers to one backing allocation.
When processes share that allocation, writes through one process's mapping must remain visible through the others.
The processes can map the same backing at different addresses:

```mermaid
flowchart LR
    A["Process A mapping"] --> S["One backing allocation"]
    B["Process B mapping"] --> S
```

For example, A may map an allocation at `0x700000000000` and B at `0x710000000000`.
Restore must preserve both addresses and reconnect them to one recreated allocation.

The following sketch shows how the two processes obtain handles to the same backing.
Here `memory_props` is a `CUmemAllocationProp` for pinned, POSIX-exportable device memory, and `bytes` satisfies the allocation's granularity requirement.
The processes have reserved their respective addresses with `cuMemAddressReserve`.
The application helpers `send_fd` and `receive_fd` transfer a file descriptor through a Unix socket using `SCM_RIGHTS`.
The sketch omits context setup, access permissions, error handling, and cleanup.

```cpp
// Process A: create, map, and export the allocation.
CUmemGenericAllocationHandle allocation;
cuMemCreate(&allocation, bytes, &memory_props, 0);
cuMemMap(address_a, bytes, 0, allocation, 0);
int exported_fd;
cuMemExportToShareableHandle(
    &exported_fd, allocation, CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR, 0);
send_fd(exported_fd);

// Process B: receive the descriptor, import the allocation, and map it.
int received_fd = receive_fd();
CUmemGenericAllocationHandle imported;
cuMemImportFromShareableHandle(
    &imported, reinterpret_cast<void *>(static_cast<intptr_t>(received_fd)),
    CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR);
cuMemMap(address_b, bytes, 0, imported, 0);
```

Both `allocation` and `imported` are process-local `CUmemGenericAllocationHandle` values that refer to the same backing.
The exported and received file descriptors are `int` values used to share that allocation between processes.

### Multicast mappings

Multicast lets a GPU operation access corresponding memory ranges across a team of devices.
Handles for member allocations and multicast objects share the C type `CUmemGenericAllocationHandle`, but identify different resources.
`cuMemCreate` returns a handle to memory backing, while `cuMulticastCreate` returns a handle to the object that groups the devices and binds their memory ranges.

A multicast store writes to the corresponding locations in all bound members.
A multicast load-reduce reads those locations and combines their values.
These addresses require the appropriate multicast instructions, rather than ordinary loads and stores.
See the [PTX multimem instructions](https://docs.nvidia.com/cuda/parallel-thread-execution/#data-movement-and-conversion-instructions-multimem-ld-reduce-multimem-st-multimem-red).

```mermaid
flowchart TB
    UA["Unicast mapping on GPU A"] --> A["Member backing on GPU A"]
    M["Multicast mapping"] --> O["Multicast object"]
    UB["Unicast mapping on GPU B"] --> B["Member backing on GPU B"]
    O -->|binds a range| A
    O -->|binds a range| B
```

Reconstructing multicast therefore requires more than importing a single allocation.
The object, its imports, device attachments, bindings, mappings, and permissions must be recreated in dependency order.

The [CUDA multicast API](https://docs.nvidia.com/cuda/cuda-driver-api/cuda_driver_api/group__CUDA__MULTICAST.html) describes creation, device attachment, binding, and mapping of these objects.

A small setup example makes the distinction concrete: one process uses two compatible GPUs, each contributing an equal-sized memory region at multicast offset zero.
Here `group_props` is a `CUmulticastObjectProp` with `numDevices = 2`, `size = bytes`, and POSIX export enabled.
`memory_props` is a `CUmemAllocationProp` for pinned, POSIX-exportable device memory, and `bytes` satisfies both VMM and multicast granularity requirements.
The sketch assumes initialized CUDA contexts and omits error handling and cleanup.

```cpp
CUmemGenericAllocationHandle group, member[2];
cuCtxSetCurrent(contexts[0]);
cuMulticastCreate(&group, &group_props);

for (int i = 0; i < 2; ++i)
    cuMulticastAddDevice(group, devices[i]);

for (int i = 0; i < 2; ++i) {
    cuCtxSetCurrent(contexts[i]);
    memory_props.location.id = devices[i];
    cuMemCreate(&member[i], bytes, &memory_props, 0);
    cuMulticastBindMem(group, 0, member[i], 0, bytes, 0);
}
```

A subsequent `cuMemMap` uses `member[i]` for a unicast view of that GPU's memory or `group` for a multicast view of the bound regions.
CuInterpose tracks the member handles and their contents separately from the group handle and its bindings.

### Preserving CUDA graphs

CUDA graphs are crucial for performance in inference workloads, and it is important to preserve the captured CUDA graphs, as recapturing them is costly.
Graphs retain the virtual memory addresses (specific to a particular CUDA context) referenced in kernels, so it is important to replay the existing graphs after restore without recapturing them or updating their memory references.
See NVIDIA's [CUDA graph memory constraints](https://docs.nvidia.com/dl-cuda-graph/latest/cuda-graph-basics/constraints.html).

Fortunately, the VMM API separates virtual-address reservations from physical backing, which lets CuInterpose remove shared resources without discarding their application address ranges.
During checkpoint preparation, it uses `cuMemUnmap` and `cuMemRelease` to remove mappings and release backing references, while retaining the address reservations.
During reconstruction, it uses `cuMemMap` and `cuMemSetAccess` to restore backing and permissions at the original addresses.
The same address requirement applies to multicast mappings.
These operations rely on the [VMM reservation and mapping model](https://docs.nvidia.com/cuda/cuda-programming-guide/04-special-topics/virtual-memory-management.html).

cuCheckpoint remains responsible for graph objects (`CUgraph`) and executable graph state (`CUgraphExec`).
CuInterpose reconstructs the shared memory those graphs reference before the application can replay them.

## Design

### Components

Shared memory spans several processes, but its CUDA handles and mappings belong to individual processes.
CuInterpose therefore loads a shim library in each CUDA process and uses a coordinator to order checkpoint and restore across the group.

The shim has a C frontend that intercepts selected CUDA calls and a Rust core that tracks and reconstructs resources.
The coordinator sends requests to those cores, which execute CUDA calls and memory copies inside their own processes.

```mermaid
flowchart TB
    Agent["Snapshot agent"] -->|"launches"| Coord["Coordinator"]
    subgraph Container["Checkpointed container"]
        Coord
        subgraph A["CUDA process A"]
            App["Application"] --> Front["C frontend"]
            Front --> Core["Rust core"]
        end
        Peer["Shim in CUDA process B"]
        Coord -->|"control requests"| Core
        Coord -->|"control requests"| Peer
        Core <-->|"peer FD exchange"| Peer
    end
```

`libcuinterpose.so` intercepts CUDA calls and resolves the real driver functions.
`libcuinterpose_core.so` owns tracking state, driver resources, and host carriers.
Each core listens on its control socket, `/tmp/cuinterpose-<namespace-pid>.sock`, for both coordinator commands and peer requests for export descriptors.
`CUINTERPOSE_SOCKET_DIR` replaces `/tmp` when it is set, as [Configuration](#configuration) describes.

The Snapshot agent discovers participants and launches a coordinator in the target container's namespaces for each inspection, preparation, or reconstruction operation.
The agent also orders native CUDA operations and CRIU, then signals that the application may resume after restore.
The coordinator exits when its requested operation finishes.

### Interposing VMM sharing

To share VMM memory through a POSIX file descriptor, an application calls `cuMemExportToShareableHandle` to obtain a file descriptor and passes it to another process.
That process calls `cuMemImportFromShareableHandle` to obtain a local allocation handle, then maps the same backing with `cuMemMap`.

Recreating the backing produces new driver handles, while the application still holds the values captured in its process memory.
CuInterpose therefore gives the application a virtual allocation handle (`CUmemGenericAllocationHandle`) and translates it to the current driver handle.
It also tracks which processes share the backing so they can reconnect to one recreated allocation.

On export, the shim retains the real CUDA file descriptor and returns one end of a Unix socket pair whose queued packet holds a stable allocation reference.
This *virtual shareable FD* passes through the application's existing IPC mechanism.
When the receiving application calls `cuMemImportFromShareableHandle`, its shim peeks the reference without consuming it and requests the real CUDA descriptor from the creator's control socket.
The shim keeps the other end of the pair, which reports a hangup once the application has closed every copy of the virtual shareable FD.
Its peer thread watches these ends, so a released export ends as soon as the last copy closes.
Like a CUDA export FD, an open virtual shareable FD keeps the backing importable after the creator releases its own handles and mappings, while the creator process runs.
The virtual shareable FD is close-on-exec, and `fstat` reports it as a socket.
A `shutdown` of both directions of the FD reports the same hangup as the last close, so the shim then treats the FD as closed.

```mermaid
sequenceDiagram
    participant A as Application A
    participant SA as Shim A
    participant B as Application B
    participant SB as Shim B
    A->>SA: Export allocation
    Note over SA: Cache real CUDA export FD
    SA-->>A: Virtual shareable FD
    A->>B: Pass FD through application IPC
    B->>SB: Import allocation
    SB->>SA: Request allocation by stable identity
    SA-->>SB: Real CUDA FD via SCM_RIGHTS
    Note over SB: Import backing through CUDA
    SB-->>B: Virtual allocation handle
```

The shim gives each tracked allocation a random 128-bit ID and pairs it with the creator's PID in the container's PID namespace.
This allocation reference remains stable across checkpoint and restore.
A [legacy IPC handle](#ipc-and-mapping-lifetime) carries the same reference.
Like CUDA, `cuMemExportToShareableHandle` refuses an imported allocation or multicast object, with `CUDA_ERROR_INVALID_VALUE`.
`cuIpcGetMemHandle` refuses a pointer that `cuIpcOpenMemHandle` returned, with the same error.
The [appendix](#handle-and-state-formats) specifies the handle encodings.

A reply to a unicast export request includes the full backing size and the CUDA location where the creator allocated it.
The importer queries `cuMemGetAllocationPropertiesFromHandle` and records its own handles and mappings.

Tracked sharing uses `CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR` or [`CU_MEM_HANDLE_TYPE_FABRIC`](#fabric-handles), one handle type per allocation, with pinned DEVICE or HOST_NUMA backing for unicast allocations.
Multicast objects must also enable exactly one of these exports.
Imports from processes without CuInterpose must be released, together with their mappings, before checkpoint because the shim cannot reconstruct those external sharing relationships.
The shim does not track a multicast object that a process imported that way.
`cuMulticastAddDevice`, the bind calls, and `cuMulticastUnbind` return `CUDA_ERROR_NOT_SUPPORTED` for its handle.

#### Fabric handles

A POSIX import gets the real file descriptor from the creator process's [control socket](#components), a Unix socket in the creator's container, as [Interposing VMM sharing](#interposing-vmm-sharing) describes.
A process on another node imports memory through a FABRIC handle, and it has no such socket to reach.
FABRIC handles therefore stay real at runtime: an export returns the driver's handle, and an import passes the application's handle to the driver.
A pseudo-handle would fill the same 64 opaque bytes, so turning it into the creator's current handle would need a lookup at every import, for the workload's whole life.
Across nodes, only the agent or the coordination session could answer that lookup, and CuInterpose does not depend on either at runtime.
Real handles keep runtime imports in the driver, and restore translates old handles through the table of replacements described below.

The shim records every FABRIC handle that a process exports or imports, and the handle joins each importer to its creator.
It asks the driver for a handle at the first export of an allocation or multicast object, and returns that recorded handle for every later export.
This relies on CUDA returning the same handle for every export of one object.
A handle does not name the process that created its memory.
The importer therefore records the import under creator PID 0, which is never a process, and an allocation ID derived from the handle.
It cannot observe the allocation's size or a multicast object's properties, so it records size 0 and empty multicast properties.

A FABRIC handle does not say whether it names memory or a multicast object, so an import starts with its kind unknown.
Calls that accept either kind go to the driver with the real handle or address: `cuMemMap`, `cuMemUnmap`, `cuMemSetAccess`, `cuMemRelease`, `cuMemRetainAllocationHandle`, and `cuMemGetAllocationPropertiesFromHandle`.
The mappings that they record do not depend on the kind.
The first call that only one kind accepts classifies the import, once the driver accepts that call.
The object of `cuMulticastAddDevice`, `cuMulticastBindMem`, `cuMulticastBindAddr`, or `cuMulticastUnbind` becomes a multicast object, and the member of a binding, by handle or by address, becomes memory.
A refused call leaves the import unknown.
The creator always knows the kind, so its export record names it.
An import of unknown kind appears in its process's records only as an import record without a kind.
`BEGIN_CHECKPOINT` gives each import of unknown kind the kind of [its creator](#creator-and-checkpoint-holder), and the process refuses to enter checkpoint mode while any import is still unknown.

During restore, each creator exports a new handle for its recreated backing or multicast object and returns the old and new handles to the coordinator.
Each importer then imports the new handle that replaces the one it recorded, wherever the creator runs.
Every process of the group receives the table of replacements, whether or not it imports any of the handles.
Each process keeps every replacement that it receives or exports, and maps a handle replaced in several restores to its newest replacement.
The table gains one entry for each replaced handle at every restore, and the shim never removes an entry.
An import translates its handle through that table first.
A restored process can therefore import a handle from before the checkpoint, whether or not it held that import at the checkpoint, and it gets the restored memory.
Only the processes that went through the restore hold the table.
A process that starts after the restore, or runs outside the group, passes a handle from before the checkpoint to the driver unchanged.
It needs a handle that a creator exported after the restore, which is the new handle, with other bytes than the handle before the checkpoint.
Restoring a FABRIC import needs a newer CUDA user-mode driver, listed in [FABRIC Memory Sharing](../../get-started/prerequisites.md#fabric-memory-sharing).

#### Creator and checkpoint holder

Several processes may retain the same allocation, but saving its contents in every process would duplicate the checkpoint data.
The coordinator therefore selects one *holder*, a process with a handle or mapping, to save and recreate the backing.
The *creator* is the process that originally allocated it.
The two handle types differ in which process can be the holder, and in how a new import reaches the backing.

For POSIX sharing, any process that retains the allocation can be the holder.
Existing imports can remain valid after the creator releases its own handles and mappings, so another holder may need to preserve the allocation.
The coordinator prefers the creator if it still has a handle or mapping.
Otherwise it selects the holder with the **lowest namespace PID** among processes that still retain the allocation.
Each recorded holder must have a local handle or mapping, and the creator process must still belong to the group.
A new POSIX import contacts the creator's control socket for the real file descriptor.
The creator serves it from its cached export while it retains a handle or mapping, or while a virtual shareable FD for the allocation is still open.
Checkpoint drops cached exports, so a virtual shareable FD cannot be imported after restore unless the creator still holds the allocation.

For FABRIC sharing, the holder is always the creator.
Its importers do not know the allocation's size, so no other process can save it, and the coordinator refuses a FABRIC import whose creator no longer holds the allocation.
A new FABRIC import does not contact the creator.
The importer passes the handle to CUDA, after it translates a handle from before a restore to [its replacement](#fabric-handles).

The coordinator validates the records of a group of Pods as one topology, and a single Pod is a group of one.
Each Pod names its processes by PID in its own namespace, so the coordinator names a process of the group by its Pod's rank together with that PID.
It resolves each [FABRIC import](#fabric-handles) to the process that exported the same handle, in any Pod, and takes the allocation size, location, and multicast properties from that creator.
A multicast team can therefore have devices in several Pods.
POSIX sharing cannot cross Pods, because a POSIX import names its creator by PID in the importer's own namespace.
The coordinator refuses a FABRIC import whose creator is not in the group, no longer holds the allocation, or exported another kind.
It validates only the records of the group's processes, so it does not detect a process outside the group that imported the group's FABRIC memory, as [FABRIC handle sharing](#fabric-handle-sharing) describes.
An import of unknown kind takes its creator's kind, so preparation inspects before `BEGIN_CHECKPOINT`, which carries those kinds to each process.
A coordinator started without a session runs its Pod alone, as a group of one, so FABRIC sharing between the processes of its one container checkpoints and restores, and a Pod that imports FABRIC memory from another Pod is refused at inspection, before anything changes.

#### Multicast tracking

A restored multicast mapping must still access the corresponding memory range on every device in its team.
This requires preserving both the member allocations' contents and the bindings that associate them with the multicast object.

CuInterpose preserves tracked member allocations through the same allocation records and host carriers used for unicast.
It additionally records the multicast object's creation properties, device membership, bindings, and virtual mappings so it can reconstruct those relationships around the restored memory.

`cuMulticastBindMem` identifies the member memory by an allocation handle, so the shim records the allocation reference and offset within it.
`cuMulticastBindAddr` identifies memory by an address, so the shim records that address and its tracked allocation when one exists.
If the address refers to memory outside this tracking model, native CUDA checkpointing remains responsible for preserving the memory.

During capture, the shim removes multicast mappings with `cuMemUnmap` and bindings with `cuMulticastUnbind`, then releases the object handle with `cuMemRelease`.
It retains the records needed to rebuild the object after its member allocations have been restored.

During restore, the creator recreates the object with `cuMulticastCreate`, and peers import it through `cuMemImportFromShareableHandle`.
CUDA requires every device to be attached with `cuMulticastAddDevice` before binding or mapping the multicast object.
The shim follows that ordering when restoring bindings with `cuMulticastBindMem` or `cuMulticastBindAddr`.
Each shim restores its virtual mappings and permissions with `cuMemMap` and `cuMemSetAccess`.

The example below starts after both member allocations have been recreated:

```mermaid
sequenceDiagram
    participant C as Coordinator
    participant A as Shim A / GPU A
    participant B as Shim B / GPU B
    C->>A: Recreate object with cuMulticastCreate
    A-->>C: Object and export FD ready
    C->>B: Import with cuMemImportFromShareableHandle
    B->>A: Request object FD
    A-->>B: Real CUDA FD
    B-->>C: Local object handle ready
    par Attach devices
        C->>A: cuMulticastAddDevice(GPU A)
        A-->>C: Attached
    and
        C->>B: cuMulticastAddDevice(GPU B)
        B-->>C: Attached
    end
    Note over C,B: All devices attached before binding
    par Restore bindings and mappings
        C->>A: Bind member A, restore mapping and access
        A-->>C: Ready
    and
        C->>B: Bind member B, restore mapping and access
        B-->>C: Ready
    end
```

CuInterpose adds these checkpoint requirements to CUDA's multicast model:

- Device attachment with `cuMulticastAddDevice` and memory binding must occur **in the same process**.
- The **original creator must retain the tracked multicast object and remain in the checkpoint group** to recreate it.
- At capture, **every declared device must be attached and have a recorded binding**.

### Adapting legacy allocation and IPC APIs

Applications also share memory through the legacy `cuMemAlloc_v2` and `cuIpc*MemHandle` interfaces.
These allocations need to work with checkpointing without requiring the application to adopt VMM itself.

CUDA CustomStorage allows native checkpointing to hand memory to an external storage implementation.
In the cross-GPU legacy-IPC case that motivated this design, CustomStorage tried to export the allocation using the importing GPU rather than the GPU that owned it.
The ownership mismatch caused the export to fail.

CuInterpose works around this failure by implementing the legacy allocation and IPC calls with tracked VMM backing and the peer exchange described above.
Applications keep their existing interfaces, while the shim can save and reconstruct the shared memory.
The VMM backing stays hidden from the application.
Like `cudaMalloc` memory, a converted allocation or its IPC import cannot be retained with `cuMemRetainAllocationHandle`, and only the converted allocation reports `CU_POINTER_ATTRIBUTE_IS_LEGACY_CUDA_IPC_CAPABLE`.
Otherwise libraries that probe pointers, such as NCCL buffer registration, take VMM export paths that native `cudaMalloc` never reaches.
The adapter is temporary, pending the driver fix described under [Planned deprecation](#planned-deprecation).

#### Why allocation must be intercepted before export

By the time an application calls `cuIpcGetMemHandle`, its allocation's address may already be stored in application objects or captured CUDA graphs.
Replacing that allocation at export time could invalidate those references.

The shim therefore creates POSIX-capable VMM backing at the initial synchronous malloc call.
It reserves and maps an address, rounds the backing size to CUDA's required granularity, and records the requested size separately.
The application continues to use the returned pointer.

The allocation sequence shows how one application call becomes VMM operations inside the shim:

```mermaid
sequenceDiagram
    participant A as Application
    participant S as Process shim
    participant D as CUDA Driver
    A->>S: cuMemAlloc_v2(requested size)
    Note over S: Determine granularity and rounded backing size
    S->>D: cuMemCreate(rounded size, POSIX exportable)
    D-->>S: Allocation handle
    S->>D: cuMemAddressReserve, cuMemMap, cuMemSetAccess
    D-->>S: Accessible virtual address range
    Note over S: Record identity, requested size, and backing extent
    S-->>A: Application pointer
```

The shim cannot know at allocation time whether the application will later export the pointer, so it converts every supported synchronous malloc call.
The current implementation leaves allocations that are never shared and never accessed by another GPU to native CUDA checkpointing.

#### IPC and mapping lifetime

The application expects to exchange a `CUipcMemHandle`, CUDA's fixed 64-byte IPC value.
The shim preserves that interface by placing an allocation reference in the value returned by `cuIpcGetMemHandle`.
On `cuIpcOpenMemHandle`, the importing shim uses that reference to obtain a real FD and map the backing.

The following sequence shows a successful export and first import.
The applications exchange the opaque IPC value, while only the shims exchange the real CUDA file descriptor:

```mermaid
sequenceDiagram
    participant A as Application A
    participant SA as Shim A
    participant B as Application B
    participant SB as Shim B
    A->>SA: cuIpcGetMemHandle(pointer)
    Note over SA: Export VMM backing and cache its real CUDA FD
    SA-->>A: Virtual 64-byte IPC handle
    A->>B: Send handle through application IPC
    B->>SB: cuIpcOpenMemHandle(handle)
    SB->>SA: Request backing by allocation reference
    SA-->>SB: Real CUDA FD via SCM_RIGHTS
    Note over SB: Import VMM backing, map it, and set access
    SB-->>B: Pointer to the same backing
```

Opening the same allocation again in the CUDA context (`CUcontext`) that owns the import returns the same address and increments its open count.
Calling `cuIpcCloseMemHandle` removes the imported mapping only when that count reaches zero.
An allocation created by `cuMemAlloc_v2` instead uses `cuMemFree_v2`, which calls `cuCtxSynchronize` on its owning context before removing the mapping.
If synchronization fails, the mapping is preserved.
The adapter rejects attempts to free an imported IPC pointer through `cuMemFree_v2`.

Destroying a context with `cuCtxDestroy` also removes the converted malloc and IPC mappings it owns.
The same applies when `cuDevicePrimaryCtxReset` resets a primary context or `cuDevicePrimaryCtxRelease` releases its final reference.
The shim preserves those mappings if context teardown fails or the primary context still has references.

This adapter supports synchronous device allocation and memory IPC.
It does not cover event IPC, memory-pool IPC, or managed, async, and pitched allocation families.
It also rejects native memory-IPC handles produced outside the shim.

#### Peer access and isolation

Applications use `cuCtxEnablePeerAccess` to let the current GPU access memory owned by a peer context.
Because the adapter implements malloc and IPC with VMM, it must apply those permissions to the VMM mappings through `cuMemSetAccess`.
Each mapping initially permits access from its allocating or importing GPU.
After peer access is enabled successfully, the shim also grants the current GPU access to existing and future converted mappings owned by the peer context.

Disabling peer access with `cuCtxDisablePeerAccess` stops the shim from granting the current GPU access to future mappings owned by that context.
Existing mappings keep the device permissions already granted.
This design assumes cooperating processes, typically one process per GPU.
VMM permissions apply to devices, so separate CUDA contexts and disabling peer access do not provide strict access isolation for converted mappings.

#### Planned deprecation

Once the driver fix for legacy IPC with CustomStorage is available, the intent is to deprecate this adapter and let the driver handle the legacy allocation and memory-IPC calls natively.
Before retiring the adapter, we must validate native cross-GPU IPC checkpoint and restore on the supported driver versions, including replay of CUDA graphs captured before checkpoint.

### Host carriers

The shared allocation's data must survive the removal of its CUDA backing during checkpoint preparation.
The selected holder therefore copies it into a *host carrier*, an anonymous host-memory region owned by that process.

CRIU captures the carrier as process memory alongside the shim's allocation and mapping records.
On restore, the shim uses those records to recreate the CUDA allocation and copies the carrier's bytes back into it.
This lets CuInterpose preserve shared data through Snapshot's existing process-memory capture.

#### What is saved

A holder may map only part of an allocation, while other processes use the remaining regions.
It therefore saves the full backing of each assigned allocation so the checkpoint includes every process's data.
Each shared allocation is saved once.

For `cuMemCreate`, [`CUmemAllocationProp.requestedHandleTypes`](https://docs.nvidia.com/cuda/cuda-driver-api/cuda_driver_api/structCUmemAllocationProp__v1.html) controls exportability.
Setting it to `0` creates a nonexportable allocation, while `CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR` enables POSIX file descriptor export.

The shim marks an allocation as shared after a successful tracked export, import, or binding into a tracked multicast object.
It keeps that classification after export descriptors are closed or `cuMulticastUnbind` removes bindings.

Native CUDA checkpointing can also fail to restore an allocation that another GPU in the same process maps, even if the allocation was never exported.
The shim therefore also uses a host carrier once a successful access update grants a GPU other than the allocation's home GPU access.
The home GPU is the backing's GPU for device memory, or the GPU that created host NUMA memory.
This selection is kept after the access is revoked.

If the selected holder retains only a mapping, it calls `cuMemRetainAllocationHandle` to obtain a temporary allocation handle for the transfer.

| Allocation state | Current preservation path |
| --- | --- |
| Nonexportable `cuMemCreate` allocation whose properties a carrier cannot reconstruct | Left to native CUDA checkpointing |
| Tracked `cuMemCreate` or adapted `cuMemAlloc_v2` allocation never shared or accessed by another GPU | Left to native CUDA checkpointing, with mappings and handles left intact |
| Tracked DEVICE or HOST_NUMA backing that is shared or accessed by another GPU | One full copy in the selected holder's carrier |
| Tracked allocation bound into a multicast object | One copy in a host carrier, with no additional copy for the multicast object |

#### Copying and lifetime

To copy GPU memory, the carrier code groups DEVICE allocations by CUDA context and device.
It maps their backing into temporary consecutive address ranges and copies their contents using one CUDA stream (`CUstream`) per group.
Transfers use `cuMemcpyDtoHAsync_v2` for capture and `cuMemcpyHtoDAsync_v2` for restore.

Asynchronous CUDA copies require pinned host memory, so the shim registers the carrier with `cuMemHostRegister_v2` during transfers.
The CUDA context used for registration stays alive until the copies finish and `cuMemHostUnregister` unregisters the memory.
Between transfers, the carrier is ordinary anonymous memory that CRIU can capture.

If an allocation's recorded CUDA context has been destroyed, the carrier code uses a primary context on the recorded device for DEVICE memory.
After restore, the carrier is released only after the successful load reply has been sent to the coordinator.

#### HOST_NUMA allocations

A HOST_NUMA allocation is created with [`cuMemCreate`](https://docs.nvidia.com/cuda/cuda-driver-api/cuda_driver_api/group__CUDA__VA.html), specifying `CU_MEM_LOCATION_TYPE_HOST_NUMA` and the NUMA node ID in `CUmemAllocationProp.location`.
This selects the host memory's placement, independently of which CPUs run the processes that map it.
The backing is still managed through CUDA VMM, so its contents must be copied into a carrier before it is released.

In this example, process A runs on CPUs on NUMA node 0 and process B runs on CPUs on NUMA node 1.
Both processes map two shared allocations, one on each NUMA node.
Process A is the selected holder for both allocations and saves their contents in its carrier.

```mermaid
flowchart TB
    subgraph Holder["Process A · CPUs on NUMA node 0"]
        A["Application mappings"]
        C["Host carrier<br/>Contents of allocations X and Y"]
    end
    B["Process B · CPUs on NUMA node 1<br/>Application mappings"]
    X["Shared allocation X<br/>Backing on NUMA node 0"]
    Y["Shared allocation Y<br/>Backing on NUMA node 1"]
    R["CRIU process image"]
    A -->|maps| X
    A -->|maps| Y
    B -->|maps| X
    B -->|maps| Y
    X <-->|CPU copy| C
    Y <-->|CPU copy| C
    C <-->|capture / restore| R
```

The application's mappings may cover only part of an allocation or lack CPU access.
For each allocation, the holder uses `cuMemAddressReserve`, `cuMemMap`, and `cuMemSetAccess` to create a temporary CPU-accessible mapping of the full backing for the copy shown above.
The carrier stores the bytes, while the allocation records retain each backing's NUMA node ID.
The shim preserves the creator's node ID during sharing because `cuMemGetAllocationPropertiesFromHandle` reports node zero for imported handles.

During restore, `cuMemCreate` recreates X on node 0 and Y on node 1, then the holder copies their contents back from the carrier.
Both processes reconnect their original mappings to those recreated allocations.

When restoring on another host, these are the recorded numeric node IDs on the destination host.
CuInterpose does not remap NUMA node IDs or compare CPU/GPU locality between hosts.
The destination must support allocations on those IDs, and preserving the original locality requires compatible NUMA topology and process placement.

### Capture

Capture saves the contents of shared and peer-accessed allocations in host carriers and removes their CUDA resources before native CUDA checkpointing runs.
CRIU then captures the processes, including their carriers and tracking records.

The sequence below shows a successful capture.
Process shims share one lifeline to keep the group interactions readable.
The coordinator lifeline represents separate invocations for inspection and preparation, and the agent lifeline includes its namespace helpers.

```mermaid
sequenceDiagram
    participant A as Snapshot agent
    participant C as Coordinator
    participant S as Workload processes / shims
    participant D as CUDA Driver
    participant R as CRIU
    A->>C: Inspect participant group
    C->>S: INSPECT
    S-->>C: Allocation and mapping records
    C-->>A: Group passes preflight
    Note over A,S: Application finishes outstanding work and prevents new work
    A->>C: Prepare participant group
    C->>S: INSPECT
    S-->>C: Records, with FABRIC imports of unknown kind
    C->>S: BEGIN_CHECKPOINT with their creators' kinds, one process at a time
    S-->>C: Frozen resource records
    C->>C: Validate group and select holders
    C->>S: PREPARE_MULTICAST
    S-->>C: Multicast resources removed
    C->>S: SAVE_ALLOCATIONS
    S-->>C: Shared bytes saved in host carriers
    C->>S: PREPARE_UNICAST
    S-->>C: Shared unicast resources removed
    C->>C: Publish cuinterpose.state
    C-->>A: Preparation complete
    A->>D: cuCheckpointProcessLock
    A->>D: cuCheckpointProcessCheckpoint
    D-->>A: Checkpoint complete
    A->>R: Capture process tree
    Note over S,R: CRIU saves shim records and host-carrier bytes
    R-->>A: Process capture complete
```

The agent first discovers the CUDA processes and checks which shim libraries each process has mapped.
It verifies that every required process has loaded the frontend and that the library contents match across the group.
Processes with a mapped core library take part in coordinator operations, and each must expose a healthy control socket.
A missing or unresponsive socket is an error, not a reason to omit that process.

The read-only `INSPECT` operation lets the coordinator validate creators, holders, mapping ranges, and multicast membership without changing process state.
Because resources can still change after inspection, the coordinator validates the records again after each participant has entered checkpoint mode.

`BEGIN_CHECKPOINT` requires an active process with no outstanding driver calls that temporarily released the state lock.
It prevents changes to tracked resources before returning the process's records.
From then until `RESTORE_MULTICAST_BINDINGS` completes, every intercepted CUDA call in the process returns `CUDA_ERROR_NOT_READY`.
No request returns a process from checkpoint mode to the active phase.
`PREPARE_MULTICAST` removes exports, mappings, bindings, and multicast handles.
After the carriers hold the shared bytes, `PREPARE_UNICAST` waits for pending file-descriptor sends to peers to finish.
It then removes shared exports and mappings and releases shared driver handles.

After entering checkpoint mode in each process sequentially, the coordinator sends each mutating phase's request to all participants concurrently.
It waits for every reply before starting the next phase.
Concurrent dispatch allows CUDA multicast calls in different processes to make progress together.
Every participant receives each phase, including participants with no resources to modify in that phase.

The ordering follows the resource dependencies: remove multicast before its member backing, and save bytes before releasing that backing.
The shim must finish preparation before Snapshot locks CUDA because copying memory and removing shared resources require working CUDA calls.

Virtual handles, allocation references, mapping records, and carrier addresses remain in process memory for CRIU to capture.
Allocations that are neither shared nor accessed by another GPU remain in place for native CUDA checkpointing.
If no process has initialized the core, the agent skips coordinator operations but still performs native CUDA capture and library identity checks.

### Restore

Restore first recovers the processes through CRIU and their native CUDA state through CUDA checkpointing.
The restored shims then recreate shared backing and reconnect the original mappings before the application resumes.
Application threads continue waiting while the restored shims handle coordinator requests.

```mermaid
sequenceDiagram
    participant A as Snapshot agent
    participant C as Coordinator
    participant S as Workload processes / shims
    participant D as CUDA Driver
    participant R as CRIU
    A->>A: Verify library identity and prepare mounts
    A->>R: Restore process tree
    Note over S,R: Restore shim records, sockets, and host carriers
    R-->>A: Processes restored, application still waiting
    A->>D: cuCheckpointProcessRestore
    A->>D: cuCheckpointProcessUnlock
    D-->>A: CUDA available for reconstruction
    A->>C: Reconstruct participant group
    C->>S: INSPECT
    S-->>C: Restored resource records
    C->>C: Check saved PID set and validate resource consistency
    C->>S: LOAD_ALLOCATIONS
    S-->>C: Holders recreate backing and copy carrier bytes back
    C->>S: RESTORE_UNICAST
    S-->>C: Other holders reconnect their mappings
    C->>S: Reconstruct multicast in four group phases
    S-->>C: Objects, devices, bindings, and mappings restored
    C->>S: INSPECT
    S-->>C: Reconstructed resource records
    C->>C: Compare with captured records
    C-->>A: Reconstruction verified
    A->>S: Signal restore-complete to the application
```

Before starting CRIU restore, the agent verifies the captured library identities and restores the required library mounts.
Shim socket paths are excluded from rootfs archives because CRIU restores the live socket bindings with the process tree.
CRIU also restores namespace PIDs, shim records, and host carriers.

`LOAD_ALLOCATIONS` recreates backing in the selected holders, copies carrier contents into it, and restores their mappings, permissions, and export FDs.
`RESTORE_UNICAST` reconnects the other holders to that same backing at their original addresses.
For each reconstruction phase, the coordinator sends requests across the group and waits for every participant's reply before advancing.
Creators of FABRIC memory return the new handles that replace their recorded ones in `LOAD_ALLOCATIONS` and `RESTORE_MULTICAST_CREATORS`.
The coordinator keeps a table of old and new handles and sends it with `RESTORE_UNICAST` and `RESTORE_MULTICAST_IMPORTERS`.
The final comparison applies the table to the captured records.

Multicast reconstruction requires four separate group barriers:

| Operation | Dependency satisfied before advancing |
| --- | --- |
| `RESTORE_MULTICAST_CREATORS` | Each creator makes an export FD for its recreated multicast object available to peers. |
| `RESTORE_MULTICAST_IMPORTERS` | Every importer obtains a local object handle. |
| `RESTORE_MULTICAST_DEVICES` | Every participating device is attached to the object before any process binds member memory. |
| `RESTORE_MULTICAST_BINDINGS` | Bindings, original mappings, and access permissions are restored. |

These barriers explain why multicast restore needs more phases than teardown.
During teardown, participants can remove their existing references concurrently in one phase.
During reconstruction, importers must wait for creators to make the new objects available, and memory binding must wait for every device to join.
A process can create one resource and import another, so the coordinator applies these dependencies per resource rather than dividing processes into separate creator and importer groups.

### Groups of Pods

Pods that share FABRIC memory across nodes capture and restore as one group.
Each Pod that uses CuInterpose still runs one coordinator.
It talks to the shim in each of its own Pod's processes over that process's [control socket](#components).
In a group, the agent passes the coordinator a socket to the `cuinterpose` namespace of the attempt's coordination session and the group arguments of the [coordinator CLI](#coordinator-cli).
The coordinator of the lowest rank leads the group. It validates the group's records as [one topology](#creator-and-checkpoint-holder) and keeps the table of old and new FABRIC handles.

Each run of a coordinator has one mode, `inspect`, `prepare`, or `restore`, which its `--inspect`, `--prepare`, or `--restore` argument selects.
Every operation of a mode is one round, and `k` numbers the rounds of a mode from 1:

1. The leader inserts the round's command under `<mode>.<k>.cmd`, which names the step and its arguments.
   A command carries only its step's arguments.
   `BEGIN_CHECKPOINT` carries the creator's kind of each FABRIC import of unknown kind, and `SAVE_ALLOCATIONS` the owners of each process, both keyed by rank and PID.
   `RESTORE_UNICAST` and `RESTORE_MULTICAST_IMPORTERS` carry the old and new FABRIC handles so far.
2. Every coordinator runs the step on its own processes, and each one except the leader inserts its reply under `<mode>.<k>.reply.<rank>`: its Pod's records, or each process's reply.
3. The leader reads every reply, checks each process's reply and carrier bytes against the topology, folds the results into the group state, and removes the round's keys.

The modes run these steps:

| Mode | Steps |
| --- | --- |
| `inspect` | `INSPECT`, then validation |
| `prepare` | `INSPECT` with validation, `BEGIN_CHECKPOINT` with validation, `PREPARE_MULTICAST`, `SAVE_ALLOCATIONS`, `PREPARE_UNICAST` |
| `restore` | `INSPECT` with the saved records, `LOAD_ALLOCATIONS`, `RESTORE_UNICAST`, the four multicast phases, and a final `INSPECT` |

After the last step, the leader inserts `DONE` as the next command, and every coordinator exits.
At prepare, each coordinator writes its own Pod's `cuinterpose.state` when the mode ends.

In `inspect`, the leader inserts `inspect.fabric-peers` after validation and before `DONE`.
Its value is a MessagePack map from each relay rank to `{peers, multicast}`.
`peers` is a sorted array of the other ranks that share FABRIC memory or multicast objects with it.
`multicast` is the sorted subset of `peers` with which it shares a multicast object.
Two ranks share when a process in one imports what a process in the other created, and the creator's kind says whether that is memory or a multicast object.
A rank without peers maps to two empty arrays.
Processes keep running between `inspect` and `prepare`.
After `BEGIN_CHECKPOINT`, the leader therefore computes the relation again.
It fails with `MemberFailed` if a rank gained a peer that `inspect` did not publish, or if two published peers share a multicast object that `inspect` did not publish.

At capture, each agent whose Pod runs a coordinator reads its own rank's entry after the inspection and records it in its artifact's manifest as `podGroup.fabricPeers` and `podGroup.multicastPeers`.
A manifest without `multicastPeers` shared no multicast object.
A missing key, or a value in another form, refuses the capture, which happens only when the coordinator and the agent come from different builds.
At restore admission, a member whose manifest lists peers reads where its restore container's GPUs are in their NVLink fabric.
The agent runs `nvidia-smi --query-gpu` for `fabric.state`, `fabric.status`, `fabric.clusterUuid`, `fabric.cliqueId`, and `fabric.cliques.entries` of every GPU of the node.
`fabric.cliqueId` is the legacy clique ID, which is the ID of the GPU's first unicast pointer clique.
`fabric.cliques.entries` lists the GPU's cliques by type, such as `Unicast Pointer:1 | Multicast Pointer:1`.
An `nvidia-smi` older than v615 does not know that field and refuses the query, and the agent then asks without it, for that query and every later one.
One query serves every restore that asks while it runs, and the agent reuses its result for 30 seconds, but only for GPUs that were ready.
It reads a GPU again when the last query did not list it or found it not ready, since a GPU may still be registering when the agent starts.
A GPU's fabric state can also change later, for example when its fabric degrades.
A restore that reuses a result from before the change passes admission, and fails later if its members cannot share their GPU memory.
The member publishes the result with its peers in its admission, as `fabric: {peers, multicast, gpus: [{uuid, clusterUUID, cliqueID, state, status, cliques: [{type, id}]}]}`.
A GPU whose cliques by type were not reported has no `cliques`.
Before the `admitted` barrier, it checks the set of members that shared FABRIC memory with it, directly or through others, in rank order, so all of them reach the same verdict.
Every GPU of that set must be registered with its fabric, with state `Completed` and status `Success`, and all of those GPUs must report one cluster UUID and one legacy clique ID.
If a GPU of the set is not ready, or two of its GPUs differ in cluster or clique, the attempt ends with `Refused`, before CRIU runs.
Each set is checked on its own, so sets of members that share no memory with each other, directly or through others, may be in different cliques.
The legacy clique ID says nothing of multicast.
So within that set, the GPUs of each subset of members that shared a multicast object, directly or through others, must also have a `Multicast Pointer` clique in common, or the attempt ends with `Refused`.
A GPU that lists no `Multicast Pointer` clique, as in an NVLink partition with no multicast teams, has none in common.
A GPU whose cliques by type were not reported is left out of that comparison.
The GPUs of the subset that did report must still have a `Multicast Pointer` clique in common, and one reported GPU that lists none is enough to refuse, since no clique of the others could change that.
If they do, and the cliques by type of at least one GPU of the subset were not reported, the subset passes on the legacy clique ID alone, and the agent logs that it could not check the multicast cliques.
A member that shared no FABRIC memory publishes no fabric and is not checked.
The check catches placement mistakes, but it does not promise that every later import succeeds.

The attempt's deadline bounds every round.
At restore each coordinator starts only after its own Pod's CRIU and CUDA restores, and the per-process timeouts of a step already bound each coordinator's own work, so the leader waits for replies until the deadline.
A leader that reaches the deadline with replies missing, or a follower without a command by then, does not fail the session.
The session ends with `DeadlineExceeded` at the deadline by its own clock, which can be later than the coordinator's, so the coordinator then gets the key `<mode>.end`, which nobody inserts, until the session ends, and exits with the session's reason.
A session that has not ended 60 seconds past the deadline is an error, which fails it as any other error does.
A coordinator that fails ends the attempt for every member through the session.
The reason follows the commit point: `Refused` in `--inspect`, which runs before the attempt commits, and `MemberFailed` in `--prepare` and `--restore`, which run after it.
Every other coordinator then exits with an error, without failing the session again, and each agent fails its member's capture or restore.
A coordinator's exit status describes its own Pod only: in `--prepare`, a relay that started no `BEGIN_CHECKPOINT` exchange with its own processes exits with 3, whatever the other Pods have begun.
What happens to a member's source after a failed attempt is not decided by that status. A member records its start before preparation, and the group controller ends every member that started, as SNEP-324 describes.

Outside these rounds, the members' agents wait for each other at the session's barriers.
The attempt commits at `admitted`, and a capture passes `net-freeze` after GPU capture and before CRIU dumps.
A restore keeps the direct IPv4 TCP connections between the members' Pod IPs.
Admission refuses the members whose connections it cannot keep, and [admitting the pod group](../../troubleshooting/restores.md#admitting-the-pod-group) lists those refusals, including the ones for `hostNetwork` Pods.
Each member's CRIU restore stops at Snapshot's `post-restore` hook, while its sockets are still in repair mode, until every member passes `sockets-restored`.

The members use the session's barriers instead of [CRIU Coordinator](https://github.com/checkpoint-restore/criu-coordinator), which makes peers wait for each other at CRIU's `network-lock` and `network-unlock` action scripts.
CRIU Coordinator would replace only the `net-freeze` and `sockets-restored` barrier calls, and it would add a second service to deploy and secure, with its own membership configuration.
Snapshot would then have to bridge failures between the two services, for example to stop a member waiting in CRIU when another member fails during GPU capture.
The session already gives the group one membership, one deadline, and one failure reason, which two services would have to agree on.
A restore also relies on CRIU aborting when Snapshot's `post-restore` hook fails, but CRIU continues when a `network-unlock` action script fails.

A Pod alone runs the same steps as the leader of a group of one, without a session.
The agent side, which creates the socket and serves the session for each coordinator, is in `agent/internal/group`.

### Sharing behavior across checkpoint and restore

This section lists what each sharing mechanism does across a checkpoint and a restore.
The mechanisms are a POSIX file descriptor from `cuMemExportToShareableHandle`, a FABRIC handle, and a legacy `cuIpc*` memory handle.
A multicast object follows the mechanism that shares it, and [Multicast object sharing](#multicast-object-sharing) lists the differences.
The last column of each table names the source of a limit: CUDA, CRIU, the kernel, or CuInterpose.
An empty cell means that the row describes no limit.

The tables use these terms:

- A process *holds* an allocation while it has a handle or a mapping of it.
  It has *released* the allocation once it has neither.
- A *restored process* is a process that went through the restore.
  A process that starts later is not one.
- A peer export that fails returns `CUDA_ERROR_UNKNOWN` to the application.
  The shim writes the cause to the application's stderr after `cuinterpose: peer export:`.
- A refusal at inspection changes nothing in the workload and leaves the source running, as [Failure behavior](#failure-behavior) describes. This holds for the agent's preflight `--inspect` and for the inspection that `--prepare` starts with.

#### POSIX file descriptor sharing

This table covers the [virtual shareable FD](#interposing-vmm-sharing) that `cuMemExportToShareableHandle` returns for `CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR`.

| Scenario | Behavior | Limit from |
| --- | --- | --- |
| Exported and imported before the checkpoint, and every process restored | Works. Contents, addresses, and sharing survive. | |
| FD from before the checkpoint, imported after the restore | Works while the creator holds the allocation. A restored process and a process that started later in the same container import alike. | |
| The same, but the creator no longer holds the allocation | Fails with `CUDA_ERROR_UNKNOWN` and `peer rejected export: allocation resource is unavailable`. A process that still has a handle to the allocation can import the FD again. | CuInterpose: only the creator serves imports, and a restore renews only the exports of allocations that the creator holds |
| Creator released the allocation, and no process imported it before the checkpoint (a hand-off) | An open FD keeps the memory importable until the checkpoint, which does not save it. The shim writes `cuinterpose: checkpoint dropped` and the number of exports to the application's stderr. This includes an FD queued with `SCM_RIGHTS`. The capture itself succeeds and reports nothing. | CuInterpose: an open FD names the allocation, but it is not a holder |
| Creator released the allocation, and importers hold it | Works. The holder with the lowest namespace PID saves and recreates the backing. New imports work while an FD is open, until the checkpoint drops the export with the same message. | CuInterpose |
| Creator process exited | Existing mappings keep working. New imports fail with `CUDA_ERROR_UNKNOWN`. Inspection refuses every checkpoint: `participant N: missing creator participant for AllocationReference {..}`. | CuInterpose: a CUDA export FD keeps the memory importable after its creator exits, and a virtual shareable FD does not |
| FD queued in a Unix socket with `SCM_RIGHTS` at the checkpoint, not yet received | Counts as an open copy, also when the sender has closed its own copy. CRIU saves the queued descriptor, and the receiver imports it after the restore like any FD from before the checkpoint. | CRIU, kernel |
| Every open copy of the FD is outside the checkpointed process tree | CRIU refuses the dump: the shim's end of the socket pair has its peer outside the tree. | CRIU |
| Real CUDA export FD at the checkpoint | None is open or in transit. `PREPARE_UNICAST` waits for running sends to peers and then closes every real FD that the shim cached. | |
| FD imported by a process with CuInterpose in another container or Pod | Fails with `CUDA_ERROR_UNKNOWN` and the connection error. | CuInterpose: the reference names the creator by PID in its own namespace, and the control socket is in the creator's container |
| FD imported by a process without CuInterpose | Fails. The driver receives a socket, not a CUDA export FD. | CuInterpose |
| Real CUDA FD from a process without CuInterpose, imported by a process with it | The import works through the driver. Inspection refuses the checkpoint with `N foreign allocation handles and M foreign mappings are still held` until the process releases the handle and its mappings. | CuInterpose: it cannot reconstruct that sharing |
| A CUDA process in the container without CuInterpose | The agent refuses the checkpoint before anything changes: `cuinterpose is missing from CUDA participants [...]`. | CuInterpose |
| The same allocation exported again, before or after a restore | Each call returns a new FD with the same reference. Every open FD keeps the export, and FDs from before the checkpoint stay valid. | |
| An importer exports its import | `CUDA_ERROR_INVALID_VALUE`. | CUDA, and the shim applies the same rule |
| `dup` of the FD, or a copy passed on to a third process | Works. All copies are one socket. A process with a copy can import, any number of times, if it runs CuInterpose in the creator's container and can open the creator's control socket, as the rows on other containers and other user IDs describe. | |
| Read from the FD | The read removes the reference from every copy. A later import finds no reference, so the shim passes the FD to the driver as a foreign FD, and the import fails. | CuInterpose: the reference is a packet queued on the socket |
| `shutdown` of both directions of the FD | The shim sees a hangup and treats the FD as closed. Imports then work only while the creator holds the allocation. | CuInterpose |
| Last copy closed | The shim sees the hangup, also after a restore, and ends an export that the creator had released. | |
| Import of a closed FD number, or of a number reused for another file | A closed number returns `CUDA_ERROR_INVALID_HANDLE`. A reused number goes to the driver as a foreign FD. | |
| `exec` | The FD that an export returns is close-on-exec. A copy made with `dup` is not, unless the application sets `FD_CLOEXEC` on it, so that copy stays open in the new program. The new program starts with new shim state and does not serve the allocations of the old one. | CuInterpose for the flag and the state, the kernel for `dup` |
| `fork` after `cuInit` | Every intercepted call in the child returns `CUDA_ERROR_NOT_INITIALIZED`, with `runtime belongs to another process` on stderr. A copy of the FD in the child keeps the parent's export open. | CUDA does not support `fork` after initialization |
| Importer under another user ID than the creator | Fails with `CUDA_ERROR_UNKNOWN` if the importer cannot open the creator's control socket, which has mode `0600`. | CuInterpose |
| Several restores in a row, or one checkpoint restored several times | Works. References do not change across a restore, and each restore creates its own memory. | |
| What an importer learns | The shim learns the size, the creator's location, and whether the FD names memory or a multicast object from the creator's reply. `cuMemGetAllocationPropertiesFromHandle` reports no handle types for an import, as on the driver. `fstat` reports the FD as a socket. | CUDA for the properties, CuInterpose for the FD type |

#### FABRIC handle sharing

FABRIC handles stay real, as [Fabric handles](#fabric-handles) describes, so the application holds the driver's 64 bytes.
A restore gives every recreated allocation and multicast object a new handle.

| Scenario | Behavior | Limit from |
| --- | --- | --- |
| Exported and imported before the checkpoint, creator and importers in one group | Works. The creator saves the memory, and every importer imports the creator's new handle at restore. | |
| Handle from before the checkpoint, imported after the restore by a restored process | Works, whether or not the process held that import at the checkpoint. The process translates the handle through its table of replacements and gets the restored memory. | |
| Handle from before the checkpoint, imported by a process that started after the restore or runs outside the group | The process has no table, so the driver gets the old handle. The driver returns `CUDA_ERROR_INVALID_HANDLE`, unless a process on another node, outside the group, still holds the old memory. Then the import succeeds and attaches to that old memory, not to the restored memory. | CuInterpose: only restored processes hold the table |
| Handle exported after the restore | Any process can import it through the driver, in the group or outside it. | |
| The same allocation or object exported again | The shim returns the handle that it recorded at the first export and does not call the driver. After a restore that is the new handle, whose bytes differ from the handle before the checkpoint. | CuInterpose relies on CUDA returning one handle for every export of an object. CUDA gives a recreated allocation a new handle |
| An importer exports its import | `CUDA_ERROR_INVALID_VALUE`. | CUDA, and the shim applies the same rule |
| One allocation that requests POSIX and FABRIC handles | `cuMemCreate` returns `CUDA_ERROR_NOT_SUPPORTED`. | CuInterpose |
| Handle bytes in a pipe or a TCP buffer at the checkpoint | The bytes are plain data. Where CRIU restores the pipe or the connection, the receiver reads a handle from before the checkpoint, and the rows above apply. | CRIU for the data |
| Creator released its handles and mappings, or exited, and importers remain | Importers keep their access. Inspection refuses every checkpoint: `fabric import FabricHandle(..) has no exporter in the group: its creator is in no Pod of the group or released it`. | CUDA: an importer cannot learn the size. CuInterpose: only the creator saves |
| New import of a handle after its creator exited | The driver decides, and it can return `CUDA_ERROR_INVALID_HANDLE` while an importer still uses the memory. | CUDA |
| Importer in the group, creator outside the group | Inspection refuses the checkpoint with the same message. | CuInterpose |
| Creator in the group, importer outside the group | Not detected. Inspection and preparation pass, and preparation releases the creator's memory. The importer keeps the old memory, and the restored creator gets new memory and a new handle. They no longer share memory, and neither sees an error. The old memory stays allocated until the importer releases it. | CuInterpose: the coordinator checks only the imports that the group's processes record |
| Import of unknown kind made after the inspection of `--prepare` | That process refuses `BEGIN_CHECKPOINT` with `the kind of imported fabric handle FabricHandle(..) is unknown`, and the attempt fails. | CuInterpose: the application did not stay paused |
| Several restores in a row | Works. A handle replaced in several restores maps to the newest one. Every restore adds one entry for each replaced handle to the table of every process, and no entry is removed. | CuInterpose |
| One checkpoint restored several times | Each restore creates its own memory and its own handles. | |
| Restore on other nodes | Every importer must be able to import the new handle on its GPUs. If an import fails, the shim aborts that process. [Groups of Pods](#groups-of-pods) describes the placement check before the restore. | CUDA and the NVLink fabric |
| What an importer learns | Not the size, and not whether the handle names memory or a multicast object. `cuMemGetAllocationPropertiesFromHandle` answers alike for both. It names the creator's GPU by the number that the importer gives that GPU at the time of the call, so the number changes when a restore renumbers the importer's GPUs, and it is -2 when the importer cannot see that GPU. | CUDA |
| An import used as the memory of a multicast object | `cuMulticastBindMem`, `cuMulticastBindAddr`, and their `_v2` forms return `CUDA_ERROR_INVALID_VALUE` when the member is a FABRIC import. They succeed with shareable memory that the process created itself, measured with POSIX and with FABRIC memory. | CUDA |

#### Legacy memory IPC sharing

This table covers the virtual handle of `cuIpcGetMemHandle`, which [IPC and mapping lifetime](#ipc-and-mapping-lifetime) describes.
The handle is 64 bytes of plain data, and an open asks the creator for the backing as an import of a virtual shareable FD does.

| Scenario | Behavior | Limit from |
| --- | --- | --- |
| Handle created and opened before the checkpoint, and every process restored | Works between the processes of one container. | |
| Handle from before the checkpoint, opened after the restore | Works while the creator holds the allocation, in a restored process and in a process that started later in the same container. | |
| Handle bytes in a pipe or a socket buffer at the checkpoint | The bytes are plain data. Once the receiver reads them, the row above applies. | |
| Handle opened from another container or Pod | Fails with `CUDA_ERROR_UNKNOWN`, as a virtual shareable FD does. | CuInterpose |
| `cuIpcGetMemHandle` again on one allocation | Returns the same 64 bytes each time, also after a restore. | |
| `cuIpcGetMemHandle` on a pointer from `cuIpcOpenMemHandle` | `CUDA_ERROR_INVALID_VALUE`. | CuInterpose, to match `cudaMalloc` memory |
| Handle opened in the process that created it | `CUDA_ERROR_INVALID_HANDLE`. | CuInterpose |
| Handle opened again from a second CUDA context of the importer | `CUDA_ERROR_NOT_SUPPORTED`. | CuInterpose |
| Creator calls `cuMemFree_v2` while an importer has the handle open | The importer's mapping stays valid, and a checkpoint works with the importer as holder. New opens fail with `CUDA_ERROR_UNKNOWN`, since the export ends at the free. | CUDA defines no behavior for this case |
| Creator process exited while an importer has the handle open | The importer keeps its mapping. Inspection refuses every checkpoint, as for a virtual shareable FD. | CuInterpose |
| Native handle from a process without CuInterpose | `cuIpcOpenMemHandle` returns `CUDA_ERROR_INVALID_HANDLE`. | CuInterpose |
| Handle from a shim with another protocol version | `CUDA_ERROR_INVALID_HANDLE`. | CuInterpose |
| Event IPC and memory-pool IPC | Not intercepted. The calls go to the driver, and native CUDA checkpointing decides what a checkpoint does with them. | CuInterpose |

#### Multicast object sharing

A multicast object is shared through a virtual shareable FD or through a FABRIC handle, and the rows of that mechanism apply.
The rows below add what is specific to multicast objects.

| Scenario | Behavior | Limit from |
| --- | --- | --- |
| `cuMulticastCreate` with no export type, or with both | `CUDA_ERROR_NOT_SUPPORTED`. | CuInterpose |
| Creator released the object, and importers keep it | Inspection refuses the checkpoint. For a virtual shareable FD the message says that the multicast group `must have exactly one creator`. For a FABRIC handle it is the `has no exporter in the group` message. | CuInterpose |
| Team not complete at the checkpoint | Inspection refuses with `incomplete multicast device group` or `incomplete multicast binding group`. This includes a team with a device in a process outside the group. | CuInterpose |
| A bind still waits in the driver for the last device | Inspection and `BEGIN_CHECKPOINT` refuse with `CUDA_ERROR_NOT_READY`. | CuInterpose |
| Device added in one process and bound in another | Inspection refuses with `multicast binding device N is not attached in this participant`. | CuInterpose: device ordinals are local to a process |
| Virtual shareable FD of an object that its creator released | Importable while the creator runs and the FD is open. A checkpoint drops the export, as for memory. | CuInterpose |
| FABRIC import of an object that the process only maps | Works. Its kind stays unknown until `BEGIN_CHECKPOINT`, which gives it the creator's kind. | |
| Process outside the group that only maps a FABRIC object of the group | Not detected, as for FABRIC memory. | CuInterpose |
| Real CUDA FD of a multicast object from a process without CuInterpose | The import works through the driver. `cuMulticastAddDevice`, the bind calls, and `cuMulticastUnbind` return `CUDA_ERROR_NOT_SUPPORTED` for that handle, and inspection refuses the checkpoint while the process holds it. | CuInterpose |
| An importer exports the object | `CUDA_ERROR_INVALID_VALUE`. | CUDA, and the shim applies the same rule |

#### Sharing limits

These limits bound the sharing mechanisms above.

| Limit | Value | At the limit |
| --- | --- | --- |
| Protocol version | 2, in every control message, in `cuinterpose.state`, in the reference of a virtual shareable FD, and in a virtual memory-IPC handle | A message or state file of another version is refused with `unsupported version or trailing message data`, so a checkpoint of another version cannot be restored. An FD or IPC handle of another version returns `CUDA_ERROR_INVALID_HANDLE`. |
| Library identity | Both shim libraries at their captured paths, with the recorded SHA-256 | The agent refuses the restore, as [Checkpoint files and compatibility](#checkpoint-files-and-compatibility) describes. |
| Participants at restore | The PID set of `cuinterpose.state` | `restored processes do not match the checkpointed participants`. |
| Namespace PID | Nonzero and below 2^22 | `rank R: namespace PID P is not a Linux PID`. |
| Control message and `cuinterpose.state` | 32 MiB each | A process whose `BEGIN_CHECKPOINT` reply is larger refuses to enter checkpoint mode. The coordinator checks the state file later, as [Checkpoint files and compatibility](#checkpoint-files-and-compatibility) describes. |
| Session message of a group | 33 MiB | The coordinator fails with `session message exceeds size limit`. |
| Control timeout | `SNAPSHOT_CONTROL_TIMEOUT_SECONDS`, 10 seconds by default | It bounds each peer export, and each process's reply to every coordinator step except `SAVE_ALLOCATIONS` and `LOAD_ALLOCATIONS`. All imports of one process in `RESTORE_UNICAST`, and its part of each multicast phase, must finish within it. |
| Carrier timeout | `SNAPSHOT_CARRIER_TIMEOUT_SECONDS`, 3600 seconds by default | It bounds each process's `SAVE_ALLOCATIONS` and `LOAD_ALLOCATIONS`. |
| Group deadline | The attempt's deadline | Every round of a group waits for its replies until it. A coordinator that still misses replies then waits for the session to end, which happens at the deadline by the session's clock, as [Groups of Pods](#groups-of-pods) describes. |
| Virtual allocation handles | 2^48 over the life of a process | `CUDA_ERROR_OUT_OF_MEMORY`. |
| Control requests in one process | One running and eight waiting. Peer exports do not use this queue. | The process refuses the request with `control queue full`, before it changes anything. |
| Virtual handle tag | The top 16 bits of a virtual allocation handle are `0xd94d` | If the driver returns a handle with that tag, the shim aborts the process. |
| Backing of an exportable allocation | Pinned DEVICE or HOST_NUMA memory | `cuMemCreate` returns `CUDA_ERROR_NOT_SUPPORTED` for any other exportable allocation. |

### API

#### Kubernetes opt-in

CuInterpose opt-in is the multi-GPU annotation on the source Pod, including when that Pod is captured through a PodSnapshot.
Its key is [`podcontract.CuInterposeAnnotation`](../../../api/podcontract/protocol.go), and the [supported frameworks](../../using-snapshot/README.md) show it in each multi-GPU manifest.

- With SnapshotJob, set the annotation in `spec.podTemplate.metadata.annotations`.
- With a Pod you deploy yourself, set it in that Pod's `metadata.annotations`.

The annotation is ignored for CuInterpose activation when placed on `PodSnapshot.metadata.annotations`.
It is not copied to the source Pod.

- `enabled` requests CuInterpose support.
  `disabled` or an absent annotation does not request it.
- Values are case-sensitive after trimming whitespace.
  SnapshotJob admission and the agent's ordinary-Pod validation reject other values.
- Removing the annotation does not unload the shim from a running process.
- Adding the annotation to an already-running Pod does not load the shim.
  An opted-in Pod that was not started through the launcher fails capture preflight.

CuInterpose adds no CRDs or CRD fields.

#### Source Pod shaping

The shim must load before the application creates CUDA allocations so it can record their full lifetime.
Users who deploy their own Pod must prepare its target container before startup, then create a PodSnapshot referring to that Pod.
SnapshotJob automates this preparation from the annotated Pod template and the selected target container's explicit application `command`:

| Preparation | User-created Pod | SnapshotJob |
| --- | --- | --- |
| Deliver the shim | Supply `cuinterpose-launch`, `libcuinterpose.so`, and `libcuinterpose_core.so` from a matching build before the application starts. | Adds an init container that copies the three files from the configured installer image into an `emptyDir`. |
| Mount the files | Mount the delivery volume read-only at `/tmp/snapshot-cuda` in the target container. | Adds the volume and read-only target mount. |
| Start the application | Prefix the target container's `command` with the [launcher arguments](#launcher-cli). | Prepends that prefix to the supplied application `command`, preserving `args` and `env`. |

In the source Pod, the installer fills the shared volume before the target container starts.
Both containers mount that volume at `/tmp/snapshot-cuda`, with different access modes:

```mermaid
flowchart TB
    subgraph P["Source Pod created by SnapshotJob"]
        I["Added init container<br/>Copies files from the installer image"]
        T["Target container<br/>Updated command: cuinterpose-launch … -- application<br/>Original args and env preserved"]
        V[("Added shared emptyDir<br/>cuinterpose-launch<br/>libcuinterpose.so<br/>libcuinterpose_core.so")]
        I -->|"Read-write mount"| V
        T -->|"Read-only mount"| V
    end
```

The operator rejects a missing application `command` or collisions with reserved installer names or mount paths before creating the source Job.
For either workflow, the agent rejects an opted-in target without the expected launcher prefix before waiting for readiness or modifying the workload.
Library delivery mounts must be read-only because CRIU reapplies their source mount flags during restore.

#### Launcher CLI

```text
cuinterpose-launch --library PATH -- COMMAND [ARG...]
```

`PATH` identifies the frontend library, with `libcuinterpose_core.so` in the same directory.
The launcher verifies both libraries against its build's hashes, prepends `PATH` to the resolved `LD_PRELOAD`, and replaces itself with `COMMAND` using `exec`.
It preserves existing preload entries, argument boundaries, and the resolved environment without invoking a shell.

Snapshot requires this prefix in the target container's `command`:

```yaml
command: ["/tmp/snapshot-cuda/cuinterpose-launch", "--library", "/tmp/snapshot-cuda/libcuinterpose.so", "--", "<original-command>"]
```

#### Coordinator CLI

The agent invokes the coordinator with an explicit participant list:

```text
cuinterpose-coordinator (--inspect | --prepare | --restore)
    --socket-dir DIR --process PID [--process PID ...]
    [--checkpoint-dir DIR]
    [--session-fd FD --rank RANK --relay-ranks RANK,... --deadline UNIX_SECONDS]
```

| Argument | Contract |
| --- | --- |
| `--inspect` | Read and validate resource records without changing process state. |
| `--prepare` | Save shared and peer-accessed allocation contents in host carriers, release their CUDA resources, and write `cuinterpose.state`. |
| `--restore` | Reconstruct shared resources and validate them against the checkpoint records. |
| `--socket-dir DIR` | Required directory containing participant control sockets. |
| `--process PID` | Required namespace PID of a participant. Repeat for every participant. The coordinator does not discover additional processes. |
| `--checkpoint-dir DIR` | Required for `--prepare` and `--restore`, and rejected with `--inspect`. |
| `--session-fd FD` | The coordinator's end of the Unix socket to the [group's session](#groups-of-pods), which it inherits from the agent. Without it, the Pod runs alone. With it, every argument below is required. |
| `--rank RANK` | This Pod's rank in the group. |
| `--relay-ranks RANK,...` | Every rank that runs a coordinator. It must contain `--rank`. The lowest leads the group. |
| `--deadline UNIX_SECONDS` | The attempt's deadline. Every wait for a round's command or replies ends at it. A coordinator whose wait reaches it then waits up to 60 seconds more for the session's own end, and exits with the session's reason, as [Groups of Pods](#groups-of-pods) describes. If the session has not ended by then, the coordinator requests its failure and exits with an error that names the command or replies it waited for. Past the deadline, the agent answers that request by waiting for the session to end with `DeadlineExceeded`, as it does at the deadline by its own clock. |

Select exactly one operation.
The [capture](#capture) and [restore](#restore) sequences define when the agent invokes each operation relative to the CUDA Driver and CRIU.

The coordinator exits with 0 on success, with 2 for a usage error, and with 1 for any other failure.
The one exception is a `--prepare` that fails before it starts a `BEGIN_CHECKPOINT` exchange with any process, which exits with 3.
[Failure behavior](#failure-behavior) describes what the agent does with each status.

#### Capture requirements

Snapshot captures every CUDA process, while the coordinator operates only on processes that have initialized CuInterpose's core.

- If any CUDA process has the shim loaded, every discovered CUDA participant must have the frontend loaded, even if the annotation has been removed.
- Both library files must be available and consistent across participants, including processes with only the frontend loaded.
  The agent verifies file identity against process mappings before hashing and rejects missing, deleted, replaced, or inconsistent libraries.
- Library files must remain unchanged throughout capture.

Snapshot stages, validates, and restores native CUDA helper jobfiles when present.
An absent jobfile is permitted when there are coordinator participants.
Otherwise, the helper's native multi-GPU jobfile requirement still applies.

### Configuration

- `--cuinterpose-image` and `--cuinterpose-image-pull-policy` configure the operator's installer image and pull policy.
  Helm supplies these flags, and the operator validates them at startup.
- The installer uses the workload Pod's or ServiceAccount's image-pull credentials.
- Installer resource requests and limits are both `100m` CPU and `64Mi` memory, preserving Guaranteed QoS when the rest of the Pod meets its requirements.
- `CUINTERPOSE_SOCKET_DIR` overrides the shim's control socket directory, which defaults to `/tmp`.
  This override supports test isolation.
- `SNAPSHOT_CONTROL_TIMEOUT_SECONDS` sets the internal control timeout, defaulting to 10 seconds.
- `SNAPSHOT_CARRIER_TIMEOUT_SECONDS` sets the internal carrier save/load timeout, defaulting to 3600 seconds.
- `CUINTERPOSE_COORDINATOR_DEBUG=1` makes the coordinator's errors name the full request of a failed exchange with a participant.
  By default they name the step, the participant's PID and socket, and the cause.

Each process reads these environment settings from its own environment.

### Failure behavior

A failed checkpoint or restore operation can leave processes with only some of their shared resources reconstructed or removed.
If a reply is lost, the coordinator cannot determine which driver mutations completed, and its records are insufficient to resume or roll back the operation safely.
It therefore abandons the attempt rather than retrying.

Read-only inspection is different because it leaves the source workload unchanged.
Preparation starts with such an inspection, so a preparation that fails before it starts a `BEGIN_CHECKPOINT` exchange with any process has changed nothing either.
The coordinator then exits with status 3, and the agent fails the capture and leaves the source workload running.
From the first `BEGIN_CHECKPOINT` exchange on, the agent terminates the source workload if preparation fails, a reply is lost, or a signal ends the coordinator.
This includes a `BEGIN_CHECKPOINT` that the first process refuses, although no process has changed by then.
Callers that run the coordinator directly must enforce the same rule.

An application operation can return an ordinary driver error when it has not irreversibly changed tracked state.
For example, if malloc or IPC setup fails before returning a pointer to the application, the shim cleans up the resources before returning an error.
If that cleanup fails, or a destructive checkpoint mutation fails, the shim terminates the process because its resource records may no longer match CUDA state.
The Rust libraries also use `panic = "abort"`, so a panic in any shim thread terminates the process without stack unwinding.

These paths end an attempt or a workload:

| Trigger | Effect |
| --- | --- |
| `--inspect` refuses, or the inspection that `--prepare` starts with refuses | Nothing changed. The checkpoint fails, and the source keeps running. `--prepare` exits with status 3 for this. |
| `cuinterpose.state` exists in the checkpoint directory | `--prepare` refuses before any process enters checkpoint mode, exits with status 3, and asks for a new checkpoint directory. The source keeps running. |
| Any failure of `--prepare` from its first `BEGIN_CHECKPOINT` exchange on, or a signal that ends the coordinator | The agent terminates the source, with the reason `its shared GPU mappings were removed and cannot be restored`. |
| A process entered checkpoint mode | Every intercepted CUDA call in it returns `CUDA_ERROR_NOT_READY` until `RESTORE_MULTICAST_BINDINGS` completes. |
| An intercepted call is blocked in the driver, for example a bind that waits for a device or a FABRIC import that waits for the fabric manager | `INSPECT` and `BEGIN_CHECKPOINT` refuse with `CUDA_ERROR_NOT_READY`. A refusal of either changes nothing in the process, which runs on. |
| A step after `BEGIN_CHECKPOINT` fails inside a process: a `PREPARE`, `SAVE_ALLOCATIONS`, `LOAD_ALLOCATIONS`, or `RESTORE` operation | The shim writes `cuinterpose: unrecoverable state change:` and the error, and aborts the process. |
| The reply to a successful `LOAD_ALLOCATIONS` cannot be sent | The shim aborts the process. |
| The shim's peer thread fails | The shim marks the process failed. Every intercepted call then fails, and the process refuses export requests with `cuinterpose state failed`. |
| A member of a group of Pods fails | The session ends for every member, as [Groups of Pods](#groups-of-pods) describes. |

### Checkpoint files and compatibility

Restore needs to know which processes shared each allocation and verify that reconstruction matches the captured state.
CuInterpose records that information in two checkpoint files:

- `cuinterpose.state` is versioned MessagePack metadata mapping namespace PIDs to captured allocation, mapping, and multicast records.
  It contains no allocation contents or socket paths.
  Its only driver handles are the FABRIC handles recorded before the checkpoint, which restore uses to match each import to the new handle that replaces it.
- `manifest.yaml` records the PIDs that participate in coordinator operations and both library hashes alongside Snapshot's full list of native CUDA participants.

```yaml
cudaRestore:
  pids: [41, 42, 43]
cuinterpose:
  pids: [41, 42]
  libraries:
    libcuinterpose.so:
      sha256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    libcuinterpose_core.so:
      sha256: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
```

Here process 43 has only the frontend loaded.
Coordinator PIDs must be positive, unique, and a subset of `cudaRestore.pids`.
Exactly the two named library records and `pids` are required when `cuinterpose` is present.
If `cuinterpose.pids` is explicitly empty, restore needs no coordinator state file but still requires both matching libraries.
Checkpoints captured without CuInterpose omit the `cuinterpose` entry.

The coordinator reports successful preparation only after durably publishing `cuinterpose.state` without replacing an existing file.
It encodes the file when preparation ends, after the processes released their shared memory.
A Pod whose records exceed the 32 MiB limit of the [state format](#handle-and-state-formats) fails there with `message exceeds size limit`, and its source cannot resume.
Each process checks only its own records against that limit before it enters checkpoint mode.
On restore, it requires the captured participant PID set and verifies that reconstructed resource records match the checkpoint.

CRIU restores the shim's in-memory state, so both libraries must be available at their original paths with the SHA-256 hashes recorded in the manifest.
`SkipCompatCheck` does not bypass this requirement.
Upgrading either library requires a new checkpoint, and the libraries are not currently archived with it.

The launcher and coordinator are not part of the checkpointed workload and need not match those hashes.
The coordinator must support the checkpoint's state format and the restored shim's protocol.

### Performance and Scalability

#### Allocation granularity

Each adapted `cuMemAlloc_v2` call receives VMM backing rounded up to the minimum returned by `cuMemGetAllocationGranularity`.
With a 2 MiB minimum, a 64 KiB request consumes 2 MiB of backing, even if the allocation is never shared.

This rounding applies to CUDA allocations, not individual tensors.
Framework allocators can serve small tensors from larger pooled allocations, while inference workloads commonly retain large model and cache allocations.
These patterns explain why rounding overhead has not been prominent in our inference use.
Workloads that make many small direct allocations can still waste substantial memory and incur repeated VMM setup costs.

#### Host memory and transfer cost

- Each shared allocation requires one full copy in a host carrier, regardless of how many processes map it.
  Large shared caches therefore increase both host-memory use and checkpoint size.
- Restore must recover the carrier pages and copy their contents into recreated backing before the application resumes.
- Coordination requires every participant to complete each phase before the group advances.
  Participants enter a phase concurrently because multicast operations may wait for other group members.
  Coordination resources and metadata grow with the participant group and its tracked resources.

### Security

- Control sockets can export allocation FDs and modify CUDA resources.
  They use `0600` permissions within the target container, and the design assumes cooperating processes and trusted privileged Snapshot agents.
- Host carriers place shared allocation contents in CRIU images.
  Checkpoint storage must protect these contents like other process memory.
- With `CUINTERPOSE_COORDINATOR_DEBUG=1`, a failed exchange's error can include FABRIC handles.
  A process on the same NVLink fabric could use them to import the memory they name, so treat that output as sensitive.
- The installer runs without root privileges, drops capabilities, and uses a read-only root filesystem.
  It leaves workload security contexts unchanged.

### Dependencies

- Linux/amd64 with compatible GPUs and drivers providing the VMM and multicast APIs the workload uses.
- glibc 2.34 or newer for the preload libraries.
- CUDA Runtime 12.0 or newer when an application looks up driver entry points through a CUDA runtime library.
- Existing Snapshot and CRIU compatibility and privilege requirements.

The [interception appendix](#interception-and-loader-contract) describes the requirements for linker namespaces, runtime-library visibility, and library loading.

### Monitoring

The agent reports coordinator failures through Snapshot's existing checkpoint and restore errors, including the participant and operation when available.
CuInterpose adds no dedicated metrics.

## Alternatives

- [NCCL checkpoint shim and hooks](https://github.com/NVIDIA/nccl/tree/master/contrib/nccl_checkpoint) handle NCCL resources but do not cover memory shared through other libraries or application code.
- In-workload `checkpoint_prepare` / `checkpoint_restore` hooks, as in [vLLM](https://docs.vllm.ai/en/latest/api/vllm/distributed/parallel_state/#vllm.distributed.parallel_state.checkpoint_prepare_distributed_state) and [FlashInfer](https://docs.flashinfer.ai/generated/flashinfer.comm.MoeAlltoAll.checkpoint_prepare.html), require explicit integration for each supported communication backend and are not transparent to the workload.
- [`cuda-checkpoint --launch-job`](https://github.com/NVIDIA/cuda-checkpoint#610-features) supports legacy `cuIpcGetMemHandle` sharing, but does not cover generic shared VMM unicast or multicast mappings or shared HOST_NUMA allocations.

## Appendix

### Interception and loader contract

CuInterpose must observe allocation and sharing calls regardless of how the application reaches CUDA.
Preloading wrappers covers ordinary calls to CUDA symbols, but an application can also obtain function pointers through `dlsym`, `cuGetProcAddress*`, or `cudaGetDriverEntryPoint*` and call those pointers directly.
The [frontend](../../../agent/cmd/cuinterpose/frontend/frontend.c) intercepts these lookup APIs so supported calls still reach the same wrappers.

#### Keeping backend symbols local

Preloading the entire implementation would expose its exported symbols to the application's global symbol lookup scope.
Instead, `LD_PRELOAD` loads only `libcuinterpose.so`, whose export list contains the CUDA wrappers and lookup functions it interposes.

The frontend loads the Rust core with `dlopen("$ORIGIN/libcuinterpose_core.so", RTLD_LAZY | RTLD_LOCAL)`.
`$ORIGIN` locates the core beside the frontend, and `RTLD_LOCAL` keeps the core's symbols out of the global lookup scope.
The frontend obtains a private function table through `cuinterpose_core_init` and uses it to call the core without publishing its entry points globally.

The core also needs to call CUDA without re-entering the wrappers.
It obtains real driver addresses through the frontend's resolver and caches them for subsequent calls.
The frontend retains the CUDA libraries so application calls to `dlclose` cannot invalidate those cached addresses.

#### Intercepting symbol lookups

Because the frontend defines `dlsym`, it needs another way to obtain glibc's original function without recursively calling itself.
It uses `dlvsym(RTLD_NEXT, "dlsym", "GLIBC_2.34")`, which requests the versioned symbol after the frontend in the loader's search order, and caches the returned function pointer.
The frontend uses `dlvsym` internally but does not interpose application calls to it.

For an explicit CUDA library handle, the frontend first calls glibc's `dlsym` and checks that the result belongs to `libcuda` or `libcudart` in the base linker namespace.
It substitutes a frontend wrapper when the requested symbol is intercepted.
Other lookups retain their original results.
For example, after obtaining glibc's resolver:

```mermaid
sequenceDiagram
    participant A as Application
    participant F as Frontend
    participant G as glibc
    A->>F: dlsym(cuda_library, "cuMemCreate")
    F->>G: Real dlsym(cuda_library, "cuMemCreate")
    G-->>F: CUDA function address
    F->>F: Verify CUDA provider and select wrapper
    F-->>A: Frontend cuMemCreate address
    A->>F: Call returned function pointer
    Note over F: Wrapper dispatches to the private core function table
```

`RTLD_DEFAULT` and `RTLD_NEXT` require different handling because glibc determines their search scope from the caller's return address.
An ordinary forwarding call would make the frontend appear to be the caller and could change which symbol glibc selects.
The frontend therefore uses a guaranteed tail call to preserve the application's return address and returns glibc's result unchanged.
Normal `RTLD_DEFAULT` lookup already finds the preloaded wrappers.

#### Preserving CUDA's API selection

CUDA's function-address APIs can choose an entry point based on the requested API version and flags.
The frontend therefore calls the real `cuGetProcAddress*` or `cudaGetDriverEntryPoint*` first, then matches the returned symbol to a wrapper with the same calling convention.
For example, a query for `cuMemAlloc` can select `cuMemAlloc_v2`, while a literal `dlsym` lookup of the historical `cuMemAlloc` symbol must retain its original ABI.

For an intercepted API, if the returned entry point has no matching wrapper, the frontend clears the output pointer and reports the query API's missing-symbol result.
This prevents the caller from receiving a function that would bypass tracking or use the wrong calling convention.
Queries for APIs outside the interception set retain CUDA's result.

#### Loading and compatibility requirements

CUDA calls can occur inside library constructors while glibc holds its loader lock.
To avoid deadlocks, the frontend performs loader calls without holding shim locks or waiting for another thread to finish its first lookup.
Loading the core registers the private function tables but starts no workers.
The process runtime starts only after an intercepted `cuInit` succeeds.

- CUDA runtime entry-point lookup requires CUDA Runtime 12.0 or newer because CUDA 11 uses an incompatible query signature.
  The frontend checks `cudaRuntimeGetVersion` in the library providing the query function before calling it.
- One CUDA runtime library per process is supported.
  It must be globally visible or discovered through an intercepted lookup using its explicit library handle.
- Application calls to `dlvsym`, separate linker namespaces, and `RTLD_DEEPBIND` can bypass the frontend.
  Arbitrary chains of other `dlsym` interposers are unsupported.

#### Intercepted API reference

| Intercepted APIs | What the shim does |
| --- | --- |
| `cuInit` | Initializes the shim alongside CUDA. |
| `cuMemCreate`, `cuMemRelease`, `cuMemRetainAllocationHandle` | Tracks supported VMM allocations and translates application-visible virtual allocation handles to the CUDA driver handle. Refuses to retain converted malloc and IPC imports, as CUDA does for `cudaMalloc` memory. |
| `cuMemMap`, `cuMemUnmap`, `cuMemSetAccess` | Records address ranges, allocation offsets, and access permissions. Access from another GPU selects the host carrier. |
| `cuMemGetAllocationPropertiesFromHandle` | Resolves virtual handles and preserves application-visible allocation properties. |
| `cuMemExportToShareableHandle`, `cuMemImportFromShareableHandle` | Replaces raw export FDs with virtual shareable handles and imports the creator's real allocation through a peer request. |
| `cuMemAlloc_v2`, `cuMemFree_v2`, `cuMemGetAddressRange_v2` | Implements synchronous device malloc with VMM backing, frees it, and reports the application's requested range. |
| `cuPointerGetAttribute` | Reports `CU_POINTER_ATTRIBUTE_IS_LEGACY_CUDA_IPC_CAPABLE` for converted malloc and IPC imports as CUDA does for `cudaMalloc` memory. Other attributes go to CUDA. |
| `cuCtxEnablePeerAccess`, `cuCtxDisablePeerAccess` | After peer access is enabled successfully, grants the current GPU access to existing and future converted malloc/IPC mappings owned by the peer context. Disabling peer access stops grants for future mappings but preserves permissions already granted to existing mappings. |
| `cuCtxDestroy*`, `cuDevicePrimaryCtxReset*`, `cuDevicePrimaryCtxRelease*` | Removes converted malloc/IPC mappings after successful context teardown. Releasing a primary-context reference preserves its mappings if other references remain. |
| `cuIpcGetMemHandle`, `cuIpcOpenMemHandle`, `cuIpcOpenMemHandle_v2`, `cuIpcCloseMemHandle` | Implements supported memory IPC using the same VMM records and peer export service, without native memory-IPC calls. |
| `cuMulticastCreate`, `cuMulticastAddDevice`, `cuMulticastBindMem*`, `cuMulticastBindAddr*`, `cuMulticastUnbind` | Tracks multicast objects, device membership, bindings, and their reconstruction. |

Property-only queries such as `cuMemGetAllocationGranularity` and `cuMulticastGetGranularity` go directly to CUDA.

### Handle and state formats

Peers need a stable allocation reference to find the same backing, and the coordinator needs records it can compare across capture and restore.
The protocol and state file encode this metadata in a versioned MessagePack envelope, limited to 32 MiB.
The packet queued on a virtual shareable FD contains a fixed 24-byte value:

| Bytes | Value |
| --- | --- |
| 4 | `CUI\x02` |
| 4 | Creator namespace PID, little-endian |
| 16 | Allocation ID |

The last two fields form an `AllocationReference`.
The value contains neither a socket path nor a field indicating whether the resource is unicast or multicast.
The reply from the exporting peer identifies the resource type.
During an ordinary import, the shim sends the request to the creator identified by its namespace PID.
During restore, it can send the request to the selected holder while retaining the creator's identity in the allocation reference.

The virtual memory-IPC handle occupies a 64-byte `CUipcMemHandle`:

| Field | Bytes |
| --- | --- |
| ASCII `CUIPC002` | 8 |
| Creator namespace PID | 4 |
| Allocation ID | 16 |
| Reserved zeros | 20 |
| Requested allocation size | 8 |
| Rounded backing extent | 8 |

Integer fields are little-endian.
The handle records the requested size separately from the rounded backing extent so address-range queries return the range the application requested.

#### Decoded state example

```yaml
version: 2
body:
  41:
    - allocation:
        allocation:
          id: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
          creator_pid: 41
        shared: true
        size: 2097152
    - mapping:
        allocation:
          id: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
          creator_pid: 41
        address: 0x700000000000
        size: 2097152
        offset: 0
        access:
        - location: {location_type: 1, id: 0}
          flags: 3
  42:
    - allocation:
        allocation:
          id: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
          creator_pid: 41
        shared: true
        size: 2097152
    - mapping:
        allocation:
          id: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
          creator_pid: 41
        address: 0x710000000000
        size: 2097152
        offset: 0
        access:
        - location: {location_type: 1, id: 1}
          flags: 3
```

Each outer key identifies a process by its PID in the container's namespace.
Both holders use the same allocation reference.
Addresses and binary allocation IDs are displayed as hex for readability.
The example omits the fields describing allocation properties and handle counts.
The access records grant read/write permission to GPU 0 in A and GPU 1 in B.

Multicast adds records to the same process state.
For example, this complete `multicast_binding` record says that GPU 0 binds the first 2 MiB of allocation `aaaaaaaa…` into the start of multicast object `bbbbbbbb…` using `BindMem`'s v1 ABI:

```yaml
multicast_binding:
  allocation:
    id: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    creator_pid: 41
  source:
    memory:
      allocation:
        id: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        creator_pid: 41
      offset: 0
  size: 2097152
  offset: 0
  flags: 0
  version: v1
  device: 0
```

The offset nested under `source` identifies a location within the member allocation.
The outer `offset` field identifies the location where that memory is bound within the multicast object.
Separate `multicast`, `multicast_device`, and `multicast_mapping` records describe the object, attached devices, and virtual mappings.

[FABRIC sharing](#fabric-handles) adds a `fabric_export` record to the creator and a `fabric_import` record to each importer.
Both hold an allocation reference, the 64-byte handle as MessagePack binary data, and a `kind`, `memory` or `multicast`, which is nil in a `fabric_import` of unknown kind.
A `begin_checkpoint` request carries `imports`, a list of `{allocation, kind}` that names the creator's kind of each import of unknown kind.
An operation carries only the arguments of its step, and a process replies with only that step's result: `saved` with its carrier bytes, `loaded` with its carrier bytes and the FABRIC handles that it replaced, `multicast_recreated` with the multicast handles that it replaced, and `completed` for every other step.

### Further reading

- [Building Snapshot from source](../../development/build-from-source.md)
- [Checkpointing with PodSnapshot and SnapshotJob](../../using-snapshot/checkpoint.md)
- [Workload contract](../../reference/workload-contract.md)
- [Restore Pod contract](../../reference/restore-pod-contract.md)
