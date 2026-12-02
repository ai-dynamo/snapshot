// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// SPDX-License-Identifier: Apache-2.0

//! FABRIC memory and multicast objects shared by two processes on one node, on a real
//! driver. A FABRIC import starts without a kind: the shim learns it from the first call
//! that only one kind accepts, or at checkpoint from its creator's records. The two
//! processes are one Pod alone, or two Pods that checkpoint and restore as a group.
//!
//! These tests need FABRIC handle support, which needs an IMEX channel, so they run in
//! their own binary: `cargo test -p cuinterpose-gpu-tests --test fabric -- --test-threads=1`.

#[path = "../../../coordinator/src/fake_agent.rs"]
mod fake_agent;

use cuinterpose_gpu_tests::process::{self, channel, pid, spawn};
use cuinterpose_gpu_tests::sys::{
    self, CUdevice_attribute, CUdeviceptr, CUmemAllocationHandleType, CUmemAllocationProp,
    CUmemGenericAllocationHandle, CUmulticastObjectProp, CUresult,
};
use cuinterpose_gpu_tests::{cu, cuda, shim};
use cuinterpose_protocol::{FABRIC_HANDLE_BYTES, FabricHandle, FabricKind, Record};
use fake_agent::FakeAgent;

const FABRIC: CUmemAllocationHandleType = CUmemAllocationHandleType::CU_MEM_HANDLE_TYPE_FABRIC;
const CONTENTS: &[u8] = b"shared through a fabric handle";
const WRITTEN: &[u8] = b"written after the restore";
const MEMBER_VALUES: [u32; 2] = [0x1234_5678, 0x1111_1111];

/// Requires FABRIC handles and multicast on both GPUs. Scenario processes skip the check.
fn require_fabric() {
    shim::require_multicast();
    if process::role().is_some() {
        return;
    }
    let attribute = CUdevice_attribute::CU_DEVICE_ATTRIBUTE_HANDLE_TYPE_FABRIC_SUPPORTED;
    for device in 0..2 {
        assert!(
            cuda::device_attribute(attribute, device) != 0,
            "GPU {device} does not support FABRIC handles"
        );
    }
}

fn memory_properties(device: i32) -> CUmemAllocationProp {
    let mut properties = cuda::allocation_properties(device, false);
    properties.requestedHandleTypes = FABRIC;
    properties
}

/// A two-GPU FABRIC multicast object of one minimum granule. Returns it and its size.
fn multicast_group() -> (CUmemGenericAllocationHandle, usize) {
    let mut properties = CUmulticastObjectProp {
        numDevices: 2,
        size: 0,
        handleTypes: u64::from(FABRIC.0),
        flags: 0,
    };
    let minimum = sys::CUmulticastGranularity_flags::CU_MULTICAST_GRANULARITY_MINIMUM;
    cu!(cuMulticastGetGranularity(
        &mut properties.size,
        &properties,
        minimum
    ));
    let mut group = 0;
    cu!(cuMulticastCreate(&mut group, &properties));
    (group, properties.size)
}

fn export(handle: CUmemGenericAllocationHandle) -> Vec<u8> {
    let mut bytes = [0; FABRIC_HANDLE_BYTES];
    cu!(cuMemExportToShareableHandle(
        bytes.as_mut_ptr().cast(),
        handle,
        FABRIC,
        0
    ));
    bytes.to_vec()
}

fn import(bytes: &[u8]) -> CUmemGenericAllocationHandle {
    let mut bytes: [u8; FABRIC_HANDLE_BYTES] = bytes.try_into().unwrap();
    let mut handle = 0;
    cu!(cuMemImportFromShareableHandle(
        &mut handle,
        bytes.as_mut_ptr().cast(),
        FABRIC
    ));
    handle
}

/// The kind of each FABRIC import that this process reports.
fn import_kinds() -> Vec<Option<FabricKind>> {
    shim::records(pid())
        .into_iter()
        .filter_map(|record| match record {
            Record::FabricImport { kind, .. } => Some(kind),
            _ => None,
        })
        .collect()
}

fn expect(step: &str) {
    assert_eq!(channel().recv::<String>(), step);
}

/// A member allocation on `device` whose u32 values are all `value`.
fn member(device: i32, size: usize, value: u32) -> CUmemGenericAllocationHandle {
    let properties = cuda::allocation_properties(device, false);
    let (member, address, _) = cuda::create_mapped(&properties, Some(size));
    cu!(cuMemsetD32_v2(address, value, size / 4));
    cu!(cuCtxSynchronize());
    member
}

#[test]
fn memory_mapped_before_any_multicast_call_takes_its_kind_from_the_creator() {
    match process::role().as_deref() {
        Some("creator") => return creator(),
        Some("importer") => return importer(),
        _ => {}
    }
    require_fabric();
    let creator = spawn("creator");
    let importer = spawn("importer");
    // The handles carry no kind, so the test passes them on as bytes.
    for _ in 0..2 {
        importer.send(&creator.recv::<(Vec<u8>, usize)>());
    }
    assert_eq!(importer.recv::<String>(), "added");
    for step in ["bind", "map"] {
        for child in [&creator, &importer] {
            child.command(&step);
        }
    }
    let manifest = shim::checkpoint(&[creator.pid(), importer.pid()], true);
    // BeginCheckpoint classified the memory import from its creator's records.
    let mut kinds: Vec<_> = manifest[&importer.pid()]
        .iter()
        .filter_map(|record| match record {
            Record::FabricImport { kind, .. } => Some(*kind),
            _ => None,
        })
        .collect();
    kinds.sort();
    assert_eq!(
        kinds,
        [Some(FabricKind::Memory), Some(FabricKind::Multicast)]
    );
    for child in [&creator, &importer] {
        child.command(&"restored");
    }
    for child in [importer, creator] {
        child.send(&"stop");
        child.wait();
    }
}

/// The FABRIC handles that `records` export or import, in order.
fn handles(records: &[Record]) -> Vec<FabricHandle> {
    let mut handles: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            Record::FabricExport { handle, .. } | Record::FabricImport { handle, .. } => {
                Some(*handle)
            }
            _ => None,
        })
        .collect();
    handles.sort();
    handles
}

/// Runs one coordinator action for `pods` as a group, each Pod's coordinator through its
/// own session socket of `agent`, and requires every one to succeed.
fn relay(agent: &FakeAgent, action: &str, pods: &[shim::Pod]) {
    let results = shim::coordinate_group(action, pods, |rank| agent.attach(rank));
    for (pod, result) in pods.iter().zip(results) {
        assert!(
            result.success,
            "coordinator {action} of rank {} failed:\n{}",
            pod.rank, result.stderr
        );
    }
    assert!(agent.fails().is_empty(), "{action}");
}

/// Checkpoints and restores `pods` as a group, as `shim::checkpoint` does for a Pod
/// alone, with a native checkpoint of `pids`, every process of the Pods, in between.
/// Inspection and preparation share the capture's session, which this returns, and the
/// restore has a session of its own.
fn checkpoint_group(pods: &[shim::Pod], pids: &[u32]) -> FakeAgent {
    let capture = FakeAgent::default();
    for action in ["--inspect", "--prepare"] {
        relay(&capture, action, pods);
    }
    shim::native_checkpoint(pids, &[]);
    relay(&FakeAgent::default(), "--restore", pods);
    capture
}

#[test]
fn memory_and_a_multicast_object_shared_by_two_pods_restore_as_a_group() {
    match process::role().as_deref() {
        Some("creator") => return creator(),
        Some("importer") => return importer(),
        _ => {}
    }
    require_fabric();
    // Each Pod has its own control sockets and its own coordinator: rank 0 creates and
    // rank 1 imports.
    let mut pods = [shim::Pod::new(0), shim::Pod::new(1)];
    let creator = pods[0].spawn("creator");
    let importer = pods[1].spawn("importer");
    let mut exported = Vec::new();
    for _ in 0..2 {
        let (bytes, size) = creator.recv::<(Vec<u8>, usize)>();
        importer.send(&(&bytes, size));
        exported.push(FabricHandle(bytes.try_into().unwrap()));
    }
    exported.sort();
    assert_eq!(importer.recv::<String>(), "added");
    for step in ["bind", "map"] {
        for child in [&creator, &importer] {
            child.command(&step);
        }
    }
    // A group without rank 0 holds no creator of rank 1's imports, so its inspection
    // refuses the capture, which leaves the processes as they were.
    let alone = FakeAgent::default();
    let refused = &shim::coordinate_group("--inspect", &pods[1..], |rank| alone.attach(rank))[0];
    assert!(!refused.success);
    for error in ["participant rank 1 pid", "has no exporter in the group"] {
        assert!(refused.stderr.contains(error), "{}", refused.stderr);
    }
    assert_eq!(alone.fails(), [1]);
    let capture = checkpoint_group(&pods, &[creator.pid(), importer.pid()]);
    // Inspection told each agent its rank's FABRIC peers. Rank 1 imports memory and a
    // multicast object from rank 0, so each rank is the other's multicast peer too:
    // {0: {peers: [1], multicast: [1]}, 1: {peers: [0], multicast: [0]}}.
    let peers = capture.value("inspect.fabric-peers").unwrap();
    assert_eq!(
        peers,
        b"\x82\x00\x82\xa5peers\x91\x01\xa9multicast\x91\x01\
          \x01\x82\xa5peers\x91\x00\xa9multicast\x91\x00"
    );
    // Each Pod saved its own records, with the handles that the application passed on.
    let saved = [pods[0].saved(), pods[1].saved()];
    for (state, child) in saved.iter().zip([&creator, &importer]) {
        assert_eq!(state.keys().collect::<Vec<_>>(), [&child.pid()]);
        assert_eq!(handles(&state[&child.pid()]), exported);
    }
    // The leader classified rank 1's memory import from the records of rank 0's creator.
    let mut kinds: Vec<_> = saved[1][&importer.pid()]
        .iter()
        .filter_map(|record| match record {
            Record::FabricImport { kind, .. } => Some(*kind),
            _ => None,
        })
        .collect();
    kinds.sort();
    assert_eq!(
        kinds,
        [Some(FabricKind::Memory), Some(FabricKind::Multicast)]
    );
    for child in [&creator, &importer] {
        child.command(&"restored");
    }
    // Rank 0 exported new handles, which rank 1 imported in place of the checkpointed ones.
    let restored = handles(&pods[0].records()[&creator.pid()]);
    assert_eq!(restored.len(), 2);
    assert!(restored.iter().all(|handle| !exported.contains(handle)));
    assert_eq!(handles(&pods[1].records()[&importer.pid()]), restored);
    for child in [importer, creator] {
        child.send(&"stop");
        child.wait();
    }
}

#[test]
fn handle_exported_before_a_group_checkpoint_imports_the_restored_memory() {
    match process::role().as_deref() {
        Some("owner") => return owner(),
        Some("holder") => return holder(),
        _ => {}
    }
    require_fabric();
    let mut pods = [shim::Pod::new(0), shim::Pod::new(1)];
    let owner = pods[0].spawn("owner");
    let holder = pods[1].spawn("holder");
    // Before the checkpoint, rank 1 imports only the first of rank 0's two allocations.
    let (held, spare, size) = owner.recv::<(Vec<u8>, Vec<u8>, usize)>();
    holder.send(&(&held, size));
    assert_eq!(holder.recv::<String>(), "imported");
    checkpoint_group(&pods, &[owner.pid(), holder.pid()]);
    // An export after the restore returns the handle that replaced the checkpointed one.
    owner.send(&"restored");
    let replaced = owner.recv::<Vec<u8>>();
    assert!(replaced != held && replaced != spare);
    // An application may still pass on a checkpointed handle, so rank 1 imports both of
    // them anew, and the replacement.
    holder.send(&"restored");
    holder.command(&[held, spare, replaced]);
    owner.command(&"written");
    for child in [holder, owner] {
        child.send(&"stop");
        child.wait();
    }
}

/// Creates and exports two FABRIC allocations on GPU 0. After the restore it writes to
/// the second, exports the first again, and reads what the holder wrote to the first.
fn owner() {
    cu!(cuInit(0));
    cuda::make_primary_current(0);
    let properties = memory_properties(0);
    let (held, held_address, size) = cuda::create_mapped(&properties, None);
    let (spare, spare_address, _) = cuda::create_mapped(&properties, None);
    for address in [held_address, spare_address] {
        cuda::write_bytes(address, CONTENTS);
    }
    channel().send(&(export(held), export(spare), size));
    expect("restored");
    cuda::assert_bytes(held_address, CONTENTS, "owner after restore");
    cuda::write_bytes(spare_address, WRITTEN);
    channel().send(&export(held));
    expect("written");
    cuda::assert_bytes(held_address, WRITTEN, "owner after the holder's write");
    channel().send(&"ok");
    expect("stop");
    for (memory, address) in [(held, held_address), (spare, spare_address)] {
        cuda::unmap(address, size);
        cu!(cuMemRelease(memory));
    }
}

/// Holds an import of the owner's first allocation through the checkpoint on GPU 1.
/// After the restore it releases that import and imports the checkpointed handles anew.
fn holder() {
    cu!(cuInit(0));
    cuda::make_primary_current(1);
    let (bytes, size) = channel().recv::<(Vec<u8>, usize)>();
    let memory = import(&bytes);
    let address = cuda::map(memory, size, cuda::device(1));
    cuda::assert_bytes(address, CONTENTS, "holder before checkpoint");
    channel().send(&"imported");
    expect("restored");
    cuda::assert_bytes(address, CONTENTS, "holder after restore");
    cuda::unmap(address, size);
    cu!(cuMemRelease(memory));
    let [held, spare, replaced] = channel().recv::<[Vec<u8>; 3]>();
    // Each import is new to the driver, since this process holds no other import of the
    // memory. A handle that it never imported names the restored memory, not the memory
    // that the checkpoint released: the owner wrote to it after the restore.
    imported(&spare, size, |address| {
        cuda::assert_bytes(address, WRITTEN, "handle that was never imported");
    });
    imported(&replaced, size, |address| {
        cuda::assert_bytes(address, CONTENTS, "handle exported after the restore");
    });
    // So does the handle that this process held through the checkpoint: the owner reads
    // this write. The import stays mapped to the end, because the driver, with or
    // without the shim, fails a read through a later mapping at the address of an
    // unmapped mapping that was written to.
    imported(&held, size, |address| {
        cuda::assert_bytes(address, CONTENTS, "handle that was held");
        cuda::write_bytes(address, WRITTEN);
        channel().send(&"ok");
        expect("stop");
    });
}

/// Imports `bytes`, maps the import on GPU 1 for `body`, and releases it.
fn imported(bytes: &[u8], size: usize, body: impl FnOnce(CUdeviceptr)) {
    let memory = import(bytes);
    let address = cuda::map(memory, size, cuda::device(1));
    body(address);
    cuda::unmap(address, size);
    cu!(cuMemRelease(memory));
}

/// Creates FABRIC memory and a multicast object on GPU 0, and binds a member to it.
fn creator() {
    cu!(cuInit(0));
    cuda::make_primary_current(0);
    let properties = memory_properties(0);
    let (memory, address, size) = cuda::create_mapped(&properties, None);
    cuda::write_bytes(address, CONTENTS);
    let (group, group_size) = multicast_group();
    cu!(cuMulticastAddDevice(group, 0));
    channel().send(&(export(memory), size));
    channel().send(&(export(group), group_size));
    expect("bind");
    let member = member(0, group_size, MEMBER_VALUES[0]);
    cu!(cuMulticastBindMem(group, 0, member, 0, group_size, 0));
    channel().send(&"ok");
    expect("map");
    let multicast_address = cuda::map(group, group_size, cuda::device(0));
    let sum = MEMBER_VALUES.iter().sum();
    assert_eq!(cuda::multimem_sum(multicast_address), sum);
    channel().send(&"ok");
    expect("restored");
    assert_eq!(cuda::multimem_sum(multicast_address), sum);
    cuda::assert_bytes(address, CONTENTS, "creator after restore");
    channel().send(&"ok");
    expect("stop");
    cu!(cuMulticastUnbind(group, 0, 0, group_size));
    cuda::unmap(multicast_address, group_size);
    cu!(cuMemRelease(member));
    cu!(cuMemRelease(group));
    cuda::unmap(address, size);
    cu!(cuMemRelease(memory));
}

/// Maps the creator's memory on GPU 1 before any multicast call, then joins the
/// multicast object with a member of its own.
fn importer() {
    cu!(cuInit(0));
    cuda::make_primary_current(1);
    let (bytes, size) = channel().recv::<(Vec<u8>, usize)>();
    let memory = import(&bytes);
    // cuMemMap and cuMemSetAccess accept either kind, so the import stays unknown.
    let address = cuda::map(memory, size, cuda::device(1));
    cuda::assert_bytes(address, CONTENTS, "importer before checkpoint");
    assert_eq!(import_kinds(), [None]);
    let (bytes, group_size) = channel().recv::<(Vec<u8>, usize)>();
    let group = import(&bytes);
    assert_eq!(import_kinds(), [None, None]);
    cu!(cuMulticastAddDevice(group, 1));
    let mut kinds = import_kinds();
    kinds.sort();
    assert_eq!(kinds, [None, Some(FabricKind::Multicast)]);
    channel().send(&"added");
    expect("bind");
    let member = member(1, group_size, MEMBER_VALUES[1]);
    cu!(cuMulticastBindMem_v2(group, 1, 0, member, 0, group_size, 0));
    channel().send(&"ok");
    expect("map");
    let multicast_address = cuda::map(group, group_size, cuda::device(1));
    let sum = MEMBER_VALUES.iter().sum();
    assert_eq!(cuda::multimem_sum(multicast_address), sum);
    channel().send(&"ok");
    expect("restored");
    let mut kinds = import_kinds();
    kinds.sort();
    assert_eq!(
        kinds,
        [Some(FabricKind::Memory), Some(FabricKind::Multicast)]
    );
    cuda::assert_bytes(address, CONTENTS, "importer after restore");
    assert_eq!(cuda::multimem_sum(multicast_address), sum);
    channel().send(&"ok");
    expect("stop");
    cu!(cuMulticastUnbind(group, 1, 0, group_size));
    cuda::unmap(multicast_address, group_size);
    cu!(cuMemRelease(member));
    cu!(cuMemRelease(group));
    cuda::unmap(address, size);
    cu!(cuMemRelease(memory));
}

/// Passes the memory of `creator` to `importer`, runs `checkpoint` on both once the
/// importer is ready, and has each check the memory after the restore.
fn share_memory_through(
    importer: process::Child,
    checkpoint: impl FnOnce(&process::Child, &process::Child),
) {
    let creator = spawn("creator");
    importer.send(&creator.recv::<(Vec<u8>, usize)>());
    assert_eq!(importer.recv::<String>(), "ready");
    checkpoint(&creator, &importer);
    // The importer writes, and the creator reads what it wrote.
    for child in [&importer, &creator] {
        child.command(&"restored");
    }
    for child in [importer, creator] {
        child.send(&"stop");
        child.wait();
    }
}

/// Creates FABRIC memory on `device`, and after the restore reads what the importer
/// wrote to it.
fn memory_creator(device: i32) {
    cu!(cuInit(0));
    cuda::make_primary_current(device);
    let properties = memory_properties(device);
    let (memory, address, size) = cuda::create_mapped(&properties, None);
    cuda::write_bytes(address, CONTENTS);
    channel().send(&(export(memory), size));
    expect("restored");
    cuda::assert_bytes(address, WRITTEN, "creator after the importer's write");
    channel().send(&"ok");
    expect("stop");
    cuda::unmap(address, size);
    cu!(cuMemRelease(memory));
}

#[test]
fn memory_imported_before_any_context_is_current_maps_and_restores() {
    match process::role().as_deref() {
        Some("creator") => return memory_creator(0),
        Some("importer") => return contextless_importer(),
        _ => {}
    }
    require_fabric();
    share_memory_through(spawn("importer"), |creator, importer| {
        shim::checkpoint(&[creator.pid(), importer.pid()], true);
    });
}

/// Import the creator's memory before this process has a current context.
fn import_without_context() -> (CUmemGenericAllocationHandle, usize) {
    cu!(cuInit(0));
    let mut current = std::ptr::null_mut();
    cu!(cuCtxGetCurrent(&mut current));
    assert!(current.is_null());
    let (bytes, size) = channel().recv::<(Vec<u8>, usize)>();
    (import(&bytes), size)
}

fn contextless_importer() {
    let (memory, size) = import_without_context();
    cuda::make_primary_current(1);
    let address = cuda::map(memory, size, cuda::device(1));
    cuda::assert_bytes(address, CONTENTS, "importer before checkpoint");
    channel().send(&"ready");
    expect("restored");
    assert_eq!(import_kinds(), [Some(FabricKind::Memory)]);
    cuda::assert_bytes(address, CONTENTS, "importer after restore");
    cuda::write_bytes(address, WRITTEN);
    channel().send(&"ok");
    expect("stop");
    cuda::unmap(address, size);
    cu!(cuMemRelease(memory));
}

#[test]
fn unmapped_memory_from_a_hidden_gpu_can_be_mapped_after_restore() {
    match process::role().as_deref() {
        Some("creator") => return memory_creator(0),
        Some("importer") => {
            let (memory, size) = import_without_context();
            assert!(cuda::properties_of(memory).location.id < 0);
            channel().send(&"ready");
            expect("restored");
            cuda::make_primary_current(0);
            let address = cuda::map(memory, size, cuda::device(0));
            cuda::assert_bytes(address, CONTENTS, "first mapping after restore");
            cuda::write_bytes(address, WRITTEN);
            channel().send(&"ok");
            expect("stop");
            cuda::unmap(address, size);
            cu!(cuMemRelease(memory));
            return;
        }
        _ => {}
    }
    require_fabric();
    let gpus = std::env::var("CUDA_VISIBLE_DEVICES").unwrap_or_else(|_| "0,1".into());
    let second = gpus
        .split(',')
        .nth(1)
        .expect("the importer needs a second GPU");
    let importer = process::spawn_with(
        "importer",
        process::Options::default().env("CUDA_VISIBLE_DEVICES", second),
    );
    share_memory_through(importer, |creator, importer| {
        shim::checkpoint(&[creator.pid(), importer.pid()], true);
    });
}

#[test]
fn memory_restored_into_a_process_with_its_gpus_renumbered_stays_on_its_creators_gpu() {
    match process::role().as_deref() {
        Some("creator") => return memory_creator(1),
        Some("importer") => return renumbered_importer(),
        _ => {}
    }
    require_fabric();
    // The creator's GPU, which is device 1 to every process before the checkpoint.
    let creator_gpu = cuda::device_uuid(1);
    share_memory_through(spawn("importer"), |creator, importer| {
        importer.send(&creator_gpu);
        shim::checkpoint_swapping_gpus(&[creator.pid(), importer.pid()], &[importer.pid()]);
    });
}

/// The GPU on which CUDA reports `memory`.
fn reported_gpu(memory: CUmemGenericAllocationHandle) -> [u8; 16] {
    cuda::device_uuid(cuda::properties_of(memory).location.id)
}

/// Maps the creator's memory from GPU 0. The restore gives this process its two GPUs
/// under each other's device number, so its context moves to the creator's GPU, and
/// the creator's GPU becomes device 0.
fn renumbered_importer() {
    cu!(cuInit(0));
    cuda::make_primary_current(0);
    let (bytes, size) = channel().recv::<(Vec<u8>, usize)>();
    let memory = import(&bytes);
    let address = cuda::map(memory, size, cuda::device(0));
    cuda::assert_bytes(address, CONTENTS, "importer before checkpoint");
    let reported = reported_gpu(memory);
    channel().send(&"ready");
    let creator_gpu = channel().recv::<[u8; 16]>();
    expect("restored");
    assert_eq!(cuda::device_uuid(0), creator_gpu, "device 0 after restore");
    cuda::assert_bytes(address, CONTENTS, "importer after restore");
    // A kernel dereferences the address from this process's GPU, which changed.
    cuda::write_bytes(address, &0u32.to_le_bytes());
    cuda::increment(address);
    assert_eq!(cuda::read_u32(address), 1);
    cuda::write_bytes(address, WRITTEN);
    // CUDA reports an import on its creator's GPU, by the number that this process gives
    // that GPU at the time. The shim records that number when it imports the memory, for
    // a V1 multicast binding of the import.
    assert_eq!(reported, creator_gpu, "location before checkpoint");
    assert_eq!(reported_gpu(memory), creator_gpu, "location after restore");
    channel().send(&"ok");
    expect("stop");
    cuda::unmap(address, size);
    cu!(cuMemRelease(memory));
}

#[test]
fn memory_imported_from_another_process_backs_a_multicast_object() {
    match process::role().as_deref() {
        Some("creator") => return backing_creator(),
        Some("importer") => return backing_importer(),
        _ => {}
    }
    require_fabric();
    let creator = spawn("creator");
    let importer = spawn("importer");
    importer.send(&creator.recv::<[(Vec<u8>, usize); 2]>());
    // CUDA decides whether an import can back a multicast object. The shim passes the
    // call on and takes the driver's answer, so the test holds for either one.
    let accepted = importer.recv::<bool>();
    println!("cuMulticastBindMem accepted a FABRIC import as backing: {accepted}");
    if accepted {
        shim::checkpoint(&[creator.pid(), importer.pid()], true);
        importer.command(&"restored");
    }
    for child in [importer, creator] {
        child.send(&"stop");
        child.wait();
    }
}

/// Creates a FABRIC multicast object and the FABRIC memory that backs it on GPU 0, and
/// leaves every multicast call to the importer.
fn backing_creator() {
    cu!(cuInit(0));
    cuda::make_primary_current(0);
    let (group, size) = multicast_group();
    let (memory, address, _) = cuda::create_mapped(&memory_properties(0), Some(size));
    cu!(cuMemsetD32_v2(address, MEMBER_VALUES[0], size / 4));
    cu!(cuCtxSynchronize());
    channel().send(&[(export(group), size), (export(memory), size)]);
    expect("stop");
    cuda::unmap(address, size);
    cu!(cuMemRelease(memory));
    cu!(cuMemRelease(group));
}

/// Imports the multicast object and the creator's memory, adds both GPUs, and binds
/// the import on GPU 0 and a member of its own on GPU 1.
fn backing_importer() {
    cu!(cuInit(0));
    cuda::make_primary_current(1);
    let [(bytes, size), (member_bytes, _)] = channel().recv::<[(Vec<u8>, usize); 2]>();
    let group = import(&bytes);
    let imported = import(&member_bytes);
    for device in [0, 1] {
        cu!(cuMulticastAddDevice(group, device));
    }
    let member = member(1, size, MEMBER_VALUES[1]);
    cu!(cuMulticastBindMem_v2(group, 1, 0, member, 0, size, 0));
    // A V1 binding takes its device from the member, which CUDA reports on GPU 0.
    let status = unsafe { sys::cuMulticastBindMem(group, 0, imported, 0, size, 0) };
    let accepted = status == CUresult::CUDA_SUCCESS;
    let mut kinds = import_kinds();
    kinds.sort();
    if !accepted {
        // The driver refused the call, so the shim learned nothing about the import.
        assert_eq!(kinds, [None, Some(FabricKind::Multicast)], "{status:?}");
        channel().send(&accepted);
        expect("stop");
        cu!(cuMulticastUnbind(group, 1, 0, size));
        cu!(cuMemRelease(member));
        cu!(cuMemRelease(imported));
        cu!(cuMemRelease(group));
        return;
    }
    assert_eq!(
        kinds,
        [Some(FabricKind::Memory), Some(FabricKind::Multicast)]
    );
    let address = cuda::map(group, size, cuda::device(1));
    let sum = MEMBER_VALUES.iter().sum();
    assert_eq!(cuda::multimem_sum(address), sum);
    channel().send(&accepted);
    expect("restored");
    assert_eq!(cuda::multimem_sum(address), sum);
    channel().send(&"ok");
    expect("stop");
    for device in [0, 1] {
        cu!(cuMulticastUnbind(group, device, 0, size));
    }
    cuda::unmap(address, size);
    cu!(cuMemRelease(member));
    cu!(cuMemRelease(imported));
    cu!(cuMemRelease(group));
}

#[test]
fn multicast_object_that_a_process_only_maps_takes_its_kind_from_the_creator() {
    match process::role().as_deref() {
        Some("creator") => return team_creator(),
        Some("importer") => return mapper(),
        _ => {}
    }
    require_fabric();
    let creator = spawn("creator");
    let importer = spawn("importer");
    importer.send(&creator.recv::<(Vec<u8>, usize)>());
    assert_eq!(importer.recv::<String>(), "mapped");
    let manifest = shim::checkpoint(&[creator.pid(), importer.pid()], true);
    let classified = manifest[&importer.pid()].iter().any(|record| {
        matches!(
            record,
            Record::FabricImport {
                kind: Some(FabricKind::Multicast),
                ..
            }
        )
    });
    assert!(classified, "{manifest:?}");
    for child in [&creator, &importer] {
        child.command(&"restored");
    }
    for child in [importer, creator] {
        child.send(&"stop");
        child.wait();
    }
}

/// Adds both GPUs to a FABRIC multicast object and binds a member on each, so another
/// process can map the object without any multicast call of its own.
fn team_creator() {
    cu!(cuInit(0));
    cuda::make_primary_current(0);
    let (group, size) = multicast_group();
    let mut members = Vec::new();
    for device in [0, 1] {
        cu!(cuMulticastAddDevice(group, device));
    }
    for device in [0, 1] {
        // A member is mapped with access for its own GPU only, so it is filled from that GPU.
        cuda::make_primary_current(device);
        let member = member(device, size, MEMBER_VALUES[device as usize]);
        cu!(cuMulticastBindMem_v2(group, device, 0, member, 0, size, 0));
        members.push(member);
    }
    cuda::make_primary_current(0);
    channel().send(&(export(group), size));
    expect("restored");
    channel().send(&"ok");
    expect("stop");
    for (device, member) in [0, 1].into_iter().zip(members) {
        cu!(cuMulticastUnbind(group, device, 0, size));
        cu!(cuMemRelease(member));
    }
    cu!(cuMemRelease(group));
}

/// Imports the multicast object and maps it on GPU 1, which accepts either kind.
fn mapper() {
    cu!(cuInit(0));
    cuda::make_primary_current(1);
    let (bytes, size) = channel().recv::<(Vec<u8>, usize)>();
    let group = import(&bytes);
    let address = cuda::map(group, size, cuda::device(1));
    let sum = MEMBER_VALUES.iter().sum();
    assert_eq!(cuda::multimem_sum(address), sum);
    assert_eq!(import_kinds(), [None]);
    channel().send(&"mapped");
    expect("restored");
    assert_eq!(import_kinds(), [Some(FabricKind::Multicast)]);
    assert_eq!(cuda::multimem_sum(address), sum);
    channel().send(&"ok");
    expect("stop");
    cuda::unmap(address, size);
    cu!(cuMemRelease(group));
}
