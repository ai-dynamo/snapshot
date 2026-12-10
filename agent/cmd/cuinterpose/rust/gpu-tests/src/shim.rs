// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// SPDX-License-Identifier: Apache-2.0

//! The packaged artifacts under test, the control endpoint, and the coordinator.

use crate::process::{self, Child, Options, socket_dir, work_dir};
use crate::{core_abi, cu, cuda, loader, sys};
use cuinterpose_protocol::{
    Manifest, MemoryLocation, Record, Reply, Request, Response, socket_path,
};
use std::env;
use std::ffi::{CStr, c_char, c_int};
use std::fs;
use std::net::Shutdown;
use std::os::fd::{AsRawFd, BorrowedFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{OnceLock, mpsc};
use std::thread;
use std::time::SystemTime;

pub(crate) const BUILD_DIR: &str = "CUINTERPOSE_BUILD_DIR";
const STATE_FILENAME: &str = "cuinterpose.state";

pub struct Artifacts {
    pub frontend: PathBuf,
    pub core: PathBuf,
    pub coordinator: PathBuf,
}

/// One matching packaged build from `CUINTERPOSE_BUILD_DIR`, the test binary's own
/// directory when `make gpu-tests` placed it there, or `agent/cmd/cuinterpose/build`.
pub fn artifacts() -> &'static Artifacts {
    static ARTIFACTS: OnceLock<Artifacts> = OnceLock::new();
    ARTIFACTS.get_or_init(|| {
        let beside_binary = env::current_exe().unwrap().parent().unwrap().to_owned();
        let build = match env::var_os(BUILD_DIR) {
            Some(directory) => PathBuf::from(directory),
            None if beside_binary.join("libcuinterpose.so").is_file() => beside_binary,
            None => Path::new(env!("CARGO_MANIFEST_DIR")).join("../../build"),
        };
        let build = build.canonicalize().unwrap_or(build);
        let artifacts = Artifacts {
            frontend: build.join("libcuinterpose.so"),
            core: build.join("libcuinterpose_core.so"),
            coordinator: build.join("cuinterpose-coordinator"),
        };
        for path in [&artifacts.frontend, &artifacts.core, &artifacts.coordinator] {
            assert!(
                path.is_file(),
                "missing packaged artifact {}",
                path.display()
            );
        }
        artifacts
    })
}

/// Checks that the artifacts, driver, and GPUs meet the suite's requirements.
pub(crate) fn require_test_environment() {
    artifacts();
    cu!(cuInit(0));
    let mut version = 0;
    cu!(cuDriverGetVersion(&mut version));
    assert!(
        version >= 13010,
        "requires a CUDA 13.1+ driver, found {version}"
    );
    let mut count = 0;
    cu!(cuDeviceGetCount(&mut count));
    assert!(count >= 2, "requires two GPUs, found {count}");
    for (device, peer) in [(0, 1), (1, 0)] {
        let mut capable = 0;
        cu!(cuDeviceCanAccessPeer(&mut capable, device, peer));
        assert!(capable != 0, "GPU {device} needs peer access to GPU {peer}");
    }
}

/// Requires CUDA multicast on both GPUs. Scenario processes skip the check, so a test can
/// call this after dispatching its roles.
pub fn require_multicast() {
    if process::role().is_some() {
        return;
    }
    require_test_environment();
    let attribute = sys::CUdevice_attribute::CU_DEVICE_ATTRIBUTE_MULTICAST_SUPPORTED;
    for device in 0..2 {
        assert!(
            cuda::device_attribute(attribute, device) != 0,
            "GPU {device} does not support CUDA multicast"
        );
    }
}

/// Requires POSIX-shareable HOST_NUMA VMM. Scenario processes skip the check.
pub fn require_host_numa() {
    if process::role().is_some() {
        return;
    }
    require_test_environment();
    let properties = cuda::allocation_properties(0, true);
    let mut handle = 0;
    let status =
        unsafe { sys::cuMemCreate(&mut handle, cuda::granularity(&properties), &properties, 0) };
    assert_eq!(
        status,
        sys::CUresult::CUDA_SUCCESS,
        "requires POSIX-shareable HOST_NUMA VMM"
    );
    cu!(cuMemRelease(handle));
}

/// Sends one control request to `pid` and returns its result.
pub fn request(pid: u32, request: &Request) -> Result<Reply, String> {
    request_in(&socket_dir(), pid, request)
}

fn request_in(socket_dir: &Path, pid: u32, request: &Request) -> Result<Reply, String> {
    let connection = connect(socket_dir, pid);
    cuinterpose_protocol::send(&connection, request, None).unwrap();
    let (response, _) = cuinterpose_protocol::receive::<Response>(&connection).unwrap();
    assert_eq!(response.namespace_pid, pid);
    response.result
}

/// Sends one control request whose reply cannot be delivered.
pub fn request_without_reply(pid: u32, request: &Request) {
    let connection = connect(&socket_dir(), pid);
    // The endpoint has received the complete request when its reply fails.
    connection.shutdown(Shutdown::Read).unwrap();
    cuinterpose_protocol::send(&connection, request, None).unwrap();
}

fn connect(socket_dir: &Path, pid: u32) -> UnixStream {
    let path = socket_path(socket_dir, pid);
    let connection = cuinterpose_protocol::connect(&path, process::TIMEOUT).unwrap();
    connection.set_read_timeout(Some(process::TIMEOUT)).unwrap();
    connection
}

/// The records `pid` currently reports.
pub fn records(pid: u32) -> Vec<Record> {
    records_in(&socket_dir(), pid)
}

fn records_in(socket_dir: &Path, pid: u32) -> Vec<Record> {
    match request_in(socket_dir, pid, &Request::Inspect { namespace_pid: pid }) {
        Ok(Reply::Inspection { records }) => records,
        other => panic!("inspect {pid}: {other:?}"),
    }
}

/// The recorded location of the allocation behind the tracked mapping at `address`.
/// Converted mallocs and their IPC imports cannot be retained, so tests read their
/// tracking from the shim's records.
pub fn mapped_location(pid: u32, address: sys::CUdeviceptr) -> MemoryLocation {
    let records = records(pid);
    let mapped = records
        .iter()
        .find_map(|record| match record {
            Record::Mapping {
                allocation,
                address: start,
                ..
            } if *start == address => Some(*allocation),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no tracked mapping at {address:#x}"));
    records
        .into_iter()
        .find_map(|record| match record {
            Record::Allocation {
                allocation,
                location,
                ..
            } if allocation == mapped => Some(location),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no allocation record for the mapping at {address:#x}"))
}

pub struct Coordinated {
    pub success: bool,
    pub stderr: String,
}

/// Runs one coordinator action for `pids` without checking its result.
pub fn coordinate(action: &str, pids: &[u32], checkpoint_dir: Option<&Path>) -> Coordinated {
    let command = coordinator(action, &socket_dir(), pids, checkpoint_dir);
    finish(Child::start(command, format!("coordinator {action}"), None))
}

fn coordinator(
    action: &str,
    socket_dir: &Path,
    pids: &[u32],
    checkpoint_dir: Option<&Path>,
) -> Command {
    let mut command = Command::new(&artifacts().coordinator);
    command
        .env_remove("LD_PRELOAD")
        .arg(action)
        .arg("--socket-dir")
        .arg(socket_dir);
    if let Some(directory) = checkpoint_dir {
        command.arg("--checkpoint-dir").arg(directory);
    }
    for pid in pids {
        command.arg("--process").arg(pid.to_string());
    }
    command
}

fn finish(mut coordinator: Child) -> Coordinated {
    let (status, _, stderr) = coordinator.finish();
    Coordinated {
        success: status.success(),
        stderr,
    }
}

/// One Pod of a group on this node. Its processes create their control sockets in a
/// directory of the Pod's own, where only the Pod's own coordinator looks for them, and
/// that coordinator runs as the relay of the Pod's rank.
pub struct Pod {
    pub rank: u32,
    socket_dir: PathBuf,
    checkpoint_dir: PathBuf,
    pids: Vec<u32>,
}

impl Pod {
    pub fn new(rank: u32) -> Self {
        let directory = work_dir().join(format!("pod-{rank}"));
        let [socket_dir, checkpoint_dir] = ["sockets", "checkpoint"].map(|name| {
            let directory = directory.join(name);
            fs::create_dir_all(&directory).unwrap();
            directory
        });
        Self {
            rank,
            socket_dir,
            checkpoint_dir,
            pids: Vec::new(),
        }
    }

    /// Starts `role` as a process of this Pod.
    pub fn spawn(&mut self, role: &str) -> Child {
        let options = Options::default().socket_dir(&self.socket_dir);
        let child = process::spawn_with(role, options);
        self.pids.push(child.pid());
        child
    }

    /// The records that each process of this Pod currently reports.
    pub fn records(&self) -> Manifest {
        let pids = self.pids.iter();
        pids.map(|&pid| (pid, records_in(&self.socket_dir, pid)))
            .collect()
    }

    /// The records that this Pod's coordinator saved at `--prepare`.
    pub fn saved(&self) -> Manifest {
        let state = fs::read(self.checkpoint_dir.join(STATE_FILENAME)).unwrap();
        cuinterpose_protocol::decode(&state).unwrap()
    }
}

/// Runs one coordinator action for every Pod of a group at once, without checking the
/// results. Each Pod's coordinator is the relay of its rank, as its agent would start it,
/// and `session` returns the relay's end of the session socket that the agent serves.
pub fn coordinate_group(
    action: &str,
    pods: &[Pod],
    session: impl Fn(u32) -> UnixStream,
) -> Vec<Coordinated> {
    let ranks: Vec<_> = pods.iter().map(|pod| pod.rank.to_string()).collect();
    let deadline = SystemTime::now() + 2 * process::TIMEOUT;
    let deadline = deadline.duration_since(SystemTime::UNIX_EPOCH).unwrap();
    let coordinators: Vec<_> = pods
        .iter()
        .map(|pod| {
            let checkpoint_dir = (action != "--inspect").then_some(&*pod.checkpoint_dir);
            let mut command = coordinator(action, &pod.socket_dir, &pod.pids, checkpoint_dir);
            let session = session(pod.rank);
            let inherited = session.as_raw_fd();
            command
                .args(["--session-fd", &inherited.to_string()])
                .args(["--rank", &pod.rank.to_string()])
                .args(["--relay-ranks", &ranks.join(",")])
                .args(["--deadline", &deadline.as_secs().to_string()]);
            // SAFETY: fcntl is async-signal-safe, and the descriptor stays open until
            // spawn returns.
            unsafe {
                command.pre_exec(move || {
                    let fd = BorrowedFd::borrow_raw(inherited);
                    rustix::io::fcntl_setfd(fd, rustix::io::FdFlags::empty())?;
                    Ok(())
                });
            }
            let name = format!("coordinator {action} rank {}", pod.rank);
            Child::start(command, name, None)
        })
        .collect();
    coordinators.into_iter().map(finish).collect()
}

/// Prepares and restores `pids`, with a native CUDA checkpoint in between if requested,
/// and returns the saved records. Every target must be idle in CUDA. A native
/// checkpoint locks the targets' CUDA, so only the test process can run one.
pub fn checkpoint(pids: &[u32], native: bool) -> Manifest {
    checkpoint_with(pids, native.then_some(&[]))
}

/// As `checkpoint` with a native checkpoint whose restore gives each process of `swapped`
/// GPU 0 as device 1 and GPU 1 as device 0, as a restore onto other GPUs renumbers them.
pub fn checkpoint_swapping_gpus(pids: &[u32], swapped: &[u32]) -> Manifest {
    checkpoint_with(pids, Some(swapped))
}

fn checkpoint_with(pids: &[u32], native: Option<&[u32]>) -> Manifest {
    let directory = tempfile::Builder::new()
        .prefix("checkpoint-")
        .tempdir_in(work_dir())
        .unwrap();
    for action in ["--prepare", "--restore"] {
        let result = coordinate(action, pids, Some(directory.path()));
        assert!(
            result.success,
            "coordinator {action} failed:\n{}",
            result.stderr
        );
        if action == "--prepare"
            && let Some(swapped) = native
        {
            native_checkpoint(pids, swapped);
        }
    }
    let state = fs::read(directory.path().join(STATE_FILENAME)).unwrap();
    cuinterpose_protocol::decode(&state).unwrap()
}

type Step<T> = unsafe extern "C" fn(c_int, *mut T) -> sys::CUresult;

/// Locks, checkpoints, restores, and unlocks every target in turn. The restore gives
/// each target of `swapped` its two GPUs under each other's device number.
pub fn native_checkpoint(pids: &[u32], swapped: &[u32]) {
    assert!(
        process::role().is_none(),
        "run native checkpoints from the test process"
    );
    let targets = pids.to_vec();
    let swapped = swapped.to_vec();
    let (done, finished) = mpsc::channel();
    // A driver call that never returns must fail the test instead of hanging the binary.
    thread::spawn(move || {
        let lock = sys::CUcheckpointLockArgs {
            timeoutMs: 60_000,
            reserved0: 0,
            reserved1: [0; 7],
        };
        // SAFETY: all-zero values are the default arguments of the remaining steps.
        let (checkpoint, restore, unlock) = unsafe { std::mem::zeroed() };
        step(c"cuCheckpointProcessLock", &targets, lock);
        step::<sys::CUcheckpointCheckpointArgs>(
            c"cuCheckpointProcessCheckpoint",
            &targets,
            checkpoint,
        );
        // Each pair names a GPU that was checkpointed and the GPU that takes its place.
        let [first, second] = [0, 1].map(|device| sys::CUuuid {
            bytes: cuda::device_uuid(device).map(|byte| c_char::from_ne_bytes([byte])),
        });
        let mut pairs =
            [(first, second), (second, first)].map(|(old, new)| sys::CUcheckpointGpuPair {
                oldUuid: old,
                newUuid: new,
            });
        for &pid in &targets {
            let mut restore: sys::CUcheckpointRestoreArgs = restore;
            if swapped.contains(&pid) {
                restore.gpuPairs = pairs.as_mut_ptr();
                restore.gpuPairsCount = pairs.len() as u32;
            }
            step(c"cuCheckpointProcessRestore", &[pid], restore);
        }
        step::<sys::CUcheckpointUnlockArgs>(c"cuCheckpointProcessUnlock", &targets, unlock);
        done.send(()).unwrap();
    });
    finished
        .recv_timeout(process::TIMEOUT)
        .unwrap_or_else(|error| panic!("native checkpoint of {pids:?} did not finish: {error}"));
}

fn step<T>(name: &CStr, pids: &[u32], mut arguments: T) {
    // cudarc does not bind the cuCheckpointProcess* entry points.
    let address = core_abi::driver_symbol(name);
    assert!(!address.is_null(), "missing {name:?}");
    let function: Step<T> = loader::cast(address);
    for &pid in pids {
        let status = unsafe { function(pid as c_int, &mut arguments) };
        assert_eq!(
            status,
            sys::CUresult::CUDA_SUCCESS,
            "{name:?} for PID {pid}"
        );
    }
}
