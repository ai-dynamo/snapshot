// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// SPDX-License-Identifier: Apache-2.0

//! Run the coordinator against scripted participants on real Unix sockets.

#[path = "../src/fake_agent.rs"]
mod fake_agent;
#[path = "../src/test_records.rs"]
mod test_records;

use cudarc::driver::sys::CUmemAllocationHandleType;
use cuinterpose_protocol::{
    self as protocol, AllocationOwner, AllocationReference, FABRIC_HANDLE_BYTES, FabricHandle,
    FabricKind, FabricReplacement, ImportKind, Manifest, NamespacePid, Operation, Record, Reply,
    Request, Response,
};
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};
use test_records::{
    A, A2, M, allocation, binding, mapping, multicast, multicast_mapping, shared, with,
};

const BINARY: &str = env!("CARGO_BIN_EXE_cuinterpose-coordinator");
/// The steps of each mode, without arguments: these participants hold no carrier
/// allocations and no FABRIC handles unless a test says otherwise.
const PREPARE: [Operation; 3] = [
    Operation::PrepareMulticast,
    Operation::SaveAllocations { owners: Vec::new() },
    Operation::PrepareUnicast,
];
const RESTORE: [Operation; 6] = [
    Operation::LoadAllocations,
    Operation::RestoreUnicast {
        replacements: Vec::new(),
    },
    Operation::RestoreMulticastCreators,
    Operation::RestoreMulticastImporters {
        replacements: Vec::new(),
    },
    Operation::RestoreMulticastDevices,
    Operation::RestoreMulticastBindings,
];

/// Bounds every wait that correct code ends promptly, including the coordinator's control
/// and carrier timeouts, only so that a hang fails instead of stalling the suite. No test
/// waits for it to expire. `finish` waits twice as long, so a coordinator stuck on an
/// unexpected request exits first and the harness reports its diagnostics.
const HANG_TIMEOUT: Duration = Duration::from_secs(60);

/// The agent passes the mount namespace, binary, and root descriptors before the
/// checkpoint directory, so the coordinator inherits the directory as descriptor 6.
const CHECKPOINT_FD: RawFd = 6;

/// The agent passes the session socket of a group member's relay as this descriptor.
const SESSION_FD: RawFd = 7;

/// SaveAllocations owners expected by participants 1 and 2.
type Owners = [Vec<AllocationOwner>; 2];

/// Record requests, whose names appear in coordinator diagnostics.
#[derive(Clone, Copy, Debug)]
enum RecordRequest {
    Inspect,
    BeginCheckpoint,
}

impl RecordRequest {
    fn request(self, namespace_pid: NamespacePid) -> Request {
        match self {
            Self::Inspect => Request::Inspect { namespace_pid },
            Self::BeginCheckpoint => Request::BeginCheckpoint {
                namespace_pid,
                imports: Vec::new(),
            },
        }
    }
}

fn inspection(records: Vec<Record>) -> Result<Reply, String> {
    Ok(Reply::Inspection { records })
}

/// A successful reply to `operation` that copied `bytes` and replaced no handles.
fn completed(operation: &Operation, bytes: u64) -> Result<Reply, String> {
    Ok(match operation {
        Operation::SaveAllocations { .. } => Reply::Saved { bytes },
        Operation::LoadAllocations => Reply::Loaded {
            bytes,
            replacements: Vec::new(),
        },
        Operation::RestoreMulticastCreators => Reply::MulticastRecreated {
            replacements: Vec::new(),
        },
        _ => Reply::Completed,
    })
}

/// `operation` as a participant receives it: with its own owners at SaveAllocations,
/// and with every replacement so far at the steps that import FABRIC handles.
fn addressed(
    operation: &Operation,
    owners: Vec<AllocationOwner>,
    replacements: &[FabricReplacement],
) -> Operation {
    let replacements = replacements.to_vec();
    match operation {
        Operation::SaveAllocations { .. } => Operation::SaveAllocations { owners },
        Operation::RestoreUnicast { .. } => Operation::RestoreUnicast { replacements },
        Operation::RestoreMulticastImporters { .. } => {
            Operation::RestoreMulticastImporters { replacements }
        }
        other => other.clone(),
    }
}

fn owner(owner_pid: NamespacePid, allocation: AllocationReference) -> AllocationOwner {
    AllocationOwner {
        allocation,
        owner_pid,
    }
}

fn reply(connection: UnixStream, namespace_pid: NamespacePid, result: Result<Reply, String>) {
    let response = Response {
        namespace_pid,
        result,
    };
    protocol::send(&connection, &response, None).unwrap();
}

/// Pass `directory` to the coordinator as descriptor `CHECKPOINT_FD` and return the path
/// that names it there, as the agent does.
fn inherit(command: &mut Command, directory: &OwnedFd) -> PathBuf {
    pass(command, directory, CHECKPOINT_FD);
    PathBuf::from(format!("/proc/self/fd/{CHECKPOINT_FD}"))
}

/// Pass `descriptor` to the coordinator as descriptor `number`.
fn pass(command: &mut Command, descriptor: &OwnedFd, number: RawFd) {
    // A number above every descriptor that the coordinator receives keeps one dup2 from
    // replacing the source of another.
    let descriptor = rustix::io::fcntl_dupfd_cloexec(descriptor, 64).unwrap();
    let duplicate = move || {
        // dup2 and fcntl take raw numbers, so `number` need not be open before dup2.
        // SAFETY: the closure owns `descriptor`, which stays open.
        if unsafe { libc::dup2(descriptor.as_raw_fd(), number) } == -1 {
            return Err(std::io::Error::last_os_error());
        }
        // The coordinator inherits the descriptor only without close-on-exec.
        // SAFETY: F_SETFD only clears the flags of the descriptor dup2 just made.
        if unsafe { libc::fcntl(number, libc::F_SETFD, 0) } == -1 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    };
    // SAFETY: The child calls only dup2 and fcntl, which are async-signal-safe, between
    // fork and exec.
    unsafe { command.pre_exec(duplicate) };
}

/// Coordinator process, killed on drop. A panic before `finish` returns also prints its stderr.
struct Coordinator(Child);

impl Coordinator {
    fn spawn(command: &mut Command, carrier_timeout: Duration) -> Self {
        let timeout = HANG_TIMEOUT.as_secs().to_string();
        let carrier_timeout = carrier_timeout.as_secs().to_string();
        Self(
            command
                .env("SNAPSHOT_CONTROL_TIMEOUT_SECONDS", &timeout)
                .env("SNAPSHOT_CARRIER_TIMEOUT_SECONDS", &carrier_timeout)
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        )
    }

    /// Wait for exit and return the exit status and stderr.
    fn finish(&mut self) -> (ExitStatus, String) {
        let deadline = Instant::now() + 2 * HANG_TIMEOUT;
        let status = loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "coordinator did not exit");
            std::thread::sleep(Duration::from_millis(10));
        };
        let mut stderr = String::new();
        let mut pipe = self.0.stderr.take().unwrap();
        pipe.read_to_string(&mut stderr).unwrap();
        (status, stderr)
    }
}

impl Drop for Coordinator {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
        if std::thread::panicking()
            && let Some(mut pipe) = self.0.stderr.take()
        {
            let mut stderr = String::new();
            let _ = pipe.read_to_string(&mut stderr);
            eprintln!("coordinator stderr:\n{stderr}");
        }
    }
}

/// Participants 1 and 2 listen in a private socket directory and answer as scripted.
struct Harness {
    directory: tempfile::TempDir,
    state: PathBuf,
    listeners: BTreeMap<NamespacePid, UnixListener>,
    /// If set, coordinators reach the state's directory through this inherited descriptor
    /// instead of its path.
    inherited: Option<OwnedFd>,
    /// The coordinator's wait for a SaveAllocations or LoadAllocations reply.
    carrier_timeout: Duration,
    /// If set, the coordinator's errors name the full request of a failed exchange.
    debug: bool,
    /// If set, the coordinator runs as a relay of a group, through this agent.
    agent: Option<fake_agent::FakeAgent>,
    /// The ranks that run a relay. The coordinator is the relay of the last one, and
    /// the test plays any other.
    relays: Vec<u32>,
}

impl Harness {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let state = directory.path().join("cuinterpose.state");
        let listeners = [1, 2]
            .into_iter()
            .map(|pid| {
                let endpoint = protocol::socket_path(directory.path(), pid);
                (pid, UnixListener::bind(endpoint).unwrap())
            })
            .collect();
        Self {
            directory,
            state,
            listeners,
            inherited: None,
            carrier_timeout: HANG_TIMEOUT,
            debug: false,
            agent: None,
            relays: vec![0],
        }
    }

    fn endpoint(&self, pid: NamespacePid) -> PathBuf {
        protocol::socket_path(self.directory.path(), pid)
    }

    fn participant(&self, pid: NamespacePid) -> String {
        format!("participant {pid} ({})", self.endpoint(pid).display())
    }

    fn assert_no_request(&self, message: &str, timeout: Duration) {
        let mut listeners: Vec<_> = self
            .listeners
            .values()
            .map(|listener| PollFd::new(listener, PollFlags::IN))
            .collect();
        let pending = poll(&mut listeners, Some(&Timespec::try_from(timeout).unwrap())).unwrap();
        assert_eq!(pending, 0, "{message}");
    }

    /// Run one action, which must succeed or fail with every diagnostic in `errors`.
    /// Returns its exit status.
    fn coordinator(&self, mode: &str, errors: &[&str], script: impl FnOnce(&mut Child)) -> i32 {
        let mut command = Command::new(BINARY);
        command
            .args([mode, "--socket-dir"])
            .arg(self.directory.path())
            .args(["--process", "1", "--process", "2"]);
        if mode != "--inspect" {
            let checkpoint_dir = match &self.inherited {
                Some(directory) => inherit(&mut command, directory),
                None => self.state.parent().unwrap().to_owned(),
            };
            command.arg("--checkpoint-dir").arg(checkpoint_dir);
        }
        if let Some(agent) = &self.agent {
            let rank = *self.relays.last().unwrap();
            let relays: Vec<_> = self.relays.iter().map(u32::to_string).collect();
            pass(&mut command, &OwnedFd::from(agent.attach(rank)), SESSION_FD);
            let deadline = std::time::SystemTime::now() + 2 * HANG_TIMEOUT;
            let deadline = deadline.duration_since(std::time::UNIX_EPOCH).unwrap();
            command
                .args(["--session-fd", &SESSION_FD.to_string()])
                .args(["--rank", &rank.to_string()])
                .args(["--relay-ranks", &relays.join(",")])
                .args(["--deadline", &deadline.as_secs().to_string()]);
        }
        // The coordinator runs in the workload's root, where TMPDIR may be missing or on
        // another filesystem, so publication must create its temporary file in the
        // checkpoint directory.
        command.env("TMPDIR", self.directory.path().join("missing"));
        let debug = if self.debug { "1" } else { "0" };
        command.env("CUINTERPOSE_COORDINATOR_DEBUG", debug);
        let had_state = self.state.exists();
        let mut coordinator = Coordinator::spawn(&mut command, self.carrier_timeout);
        script(&mut coordinator.0);
        let (status, stderr) = coordinator.finish();
        // The coordinator has exited, so a retry or a later phase would already be queued.
        let unexpected = format!("request after the coordinator exited: {stderr}");
        self.assert_no_request(&unexpected, Duration::ZERO);
        let code = status.code().expect("a signal ended the coordinator");
        if errors.is_empty() {
            assert!(status.success(), "{stderr}");
            return code;
        }
        assert!(!status.success(), "{stderr}");
        for error in errors {
            assert!(stderr.contains(error), "{error:?} not in {stderr:?}");
        }
        if mode == "--prepare" {
            assert_eq!(
                self.state.exists(),
                had_state,
                "failed preparation changed state"
            );
        }
        code
    }

    /// Accept participant `pid`'s next connection and check its request.
    fn request(&self, pid: NamespacePid, expected: Request) -> UnixStream {
        let timeout = HANG_TIMEOUT;
        let listener = &self.listeners[&pid];
        let mut pending = [PollFd::new(listener, PollFlags::IN)];
        let ready = poll(&mut pending, Some(&Timespec::try_from(timeout).unwrap())).unwrap();
        assert_eq!(ready, 1, "no {expected:?} request for {pid}");
        let (connection, _) = listener.accept().unwrap();
        connection.set_read_timeout(Some(timeout)).unwrap();
        connection.set_write_timeout(Some(timeout)).unwrap();
        let (request, descriptor): (Request, _) = protocol::receive(&connection).unwrap();
        assert_eq!(request, expected);
        // The coordinator passes no descriptor with any request.
        assert!(descriptor.is_none(), "{expected:?} came with a descriptor");
        connection
    }

    fn execute(
        &self,
        pid: NamespacePid,
        operation: &Operation,
        owners: Vec<AllocationOwner>,
    ) -> UnixStream {
        let expected = Request::Execute {
            namespace_pid: pid,
            operation: addressed(operation, owners, &[]),
        };
        self.request(pid, expected)
    }

    /// Answer one Inspect or BeginCheckpoint request per participant, in PID order.
    fn answer(&self, kind: RecordRequest, participants: &[Vec<Record>; 2]) {
        for (pid, records) in (1..).zip(participants) {
            let connection = self.request(pid, kind.request(pid));
            reply(connection, pid, inspection(records.clone()));
        }
    }

    /// Answer the Inspect and BeginCheckpoint requests that start preparation, with the
    /// same records, which hold no FABRIC import of unknown kind.
    fn begin(&self, participants: &[Vec<Record>; 2]) {
        self.answer(RecordRequest::Inspect, participants);
        self.answer(RecordRequest::BeginCheckpoint, participants);
    }

    fn phase(&self, operation: &Operation) {
        self.phase_with(operation, [0, 0], &Owners::default());
    }

    /// Complete one phase, holding participant 1's reply until participant 2 replies.
    fn phase_with(&self, operation: &Operation, carrier: [u64; 2], owners: &Owners) {
        let [first, second] = owners.clone();
        // Accepting both requests before any reply detects serial dispatch.
        let held = self.execute(1, operation, first);
        let other = self.execute(2, operation, second);
        reply(other, 2, completed(operation, carrier[1]));
        self.assert_no_request(
            "advanced before every participant replied",
            Duration::from_millis(100),
        );
        reply(held, 1, completed(operation, carrier[0]));
    }

    fn prepare(&self, participants: &[Vec<Record>; 2], owners: &Owners, saved: [u64; 2]) {
        self.coordinator("--prepare", &[], |_| {
            self.begin(participants);
            for operation in &PREPARE {
                let save = matches!(operation, Operation::SaveAllocations { .. });
                let carrier = if save { saved } else { [0, 0] };
                self.phase_with(operation, carrier, owners);
            }
        });
    }

    /// Restore `participants`, then report `restored` when inspected again.
    fn restore(
        &self,
        participants: &[Vec<Record>; 2],
        loaded: [u64; 2],
        restored: &[Vec<Record>; 2],
        errors: &[&str],
    ) {
        self.coordinator("--restore", errors, |_| {
            self.answer(RecordRequest::Inspect, participants);
            for operation in &RESTORE {
                let load = matches!(operation, Operation::LoadAllocations);
                let carrier = if load { loaded } else { [0, 0] };
                self.phase_with(operation, carrier, &Owners::default());
            }
            self.answer(RecordRequest::Inspect, restored);
        });
    }

    fn write_state(&self, participants: &[Vec<Record>; 2]) {
        let [first, second] = participants.clone();
        let manifest = Manifest::from([(1, first), (2, second)]);
        std::fs::write(&self.state, protocol::encode(&manifest).unwrap()).unwrap();
    }
}

// Command line.

#[test]
fn invalid_arguments_fail_without_contacting_participants() {
    let harness = Harness::new();
    let dir = harness.directory.path().to_str().unwrap();
    // A usage error exits with 2, and an argument that the coordinator itself refuses
    // with 1.
    let cases: [(&[&str], &[&str], i32); 6] = [
        (
            &["--prepare", "--socket-dir", dir, "--process", "1"],
            &["required arguments", "--checkpoint-dir"],
            2,
        ),
        (
            &[
                "--inspect",
                "--prepare",
                "--socket-dir",
                dir,
                "--process",
                "1",
            ],
            &["cannot be used with", "--inspect", "--prepare"],
            2,
        ),
        (
            &[
                "--checkpoint-dir",
                "/tmp",
                "--socket-dir",
                dir,
                "--process",
                "1",
            ],
            &["an action is required"],
            1,
        ),
        (
            &["--inspect", "--socket-dir", "relative", "--process", "1"],
            &["--socket-dir must be an absolute path"],
            1,
        ),
        (
            &["--inspect", "--socket-dir", dir, "--process", "0"],
            &["invalid value '0'", "--process"],
            2,
        ),
        (
            &[
                "--inspect",
                "--socket-dir",
                dir,
                "--process",
                "1",
                "--process",
                "1",
            ],
            &["duplicate namespace PID"],
            1,
        ),
    ];
    for (args, errors, code) in cases {
        let (status, stderr) =
            Coordinator::spawn(Command::new(BINARY).args(args), HANG_TIMEOUT).finish();
        assert_eq!(status.code(), Some(code), "{args:?}: {stderr}");
        for error in errors {
            assert!(
                stderr.contains(error),
                "{args:?}: {error:?} not in {stderr:?}"
            );
        }
        harness.assert_no_request("invalid arguments contacted a participant", Duration::ZERO);
    }
}

#[test]
fn prepare_fails_without_overwriting_existing_state_file() {
    let harness = Harness::new();
    std::fs::write(&harness.state, "previous checkpoint").unwrap();
    let error = format!("{} already exists", harness.state.display());
    harness.coordinator("--prepare", &[&error], |_| {});
    assert_eq!(
        std::fs::read(&harness.state).unwrap(),
        b"previous checkpoint"
    );
}

#[test]
fn prepare_and_restore_reach_checkpoint_directory_through_inherited_descriptor() {
    let mut harness = Harness::new();
    // Like the agent's os.Open, this opens the directory read-only and close-on-exec.
    harness.inherited = Some(File::open(harness.directory.path()).unwrap().into());
    let participants = [vec![allocation(), mapping()], vec![]];
    harness.prepare(&participants, &Owners::default(), [0, 0]);
    let published = std::fs::read(&harness.state).unwrap();
    let saved: Manifest = protocol::decode(&published).unwrap();
    assert_eq!(saved, (1..).zip(participants.clone()).collect::<Manifest>());
    harness.restore(&participants, [0, 0], &participants, &[]);
    let error = format!("/proc/self/fd/{CHECKPOINT_FD}/cuinterpose.state already exists");
    harness.coordinator("--prepare", &[&error], |_| {});
    assert_eq!(std::fs::read(&harness.state).unwrap(), published);
}

// Record requests.

#[test]
fn inspect_requests_records_from_every_participant() {
    let harness = Harness::new();
    harness.coordinator("--inspect", &[], |_| {
        let participants = [vec![shared(), mapping()], vec![shared()]];
        harness.answer(RecordRequest::Inspect, &participants);
    });
}

#[test]
fn invalid_topology_fails_inspect_and_prepare_before_any_phase() {
    let harness = Harness::new();
    let error = "participant 1: invalid mapping or mapping out of bounds";
    let participants = [
        vec![allocation(), with!(mapping(), Mapping.size = 8192)],
        vec![],
    ];
    // Preparation refuses at Inspect, before BeginCheckpoint freezes any participant.
    for mode in ["--inspect", "--prepare"] {
        harness.coordinator(mode, &[error], |_| {
            harness.answer(RecordRequest::Inspect, &participants);
        });
    }
    // It validates again after BeginCheckpoint.
    harness.coordinator("--prepare", &[error], |_| {
        harness.answer(RecordRequest::Inspect, &[vec![], vec![]]);
        harness.answer(RecordRequest::BeginCheckpoint, &participants);
    });
}

#[test]
fn record_request_error_or_wrong_reply_names_participant() {
    let harness = Harness::new();
    let cases = [
        (
            "--prepare",
            RecordRequest::BeginCheckpoint,
            Err("cannot freeze registry".to_owned()),
            "cannot freeze registry",
        ),
        (
            "--inspect",
            RecordRequest::Inspect,
            completed(&Operation::PrepareMulticast, 0),
            "expected inspection reply, actual Completed",
        ),
    ];
    for (mode, kind, result, detail) in cases {
        let participant = harness.participant(2);
        // The coordinator names the request once, before the participant.
        let error = format!("cuinterpose-coordinator: {kind:?}: {participant}: {detail}");
        harness.coordinator(mode, &[&error], |_| {
            if mode == "--prepare" {
                harness.answer(RecordRequest::Inspect, &[vec![], vec![]]);
            }
            reply(harness.request(1, kind.request(1)), 1, inspection(vec![]));
            reply(harness.request(2, kind.request(2)), 2, result);
        });
    }
}

#[test]
fn missing_participant_socket_fails_with_connect_error() {
    let mut harness = Harness::new();
    harness.listeners.remove(&2);
    std::fs::remove_file(harness.endpoint(2)).unwrap();
    let participant = harness.participant(2);
    // Only a debug coordinator names the request.
    for (debug, request) in [(false, ""), (true, "Inspect { namespace_pid: 2 }: ")] {
        harness.debug = debug;
        let error =
            format!("cuinterpose-coordinator: Inspect: {participant}: {request}connect failed: ");
        harness.coordinator("--inspect", &[&error], |_| {
            let connection = harness.request(1, RecordRequest::Inspect.request(1));
            reply(connection, 1, inspection(vec![]));
        });
    }
}

// Exit status.

/// The status of a preparation that failed before it started any BeginCheckpoint exchange.
const SOURCE_UNCHANGED: i32 = 3;

#[test]
fn prepare_that_fails_before_any_begin_checkpoint_exits_with_its_own_status() {
    let harness = Harness::new();
    let none = [vec![], vec![]];
    let invalid = [
        vec![allocation(), with!(mapping(), Mapping.size = 8192)],
        vec![],
    ];
    let refused = |harness: &Harness, kind: RecordRequest| {
        reply(
            harness.request(1, kind.request(1)),
            1,
            Err("refused".into()),
        );
    };
    // A participant refuses the inspection that starts preparation.
    let status = harness.coordinator("--prepare", &["Inspect: ", "refused"], |_| {
        refused(&harness, RecordRequest::Inspect);
    });
    assert_eq!(status, SOURCE_UNCHANGED);
    // The coordinator refuses the inspected topology.
    let status = harness.coordinator("--prepare", &["invalid mapping"], |_| {
        harness.answer(RecordRequest::Inspect, &invalid);
    });
    assert_eq!(status, SOURCE_UNCHANGED);
    // The same failures of an inspection alone, or of a restore, keep the usual status.
    harness.write_state(&none);
    for mode in ["--inspect", "--restore"] {
        let status = harness.coordinator(mode, &["Inspect: ", "refused"], |_| {
            refused(&harness, RecordRequest::Inspect);
        });
        assert_eq!(status, 1, "{mode}");
    }
    // The state file exists, so preparation contacts no participant.
    let status = harness.coordinator("--prepare", &["already exists"], |_| {});
    assert_eq!(status, SOURCE_UNCHANGED);
}

#[test]
fn prepare_that_fails_from_its_first_begin_checkpoint_on_exits_with_the_usual_status() {
    let harness = Harness::new();
    let none = [vec![], vec![]];
    let invalid = [
        vec![allocation(), with!(mapping(), Mapping.size = 8192)],
        vec![],
    ];
    // The first participant refuses BeginCheckpoint.
    let status = harness.coordinator("--prepare", &["BeginCheckpoint: ", "refused"], |_| {
        harness.answer(RecordRequest::Inspect, &none);
        let connection = harness.request(1, RecordRequest::BeginCheckpoint.request(1));
        reply(connection, 1, Err("refused".into()));
    });
    assert_eq!(status, 1);
    // The coordinator refuses the topology that BeginCheckpoint froze.
    let status = harness.coordinator("--prepare", &["invalid mapping"], |_| {
        harness.answer(RecordRequest::Inspect, &none);
        harness.answer(RecordRequest::BeginCheckpoint, &invalid);
    });
    assert_eq!(status, 1);
    // A later step fails.
    let status = harness.coordinator("--prepare", &["PrepareMulticast: ", "refused"], |_| {
        harness.begin(&none);
        let [first, second] =
            [1, 2].map(|pid| harness.execute(pid, &Operation::PrepareMulticast, vec![]));
        reply(first, 1, Err("refused".into()));
        reply(second, 2, completed(&Operation::PrepareMulticast, 0));
    });
    assert_eq!(status, 1);
    // The first exchange counts once it starts, even if no request arrives: the socket
    // of participant 1 is gone by then.
    let error = format!(
        "BeginCheckpoint: {}: connect failed",
        harness.participant(1)
    );
    let status = harness.coordinator("--prepare", &[&error], |_| {
        let connection = harness.request(1, RecordRequest::Inspect.request(1));
        std::fs::remove_file(harness.endpoint(1)).unwrap();
        reply(connection, 1, inspection(vec![]));
        let connection = harness.request(2, RecordRequest::Inspect.request(2));
        reply(connection, 2, inspection(vec![]));
    });
    assert_eq!(status, 1);
}

// Phase dispatch.

#[test]
fn participant_refusal_in_any_phase_names_that_phase() {
    let harness = Harness::new();
    for (mode, operations) in [("--prepare", &PREPARE[..]), ("--restore", &RESTORE[..])] {
        for (index, operation) in operations.iter().enumerate() {
            if mode == "--restore" {
                harness.write_state(&[vec![], vec![]]);
            }
            let participant = harness.participant(1);
            let error = format!("cuinterpose-coordinator: {operation}: {participant}: refused");
            harness.coordinator(mode, &[&error], |_| {
                if mode == "--prepare" {
                    harness.begin(&[vec![], vec![]]);
                } else {
                    harness.answer(RecordRequest::Inspect, &[vec![], vec![]]);
                }
                for preceding in &operations[..index] {
                    harness.phase(preceding);
                }
                let [refused, other] = [1, 2].map(|pid| harness.execute(pid, operation, vec![]));
                reply(refused, 1, Err("refused".to_owned()));
                reply(other, 2, completed(operation, 0));
            });
        }
    }
}

#[test]
fn phase_waits_for_every_participant_and_reports_each_failure_without_retry() {
    let harness = Harness::new();
    let error = format!(
        "PrepareMulticast: {}: refused\n{}: ",
        harness.participant(1),
        harness.participant(2)
    );
    harness.coordinator("--prepare", &[&error, "receive failed"], |coordinator| {
        harness.begin(&[vec![], vec![]]);
        let [refused, lost] =
            [1, 2].map(|pid| harness.execute(pid, &Operation::PrepareMulticast, vec![]));
        reply(refused, 1, Err("refused".to_owned()));
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            coordinator.try_wait().unwrap().is_none(),
            "exited before every participant replied"
        );
        // Close without replying. A retry would still be queued after the coordinator exits.
        drop(lost);
    });
}

#[test]
fn silent_participant_fails_its_phase_at_the_carrier_timeout() {
    let mut harness = Harness::new();
    // Only the wait that must expire is short, so a slow host cannot fail another one.
    harness.carrier_timeout = Duration::from_secs(1);
    let error = format!("SaveAllocations: {}: ", harness.participant(1));
    let mut silent = None;
    // EAGAIN is the read timeout. A closed connection fails differently.
    harness.coordinator("--prepare", &[&error, "(os error 11)"], |_| {
        harness.begin(&[vec![], vec![]]);
        let [multicast, save, _] = PREPARE;
        harness.phase(&multicast);
        let [held, other] = [1, 2].map(|pid| harness.execute(pid, &save, vec![]));
        reply(other, 2, completed(&save, 0));
        // Keep the connection open until the coordinator exits.
        silent = Some(held);
    });
    drop(silent);
}

#[test]
fn completion_reply_with_wrong_pid_step_or_byte_count_fails() {
    let harness = Harness::new();
    // Participant 1 alone holds a shared allocation, so it must save 4096 bytes.
    let participants = [vec![shared()], vec![]];
    let owners = [vec![owner(1, A)], vec![]];
    let [multicast, save, _] = PREPARE;
    let exchange = format!("PrepareMulticast: {}: ", harness.participant(1));
    let cases = [
        (
            &multicast,
            3,
            completed(&multicast, 0),
            vec![
                exchange.as_str(),
                "namespace PID changed: expected 1, actual 3",
            ],
        ),
        (
            &multicast,
            1,
            completed(&Operation::LoadAllocations, 0),
            vec!["participant 1: unexpected reply to PrepareMulticast: Loaded"],
        ),
        (
            &multicast,
            1,
            inspection(vec![]),
            vec!["participant 1: unexpected reply to PrepareMulticast: Inspection"],
        ),
        (
            &save,
            1,
            completed(&save, 0),
            vec!["participant 1: SaveAllocations copied 0 carrier bytes, expected 4096"],
        ),
    ];
    for (operation, namespace_pid, result, errors) in cases {
        harness.coordinator("--prepare", &errors, |_| {
            harness.begin(&participants);
            for preceding in PREPARE.iter().take_while(|next| *next != operation) {
                harness.phase(preceding);
            }
            let [first, second] = owners.clone();
            let first = harness.execute(1, operation, first);
            let second = harness.execute(2, operation, second);
            reply(first, namespace_pid, result);
            reply(second, 2, completed(operation, 0));
        });
    }
}

#[test]
fn state_write_failure_after_prepare_sends_no_further_requests() {
    let mut harness = Harness::new();
    harness.state = harness.directory.path().join("missing/cuinterpose.state");
    let error = format!("publish checkpoint state {}", harness.state.display());
    harness.coordinator("--prepare", &[&error], |_| {
        harness.begin(&[vec![], vec![]]);
        for operation in &PREPARE {
            harness.phase(operation);
        }
    });
}

#[test]
fn carrier_size_overflow_fails_before_any_phase() {
    let harness = Harness::new();
    let records = [(3, u64::MAX), (4, 1)].map(|(id, size)| {
        let allocation = AllocationReference {
            id: [id; 16],
            creator_pid: 2,
        };
        with!(
            shared(),
            Allocation.allocation = allocation,
            Allocation.size = size
        )
    });
    harness.coordinator(
        "--prepare",
        &["participant 2: carrier size overflow"],
        |_| {
            harness.answer(RecordRequest::Inspect, &[vec![], records.to_vec()]);
        },
    );
}

// Carrier ownership.

#[test]
fn live_creator_saves_shared_backing_even_if_importer_has_lower_pid() {
    let harness = Harness::new();
    let holder = with!(shared(), Allocation.allocation = A2);
    let owners = [vec![owner(2, A2)], vec![owner(2, A2)]];
    harness.prepare(&[vec![holder.clone()], vec![holder]], &owners, [0, 4096]);
}

#[test]
fn importer_saves_entire_backing_after_creator_released_it() {
    let harness = Harness::new();
    // The creator has released every local reference, and the importer maps only part of
    // the backing.
    let imported = with!(
        shared(),
        Allocation.size = 8192,
        Allocation.handle_types = 0,
        Allocation.virtual_allocation_handle_count = 0
    );
    let partial = with!(mapping(), Mapping.address = 0x30000, Mapping.offset = 4096);
    let participants = [vec![], vec![imported, partial]];
    harness.prepare(&participants, &[vec![], vec![owner(2, A)]], [0, 8192]);
    // LoadAllocations sizes come from the saved state, not the live inspection.
    harness.restore(&[vec![], vec![]], [0, 8192], &participants, &[]);
}

// Restore.

#[test]
fn state_file_sorts_records_and_restore_ignores_record_order() {
    let harness = Harness::new();
    let other = AllocationReference {
        id: [3; 16],
        creator_pid: 2,
    };
    let other = with!(allocation(), Allocation.allocation = other);
    let unsorted = [vec![mapping(), allocation()], vec![other.clone()]];
    let sorted = [vec![allocation(), mapping()], vec![other]];
    harness.prepare(&unsorted, &Owners::default(), [0, 0]);
    let saved: Manifest = protocol::decode(&std::fs::read(&harness.state).unwrap()).unwrap();
    assert_eq!(saved, (1..).zip(sorted.clone()).collect::<Manifest>());
    // Verification sorts both the restored records and the saved state.
    harness.restore(&unsorted, [0, 0], &unsorted, &[]);
    harness.write_state(&unsorted);
    harness.restore(&unsorted, [0, 0], &sorted, &[]);
}

#[test]
fn restore_with_missing_corrupt_or_mismatched_state_contacts_no_participant() {
    let harness = Harness::new();
    let unparsable = format!("cannot parse {}", harness.state.display());
    let mismatched = "restored processes do not match the checkpointed participants";
    // The coordinator restores processes 1 and 2.
    let checkpointed = |pids: &[NamespacePid]| {
        let manifest: Manifest = pids.iter().map(|&pid| (pid, Vec::new())).collect();
        protocol::encode(&manifest).unwrap()
    };
    let cases: [(Option<Vec<u8>>, &str); 4] = [
        (None, &unparsable),
        (Some(b"not-cuinterpose-state\n".to_vec()), &unparsable),
        (Some(checkpointed(&[1])), mismatched),
        (Some(checkpointed(&[1, 2, 3])), mismatched),
    ];
    for (state, error) in cases {
        match state {
            Some(state) => std::fs::write(&harness.state, state).unwrap(),
            None => std::fs::remove_file(&harness.state).unwrap_or(()),
        }
        harness.coordinator("--restore", &[error], |_| {});
    }
}

#[test]
fn restore_validates_saved_and_live_topologies_before_loading() {
    let harness = Harness::new();
    let error = "participant 1: unsupported allocation properties";
    let valid = [vec![allocation()], vec![]];
    let invalid = [
        vec![with!(allocation(), Allocation.allocation_type = 0)],
        vec![],
    ];
    for (saved, live) in [(&invalid, &valid), (&valid, &invalid)] {
        harness.write_state(saved);
        harness.coordinator("--restore", &[error], |_| {
            harness.answer(RecordRequest::Inspect, live);
        });
    }
}

#[test]
fn restore_fails_when_restored_records_differ_from_checkpoint() {
    let harness = Harness::new();
    let checkpoint = [vec![allocation(), mapping()], vec![]];
    harness.write_state(&checkpoint);
    let moved = with!(mapping(), Mapping.address = 0x30000);
    for (restored, detail) in [
        (vec![allocation(), moved], "record 1: expected Mapping"),
        (vec![allocation()], "expected 2 records, actual 1 records"),
    ] {
        let error =
            format!("restored topology does not match the checkpoint for participant 1: {detail}");
        harness.restore(&checkpoint, [0, 0], &[restored, vec![]], &[&error]);
    }
}

#[test]
fn failed_inspection_after_restore_names_the_restored_participants() {
    let harness = Harness::new();
    let participants = [vec![], vec![]];
    harness.write_state(&participants);
    let participant = harness.participant(1);
    // The step has one name, and what precedes it tells this inspection from the first.
    let error = format!("cuinterpose-coordinator: after restore: Inspect: {participant}: lost");
    harness.coordinator("--restore", &[&error], |_| {
        harness.answer(RecordRequest::Inspect, &participants);
        for operation in &RESTORE {
            harness.phase(operation);
        }
        let connection = harness.request(1, RecordRequest::Inspect.request(1));
        reply(connection, 1, Err("lost".to_owned()));
    });
}

// Peer carriers (#550).

#[test]
fn unexported_allocation_with_peer_access_is_saved_to_host_carrier() {
    let harness = Harness::new();
    // An unexported allocation that another GPU can access has one holder.
    let accessed = with!(
        allocation(),
        Allocation.peer_access_granted = true,
        Allocation.handle_types = 0
    );
    let participants = [vec![accessed, mapping()], vec![]];
    harness.prepare(&participants, &[vec![owner(1, A)], vec![]], [4096, 0]);
    harness.restore(&participants, [4096, 0], &participants, &[]);
}

// FABRIC sharing within one Pod.

const FABRIC: u32 = CUmemAllocationHandleType::CU_MEM_HANDLE_TYPE_FABRIC.0;

/// How participant 2 names its import of `A`: a fabric import names no creator.
const IMPORT: AllocationReference = AllocationReference {
    id: [9; 16],
    creator_pid: 0,
};

/// Participant 1 creates `A` and exports it as `handle`, and participant 2 imports it as
/// memory whose size it does not know.
fn fabric_sharing(handle: FabricHandle) -> [Vec<Record>; 2] {
    [
        vec![
            with!(shared(), Allocation.handle_types = FABRIC),
            mapping(),
            Record::FabricExport {
                allocation: A,
                handle,
                kind: FabricKind::Memory,
            },
        ],
        vec![
            with!(
                shared(),
                Allocation.allocation = IMPORT,
                Allocation.handle_types = FABRIC,
                Allocation.size = 0
            ),
            with!(mapping(), Mapping.allocation = IMPORT),
            Record::FabricImport {
                allocation: IMPORT,
                handle,
                kind: Some(FabricKind::Memory),
            },
        ],
    ]
}

#[test]
fn fabric_importer_imports_the_handle_that_its_creator_exported_at_restore() {
    let harness = Harness::new();
    let [old, new] = [1, 2].map(|byte| FabricHandle([byte; FABRIC_HANDLE_BYTES]));
    let records = fabric_sharing;
    let owners = [vec![owner(1, A)], vec![owner(1, IMPORT)]];
    harness.prepare(&records(old), &owners, [4096, 0]);
    let replacement = FabricReplacement { old, new };
    harness.coordinator("--restore", &[], |_| {
        harness.answer(RecordRequest::Inspect, &records(old));
        let [creator, importer] =
            [1, 2].map(|pid| harness.execute(pid, &Operation::LoadAllocations, vec![]));
        let loaded = Reply::Loaded {
            bytes: 4096,
            replacements: vec![replacement],
        };
        reply(creator, 1, Ok(loaded));
        reply(importer, 2, completed(&Operation::LoadAllocations, 0));
        for operation in &RESTORE[1..] {
            let operation = addressed(operation, Vec::new(), &[replacement]);
            for pid in [1, 2] {
                let request = Request::Execute {
                    namespace_pid: pid,
                    operation: operation.clone(),
                };
                reply(harness.request(pid, request), pid, completed(&operation, 0));
            }
        }
        harness.answer(RecordRequest::Inspect, &records(new));
    });
}

#[test]
fn begin_checkpoint_names_the_creators_kind_of_an_import_of_unknown_kind() {
    let harness = Harness::new();
    let handle = FabricHandle([1; FABRIC_HANDLE_BYTES]);
    let [creator, importer] = fabric_sharing(handle);
    // The importer has made no call that only one kind accepts, so it records only that.
    let unknown = vec![Record::FabricImport {
        allocation: IMPORT,
        handle,
        kind: None,
    }];
    let imports = [
        Vec::new(),
        vec![ImportKind {
            allocation: IMPORT,
            kind: FabricKind::Memory,
        }],
    ];
    let owners = [vec![owner(1, A)], vec![owner(1, IMPORT)]];
    harness.coordinator("--prepare", &[], |_| {
        harness.answer(RecordRequest::Inspect, &[creator.clone(), unknown]);
        // Each process learns the kinds of its own imports, and BeginCheckpoint returns
        // them classified.
        for (pid, (imports, records)) in (1..).zip(imports.into_iter().zip([&creator, &importer])) {
            let request = Request::BeginCheckpoint {
                namespace_pid: pid,
                imports,
            };
            reply(
                harness.request(pid, request),
                pid,
                inspection(records.clone()),
            );
        }
        for operation in &PREPARE {
            let save = matches!(operation, Operation::SaveAllocations { .. });
            let carrier = if save { [4096, 0] } else { [0, 0] };
            harness.phase_with(operation, carrier, &owners);
        }
    });
    // Restore starts from the classified import.
    let saved: Manifest = protocol::decode(&std::fs::read(&harness.state).unwrap()).unwrap();
    let mut classified = importer;
    classified.sort();
    assert_eq!(saved[&2], classified);
}

#[test]
fn begin_checkpoint_classifies_a_multicast_import_that_its_process_only_maps() {
    let harness = Harness::new();
    let handle = FabricHandle([3; FABRIC_HANDLE_BYTES]);
    // Participant 1 creates `M` for two devices, adds both, and binds `A` on each.
    let object = with!(
        multicast(),
        Multicast.properties.devices = 2,
        Multicast.properties.handle_types = u64::from(FABRIC)
    );
    let mut creator = vec![allocation(), mapping(), object];
    for device in [0, 1] {
        creator.push(with!(
            test_records::device(),
            MulticastDevice.device = device
        ));
        creator.push(with!(binding(), MulticastBinding.device = device));
    }
    creator.push(Record::FabricExport {
        allocation: M,
        handle,
        kind: FabricKind::Multicast,
    });
    // Participant 2 imports `M` and maps it, which either kind accepts.
    let unknown = vec![Record::FabricImport {
        allocation: IMPORT,
        handle,
        kind: None,
    }];
    let importer = vec![
        with!(
            multicast(),
            Multicast.allocation = IMPORT,
            Multicast.properties.devices = 0,
            Multicast.properties.size = 0,
            Multicast.properties.handle_types = u64::from(FABRIC)
        ),
        with!(multicast_mapping(), MulticastMapping.allocation = IMPORT),
        Record::FabricImport {
            allocation: IMPORT,
            handle,
            kind: Some(FabricKind::Multicast),
        },
    ];
    harness.coordinator("--prepare", &[], |_| {
        harness.answer(RecordRequest::Inspect, &[creator.clone(), unknown]);
        reply(
            harness.request(1, RecordRequest::BeginCheckpoint.request(1)),
            1,
            inspection(creator.clone()),
        );
        let request = Request::BeginCheckpoint {
            namespace_pid: 2,
            imports: vec![ImportKind {
                allocation: IMPORT,
                kind: FabricKind::Multicast,
            }],
        };
        reply(harness.request(2, request), 2, inspection(importer.clone()));
        for operation in &PREPARE {
            harness.phase(operation);
        }
    });
}

#[test]
fn import_whose_kind_differs_from_its_creators_is_refused_before_begin_checkpoint() {
    let harness = Harness::new();
    let handle = FabricHandle([1; FABRIC_HANDLE_BYTES]);
    let [creator, mut importer] = fabric_sharing(handle);
    importer[2] = Record::FabricImport {
        allocation: IMPORT,
        handle,
        kind: Some(FabricKind::Multicast),
    };
    let error = "participant 2: fabric import";
    let detail = "is Multicast, but its creator exported Memory";
    // Preparation refuses at Inspect, so no process freezes.
    for mode in ["--inspect", "--prepare"] {
        harness.coordinator(mode, &[error, detail], |_| {
            harness.answer(RecordRequest::Inspect, &[creator.clone(), importer.clone()]);
        });
    }
}

// Relay mode.

#[test]
fn relay_alone_in_its_group_runs_every_mode_through_the_session() {
    let mut harness = Harness::new();
    harness.agent = Some(fake_agent::FakeAgent::default());
    let participants = [vec![shared(), mapping()], vec![shared()]];
    harness.coordinator("--inspect", &[], |_| {
        harness.answer(RecordRequest::Inspect, &participants);
    });
    let owners = [vec![owner(1, A)], vec![owner(1, A)]];
    harness.prepare(&participants, &owners, [4096, 0]);
    harness.restore(&participants, [4096, 0], &participants, &[]);
    let agent = harness.agent.as_ref().unwrap();
    assert!(agent.fails().is_empty());
    assert_eq!(
        agent.keys(),
        [
            "inspect.2.cmd",
            "inspect.fabric-peers",
            "prepare.6.cmd",
            "restore.9.cmd"
        ]
    );
    // A relay alone in its group has no FABRIC peers: {0: {peers: [], multicast: []}}.
    let peers = agent.value("inspect.fabric-peers").unwrap();
    assert_eq!(peers, b"\x81\x00\x82\xa5peers\x90\xa9multicast\x90");
}

#[test]
fn relay_failure_fails_the_session_before_and_after_the_attempt_commits() {
    let mut harness = Harness::new();
    // A relay in a group names the rank, even as the group's only relay.
    let error = "participant rank 0 pid 1: invalid mapping or mapping out of bounds";
    let participants = [
        vec![allocation(), with!(mapping(), Mapping.size = 8192)],
        vec![],
    ];
    // Inspect runs during admission. Prepare and restore run after the commit. The
    // leader of a prepare has begun no checkpoint when it refuses the inspected topology.
    for (mode, code) in [
        ("--inspect", 1),
        ("--prepare", SOURCE_UNCHANGED),
        ("--restore", 1),
    ] {
        if mode == "--restore" {
            harness.write_state(&participants);
        }
        harness.agent = Some(fake_agent::FakeAgent::default());
        let status = harness.coordinator(mode, &[error], |_| {
            harness.answer(RecordRequest::Inspect, &participants);
        });
        assert_eq!(status, code, "{mode}");
        let agent = harness.agent.as_ref().unwrap();
        assert_eq!(agent.fails(), [0], "{mode}");
    }
}

#[test]
fn follower_exit_status_tells_whether_its_own_pod_began_a_checkpoint() {
    // The coordinator is the relay of rank 1, and the test plays the leader, rank 0.
    let inspect = b"\x81\xa4step\xa7INSPECT";
    let begin = b"\x82\xa4step\xb0BEGIN_CHECKPOINT\xa7imports\x80";
    let none = [vec![], vec![]];
    let ended = "ABORTED (MemberFailed)";
    for (began, code) in [(false, SOURCE_UNCHANGED), (true, 1)] {
        let mut harness = Harness::new();
        let agent = fake_agent::FakeAgent::default();
        harness.agent = Some(agent.clone());
        harness.relays = vec![0, 1];
        let status = harness.coordinator("--prepare", &[ended], |_| {
            agent.insert("prepare.1.cmd", inspect);
            harness.answer(RecordRequest::Inspect, &none);
            if began {
                agent.insert("prepare.2.cmd", begin);
                harness.answer(RecordRequest::BeginCheckpoint, &none);
            }
            // The leader fails the session: before BeginCheckpoint it refused the
            // inspected topology, and after it, for example, the ranks' FABRIC peers.
            // Another Pod may have begun by then, which this Pod's status does not say.
            agent.fail(0);
        });
        assert_eq!(status, code, "began: {began}");
        // The session had ended, so the follower did not fail it again.
        assert_eq!(agent.fails(), [0]);
    }
}

#[test]
fn session_arguments_are_all_or_nothing_and_in_range() {
    let harness = Harness::new();
    let dir = harness.directory.path().to_str().unwrap();
    let inspect = ["--inspect", "--socket-dir", dir, "--process", "1"];
    let session = [
        "--session-fd",
        "0",
        "--rank",
        "1",
        "--relay-ranks",
        "0,1",
        "--deadline",
        "1",
    ];
    let deadline = |value| [&inspect[..], &session[..7], &[value]].concat();
    let cases: [(Vec<&str>, &[&str]); 9] = [
        ([&inspect[..], &["--rank", "1"]].concat(), &["--session-fd"]),
        (
            [&inspect[..], &session[..2]].concat(),
            &["required arguments", "--rank"],
        ),
        (
            [
                &inspect[..],
                &session[..4],
                &["--relay-ranks", "0,2"],
                &session[6..],
            ]
            .concat(),
            &["--relay-ranks does not contain --rank 1"],
        ),
        // Descriptor 0 is the coordinator's standard input, which is not a socket.
        (
            [&inspect[..], &session[..]].concat(),
            &["--session-fd 0 is not a socket"],
        ),
        // The coordinator inherits no descriptor 63.
        (
            [&inspect[..], &["--session-fd", "63"], &session[2..]].concat(),
            &["--session-fd 63 is not an open descriptor"],
        ),
        (
            [&inspect[..], &["--session-fd=-1"], &session[2..]].concat(),
            &["invalid value '-1' for '--session-fd <SESSION_FD>'"],
        ),
        // A deadline that fits no Duration, one that fits no system time, and one that
        // fits only without the relay's wait past it.
        (
            deadline("18446744073709551616"),
            &["invalid value '18446744073709551616' for '--deadline <DEADLINE>'"],
        ),
        (
            deadline("18446744073709551615"),
            &["invalid value '18446744073709551615' for '--deadline <DEADLINE>'"],
        ),
        (
            deadline("9223372036854775807"),
            &["invalid value '9223372036854775807' for '--deadline <DEADLINE>'"],
        ),
    ];
    for (args, errors) in cases {
        let (status, stderr) = Coordinator::spawn(
            Command::new(BINARY).args(&args).stdin(Stdio::null()),
            HANG_TIMEOUT,
        )
        .finish();
        assert!(!status.success(), "{args:?}: {stderr}");
        assert!(!stderr.contains("panicked"), "{args:?}: {stderr}");
        for error in errors {
            assert!(
                stderr.contains(error),
                "{args:?}: {error:?} not in {stderr:?}"
            );
        }
        harness.assert_no_request("invalid arguments contacted a participant", Duration::ZERO);
    }
}
