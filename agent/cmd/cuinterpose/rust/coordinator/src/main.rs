// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// SPDX-License-Identifier: Apache-2.0

//! Validate participants, coordinate CUDA lifecycle phases, and publish state.

mod driver_version;
mod multicast_order;
mod state;
#[cfg(test)]
mod test_records;
mod topology;

use anyhow::{Context, Result, bail, ensure};
use clap::Parser;
use cuinterpose_protocol::{
    self as protocol, AllocationOwner, Manifest, NamespacePid, Operation, Record, Reply, Request,
    Response,
};
use std::collections::BTreeSet;
use std::os::unix::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;
use topology::AllocationSummary;

#[derive(Parser)]
struct Arguments {
    #[arg(long, group = "action")]
    inspect: bool,
    #[arg(long, group = "action")]
    prepare: bool,
    #[arg(long, group = "action")]
    restore: bool,
    #[arg(long, required_unless_present = "inspect", conflicts_with = "inspect")]
    checkpoint_dir: Option<PathBuf>,
    #[arg(long)]
    socket_dir: String,
    /// Order in which --restore rebuilds multicast objects.
    #[arg(long, value_enum, default_value_t = MulticastRestore::Auto)]
    multicast_restore: MulticastRestore,
    #[arg(long = "process", required = true, action = clap::ArgAction::Append,
          value_parser = clap::value_parser!(u32).range(1..))]
    processes: Vec<NamespacePid>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
enum MulticastRestore {
    /// `serial` when the checkpoint has at least two multicast objects, the NVIDIA kernel
    /// driver is older than 580.105.08 or its version cannot be read, and every
    /// participant confirms support; `bulk` otherwise.
    Auto,
    /// After all objects are created and imported, complete one object's devices, saved
    /// bindings and mappings on every participant before adding devices to the next.
    Serial,
    /// Add the devices of all objects, then restore all bindings.
    Bulk,
}

impl MulticastRestore {
    fn name(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Serial => "serial",
            Self::Bulk => "bulk",
        }
    }

    /// Whether this mode asks for one object at a time on the given kernel driver.
    fn wants_serial(self, driver: Option<driver_version::Version>) -> bool {
        match self {
            Self::Serial => true,
            Self::Bulk => false,
            Self::Auto => driver.is_none_or(|v| v < driver_version::FIRST_WITH_REPLY_GUARD),
        }
    }
}

struct Peer {
    endpoint: PathBuf,
    namespace_pid: NamespacePid,
}

#[derive(Clone, Copy, Debug)]
enum RecordRequest {
    Inspect,
    BeginCheckpoint,
}

/// Bound the wait for a participant's reply. Saving and loading allocation contents
/// can take far longer than a control request.
fn request_timeout(request: &Request) -> Duration {
    match request {
        Request::Execute { operation, .. } => protocol::operation_timeout(*operation),
        Request::SaveAllocations { .. } => protocol::operation_timeout(Operation::SaveAllocations),
        _ => protocol::control_timeout(),
    }
}

// Transport errors retain their cause. Remote refusals are application errors.
fn exchange(endpoint: &Path, request: &Request) -> Result<Response> {
    let display = endpoint.display();
    let socket = protocol::connect(endpoint, protocol::control_timeout())
        .with_context(|| format!("{display}: {request:?}: connect failed"))?;
    let timeout = Some(request_timeout(request));
    socket
        .set_read_timeout(timeout)
        .with_context(|| format!("{display}: {request:?}: set read timeout failed"))?;
    socket
        .set_write_timeout(timeout)
        .with_context(|| format!("{display}: {request:?}: set write timeout failed"))?;
    protocol::send(&socket, request, None)
        .with_context(|| format!("{display}: {request:?}: send failed"))?;
    let (response, fd): (Response, _) = protocol::receive(&socket)
        .with_context(|| format!("{display}: {request:?}: receive failed"))?;
    ensure!(
        fd.is_none(),
        "{display}: {request:?}: unexpected descriptor"
    );
    Ok(response)
}

impl Peer {
    fn request(&self, request: &Request) -> Result<Reply> {
        let response = exchange(&self.endpoint, request)?;
        ensure!(
            response.namespace_pid == self.namespace_pid,
            "{}: namespace PID changed: expected {}, actual {}",
            self.endpoint.display(),
            self.namespace_pid,
            response.namespace_pid
        );
        response.result.map_err(anyhow::Error::msg)
    }

    fn records(&self, request: RecordRequest) -> Result<Vec<Record>> {
        let namespace_pid = self.namespace_pid;
        let request = match request {
            RecordRequest::Inspect => Request::Inspect { namespace_pid },
            RecordRequest::BeginCheckpoint => Request::BeginCheckpoint { namespace_pid },
        };
        match self.request(&request)? {
            Reply::Inspection { records } => Ok(records),
            actual => bail!("expected inspection reply, actual {actual:?}"),
        }
    }

    fn execute(
        &self,
        operation: Operation,
        expected_bytes: u64,
        owners: Vec<AllocationOwner>,
    ) -> Result<()> {
        let request = if operation == Operation::SaveAllocations {
            Request::SaveAllocations {
                namespace_pid: self.namespace_pid,
                owners,
            }
        } else {
            Request::Execute {
                namespace_pid: self.namespace_pid,
                operation,
            }
        };
        match self.request(&request)? {
            Reply::Completed {
                operation: actual,
                bytes,
            } => {
                ensure!(
                    actual == operation && bytes == expected_bytes,
                    "unexpected response or transfer size: expected operation {operation:?}, actual {actual:?}, expected_bytes {expected_bytes}, bytes {bytes}"
                );
                Ok(())
            }
            actual => bail!(
                "expected {operation:?} completion with {expected_bytes} bytes, actual {actual:?}"
            ),
        }
    }
}

/// Every rank must reply before a phase can advance, so a bounded worker pool could
/// deadlock a rank waiting for an exchange that has not started. Every started exchange
/// is joined even if a participant fails.
fn command_all(
    peers: &[Peer],
    operation: Operation,
    allocations: &[AllocationSummary],
) -> Result<()> {
    let expected_bytes: Vec<_> = peers
        .iter()
        .map(|peer| {
            allocations
                .iter()
                .filter(|a| a.uses_host_carrier() && a.owner_pid == peer.namespace_pid)
                .try_fold(0u64, |sum, a| {
                    sum.checked_add(a.size).context("allocation size overflow")
                })
                .with_context(|| {
                    format!(
                        "participant {} ({})",
                        peer.namespace_pid,
                        peer.endpoint.display()
                    )
                })
        })
        .collect::<Result<_>>()?;
    std::thread::scope(|scope| {
        let mut jobs = Vec::with_capacity(peers.len());
        let mut failures = Vec::new();
        for (peer, bytes) in peers.iter().zip(expected_bytes) {
            let owners = if operation == Operation::SaveAllocations {
                allocations
                    .iter()
                    .filter(|a| a.uses_host_carrier() && a.holders.contains(&peer.namespace_pid))
                    .map(|a| AllocationOwner {
                        allocation: a.reference,
                        owner_pid: a.owner_pid,
                    })
                    .collect()
            } else {
                Vec::new()
            };
            match std::thread::Builder::new()
                .spawn_scoped(scope, move || peer.execute(operation, bytes, owners))
            {
                Ok(job) => jobs.push((peer, job)),
                Err(error) => failures.push(format!(
                    "participant {} ({}): could not start exchange: {error}",
                    peer.namespace_pid,
                    peer.endpoint.display()
                )),
            }
        }
        for (peer, job) in jobs {
            let participant = format!(
                "participant {} ({})",
                peer.namespace_pid,
                peer.endpoint.display()
            );
            match job.join() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    failures.push(format!("{participant}: {error:#}"));
                }
                Err(payload) => {
                    let message = payload
                        .downcast_ref::<&str>()
                        .copied()
                        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                        .unwrap_or("non-string panic payload");
                    failures.push(format!("{participant}: exchange panicked: {message}"));
                }
            }
        }
        ensure!(failures.is_empty(), "{}", failures.join("\n"));
        Ok(())
    })
}

fn collect_records(peers: &[Peer], request: RecordRequest) -> Result<Manifest> {
    peers
        .iter()
        .map(|peer| {
            peer.records(request)
                .with_context(|| {
                    format!(
                        "{request:?}: participant {} ({})",
                        peer.namespace_pid,
                        peer.endpoint.display()
                    )
                })
                .map(|records| (peer.namespace_pid, records))
        })
        .collect()
}

/// A legacy decoder closes this read-only request. Keep its transport error as
/// the cause, and finish the capability check before any rank loads allocations.
fn require_serial_multicast(peers: &[Peer]) -> Result<()> {
    for peer in peers {
        let pid = peer.namespace_pid;
        let reply = peer
            .request(&Request::CheckSerialMulticast { namespace_pid: pid })
            .with_context(|| {
                format!("cannot verify per-team multicast support on participant {pid}")
            })?;
        ensure!(
            matches!(reply, Reply::SerialMulticastSupported),
            "participant {pid} did not confirm per-team multicast support"
        );
    }
    Ok(())
}

/// Choose the multicast steps of this restore and report the choice on stderr. Nothing
/// has been changed in any participant yet.
fn multicast_steps(
    expected: &Manifest,
    mode: MulticastRestore,
    peers: &[Peer],
) -> Result<Vec<Operation>> {
    let driver = (mode == MulticastRestore::Auto).then(driver_version::kernel_driver);
    choose_multicast_steps(expected, mode, driver, peers)
}

/// `driver` is the kernel driver read for `auto`: `Some(None)` when it could not be
/// read. `auto` keeps the bulk order when a participant cannot restore one object at a
/// time, as with a checkpoint taken by an earlier library; an explicit `serial` fails.
fn choose_multicast_steps(
    expected: &Manifest,
    mode: MulticastRestore,
    driver: Option<Option<(String, driver_version::Version)>>,
    peers: &[Peer],
) -> Result<Vec<Operation>> {
    let bulk = multicast_order::steps(expected, false);
    let serial = multicast_order::steps(expected, true);
    let requested = mode.name();
    if serial == bulk {
        eprintln!(
            "multicast restore: requested={requested} order=bulk (fewer than two multicast objects)"
        );
        return Ok(bulk);
    }
    let version = driver.as_ref().and_then(|d| d.as_ref().map(|d| d.1));
    let seen = match &driver {
        Some(Some((text, _))) => format!(" kernel-driver={text}"),
        Some(None) => " kernel-driver=unknown".to_owned(),
        None => String::new(),
    };
    if !mode.wants_serial(version) {
        eprintln!("multicast restore: requested={requested} order=bulk{seen}");
        return Ok(bulk);
    }
    match require_serial_multicast(peers) {
        Ok(()) => {
            eprintln!("multicast restore: requested={requested} order=serial{seen}");
            Ok(serial)
        }
        Err(error) if mode == MulticastRestore::Auto => {
            // Any failure of the check keeps the order every earlier release used. Keep the
            // report on one line.
            let reason = format!("{error:#}").replace(['\n', '\r'], " ");
            eprintln!("multicast restore: requested={requested} order=bulk{seen} ({reason})");
            Ok(bulk)
        }
        Err(error) => Err(error),
    }
}

/// Reject argument combinations that the parser accepts.
fn check_arguments(args: &Arguments) -> Result<()> {
    ensure!(
        args.inspect || args.prepare || args.restore,
        "an action is required"
    );
    ensure!(
        args.restore || args.multicast_restore == MulticastRestore::Auto,
        "--multicast-restore applies to --restore"
    );
    ensure!(
        args.socket_dir.starts_with('/'),
        "--socket-dir must be an absolute path"
    );
    Ok(())
}

fn run() -> Result<()> {
    let args = Arguments::parse();
    check_arguments(&args)?;
    let socket_dir = Path::new(&args.socket_dir);
    let mut seen = BTreeSet::new();
    let mut peers = Vec::with_capacity(args.processes.len());
    for namespace_pid in args.processes {
        ensure!(seen.insert(namespace_pid), "duplicate namespace PID");
        let endpoint = protocol::socket_path(socket_dir, namespace_pid);
        // Reject paths that exceed sockaddr_un or contain a NUL before contacting peers.
        SocketAddr::from_pathname(&endpoint)
            .with_context(|| format!("invalid socket path {}", endpoint.display()))?;
        peers.push(Peer {
            endpoint,
            namespace_pid,
        });
    }
    if args.inspect {
        // Preflight inspection does not freeze the registry, so preparation must
        // validate it again after BeginCheckpoint prevents application mutations.
        topology::validate(&collect_records(&peers, RecordRequest::Inspect)?)?;
        return Ok(());
    }
    let path = args
        .checkpoint_dir
        .context("--checkpoint-dir is required")?
        .join("cuinterpose.state");
    let mut expected = if args.prepare {
        // Reject existing output before BeginCheckpoint freezes any participant.
        match std::fs::symlink_metadata(&path) {
            Ok(_) => bail!(
                "{} already exists; use a new checkpoint directory",
                path.display()
            ),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        Manifest::new()
    } else {
        state::read(&path).with_context(|| format!("cannot parse {}", path.display()))?
    };
    if args.restore {
        ensure!(
            seen.iter().eq(expected.keys()),
            "restored processes do not match the checkpointed participants"
        );
    }
    // BeginCheckpoint freezes registries, not GPU work. From this point preparation
    // is fail-stop: callers must abandon the checkpoint and all source processes.
    let mut participants = collect_records(
        &peers,
        if args.prepare {
            RecordRequest::BeginCheckpoint
        } else {
            RecordRequest::Inspect
        },
    )?;
    let inspected_allocations = topology::validate(&participants)?;
    if args.prepare {
        let allocations = inspected_allocations;
        command_all(&peers, Operation::PrepareMulticast, &[]).context("PrepareMulticast")?;
        command_all(&peers, Operation::SaveAllocations, &allocations).context("SaveAllocations")?;
        command_all(&peers, Operation::PrepareUnicast, &[]).context("PrepareUnicast")?;
        // Publication failure is also fail-stop, even if publication succeeded before a
        // directory sync failed. Prepared processes cannot resume safely.
        state::write_atomic(&path, &mut participants)
            .with_context(|| format!("publish checkpoint state {}", path.display()))?;
    } else {
        let allocations = topology::validate(&expected)?;
        let group_steps = multicast_steps(&expected, args.multicast_restore, &peers)?;
        drop(inspected_allocations);
        drop(participants);
        command_all(&peers, Operation::LoadAllocations, &allocations).context("LoadAllocations")?;
        command_all(&peers, Operation::RestoreUnicast, &[]).context("RestoreUnicast")?;
        for operation in [
            Operation::RestoreMulticastCreators,
            Operation::RestoreMulticastImporters,
        ]
        .into_iter()
        .chain(group_steps)
        {
            let start = std::time::Instant::now();
            command_all(&peers, operation, &[]).with_context(|| format!("{operation:?}"))?;
            if matches!(
                operation,
                Operation::AddMulticastGroup(_) | Operation::BindMulticastGroup(_)
            ) {
                eprintln!(
                    "completed {operation:?} on all participants in {:?}",
                    start.elapsed()
                );
            }
        }
        let mut participants = collect_records(&peers, RecordRequest::Inspect)
            .context("inspect restored participants")?;
        for (id, actual) in &mut participants {
            let expected = expected
                .get_mut(id)
                .with_context(|| format!("restored participant {id} is not in the manifest"))?;
            actual.sort();
            expected.sort();
            ensure!(
                actual.len() == expected.len(),
                "restored topology does not match the checkpoint for participant {id}: expected {} records, actual {} records",
                expected.len(),
                actual.len()
            );
            if let Some((index, (actual, expected))) = actual
                .iter()
                .zip(expected.iter())
                .enumerate()
                .find(|(_, (actual, expected))| actual != expected)
            {
                bail!(
                    "restored topology does not match the checkpoint for participant {id}: record {index}: expected {expected:?}, actual {actual:?}"
                );
            }
        }
    }
    Ok(())
}

fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("cuinterpose-coordinator: {error:#}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    /// Marks the child process that checks timeouts in its own environment.
    const CHILD: &str = "CUINTERPOSE_TIMEOUT_TEST_CHILD";

    #[test]
    fn capability_check_refuses_a_mixed_set_before_restore() {
        use std::os::unix::net::UnixListener;

        let directory = tempfile::tempdir().unwrap();
        let peers: Vec<_> = (1..=2)
            .map(|namespace_pid| Peer {
                namespace_pid,
                endpoint: protocol::socket_path(directory.path(), namespace_pid),
            })
            .collect();
        let listeners: Vec<_> = peers
            .iter()
            .map(|p| UnixListener::bind(&p.endpoint).unwrap())
            .collect();
        std::thread::scope(|scope| {
            let server = scope.spawn(|| {
                for (peer, listener) in peers.iter().zip(&listeners) {
                    let (socket, _) = listener.accept().unwrap();
                    let (request, fd): (Request, _) = protocol::receive(&socket).unwrap();
                    assert!(fd.is_none());
                    assert!(matches!(request, Request::CheckSerialMulticast { namespace_pid } if namespace_pid == peer.namespace_pid));
                    if peer.namespace_pid == 1 {
                        protocol::send(&socket, &Response {
                            namespace_pid: 1, result: Ok(Reply::SerialMulticastSupported)
                        }, None).unwrap();
                    }
                    // A v0.3 participant drops the undecodable frame and closes.
                }
            });
            let err = require_serial_multicast(&peers).unwrap_err();
            assert!(format!("{err:#}").contains("per-team multicast support on participant 2"));
            server.join().unwrap();
        });
    }

    #[test]
    fn auto_follows_the_kernel_driver_and_explicit_modes_do_not() {
        use MulticastRestore::*;
        let (old, fixed) = ([580, 82, 7], driver_version::FIRST_WITH_REPLY_GUARD);
        for (mode, driver, serial) in [
            (Auto, Some(old), true),
            (Auto, None, true),
            (Auto, Some(fixed), false),
            (Auto, Some([620, 70, 6]), false),
            (Serial, Some(fixed), true),
            (Serial, None, true),
            (Bulk, Some(old), false),
            (Bulk, None, false),
        ] {
            assert_eq!(mode.wants_serial(driver), serial, "{mode:?} {driver:?}");
        }
    }

    /// Two multicast objects, so that the serial and the bulk schedules differ.
    fn two_objects() -> Manifest {
        let second = protocol::AllocationReference {
            id: [3; 16],
            creator_pid: 1,
        };
        let records = vec![
            test_records::multicast(),
            test_records::with!(test_records::multicast(), Multicast.allocation = second),
        ];
        Manifest::from([(1, records)])
    }

    #[test]
    fn multicast_restore_other_than_auto_needs_restore() {
        let parse = |extra: &[&str]| {
            let mut words = vec![
                "cuinterpose-coordinator",
                "--socket-dir",
                "/s",
                "--process",
                "1",
            ];
            words.extend(extra);
            check_arguments(&Arguments::try_parse_from(words).unwrap())
        };
        let state = ["--checkpoint-dir", "/c"];
        for mode in ["serial", "bulk"] {
            for action in ["--inspect", "--prepare"] {
                let mut extra = vec![action, "--multicast-restore", mode];
                if action == "--prepare" {
                    extra.extend(state);
                }
                let error = parse(&extra).unwrap_err();
                assert_eq!(
                    error.to_string(),
                    "--multicast-restore applies to --restore",
                    "{extra:?}"
                );
            }
            parse(&[
                "--restore",
                "--checkpoint-dir",
                "/c",
                "--multicast-restore",
                mode,
            ])
            .unwrap();
        }
        parse(&["--inspect", "--multicast-restore", "auto"]).unwrap();
        parse(&["--prepare", "--checkpoint-dir", "/c"]).unwrap();
        parse(&["--restore", "--checkpoint-dir", "/c"]).unwrap();
    }

    /// Accept one connection or fail after a deadline, so that a failed assertion in
    /// the test body cannot leave the server thread waiting forever.
    fn accept(listener: &std::os::unix::net::UnixListener) -> std::os::unix::net::UnixStream {
        listener.set_nonblocking(true).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            match listener.accept() {
                Ok((socket, _)) => {
                    socket.set_nonblocking(false).unwrap();
                    return socket;
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "no connection arrived"
                    );
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!("{error}"),
            }
        }
    }

    #[test]
    fn bulk_and_a_fixed_driver_do_not_ask_the_participants() {
        use Operation::*;
        use std::os::unix::net::UnixListener;

        let directory = tempfile::tempdir().unwrap();
        let peers = [Peer {
            namespace_pid: 1,
            endpoint: protocol::socket_path(directory.path(), 1),
        }];
        // A request would connect here. None may arrive.
        let listener = UnixListener::bind(&peers[0].endpoint).unwrap();
        listener.set_nonblocking(true).unwrap();
        let bulk = vec![RestoreMulticastDevices, RestoreMulticastBindings];
        let fixed = Some(Some((
            "580.105.08".to_owned(),
            driver_version::FIRST_WITH_REPLY_GUARD,
        )));
        let manifest = two_objects();
        assert_eq!(
            choose_multicast_steps(&manifest, MulticastRestore::Bulk, None, &peers).unwrap(),
            bulk
        );
        assert_eq!(
            choose_multicast_steps(&manifest, MulticastRestore::Auto, fixed, &peers).unwrap(),
            bulk
        );
        // One object: the bulk steps in every mode, again without a request.
        let one = Manifest::from([(1, vec![test_records::multicast()])]);
        assert_eq!(
            choose_multicast_steps(&one, MulticastRestore::Serial, None, &peers).unwrap(),
            bulk
        );
        assert_eq!(
            choose_multicast_steps(&one, MulticastRestore::Auto, Some(None), &peers).unwrap(),
            bulk
        );
        let unasked = listener.accept().unwrap_err();
        assert_eq!(unasked.kind(), std::io::ErrorKind::WouldBlock);
    }

    #[test]
    fn auto_keeps_bulk_for_participants_without_serial_support_and_serial_fails() {
        use Operation::*;
        use std::os::unix::net::UnixListener;

        let directory = tempfile::tempdir().unwrap();
        let peers = [Peer {
            namespace_pid: 1,
            endpoint: protocol::socket_path(directory.path(), 1),
        }];
        let listener = UnixListener::bind(&peers[0].endpoint).unwrap();
        let manifest = two_objects();
        let old = || Some(Some(("580.82.07".to_owned(), [580, 82, 7])));
        std::thread::scope(|scope| {
            // An earlier participant drops the request it cannot decode and keeps serving;
            // the last connection gets the reply of a current participant.
            let server = scope.spawn(|| {
                for supported in [false, false, true] {
                    let socket = accept(&listener);
                    let (request, _): (Request, _) = protocol::receive(&socket).unwrap();
                    assert!(matches!(
                        request,
                        Request::CheckSerialMulticast { namespace_pid: 1 }
                    ));
                    if supported {
                        protocol::send(
                            &socket,
                            &Response {
                                namespace_pid: 1,
                                result: Ok(Reply::SerialMulticastSupported),
                            },
                            None,
                        )
                        .unwrap();
                    }
                }
            });
            let bulk = vec![RestoreMulticastDevices, RestoreMulticastBindings];
            assert_eq!(
                choose_multicast_steps(&manifest, MulticastRestore::Auto, old(), &peers).unwrap(),
                bulk
            );
            let error = choose_multicast_steps(&manifest, MulticastRestore::Serial, None, &peers)
                .unwrap_err();
            assert!(format!("{error:#}").contains("per-team multicast support on participant 1"));
            let steps =
                choose_multicast_steps(&manifest, MulticastRestore::Auto, Some(None), &peers)
                    .unwrap();
            assert_eq!(steps.last(), Some(&FinishMulticastGroups));
            assert_eq!(steps.len(), 5);
            server.join().unwrap();
        });
    }

    #[test]
    fn save_and_load_use_the_carrier_timeout_and_other_requests_the_control_timeout() {
        // Setting variables here would race other tests, so the test binary runs this test
        // again in a child process. Its timeouts differ from each other and from the
        // defaults, so ignoring or misnaming either variable changes the result.
        if std::env::var_os(CHILD).is_none() {
            let name = "tests::save_and_load_use_the_carrier_timeout_and_other_requests_the_control_timeout";
            let output = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", name])
                .env(CHILD, "1")
                .env("SNAPSHOT_CONTROL_TIMEOUT_SECONDS", "20")
                .env("SNAPSHOT_CARRIER_TIMEOUT_SECONDS", "7200")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            // A filter that matches no test also succeeds.
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout}{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let [control, carrier] = [20, 7200].map(Duration::from_secs);
        let namespace_pid = 1;
        let execute = |operation| Request::Execute {
            namespace_pid,
            operation,
        };
        let cases = [
            (Request::BeginCheckpoint { namespace_pid }, control),
            (Request::Inspect { namespace_pid }, control),
            (Request::CheckSerialMulticast { namespace_pid }, control),
            (
                Request::Export {
                    namespace_pid,
                    allocation: test_records::A,
                },
                control,
            ),
            (
                Request::SaveAllocations {
                    namespace_pid,
                    owners: Vec::new(),
                },
                carrier,
            ),
            (execute(Operation::PrepareMulticast), control),
            (execute(Operation::SaveAllocations), carrier),
            (execute(Operation::PrepareUnicast), control),
            (execute(Operation::LoadAllocations), carrier),
            (execute(Operation::RestoreUnicast), control),
            (execute(Operation::RestoreMulticastCreators), control),
            (execute(Operation::RestoreMulticastImporters), control),
            (execute(Operation::RestoreMulticastDevices), control),
            (execute(Operation::RestoreMulticastBindings), control),
        ];
        for (request, expected) in cases {
            assert_eq!(request_timeout(&request), expected, "{request:?}");
        }
    }
}
