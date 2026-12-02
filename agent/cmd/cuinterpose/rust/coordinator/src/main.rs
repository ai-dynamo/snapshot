// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// SPDX-License-Identifier: Apache-2.0

//! Validate participants, coordinate CUDA lifecycle phases, and publish state.
//!
//! The exit status tells the agent what a failed run may have done to the Pod's
//! processes. A usage error exits with 2, and any other failure with 1, except a
//! `--prepare` that started no BeginCheckpoint exchange with any process, which exits
//! with `SOURCE_UNCHANGED`. The processes then run on as the coordinator found them. A
//! coordinator that a signal ends has no status, so the agent must take that for a
//! failure that may have changed them.

mod group;
mod state;
#[cfg(test)]
mod test_records;
mod topology;

use anyhow::{Context, Result, bail, ensure};
use clap::Parser;
use cuinterpose_protocol::{
    self as protocol, FabricReplacement, ImportKind, Manifest, NamespacePid, Operation, Record,
    Reply, Request, Response,
};
use group::{GroupPid, HandleTable, Membership, Topology};
use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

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
    #[arg(long = "process", required = true, action = clap::ArgAction::Append,
          value_parser = clap::value_parser!(u32).range(1..))]
    processes: Vec<NamespacePid>,
}

/// The exit status of a `--prepare` that failed before it started a BeginCheckpoint
/// exchange with any process of its Pod.
const SOURCE_UNCHANGED: u8 = 3;

/// What a run may have done to the Pod's processes so far. Only preparation tells the
/// two apart, so that inspection and restore keep the status of any other failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Source {
    /// Preparation has only read from the processes. It stays here until it starts its
    /// first BeginCheckpoint exchange, whether or not that request arrives.
    Unchanged,
    /// A process may have left its active phase.
    MayHaveChanged,
}

/// A failed run, and what it may have done to the Pod's processes.
struct Failure {
    error: anyhow::Error,
    source: Source,
}

impl Failure {
    fn status(&self) -> u8 {
        match self.source {
            Source::Unchanged => SOURCE_UNCHANGED,
            Source::MayHaveChanged => 1,
        }
    }
}

struct Peer {
    endpoint: PathBuf,
    namespace_pid: NamespacePid,
}

#[derive(Clone, Copy)]
enum RecordRequest<'a> {
    Inspect,
    /// With the creator's kind of each FABRIC import of unknown kind, by the PID of the
    /// process that holds it.
    BeginCheckpoint(&'a BTreeMap<NamespacePid, Vec<ImportKind>>),
}

impl std::fmt::Display for RecordRequest<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Inspect => "Inspect",
            Self::BeginCheckpoint(_) => "BeginCheckpoint",
        })
    }
}

/// Bound the wait for a participant's reply. Saving and loading allocation contents
/// can take far longer than a control request.
fn request_timeout(request: &Request) -> Duration {
    match request {
        Request::Execute { operation, .. } => protocol::operation_timeout(operation),
        _ => protocol::control_timeout(),
    }
}

/// Whether an exchange's errors name the full request. The agent includes the
/// coordinator's errors in the operation's error, and a request can list every
/// allocation that a participant shares, so by default an error names only the step, the
/// participant's PID and socket, and the cause. Set `CUINTERPOSE_COORDINATOR_DEBUG=1` to
/// name the request too.
fn debug() -> bool {
    std::env::var_os("CUINTERPOSE_COORDINATOR_DEBUG").is_some_and(|value| value == "1")
}

// Transport errors retain their cause. Remote refusals are application errors. Callers
// name the step and the participant.
fn exchange(endpoint: &Path, request: &Request) -> Result<Response> {
    let socket =
        protocol::connect(endpoint, protocol::control_timeout()).context("connect failed")?;
    let timeout = Some(request_timeout(request));
    socket
        .set_read_timeout(timeout)
        .context("set read timeout failed")?;
    socket
        .set_write_timeout(timeout)
        .context("set write timeout failed")?;
    protocol::send(&socket, request, None).context("send failed")?;
    let (response, fd): (Response, _) = protocol::receive(&socket).context("receive failed")?;
    ensure!(fd.is_none(), "unexpected descriptor");
    Ok(response)
}

impl Peer {
    fn request(&self, request: &Request) -> Result<Reply> {
        let mut response = exchange(&self.endpoint, request);
        if debug() {
            response = response.with_context(|| format!("{request:?}"));
        }
        let response = response?;
        ensure!(
            response.namespace_pid == self.namespace_pid,
            "namespace PID changed: expected {}, actual {}",
            self.namespace_pid,
            response.namespace_pid
        );
        response.result.map_err(anyhow::Error::msg)
    }

    fn records(&self, request: RecordRequest) -> Result<Vec<Record>> {
        let namespace_pid = self.namespace_pid;
        let request = match request {
            RecordRequest::Inspect => Request::Inspect { namespace_pid },
            RecordRequest::BeginCheckpoint(imports) => Request::BeginCheckpoint {
                namespace_pid,
                imports: imports.get(&namespace_pid).cloned().unwrap_or_default(),
            },
        };
        match self.request(&request)? {
            Reply::Inspection { records } => Ok(records),
            actual => bail!("expected inspection reply, actual {actual:?}"),
        }
    }

    fn execute(&self, operation: Operation) -> Result<Reply> {
        self.request(&Request::Execute {
            namespace_pid: self.namespace_pid,
            operation,
        })
    }
}

/// Start the step in every process of this Pod before waiting for any reply, because a
/// CUDA multicast call in one process can wait for another process to start the same
/// phase. A bounded worker pool could leave such a call waiting for an exchange that has
/// not started. Every started exchange is joined even if a participant fails. Each
/// participant runs its own entry of `operations`, which all name the same step.
fn command_all(
    peers: &[Peer],
    operations: &BTreeMap<NamespacePid, Operation>,
) -> Result<BTreeMap<NamespacePid, Reply>> {
    std::thread::scope(|scope| {
        let mut jobs = Vec::with_capacity(peers.len());
        let mut failures = Vec::new();
        for peer in peers {
            let operation = operations[&peer.namespace_pid].clone();
            match std::thread::Builder::new().spawn_scoped(scope, move || peer.execute(operation)) {
                Ok(job) => jobs.push((peer, job)),
                Err(error) => failures.push(format!(
                    "participant {} ({}): could not start exchange: {error}",
                    peer.namespace_pid,
                    peer.endpoint.display()
                )),
            }
        }
        let mut replies = BTreeMap::new();
        for (peer, job) in jobs {
            let participant = format!(
                "participant {} ({})",
                peer.namespace_pid,
                peer.endpoint.display()
            );
            match job.join() {
                Ok(Ok(reply)) => {
                    replies.insert(peer.namespace_pid, reply);
                }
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
        let step = operations.values().next().map(ToString::to_string);
        ensure!(
            failures.is_empty(),
            "{}: {}",
            step.unwrap_or_default(),
            failures.join("\n")
        );
        Ok(replies)
    })
}

/// Run one step on every participant, check each reply against the topology, and return
/// the FABRIC handles that the participants exported in place of checkpointed ones.
fn execute(
    peers: &[Peer],
    topology: &Topology,
    operation: impl Fn(NamespacePid) -> Operation,
) -> Result<Vec<FabricReplacement>> {
    let operations: BTreeMap<_, _> = peers
        .iter()
        .map(|peer| (peer.namespace_pid, operation(peer.namespace_pid)))
        .collect();
    let mut replacements = Vec::new();
    for (pid, reply) in command_all(peers, &operations)? {
        let process = GroupPid { rank: 0, pid };
        replacements.extend(topology.completed(process, &operations[&pid], reply)?);
    }
    Ok(replacements)
}

fn collect_records(peers: &[Peer], request: RecordRequest) -> Result<Manifest> {
    peers
        .iter()
        .map(|peer| {
            peer.records(request)
                .with_context(|| {
                    format!(
                        "{request}: participant {} ({})",
                        peer.namespace_pid,
                        peer.endpoint.display()
                    )
                })
                .map(|records| (peer.namespace_pid, records))
        })
        .collect()
}

fn run() -> Result<(), Failure> {
    let args = Arguments::parse();
    let mut source = if args.prepare {
        Source::Unchanged
    } else {
        Source::MayHaveChanged
    };
    coordinate(args, &mut source).map_err(|error| Failure { error, source })
}

/// Run the action that `args` names. Preparation sets `source` before it starts its first
/// BeginCheckpoint exchange.
fn coordinate(args: Arguments, source: &mut Source) -> Result<()> {
    ensure!(
        args.inspect || args.prepare || args.restore,
        "an action is required"
    );
    ensure!(
        args.socket_dir.starts_with('/'),
        "--socket-dir must be an absolute path"
    );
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
        Topology::validate(
            &group::alone(collect_records(&peers, RecordRequest::Inspect)?),
            Membership::Alone,
        )?;
        return Ok(());
    }
    let path = args
        .checkpoint_dir
        .context("--checkpoint-dir is required")?
        .join("cuinterpose.state");
    let expected = if args.prepare {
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
    // Inspect does not freeze registries, but the application stops changing them before
    // preparation. The inspected topology names the creator's kind of each FABRIC import
    // of unknown kind, which BeginCheckpoint classifies.
    let inspected = Topology::validate(
        &group::alone(collect_records(&peers, RecordRequest::Inspect)?),
        Membership::Alone,
    )?;
    if args.prepare {
        let imports = peers
            .iter()
            .map(|peer| {
                let process = GroupPid {
                    rank: 0,
                    pid: peer.namespace_pid,
                };
                (peer.namespace_pid, inspected.imports(process))
            })
            .collect();
        // BeginCheckpoint freezes registries, not GPU work. From this point preparation
        // is fail-stop: callers must abandon the checkpoint and all source processes.
        *source = Source::MayHaveChanged;
        let mut participants = group::alone(collect_records(
            &peers,
            RecordRequest::BeginCheckpoint(&imports),
        )?);
        let topology = Topology::validate(&participants, Membership::Alone)?;
        execute(&peers, &topology, |_| Operation::PrepareMulticast)?;
        execute(&peers, &topology, |pid| {
            let holder = GroupPid { rank: 0, pid };
            let owners = topology.owners(holder);
            Operation::SaveAllocations {
                owners: owners.iter().map(|owner| owner.named_to(holder)).collect(),
            }
        })?;
        execute(&peers, &topology, |_| Operation::PrepareUnicast)?;
        // Publication failure is also fail-stop, even if publication succeeded before a
        // directory sync failed. Prepared processes cannot resume safely.
        state::write_atomic(&path, participants.get_mut(&0).unwrap())
            .with_context(|| format!("publish checkpoint state {}", path.display()))?;
    } else {
        let saved = group::alone(expected);
        let topology = Topology::validate(&saved, Membership::Alone)?;
        drop(inspected);
        // Importers need the FABRIC handles that creators export in the step before.
        let mut handles = HandleTable::default();
        handles.record(execute(&peers, &topology, |_| Operation::LoadAllocations)?)?;
        let replacements = handles.replacements();
        execute(&peers, &topology, |_| Operation::RestoreUnicast {
            replacements: replacements.clone(),
        })?;
        handles.record(execute(&peers, &topology, |_| {
            Operation::RestoreMulticastCreators
        })?)?;
        let replacements = handles.replacements();
        execute(&peers, &topology, |_| {
            Operation::RestoreMulticastImporters {
                replacements: replacements.clone(),
            }
        })?;
        execute(&peers, &topology, |_| Operation::RestoreMulticastDevices)?;
        execute(&peers, &topology, |_| Operation::RestoreMulticastBindings)?;
        let participants = collect_records(&peers, RecordRequest::Inspect)
            .context("inspect restored participants")?;
        group::verify_restored(
            saved,
            group::alone(participants),
            &handles,
            Membership::Alone,
        )?;
    }
    Ok(())
}

fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(failure) => {
            eprintln!("cuinterpose-coordinator: {:#}", failure.error);
            failure.status().into()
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
            (
                Request::BeginCheckpoint {
                    namespace_pid,
                    imports: Vec::new(),
                },
                control,
            ),
            (Request::Inspect { namespace_pid }, control),
            (
                Request::Export {
                    namespace_pid,
                    allocation: test_records::A,
                },
                control,
            ),
            (execute(Operation::PrepareMulticast), control),
            (
                execute(Operation::SaveAllocations { owners: Vec::new() }),
                carrier,
            ),
            (execute(Operation::PrepareUnicast), control),
            (execute(Operation::LoadAllocations), carrier),
            (
                execute(Operation::RestoreUnicast {
                    replacements: Vec::new(),
                }),
                control,
            ),
            (execute(Operation::RestoreMulticastCreators), control),
            (
                execute(Operation::RestoreMulticastImporters {
                    replacements: Vec::new(),
                }),
                control,
            ),
            (execute(Operation::RestoreMulticastDevices), control),
            (execute(Operation::RestoreMulticastBindings), control),
        ];
        for (request, expected) in cases {
            assert_eq!(request_timeout(&request), expected, "{request:?}");
        }
    }
}
