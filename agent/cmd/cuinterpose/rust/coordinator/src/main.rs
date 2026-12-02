// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// SPDX-License-Identifier: Apache-2.0

//! Validate participants, coordinate CUDA lifecycle phases, and publish state, for one Pod
//! alone or as the relay of one Pod in a group that shares CUDA memory across Pods.
//!
//! The exit status tells the agent what a failed run may have done to the Pod's
//! processes. A usage error exits with 2, and any other failure with 1, except a
//! `--prepare` that started no BeginCheckpoint exchange with any process, which exits
//! with `SOURCE_UNCHANGED`. The processes then run on as the coordinator found them. A
//! coordinator that a signal ends has no status, so the agent must take that for a
//! failure that may have changed them. A relay's status describes the processes of its
//! own Pod only, whatever the other Pods of its group have begun.

#[cfg(test)]
mod fake_agent;
mod group;
mod relay;
mod session;
mod state;
#[cfg(test)]
mod test_records;
mod topology;

use anyhow::{Context, Result, bail, ensure};
use clap::Parser;
use cuinterpose_protocol::{
    self as protocol, ImportKind, Manifest, NamespacePid, Operation, Record, Reply, Request,
    Response,
};
use group::{GroupPid, Rank};
use relay::{Command, Mode, Outcome};
use session::Session;
use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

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
    /// The coordinator's end of the Unix socket to the attempt's session, which it
    /// inherits from the agent as this descriptor. The agent keeps the other end. Without
    /// it, the Pod runs alone.
    #[arg(long, requires_all = ["rank", "relay_ranks", "deadline"],
          value_parser = clap::value_parser!(i32).range(0..))]
    session_fd: Option<i32>,
    /// This Pod's rank in the group.
    #[arg(long, requires = "session_fd")]
    rank: Option<group::Rank>,
    /// Every rank that runs a relay. The lowest leads the group.
    #[arg(long, requires = "session_fd", value_delimiter = ',')]
    relay_ranks: Vec<group::Rank>,
    /// The attempt's deadline in seconds since the Unix epoch.
    #[arg(long, requires = "session_fd", value_parser = parse_deadline)]
    deadline: Option<SystemTime>,
}

/// The time that `--deadline` names. A relay waits up to `relay::END_WAIT` past it, so
/// that time must fit the system clock too.
fn parse_deadline(value: &str) -> Result<SystemTime, String> {
    let seconds = value.parse::<u64>().map_err(|error| error.to_string())?;
    SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_secs(seconds))
        .filter(|deadline| deadline.checked_add(relay::END_WAIT).is_some())
        .ok_or_else(|| "out of range for the system clock".to_owned())
}

impl Arguments {
    /// The group that `--session-fd` and its companions describe, if any.
    fn group(&self) -> Result<Option<(i32, relay::Group)>> {
        let Some(fd) = self.session_fd else {
            return Ok(None);
        };
        let required = "--session-fd requires its group arguments";
        let mut group = relay::Group {
            rank: self.rank.context(required)?,
            relays: self.relay_ranks.clone(),
            deadline: self.deadline.context(required)?,
        };
        group.check()?;
        Ok(Some((fd, group)))
    }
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

#[derive(Clone, Copy, Debug)]
enum RecordRequest<'a> {
    Inspect,
    /// With the creator's kind of each FABRIC import of unknown kind, by the PID of the
    /// process that holds it.
    BeginCheckpoint(&'a BTreeMap<NamespacePid, Vec<ImportKind>>),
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
/// participant's exchange takes its own entry of `operations`, which are in the order
/// of `peers` and all name the same step.
fn command_all(
    peers: &[Peer],
    operations: Vec<Operation>,
) -> Result<BTreeMap<NamespacePid, Reply>> {
    std::thread::scope(|scope| {
        let mut jobs = Vec::with_capacity(peers.len());
        let mut failures = Vec::new();
        for (peer, operation) in peers.iter().zip(operations) {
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
        ensure!(failures.is_empty(), "{}", failures.join("\n"));
        Ok(replies)
    })
}

fn collect_records(peers: &[Peer], request: RecordRequest) -> Result<Manifest> {
    peers
        .iter()
        .map(|peer| {
            peer.records(request)
                .with_context(|| {
                    format!(
                        "participant {} ({})",
                        peer.namespace_pid,
                        peer.endpoint.display()
                    )
                })
                .map(|records| (peer.namespace_pid, records))
        })
        .collect()
}

/// This Pod's processes, on which its relay runs the steps of a mode.
struct LocalPod<'a> {
    peers: &'a [Peer],
    /// Prepare: where the records frozen by BeginCheckpoint are published.
    state: Option<PathBuf>,
    /// Restore: the records published at capture, until the first Inspect sends them.
    saved: Option<Manifest>,
    frozen: Option<Manifest>,
    /// Set before the Pod starts its first BeginCheckpoint exchange.
    source: &'a mut Source,
}

impl<'a> LocalPod<'a> {
    fn new(
        peers: &'a [Peer],
        state: Option<PathBuf>,
        saved: Option<Manifest>,
        source: &'a mut Source,
    ) -> Self {
        Self {
            peers,
            state,
            saved,
            frozen: None,
            source,
        }
    }
}

impl relay::Pod for LocalPod<'_> {
    fn run(&mut self, command: &Command, rank: Rank) -> Result<Outcome> {
        let no_imports = BTreeMap::new();
        let request = match command {
            Command::Inspect => Some(RecordRequest::Inspect),
            Command::BeginCheckpoint { imports } => Some(RecordRequest::BeginCheckpoint(
                imports.get(&rank).unwrap_or(&no_imports),
            )),
            _ => None,
        };
        if let Some(request) = request {
            if matches!(request, RecordRequest::BeginCheckpoint(_)) {
                *self.source = Source::MayHaveChanged;
            }
            let records = collect_records(self.peers, request)?;
            if matches!(request, RecordRequest::BeginCheckpoint(_)) {
                self.frozen = Some(records.clone());
            }
            return Ok(Outcome::Records {
                current: records,
                saved: self.saved.take(),
            });
        }
        let operations = self
            .peers
            .iter()
            .map(|peer| {
                let process = GroupPid {
                    rank,
                    pid: peer.namespace_pid,
                };
                command
                    .operation(process)
                    .with_context(|| format!("{command} runs no operation"))
            })
            .collect::<Result<_>>()?;
        Ok(Outcome::Replies(command_all(self.peers, operations)?))
    }

    fn finish(&mut self) -> Result<()> {
        let Some(path) = &self.state else {
            return Ok(());
        };
        let records = self
            .frozen
            .as_mut()
            .context("preparation finished without BeginCheckpoint")?;
        // Publication failure is also fail-stop, even if publication succeeded before a
        // directory sync failed. Prepared processes cannot resume safely.
        state::write_atomic(path, records)
            .with_context(|| format!("publish checkpoint state {}", path.display()))
    }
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
    let membership = args.group()?;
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
    let (mode, state, saved) = if args.inspect {
        (Mode::Inspect, None, None)
    } else {
        let path = args
            .checkpoint_dir
            .context("--checkpoint-dir is required")?
            .join("cuinterpose.state");
        if args.prepare {
            // Reject existing output before BeginCheckpoint freezes any participant.
            match std::fs::symlink_metadata(&path) {
                Ok(_) => bail!(
                    "{} already exists; use a new checkpoint directory",
                    path.display()
                ),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            (Mode::Prepare, Some(path), None)
        } else {
            let saved =
                state::read(&path).with_context(|| format!("cannot parse {}", path.display()))?;
            ensure!(
                seen.iter().eq(saved.keys()),
                "restored processes do not match the checkpointed participants"
            );
            (Mode::Restore, None, Some(saved))
        }
    };
    let member = match membership {
        Some((fd, group)) => Some((Session::inherit(fd)?, group)),
        None => None,
    };
    relay::run(
        member,
        mode,
        &mut LocalPod::new(&peers, state, saved, source),
    )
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
