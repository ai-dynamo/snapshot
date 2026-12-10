<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Restore Retry

How the node agent retries a failed restore attempt: when it retries, and how
it keeps count across agent restarts. The settings are in the
[API Reference](../../reference/api.md#restore). This page is for contributors
changing the mechanism. For where it fits, see the
[Architecture](../../overview/architecture-overview.md#restore-flow).

<!-- toc -->
- [Attempts and the Deadline](#attempts-and-the-deadline)
- [Recovery After a Failed Attempt](#recovery-after-a-failed-attempt)
- [Waiting for the Next Attempt](#waiting-for-the-next-attempt)
- [Agent Restarts](#agent-restarts)
- [Retry Status](#retry-status)
- [Code Map](#code-map)
<!-- /toc -->

## Attempts and the Deadline

The retry limit is how many times the agent retries a destination after its
first attempt fails. It defaults to 0. All attempts of a destination share one
deadline: the start of the first attempt plus `restore.timeoutSeconds`. With a
limit above 0, the agent keeps the count, the deadline, and the last failure in
memory, in the destination's attempt record, keyed by the Pod's UID and the
container. It copies the record to the Pod's `nvidia.com/restore-retry-status`
annotation, as [Retry Status](#retry-status) describes.

## Recovery After a Failed Attempt

The agent decides what follows a failed attempt from the failure and from the
attempts and time left. It checks these in order:

| The failed attempt | What follows |
| --- | --- |
| Ran out the deadline, failed a check that no attempt can change, or got a PageBroker code that names the snapshot or the request | The restore ends |
| Changed the container | The restore ends |
| Was the last attempt, or left no time | `RestoreRetriesExhausted`, and the restore ends |
| Left the container untouched | A retry in the same container, after a backoff |

The checks that no attempt can change are the manifest validated against the
request, the cuinterpose library identity, and a PID 1 that is not the restore
proxy. An abort that left a PageBroker transaction open also ends the restore.
The PageBroker codes that end it are `ARTIFACT_NOT_FOUND`, `ARTIFACT_CORRUPT`,
`UNSUPPORTED_ARTIFACT`, `ACCESS_DENIED`, `STORE_MISMATCH`, and
`INVALID_REQUEST`.

An attempt changed the container when any of these happened:

- nsrestore reported that it began changing the container. It prints this
  progress message before it applies the rootfs diff.
- The agent could not remove a mount it added to the container.
- The container stopped during the attempt, with a limit above 0.

Another attempt after such a failure needs a new container, and the agent
does not start one, so the restore ends. The `RestoreAttemptFailed` event says
`another attempt needs a new container`, which tells this ending apart from a
failure that no attempt can fix.

The Pod's `restartPolicy` does not change which failures are retried. Retries
also work on nodes without the restore proxy.

The decision covers attempts only. A refusal by the compatibility gates is
reported as before and removes any record. A failed preflight, a failed write
of `restore-complete`, or a failed post-restore action ends the restore.

With a limit of 0, every failure ends the restore, as it did before retries.
The agent keeps no record, and emits no `RestoreAttemptFailed` or
`RestoreRetriesExhausted` event.

## Waiting for the Next Attempt

A retry does not run in the pass that saw the failure. The agent saves the
retry in the record, emits `RestoreAttemptFailed`, and leaves the destination
pending. The Pod's `nvidia.com/Restored` condition stays `RestoreInProgress`.
The next pass comes with the Pod's next update, or within 30 seconds.

A retry in the same container waits for its backoff: 30 seconds after the
first failed attempt, doubling up to 5 minutes. A pass that comes earlier does
nothing for that destination. The time left must cover the backoff, or the
restore ends as exhausted.

While an attempt runs, the agent's NRI plugin reports the container stopping.
With a limit above 0, that ends the attempt at once, and the failure counts as
one that changed the container. A failed attempt whose container the runtime
no longer runs counts the same way. With a limit of 0, the attempt runs as
before.

## Agent Restarts

A pass after an agent restart first checks for `restore-complete` through the
container's process, as before retries. When it is there, the pass runs only
the post-restore action, with a full `restore.timeoutSeconds` again. CRIU does
not run again.

A new agent remembers no attempt. The first pass for a Pod reads every entry
of its `nvidia.com/restore-retry-status` annotation whose `podUID` is the Pod's
UID, and ignores the others, such as entries copied with a Pod manifest. An
annotation the agent cannot parse ends the restore, rather than grant attempts
the agent cannot count.

A record that shows an attempt with no retry saved is an attempt that no agent
saw finish. The attempt runs again within the same deadline and keeps its
number, as it did before retries. It gets no `RestoreAttemptFailed` event,
since no agent saw it fail. This includes an attempt whose failure ended the
restore just before the agent stopped, before the Pod's status said so. With a
limit of 0 there is no record, so the attempt starts over with a full
`restore.timeoutSeconds`, as before retries.

An agent that is stopping does not decide anything for a failed attempt. It
writes nothing and stops no container, and the next agent finds the attempt
unfinished.

The annotation can lag the record, since the agent writes it in the
background. An agent that restarts before its last write lands leaves an older
entry. The next agent then repeats an attempt or waits a backoff again, at most
once for each restart, on the node and GPUs the Pod already holds.

## Retry Status

With a limit above 0, the agent writes the `nvidia.com/restore-retry-status`
annotation when an attempt starts and when one fails. The restore does not wait
for the write. The agent adds the Pod to a queue, and one goroutine writes the
records of all the Pod's destinations in one server-side apply. The
destinations restore in parallel, and a write from each would drop the
others' entries. Updates queued before a write go out in that write.

The apply has the field manager `snapshot-agent-restore` and a precondition on
the Pod's UID. The agent skips it when the value would not change, and drops it
when the Pod is gone. A failed write is tried 5 times with a backoff, and then
the agent emits `RestoreStatusUpdateFailed` on the Pod. The record in memory
stays correct, and the next update writes it again.

While the agent runs, it reads only its records in memory. The Pod that the
agent sees can lag its own writes, so the agent reads the annotation only after
a restart. With a limit of 0 there are no records, so the agent writes no
annotation. Its fields are in the [API Reference](../../reference/api.md#restore).

## Code Map

The code that implements restore retry is in these packages and files:

| Path | Holds |
| --- | --- |
| `agent/internal/controller/restore_attempts.go` | The attempt record in memory and its copy from the annotation, the retry limit, the deadline, and the start of each attempt |
| `agent/internal/controller/restore_recovery.go` | The recovery decision, the backoff, the check that the container stopped, and the events |
| `agent/internal/controller/restore_retry_status.go` | The queue and the goroutine that write the retry status annotation |
| `agent/internal/controller/controller.go` | `runRestore`, which runs one attempt |
| `agent/internal/executor/restore_failure.go` | `RestoreFailure`, which says where an attempt failed and whether it changed the container |
| `agent/internal/executor/nsrestore_output.go` | Reading nsrestore's progress message and its PageBroker code |
| `agent/internal/nri/plugin.go` | The report that a destination container stopped |
| `agent/internal/retrystatus/annotation_store.go` | The retry status annotation: its name, and how the agent writes it and reads it back |
| `agent/internal/runtime/container_state.go` | Whether the runtime still runs a container |
| `agent/internal/types/restore_retry_status.go` | The retry status type |
| `api/podcontract/restore_retry.go` | The retry limit annotation |
