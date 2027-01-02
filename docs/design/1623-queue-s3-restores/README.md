<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# SNEP-1623: Queue S3 restores in PageBroker

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [User Stories (<em>Optional</em>)](#user-stories-optional)
    - [Story 1 (<em>Optional</em>)](#story-1-optional)
    - [Story 2 (<em>Optional</em>)](#story-2-optional)
  - [Limitations, Risks, and Mitigations](#limitations-risks-and-mitigations)
- [Design Details](#design-details)
  - [API](#api)
  - [Security](#security)
  - [Configuration (<em>Optional</em>)](#configuration-optional)
  - [Performance and Scalability (<em>Optional</em>)](#performance-and-scalability-optional)
  - [Monitoring](#monitoring)
  - [Test Plan](#test-plan)
  - [Graduation Criteria](#graduation-criteria)
- [Implementation History (<em>Optional</em>)](#implementation-history-optional)
- [Alternatives (<em>Optional</em>)](#alternatives-optional)
- [Appendix (<em>Optional</em>)](#appendix-optional)
<!-- /toc -->

## Summary

PageBroker should queue an S3 restore that arrives while every restore
transaction slot is in use, and start it in arrival order when a slot frees,
instead of failing it. `Commit` and `Abort` must keep working while restores
wait. This proposal covers #1623 and the older #198, which asks for the same
queueing mechanism with tighter default limits, so the two are designed once
rather than as competing policies.

## Motivation

Today a restore that reaches `pageBroker.s3.limits.activeTransactions`
(default 8) is rejected with `INSUFFICIENT_STORAGE`, even when staging memory
is available. With the default limit, ten restores starting together on one
node fail the last two. #198 describes the same failure from the handler side:
`maxConcurrentRequests` caps all Unix-socket handlers, so when the cap is
reached the connection is closed and the caller fails, and the cap also counts
short `Commit` and `Abort` requests that should never wait behind a restore.

A bounded queue turns a spurious failure into a short wait, keeps the
configured concurrency limit intact, and gives overload a defined answer
instead of a dropped connection.

### Goals

- A restore that arrives while all transaction slots are in use waits in FIFO
  order and starts when a slot frees (#1623).
- One shared queueing mechanism serves both #1623 and #198, with the
  concurrency limit and queue capacity as configuration, not two code paths.
- `Commit` and `Abort` proceed while restores are copying or waiting.
- Overload past the queue capacity fails fast with a distinct, retryable
  error. A connection that arrives past the handler cap is closed without
  that error, and callers treat the close as the same retryable overload.
- Cancellation, copy failure, and daemon shutdown release queued entries,
  transaction slots, and staging reservations without leaks. A caller that
  disconnects while queued is removed; a caller that disconnects after its
  copy has started does not stop that copy (see Proposal).

### Non-Goals

- Changing the staging byte budget (`stagingBytes`) or how a restore that does
  not fit staging space is rejected.
- Queueing captures or uploads. Only `StagedRestore` enters the queue.
- Cross-node scheduling. The queue is per PageBroker daemon.
- Promptly cancelling an active staged restore when its caller disconnects.
  Only GPU connections have a disconnect watcher today; a staged restore has
  none, and adding one is separate work with its own acceptance criteria.
- Priority or fairness classes between tenants. Arrival order only.

## Proposal

PageBroker admits `StagedRestore` requests through a bounded FIFO queue in
front of the existing transaction slots:

1. If a transaction slot is free and the queue is empty, the restore starts
   immediately, as today. A new arrival never overtakes a queued restore:
   when a slot frees, it goes to the head of the queue first.
2. If every slot is in use, or a restore is already queued, and the queue has
   room, the request waits. It holds no staging reservation and no
   transaction slot while waiting; both are taken only when it leaves the
   queue and starts copying.
3. If the queue is full, the request fails immediately with a new
   `RESOURCE_EXHAUSTED` failure code, distinct from `INSUFFICIENT_STORAGE`
   (which keeps meaning "does not fit staging space").

A waiting handler watches its connection while the restore is queued. The
caller sends nothing further on that connection, so a readable socket, a
hangup, or an error while waiting means the caller has gone, for example
because its deadline expired. The handler then removes the entry from the
queue. Removal and dequeue take the same queue lock and move the entry out
of the queued state, so exactly one of them wins: a cancelled entry never
starts, and an entry already dequeued is no longer cancellable from the
queue. When removal wins, the place in line passes to the next entry.

Dequeue must not win over a disconnect the handler has not yet observed.
Before moving an entry out of the queued state, the dequeuing handler
polls the connection without blocking for a hangup, an error, or readable
data; any of those means the caller has gone, so the entry is removed
instead of started and the slot passes to the next entry. The copy-start
check is the linearization point: the handler checks the connection once
more immediately before taking the staging reservation and starting the
copy, and a disconnect observed at or before that check aborts the
handoff with no copy started and no reservation held. A disconnect after
that check does not stop the copy. That matches the daemon today: only
GPU connections have a hangup watcher, while a staged restore runs inside
`HandleRequest` on its connection thread with nothing cancelling the copy
when the caller goes away. The copy runs to completion, or until an
`Abort` for the transaction arrives or the transaction expires. After a
successful copy the transaction stays `STAGED` and keeps its transaction
slot and configured staging reservation until `Commit`, `Abort`, or
expiry cleans up the staging directory; only the separate filesystem
reservation is released after copying. Queue capacity and wait-time
expectations must assume that hold: while all transaction slots remain
occupied, a queued restore behind a disconnected caller's active copy
waits until `Commit`, `Abort`, or expiry cleans up the staging
directory, exactly as it waits behind a connected caller. If another
transaction is finalized and frees a slot first, the queued restore can
start before the disconnected caller's transaction is cleaned up. The
queue-wait timeout is what bounds that wait.
So a caller that disconnects while queued never starts a copy, and a
caller that disconnects after the copy-start check leaves a copy that
finishes or is aborted or expires, with no slot freed when the copy
completes successfully.

`Commit` and `Abort` never enter the queue. A named finalization reserve of
at least one handler protects capacity for them against all non-finalization
work, not restores alone. Captures, uploads, active restores, and queued
restores are admitted only up to `maxConcurrentRequests` minus the
finalization reserve non-finalization handlers in use, so classified
non-finalization work is never admitted on a reserved handler. The one
exception is classification itself, below: a connection whose request has
not been read yet may borrow a reserved handler briefly to say what it
is, and that borrowing can delay a real `Commit` or `Abort`.

A connection is unclassified until the daemon has read its request, and the
daemon starts a handler before that read today. Unclassified connections
therefore count against the non-finalization bound. When that bound is full,
a new connection may use a reserved handler only to classify itself, and it
must do so within a short classification deadline (5 seconds from accept,
well under the queue wait). If it classifies as `Commit` or `Abort`, it
proceeds on the reserved handler. If it classifies as non-finalization
work, it fails with `RESOURCE_EXHAUSTED`. If it stays silent past the
deadline, the daemon closes it, so a silent connection can hold a reserved
handler for at most the classification deadline and no more unclassified
connections can be classifying than there are reserved handlers. A
connection that arrives when every handler up to `maxConcurrentRequests`
is in use is past the handler cap and is closed without
`RESOURCE_EXHAUSTED`; callers treat that close and `RESOURCE_EXHAUSTED`
as the same retryable overload and retry after backoff, subject to the
capture rule in the API section. That includes a `Commit` or `Abort`
that arrives while classifying connections hold every reserved handler:
it is closed at the cap, and its retry is what carries it past the
classification deadline. The retry budgets must therefore exceed that
deadline. `Commit` already retries transport errors for 30 seconds,
well past 5 seconds. `Abort` retries for only 2 seconds today, so this
proposal raises the `Abort` retry budget to exceed the classification
deadline with margin; without that raise, silent connections could hold
the reserve longer than an `Abort` is willing to retry and the `Abort`
would fail instead of being delayed. Retrying either request is safe
without assuming the closed attempt did not run: repeating `Commit`
returns the retained result, and repeating `Abort` for a retained
aborted transaction returns `AbortComplete`.
Queued restores occupy a handler while they wait, which is why queue
capacity must also be bounded with that cap in mind (see Configuration).

### User Stories (*Optional*)

#### Story 1 (*Optional*)

Ten pods restore on one node with the defaults of 8 active transactions and
1 queued transaction. Eight start, the ninth waits and then completes
without a retry loop in the caller, and the tenth fails at once with
retryable `RESOURCE_EXHAUSTED`.

#### Story 2 (*Optional*)

A restore is copying and another is queued. The first restore's caller sends
`Abort`; it is processed at once, the slot frees, and the queued restore
starts.

### Limitations, Risks, and Mitigations

- A queued restore waits with its connection open, so a long queue turns into
  caller-visible latency and can hit caller deadlines. Mitigation: small
  default queue, fail fast past capacity, and a queue-wait timeout after
  which the request fails with `RESOURCE_EXHAUSTED` rather than hanging.
- Non-finalization handlers, queued restores included, can reduce capacity
  for `Commit` and `Abort`. Mitigation: admit captures, uploads, and active
  and queued restores only up to `maxConcurrentRequests` minus the
  finalization reserve, and validate the configured slot and queue capacity
  against the same bound at startup.
- Head-of-line blocking: a queued restore whose staging allocation then fails
  must not stall the queue. Mitigation: on dequeue, if admission fails, fail
  that request and immediately offer the slot to the next in line.
- A caller that disconnects after its copy starts leaves the copy
  running. After a successful copy the transaction stays `STAGED` and
  keeps its slot and configured staging reservation until `Commit`,
  `Abort`, or expiry cleans up the staging directory; only the separate
  filesystem reservation is released after copying, so while all
  transaction slots remain occupied, queued restores behind it wait that
  long. If another transaction is finalized and frees a slot, a queued
  restore can start before this transaction is cleaned up. Mitigation:
  the queue-wait timeout bounds
  the wait, and callers that abandon a restore send `Abort`. A disconnect
  watcher for active staged restores would release the slot sooner, but
  it is
  separate work, not part of this proposal.

## Design Details

### API

- New wire failure code `RESOURCE_EXHAUSTED` in the PageBroker protocol,
  returned when the queue is full, a queued wait times out, or a
  non-finalization request arrives when only the finalization reserve is
  free. `RESOURCE_EXHAUSTED` and `INSUFFICIENT_STORAGE` are both retryable
  after backoff. The codes differ by cause, not by retryability: a transient
  queue or handler limit, versus a restore that does not fit staging space.
  A connection closed past the handler cap carries no code, and callers
  treat it as the same retryable overload.
- The Go client must carry the new code through to callers:
  `RESOURCE_EXHAUSTED` joins the `failureCode` allowlist in
  `agent/internal/pagebroker/errors.go`, so it does not collapse to
  `UNSPECIFIED`, and capture failure classification
  (`classifyCaptureFailure`) treats it as a retryable overload, alongside
  the existing pre-commit `INSUFFICIENT_STORAGE` case.
- A handler-cap close reaches the Go client as a transport error with no
  failure code, which capture classification treats as non-retryable today.
  The client must distinguish a close that arrives before any response to
  an admission request (preparing a checkpoint or a staged restore) from
  other transport errors. Only that pre-response close is retryable
  overload: no dump or restore work has started on the caller side, and a
  transaction the broker created before the close expires uncommitted.
  A transport error after admission keeps today's handling and is never
  retried on the assumption that work did not start. `Commit` and
  `Abort` are the exception that proves the rule: both already retry
  transport errors today, and a handler-cap close before any response
  joins that retry, with the budgets above. The retry repeats the same
  request and takes the retained result if the first attempt did run, so
  it never assumes the work did not start.
- A lost admission response is not proof that no work started:
  `StageRestore` copies before PageBroker sends its response, so a caller
  that retries blindly can hit `TRANSACTION_CONFLICT` with the same
  transaction ID or repeat the copy under a new ID while the first
  transaction still holds its slot and staging reservation. Admission is
  therefore idempotent by transaction ID. A retry must reuse the same
  transaction ID and the same request; PageBroker records the admission
  outcome for that ID and returns it for the duplicate (queued, copying,
  or admitted) instead of `TRANSACTION_CONFLICT`, without starting a
  second copy. A recorded `queued` outcome lives only as long as its
  queue entry. Removing a queued entry, whether for disconnect, queue-wait
  timeout, or shutdown, clears or updates the recorded outcome under the
  same queue lock that removes the entry, before the removal is visible
  to a duplicate, so no duplicate is ever told `queued` for an entry
  that no longer exists. A duplicate that arrives while the entry is
  still live attaches to that entry and shares its fate: it starts no
  second copy, and if the entry is then removed, the duplicate is
  released with the same retryable `RESOURCE_EXHAUSTED` as a timed-out
  wait instead of waiting on a dead entry. A duplicate that arrives
  after removal finds no recorded `queued` outcome and is treated as a
  fresh admission attempt under the same transaction ID and request,
  subject to the queue capacity at that moment, so it can queue again
  rather than being handed a stale outcome. The same ID with a different
  request is still `TRANSACTION_CONFLICT`. A caller that wants to abandon
  the attempt sends `Abort` for that ID, or waits for the uncommitted transaction to
  expire, before retrying under a new ID. The pre-response handler-cap
  close above is retryable only under this rule: the retry reuses the
  transaction ID, so it recovers the original outcome if the broker had
  in fact started work before the close.
- A queued transaction state so status and logs can distinguish waiting from
  copying, and so cancellation can find and remove a waiting entry.
- No wire change to `Commit`, `Abort`, capture, or upload requests. Capture
  and upload admission is subject to the finalization reserve above.

### Security

No new surface: the queue lives inside the daemon on the existing socket,
holds no credentials beyond what the waiting request already carries, and
drops them when the request ends, is cancelled, or times out, under the same
rules as an active restore.

### Configuration (*Optional*)

Two knobs, both under the existing S3 limits, with defaults that satisfy both
issues:

| Limit | Proposed default | Notes |
| --- | --- | --- |
| `activeTransactions` | 8 (unchanged) | Concurrent restores, as today |
| `queuedTransactions` | 1 when headroom allows, else 0 | Restores allowed to wait |

#198 proposed one staging copy at a time plus one waiting. #1623 keeps the
configured concurrency (default 8) and queues the excess. This proposal keeps
concurrency configurable through `activeTransactions`, so #198's policy is
`activeTransactions: 1, queuedTransactions: 1` and #1623's is the default
concurrency with a small queue. Whether the default queue should be 1 or
larger, and whether the default concurrency should drop, are the main open
questions for reviewers.

The bound uses the effective `activeTransactions`: the configured value,
except on PVC installs, where PageBroker runs with
`min(activeTransactions, maxConcurrentRequests - 1)` when the configured
value is higher. Available headroom is `maxConcurrentRequests` minus the
finalization reserve minus the effective `activeTransactions`.

When `queuedTransactions` is unset, it defaults to the smaller of 1 and the
available headroom, clamped at zero, so the default is never negative and
is 0 when there is no headroom. A configuration that is valid today still
starts after upgrade: with `activeTransactions: 8` and
`maxConcurrentRequests: 9`, the unset queue defaults to 0 and the queue
stays off until the operator raises `maxConcurrentRequests`. PageBroker
logs the effective `queuedTransactions` at startup, including an effective
queue of 0, so a queue that is off by defaulting is visible.

An explicit `queuedTransactions` that breaks the bound, where the effective
`activeTransactions` plus `queuedTransactions` exceeds
`maxConcurrentRequests` minus the finalization reserve, is rejected at
startup. The same check runs in daemon startup validation and in Helm
validation, using the same effective `activeTransactions`, so the two
cannot disagree about a PVC install.

A reserve larger than one handler tightens the same bound, so it can reduce
restore concurrency below the configured `activeTransactions`. With
`maxConcurrentRequests: 16`, effective `activeTransactions: 15`, and a
reserve of 3, only 13 non-finalization handlers are admitted and the
fourteenth concurrent restore is rejected, even though the unset queue
defaults to 0. The concurrency guarantee is therefore the smaller of the
effective `activeTransactions` and `maxConcurrentRequests` minus the
reserve. Preserving the full configured concurrency under a larger reserve
requires raising `maxConcurrentRequests` to at least the effective
`activeTransactions` plus `queuedTransactions` plus the reserve. PageBroker
logs the effective concurrency and queue at startup whenever the bound
reduces either, so the reduction is visible before an operator selects a
reserve larger than one.

### Performance and Scalability (*Optional*)

Queueing adds no copying work; it only defers admission. Memory held by a
queued entry is the request itself, with no staging reservation until dequeue.
Throughput is unchanged because concurrency is unchanged.

### Monitoring

Log queue admission, dequeue, timeout, and rejection with transaction ID and
wait duration. Expose queue depth and wait time alongside the existing
PageBroker metrics so operators can tell queueing delay from copy time.

### Test Plan

Broker tests that:

- Fill every transaction slot, queue one more restore, then commit or abort an
  active transaction and verify the queued restore starts.
- Verify FIFO order with two queued restores, and that a restore arriving as
  a slot frees starts immediately only when the queue is empty and otherwise
  waits behind the queue head.
- Verify the restore past queue capacity receives `RESOURCE_EXHAUSTED`, and
  that `RESOURCE_EXHAUSTED` and `INSUFFICIENT_STORAGE` are both retryable
  after backoff.
- Verify captures and uploads cannot take the finalization reserve, and that
  `Commit` and `Abort` complete while a restore is copying and while one is
  waiting.
- Verify a silent unclassified connection cannot hold a reserved handler
  past the classification deadline, that a non-finalization request
  classifying on a reserved handler receives `RESOURCE_EXHAUSTED`, and that
  `Commit` still proceeds once the deadline frees the handler.
- Verify a `Commit` and an `Abort` that arrive while silent connections
  hold every reserved handler are closed at the handler cap and then
  succeed on retry once the classification deadline frees a handler,
  including that the `Abort` retry budget outlasts the deadline.
- Verify a caller that disconnects while queued is removed from the queue
  and never starts, including when the disconnect is still unobserved as
  dequeue takes the queue lock and when it lands between dequeue and the
  copy-start check, and that the next queued restore takes its place.
- Verify a lost admission response recovers idempotently: a retry with the
  same transaction ID and request returns the original admission outcome
  without a second copy or a `TRANSACTION_CONFLICT`, the same ID with a
  different request still conflicts, and a retry under a new ID happens
  only after `Abort` or expiry of the first transaction.
- Verify disconnect-then-duplicate: a queued caller disconnects and its
  entry is removed, then a duplicate with the same transaction ID and
  request is admitted as a fresh attempt or fails with retryable
  `RESOURCE_EXHAUSTED` at queue capacity, never with a stale `queued`
  outcome; and a duplicate that attached to the live entry before removal
  is released with retryable `RESOURCE_EXHAUSTED` when the entry is
  removed, without a second copy starting.
- Verify a caller that disconnects after the copy-start check does not
  stop the copy: after a successful copy the transaction stays `STAGED`
  and keeps its slot and configured staging reservation, a queued
  restore behind it does not start at copy completion, and the slot
  frees only when `Commit`, `Abort`, or expiry cleans up the staging
  directory. Verify only the separate filesystem reservation is
  released after copying.
- Verify the Go client delivers `RESOURCE_EXHAUSTED` to callers with that
  code, capture classification marks it retryable, and a pre-response
  handler-cap close on an admission request is retryable while a transport
  error after admission is not.
- Verify cancellation of a queued request, a copy failure after dequeue, and
  daemon shutdown each release the queue entry, slot, and staging reservation.
- Verify an unset `queuedTransactions` defaults to the available headroom
  clamped at zero, including `activeTransactions: 8` with
  `maxConcurrentRequests: 9` starting with an effective, logged queue of 0
  and the PVC effective `activeTransactions` case.
- Verify daemon startup and Helm validation both reject an explicit
  `queuedTransactions` that puts effective active slots plus queue above
  `maxConcurrentRequests` minus the finalization reserve.

### Graduation Criteria

Alpha when the queue, `RESOURCE_EXHAUSTED`, and the tests above land behind
the new limit with the default queue of 1. Beta after e2e restore runs show
queued restores completing under contention without caller retries. GA when
the defaults have soaked in a release with no queue-related incidents.

## Implementation History (*Optional*)

- #198 filed for bounded restore staging queueing.
- #1623 filed for queueing S3 restores at the transaction limit; maintainers
  asked for this SNEP covering both before implementation.

## Alternatives (*Optional*)

- Retry in the caller on `INSUFFICIENT_STORAGE`. Rejected: every caller needs
  the same backoff logic, retries thunder, and the error does not distinguish
  contention from a genuinely full staging area.
- Raise `activeTransactions`. Rejected: the limit exists to bound staging
  memory and copy contention; raising it trades a failure for resource
  pressure and still fails at the new limit.
- Unbounded queue. Rejected: waiting handlers exhaust
  `maxConcurrentRequests` and block `Commit` and `Abort`, which is the #198
  failure mode.

## Appendix (*Optional*)

Open questions for reviewers:

1. Default `queuedTransactions`: 1, or scale with `activeTransactions`?
2. Should the default `activeTransactions` stay 8, or move toward #198's
   one-at-a-time staging?
3. Queue-wait timeout value, and whether it reuses `transactionSeconds`.
4. Finalization reserve size: one handler, or more, given that a larger
   reserve reduces admitted concurrency unless `maxConcurrentRequests`
   rises with it (see Configuration)?
