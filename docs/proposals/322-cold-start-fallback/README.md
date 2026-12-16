<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# SNEP-322: Cold-start fallback when a restore fails

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [User Stories](#user-stories)
    - [Story 1: the checkpoint on this node is damaged or gone](#story-1-the-checkpoint-on-this-node-is-damaged-or-gone)
    - [Story 2: the Pod lands on a node the checkpoint does not fit](#story-2-the-pod-lands-on-a-node-the-checkpoint-does-not-fit)
    - [Story 3: the cold-started workload crashes](#story-3-the-cold-started-workload-crashes)
    - [Story 4: a team wants a failed restore to stay failed](#story-4-a-team-wants-a-failed-restore-to-stay-failed)
  - [Limitations, Risks, and Mitigations](#limitations-risks-and-mitigations)
- [Design Details](#design-details)
  - [When the agent starts a cold start](#when-the-agent-starts-a-cold-start)
  - [Which failures can cold start](#which-failures-can-cold-start)
  - [How the proxy starts the command](#how-the-proxy-starts-the-command)
  - [Several destination containers](#several-destination-containers)
  - [If the agent restarts midway](#if-the-agent-restarts-midway)
  - [How the rest of the system reads the condition](#how-the-rest-of-the-system-reads-the-condition)
    - [What the reason of the condition tells the reader](#what-the-reason-of-the-condition-tells-the-reader)
    - [Gaps in how the condition is read](#gaps-in-how-the-condition-is-read)
  - [Probes](#probes)
  - [API](#api)
  - [Security](#security)
  - [Monitoring](#monitoring)
  - [Dependencies](#dependencies)
  - [Test Plan](#test-plan)
  - [Graduation Criteria](#graduation-criteria)
- [Alternatives](#alternatives)
- [Appendix](#appendix)
  - [Restore steps and cold start](#restore-steps-and-cold-start)
<!-- /toc -->

## Summary

When a restore fails and cannot succeed, the Pod starts its workload from
scratch (a cold start) in the same container, running as its Pod spec describes,
instead of staying failed. A cold start is slower than a restore, but the Pod
ends up serving rather than waiting for someone to replace it. The Pod still
reports that its restore failed. The feature is opt-in with an annotation, and
is off otherwise.

## Motivation

A restore is an optimization: the Pod's own command could start the same
workload, only slower. Today, when a restore fails, nothing takes over. The
node agent publishes `nvidia.com/Restored=False`, the container ends, and a Pod
that should have been serving in seconds is not serving at all. A restore can
fail for reasons nobody in the request path controls: the checkpoint is damaged
or gone, the node refuses it as incompatible, or CRIU, the CUDA restore, or
PageBroker fails on this node only. The caller must notice and recreate the Pod
while the GPU sits idle. A cold start does not depend on the checkpoint, so it
can work when the restore cannot.

This proposal is about what happens after a restore has failed. It is separate
from restore retry (#247), which makes transient failures succeed on another
attempt. Fallback acts when the restore has failed, whatever the cause: for
example a damaged checkpoint, or a node that refuses it.

### Goals

1. A restore that has failed, on a Pod whose restore failure policy is
   `cold-start` and whose container is not
   [tainted](#which-failures-can-cold-start), ends with the Pod
   running exactly as its Pod spec describes (image, command, arguments,
   environment, mounts, probes), with no action from the caller.
2. The cold start happens in place: the same container.
3. The Pod behaves as if started without Snapshot, except for the record of the
   failed restore: the `Restored=False` condition and an event.
4. A restore that succeeds, or is still in progress, behaves as it does today.
5. Fallback never runs the command in a tainted container (see
   [which failures can cold start](#which-failures-can-cold-start)). Those
   failures end as they do today.
6. The behavior is chosen per Pod by an annotation, and the default is not to
   cold start. There is no new CRD field or controller.

### Non-Goals

1. **Retrying a failed restore** (#247). Fallback acts once the restore has
   failed.
2. **Nodes without the restore proxy.** On those, a Pod cannot fall back.
3. **What a restarted container does.** The first cold start happens in place
   and needs no restart. What a restarted container does, including restoring
   again into it, is not part of this proposal (see #247 and PR #174).
4. **A restore Pod whose `PodSnapshot` does not exist or is not `Ready` yet.**
   It keeps waiting, as it does today. That wait is not a failed restore, so it
   never reaches fallback.
5. **A restore Pod that restores in a group** (`nvidia.com/restore-from-group`).
   A group member never cold starts. The group path does not read
   `nvidia.com/restore-failure-policy`.

## Proposal

A Pod opts in with the annotation
`nvidia.com/restore-failure-policy: cold-start`. The restore proxy
(`snapshot-restore-proxy`) is already PID 1 of every destination container,
waiting for the restore result. When the restore fails, the node agent decides
whether a cold start is allowed. If it is, the agent tells the proxy, and the
proxy replaces itself with the container's own command.

The moment that matters is when the restore has failed: the point where the
agent today writes `restore-failed` and publishes the `Restored=False`
condition. Just before the agent writes `restore-failed`, it starts a cold start
instead, if both hold:

1. **The policy is cold-start.** The Pod's `nvidia.com/restore-failure-policy`
   is `cold-start`.
2. **The container is clean.** The failure came from a step that has not changed
   the container. The agent decides by the step the failure came from (see
   [Which failures can cold start](#which-failures-can-cold-start)). Otherwise the
   failure ends as it does today.

```mermaid
sequenceDiagram
    participant A as Node agent
    participant F as Control directory
    participant P as Restore proxy (PID 1)

    A->>A: the restore has failed
    A->>A: policy is cold-start + the container can cold start
    A->>A: 1. record the cold start on the Pod
    A->>F: 2. write the cold-start trigger
    A->>A: 3. publish Restored=False + fallback sentence
    P->>F: 4. sees the trigger, removes it
    P->>P: 5. exec the command from the Pod spec
    Note over P: the Pod spec's command is now PID 1
```

The agent makes no further restore attempt on this container. From here on it is
an ordinary container running the Pod spec's command.

### User Stories

#### Story 1: the checkpoint on this node is damaged or gone

After a node is replaced, a `PodSnapshot` still reads `Ready` but the files
behind it are gone. Without fallback, every replica scheduled onto the broken
storage stays failed until a person finds out. With fallback, each replica loads
the model from scratch and joins the service late, but joins it. The failure is
found while the agent reads the checkpoint, before the container is touched, so
the container is still [clean](#which-failures-can-cold-start).

#### Story 2: the Pod lands on a node the checkpoint does not fit

A checkpoint taken on one GPU generation is scheduled onto a node of another. The
compatibility check refuses the restore (`RestoreIncompatible`) before anything
is changed. The Pod falls back to a cold start on the GPU it was given, which is
correct on any node.

#### Story 3: the cold-started workload crashes

A replica falls back, starts cold, and later crashes (an out-of-memory kill, for
example). The kubelet restarts it by the Pod's `restartPolicy`, with the usual
back-off. What the new container does is outside this proposal (see
[Non-Goals](#non-goals)).

#### Story 4: a team wants a failed restore to stay failed

A team suspects a bad capture and wants the failure to be visible, not hidden by
a Pod that serves anyway. It leaves the annotation unset.

### Limitations, Risks, and Mitigations

- **Not every failure can cold start.** After a restore has started changing the
  container, the container may not be clean. Those failures end as they do today
  (see [which failures can cold start](#which-failures-can-cold-start)). Only the
  failures from a step that has not changed the container cold start.
- **The restore flow and the table must change together.** The agent cannot tell
  that a new write was added inside a step the table says can cold start. Anyone who
  changes the restore flow updates the table in the same change, and a reviewer
  checks it. Tests cover the steps they inject failures into, so they catch a
  wrong row, but not a change that nobody classified.
- **A Pod can end with some containers restored and some cold-started.** A
  restored container continues from the checkpoint: its memory, its open files,
  and its GPU state are the ones that the checkpoint saved. A cold-started
  container runs its command from the beginning, as if the Pod had started with
  no checkpoint. If the containers share state, for example a file or a socket,
  the two can disagree about it. A Pod whose containers depend on each other
  this way must not set the policy to `cold-start`. See
  [Several destination containers](#several-destination-containers).
- **Probes must suit both starts.** See [Probes](#probes).
- **A workload that crashes on every start loops**, bounded by the kubelet's
  restart back-off and the restart policy.
- **A restart of the agent can end a cold start that is about to run.** This
  needs a restore failure and an agent restart at the same short time. See
  [If the agent restarts midway](#if-the-agent-restarts-midway).
- **The Pod needs the restore proxy.** A node without it keeps today's behavior.

## Design Details

### When the agent starts a cold start

The restore controller starts a cold start at the point where a restore has
failed, just before it would write `restore-failed`, and only when both
conditions of the [Proposal](#proposal) hold. One function, `requestColdStart`,
is the only place that writes the trigger for a proxy.

| Condition | Where it comes from |
| --- | --- |
| Policy is cold-start | `nvidia.com/restore-failure-policy` is `cold-start` on the Pod. |
| Container is clean | The failure came from a step that has not changed the container (see below). |

That the restore has failed is the trigger, not a condition, whatever the
cause: a damaged checkpoint, a node that refuses it, a CRIU or CUDA error, or
retries used up (#247).

```text
when the restore of destination D has failed:
  if policy(pod) != cold-start:     fail as today
  elif tainted(D):                  fail as today
  else:                             hold D for a cold start
```

The agent does not start the cold start of a destination at once. It holds the
destination until every destination of the Pod has a result, because the Pod
has one condition. It then does these steps, in this order:

1. **Record the cold start on the Pod.** The agent writes the annotation
   `nvidia.com/restore-cold-start-status`. It has one entry for each held
   destination: its state, the ID of its container, whether the node refused it,
   and the UID of the Pod. This record is what the agent finds again after a
   restart (see [If the agent restarts midway](#if-the-agent-restarts-midway)).
   The record comes first, so no trigger exists that the record does not name.
   If the agent cannot write the record, it writes no trigger. It ends every
   held destination as it does without cold start.
2. **Write the triggers.** For each held destination, the agent writes
   `cold-start` into the destination container's control directory and emits
   the "cold start requested" event. It writes once, as the agent does for
   `restore-complete` and `restore-failed`. The agent writes the file through
   the PID of the container's PID 1, so it lands in the container's own control
   volume. The agent has no second way to write it by the path of that volume on
   the node. That path is for a container with no process, and then no proxy
   exists to read the file.
3. **End a destination whose trigger could not be written.** The agent emits
   the "cold start not possible" event for it and goes on with the others. When
   it has tried every write, it ends the restore of each such destination as it
   does without cold start (`restore-failed`, then the kill) and sets its entry
   in the record to `ended`. A destination whose trigger is written is never
   ended by a later failure: its command may already run.
4. **Publish the terminal condition.** It sets `nvidia.com/Restored` to
   `False`. This is not a new status, and it is terminal. The reason is the
   one that the outcome of the whole Pod has: `RestoreFailed`,
   `RestoreIncompatible`, or `RestorePartiallySucceeded` when some destinations
   restored (see [Several destination containers](#several-destination-containers)).
   The message ends with `Falling back to the container command.` A Pod with
   several destinations has a sentence that names the ones that cold start:
   `Falling back to the container command for <names>.` If a trigger write
   failed, the message also ends with `Fallback could not be prepared for
   <name>: <cause>.` There is one `<name>: <cause>` pair for each such
   destination, separated by `;`. With one destination, it is `Fallback could
   not be prepared: <cause>.` The fallback sentence names only the destinations
   that have a trigger, so the condition does not promise a cold start that does
   not happen. The write is a server-side apply on the status subresource, so
   conditions owned by the kubelet are untouched. The agent writes the condition
   once, after the triggers.

The record is the guard, not the condition. If the agent restarts after step 2
and before step 4, the Pod has no terminal condition yet. The agent reads the
record, does not restore into the container, and writes the condition from the
record (see [If the agent restarts midway](#if-the-agent-restarts-midway)). The
condition is text for people. No code reads it to decide what to do.

**What changes without a cold start.** Without a cold start, the agent writes `restore-failed`, kills PID 1
(the proxy), and then publishes the condition. The proxy also exits 112 on its
own when it sees `restore-failed`. For a cold start the agent does neither,
because it must not end the container.

**When a cold start is not possible**, because a condition does not hold or the
node runs no restore proxy (see "Nodes without the restore proxy" in
`docs/reference/restore-pod-contract.md`), the
current failure behavior stays: the agent writes `restore-failed` and kills
PID 1. The container ends, and the kubelet restarts it or lets the Pod end, by the
Pod's `restartPolicy`, which also frees the Pod's resources.

### Which failures can cold start

An in-place cold start is possible only if the container still looks as it did
before the restore. A restore changes the container step by step, so the agent
decides by the step the failure came from (the `Step` names in
`agent/internal/executor/step.go`):

- **Clean:** the failure came from a step that has not changed the container,
  for example reading the checkpoint or checking that it fits the node. The agent
  can cold start.
- **Tainted:** the failure came from a step that changed the container, or from
  one the agent cannot show has not. The restore ends as it does today. The agent
  never cold starts a tainted container.

Only a failure at a clean step cold starts, which covers Stories 1 and 2. A step
with no row in the [table of steps](#restore-steps-and-cold-start) counts as
tainted, so a new step fails safe, and a test checks that every restore step has
a row. Inside `nsrestore`, a failure from `executeRestore` on is tainted whatever
the step. The table, in the appendix, lists every restore step and whether a
failure there can cold start.

### How the proxy starts the command

The command travels as the proxy's own arguments, after a `--`. When the kubelet
creates a destination container, the NRI plugin sets its command to the proxy,
then `--`, then the container's original command and arguments:

```text
/snapshot-control/snapshot-restore-proxy -- <original command> <original args...>
```

The proxy ignores them unless it cold starts. Everything after the first `--` is
the command, passed on as it is, with no parsing or escaping. They are set again
at every container creation, and nothing in the Pod can change them. The agent's
check that PID 1 is the proxy compares only the program, not the arguments.

The agent asks for a cold start with one file in the container's control
directory (`/snapshot-control`, one subdirectory per destination, see
`docs/reference/restore-pod-contract.md`): **`cold-start`**, the trigger. It is
empty; its presence is the signal.

The proxy checks for the trigger in every check of the control directory, before
`restore-complete` and `restore-failed`, so a cold start wins. When it finds it:

1. It **removes the trigger**. The control directory is a Pod volume that outlives
   a container, so a trigger left behind would cold start the next container
   without a restore attempt. If it cannot remove the trigger, it runs nothing
   and exits 113.
2. It calls `exec` on the command from its arguments, looking the program up in
   the container's `PATH`. The command is PID 1, with the environment and user
   the Pod spec gives.

If the proxy has no `--`, or nothing after it, it exits 113 (the existing
proxy-error code). If the program is not found, it exits 127; if `exec` fails for
another reason, 126, as a shell does.

**Variables in the command.** The kubelet expands `$(VAR)` references in the Pod
spec's `command` and `args`, from the container's environment, before it creates
the container. The plugin therefore receives the expanded values and the proxy
passes them on as they are, so `$(VAR)` needs nothing from Snapshot. A plain
`$VAR` is not expanded by the kubelet; it stays as written, as in a Pod without
Snapshot. A command that is a shell (`sh -c '... $VAR'`) expands it when it
runs, from the environment the proxy passes on unchanged: the proxy does not
alter its environment.

The proxy runs as the container's own user, so it needs no more rights than it
has now: removing a file in its own volume, and `exec` of what the Pod spec
already allows.

### Several destination containers

A restore Pod can have several destination containers (the container map).
Each destination decides for itself. The Pod has one condition, and it reports
all of them:

- A destination that failed or was refused, and that can cold start, cold
  starts. It does not matter whether another destination restored.
- A destination that cannot cold start ends as it does today.
- The condition keeps the reasons it has today. If every destination restored,
  the reason is `RestoreSucceeded`. If at least one restored and at least one
  did not, it is `RestorePartiallySucceeded`, and the message names each
  destination that did not restore and why. If none restored, the reason is `RestoreFailed`
  (`RestoreIncompatible` when the node refused every destination).
- A destination that cold starts adds the fallback sentence to the end of the
  message, whatever the reason. A Pod with several destinations has a sentence
  that names them.
- The agent holds back the kill and `restore-failed` for a destination that can
  cold start until all destinations are done. It then records the cold start,
  writes the triggers, and publishes the condition. The wait is needed because
  the condition is one record for the whole Pod.
- Each destination has its own trigger and its own proxy.

The agent does not check that a restored destination and a cold-started one
agree about the state they share. See the limitation about mixed Pods in
[Limitations, Risks, and Mitigations](#limitations-risks-and-mitigations).

Sidecars that are not destinations are left alone.

### If the agent restarts midway

The agent can restart after it has recorded the cold start and before the proxy
has started the command. The record on the Pod
(`nvidia.com/restore-cold-start-status`) is what the agent finds again. It does
not read the message of the condition.

Each entry of the record has a state:

| State | Meaning |
| --- | --- |
| `held` | The agent chose a cold start. The trigger may not be written yet. |
| `started` | The agent checked, after a restart, that the container takes or runs the cold start, or is gone. |
| `ended` | The cold start did not happen. The destination ended as it does without cold start. |

The record also covers a Pod that has no terminal condition yet. The agent can
restart after it wrote the triggers and before it wrote the condition. The Pod
then still looks as if its restore runs. A Pod that is not terminal and has an
entry that is not `ended` is not restored again, because its container may run
its own command. The agent checks its destinations as below, and then writes
the condition from the record. The record has no result for each destination.
The reason is therefore `RestoreFailed`, or `RestoreIncompatible` when the node
refused every recorded destination. The message says that the agent restarted
before it wrote the result, and names the destinations that cold start. A Pod
that restored some destinations gets the reason `RestoreFailed`, not
`RestorePartiallySucceeded`. A rare restart can give this coarser verdict.

After a restart, the agent checks each destination in the state `held`. It looks
at the container that it held, found by the container ID in the entry, and not
at the container that runs now. A container that the kubelet started again has
another ID, so the agent does not mistake it for the held one. The agent checks
in this order:

1. **The container does not run, or is gone.** Nothing to do. The entry becomes
   `started`.
2. **The trigger exists.** The proxy has not taken it yet, and will. The entry
   becomes `started`.
3. **No trigger, and PID 1 is not the proxy.** The command is already running.
   The entry becomes `started`. The agent never kills a container whose PID 1 is
   not the proxy.
4. **No trigger, PID 1 is the proxy, and the node refused this destination.**
   The proxy keeps running, as it does for a refusal without cold start. The
   agent does not kill it. The entry becomes `ended`.
5. **No trigger, and PID 1 is still the proxy.** The agent cannot tell whether
   it never wrote the trigger or the proxy is taking it right now. When in
   doubt, the container counts as tainted: the agent ends the restore of that
   destination as it does without cold start (`restore-failed`, then the kill),
   emits the "cold start not possible" event with the cause `the agent
   restarted before the cold start was requested`, and sets the entry to
   `ended`.
6. **The agent cannot tell.** It cannot read the container state or the
   trigger. The entry stays `held`, and the agent checks again on its next look.

The agent does not change a condition that it already wrote. The condition
keeps the fallback sentence for a destination that case 5 ended. The event and the
record show what happened to it. The sentence is the decision that was
published, not a promise that the command runs (see
[What the reason of the condition tells the reader](#what-the-reason-of-the-condition-tells-the-reader)).

**Known limitation.** The proxy removes the trigger before it calls `exec`. In
case 5, the agent then sees "no trigger, PID 1 is the proxy" also when the proxy
is about to run the command. If `exec` completes between the check and the kill,
the kill ends the new command. This needs a restore failure and an agent restart
in the same short time, and the container ends, as it does for a failed
restore. A later change can close it: the proxy renames the trigger
instead of removing it, so the agent can tell a taken trigger from one that was
never written.

### How the rest of the system reads the condition

A cold start adds no condition and no reason. The `nvidia.com/Restored`
condition keeps the reason of the Pod's outcome. Only the end of its message
changes. The table shows each place that reads the condition, where it runs in
the restore flow, and what it does for the two kinds of Pod that can have a
cold-started destination:

- **All cold start:** no destination restored. The reason is `RestoreFailed`, or
  `RestoreIncompatible` when the node refused every destination.
- **Partial:** at least one destination restored, and at least one cold started.
  The reason is `RestorePartiallySucceeded`.

A Pod with a cold-started destination has the same reason as a Pod whose
containers ended. The two differ only in what the containers do. This is the
source of every gap in the table.

| # | Reader | Where in the flow | Reads | All cold start | Partial | Gap |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | Agent, terminal Pod handler (`handleTerminalRestorePod`) | A terminal Pod reaches the agent again, for example after an agent restart. It runs before any restore worker. | The record, then the condition. | Checks each `held` entry (see [If the agent restarts midway](#if-the-agent-restarts-midway)). Then reports the outcome in an event with the message of the condition, and removes the finalizer. | The same, with the event for a partial outcome. | None. It reads the record, not the reason. |
| 2 | Agent, Pod with a cold start record and no terminal condition (`finishColdStartedPod`) | The same dispatch, after the terminal check. It is reached only after an agent restart, because the agent keeps a finished result in memory until it writes it. | The record. Not the condition. | Checks each `held` entry, never restores into the container, and writes the condition from the record. The reason is `RestoreFailed`, or `RestoreIncompatible` when the node refused every recorded destination. | The same. The reason is `RestoreFailed`, because the record has no result for a destination that restored. | **Yes, for partial.** The verdict is coarser than the one the agent lost. The message says that the agent restarted. |
| 3 | Agent, retries (`nvidia.com/restore-retry-limit`) | Inside the restore worker, before the result of a destination is final. | The retry limit and the attempts used. | A destination is held for a cold start only after its attempts are used up. | The same. | None |
| 4 | Agent, restore in progress (`restoreInProgress`, `recoverCompletedRestore`) | While the restore runs, before the condition is terminal. | Only the reason `RestoreInProgress`. | Not reached. A cold start starts only when no destination is pending. | Not reached, for the same reason. | None |
| 5 | Agent, skip request (`nvidia.com/skip-compat-check`) | In the dispatch of a Pod, before the terminal handler. It is the only way to open a terminal restore again. | The reason `RestoreIncompatible`. | The node refused every destination, so the reason is `RestoreIncompatible`. A Pod that cold started has the same reason, so a skip request would open a restore on a container that runs its own command. | The reason is `RestorePartiallySucceeded`. The reader does not act. | **Yes, for all cold start.** The reason says "refused", and does not say that nothing runs. See [Gaps](#gaps-in-how-the-condition-is-read). |
| 6 | Agent, group restore (`nvidia.com/restore-from-group`) | The group path, instead of the restore worker. | `Restored` and `GroupRestoreFailed`. | Not reached. A group member never cold starts. | Not reached, for the same reason. | None. Group restore is a [non-goal](#non-goals). |
| 7 | Operator, `PodGroupRestore` status | After the members are terminal. | The reason of `Restored` for each member. | The same as without cold start, because a group member never cold starts. | The same. | None |
| 8 | Operator, Pod cache | Always. | The `Restored` condition. | The same. | The same. | None |
| 9 | Users, the CLI, and tools that wait for `Restored` | After the Pod is terminal. | The status and the reason. | `Restored=False` with `RestoreFailed` or `RestoreIncompatible` means that the container ended. With a cold start, the container runs its own command. | `RestorePartiallySucceeded` means that some containers ended. With a cold start, they run their own command. | **Yes, for both.** The reason does not tell the two cases apart. See [Gaps](#gaps-in-how-the-condition-is-read). |

#### What the reason of the condition tells the reader

The reason of `nvidia.com/Restored` says how many destinations restored from
the checkpoint. A cold start does not change this. The message says what
happened to each destination that did not restore.

| Outcome | Reason | Message |
| --- | --- | --- |
| Every destination restored | `RestoreSucceeded` | No fallback sentence. |
| At least one restored, at least one did not | `RestorePartiallySucceeded` | Names each destination that did not restore. Ends with the fallback sentence if one cold starts. |
| None restored | `RestoreFailed` | Ends with the fallback sentence. |
| None restored, and the node refused them | `RestoreIncompatible` | Ends with the fallback sentence. |

The fallback sentence names the destinations that cold start only when the Pod
has several destinations. A Pod with one destination has the sentence without a
name.

The fallback sentence is the decision that the agent published. It does not say
that the command runs. The agent publishes it after it writes the trigger, and the proxy runs the command later. A
failure after that is not written into the sentence: the proxy that cannot run
the command exits (see `docs/reference/restore-pod-contract.md`), and an agent
restart that ends a destination (case 5 of
[If the agent restarts midway](#if-the-agent-restarts-midway)) emits an event.

#### Gaps in how the condition is read

Each gap comes from the same fact: `Restored=False` while a container runs its
own command. The reason does not cause it, so a different reason for a mixed Pod
would not close any of them.

- **Skip request on a refused Pod (row 5).** A Pod that cold started must not
  open its restore again, because the container is not the container that the
  restore expects.
  - *How we solve it:* the agent reads the record, not the reason or the
    message. It ignores `nvidia.com/skip-compat-check` for a Pod that has a
    destination whose entry is not `ended`, and emits the event
    `RestoreSkipRequestIgnored`. A test covers this. To restore again, the user
    creates a new restore Pod.
- **Readers outside the agent (row 9).** `Restored=False` does not mean that
  the container is down.
  - *How we solve it:* the restore Pod contract and the CLI reference say so.
    They give the fallback sentence as the way to tell the two cases apart.
    The record is internal to the agent and is not part of the contract.

### Probes

Fallback changes no probe. The Pod's probes apply to a restore and to a cold
start alike, so any probe the user provides must suit both. The one to watch is
the startup probe, whose failure limit must cover the longer of the two (normally
the cold start).

The probe added by `Options.EnableStartupGate` (`cat
/snapshot-control/restore-complete`) must not be used with fallback: a
cold-started container never produces that file, so the kubelet would kill it.

### API

No CRD, status field, or condition type is added. One annotation is new:
**`nvidia.com/restore-failure-policy`**, on the restore Pod:

- `fail`, or absent (the default): a failed restore ends as today.
- `cold-start`: a failed restore that can cold start does.

An unrecognized value is logged and treated as `fail`, because the agent cannot
reject the Pod. The `cold-start` file and the proxy's arguments are
internal to the agent, the NRI plugin and the proxy; the restore Pod contract
documents the file next to `restore-complete`.

The agent also keeps its own record of the cold start on the Pod, in the
annotation `nvidia.com/restore-cold-start-status` (see
[If the agent restarts midway](#if-the-agent-restarts-midway)). Only the agent
writes it, and it is not part of the Pod contract. A user does not set it, and
a tool must not depend on it.

### Security

No security impact is expected.

### Monitoring

- **Condition.** The reason of the Pod's outcome (`RestoreFailed`,
  `RestoreIncompatible`, or `RestorePartiallySucceeded`) and a message ending
  `Falling back to the container command.`, or saying why fallback cannot
  happen.
- **Record.** The annotation `nvidia.com/restore-cold-start-status` shows, for
  each held destination, whether the cold start is `held`, `started`, or
  `ended`. It is for the agent and for debugging.
- **Events.** On the Pod, like the other restore events (reasons follow
  `docs/development/naming.md`):
  - **Cold start requested.** A Warning, emitted by the agent when it writes the
    trigger, naming the failure that caused it. The proxy emits no event, because
    it cannot call the API; it logs.
  - **Cold start not possible.** A Warning with the reason: the container is
    tainted (with the step), the proxy is missing, the trigger could not be
    written, or the agent restarted before it wrote the trigger.
  - **Skip request ignored.** A Warning, emitted once for each Pod, when a
    refused Pod that already cold started asks to skip the compatibility check.
- **Logs.** The agent logs each step and the cold start decision. The proxy logs that
  it runs the command.
- **Metrics.** A counter of cold starts by reason and a counter of refusals by
  step, following #665.

### Dependencies

- The restore proxy, which needs containerd 2.2 or newer with NRI v0.10 or newer
  (see `docs/reference/restore-pod-contract.md`), and the NRI socket mounted in
  the agent DaemonSet (charts newer than 0.2.0 do).

### Test Plan

Tracking: #322 (design), #689 (implementation), #244 (feature).

**Unit.**

- The annotation: `cold-start`, `fail`, absent, and an unrecognized value.
- The NRI plugin sets the proxy's arguments to `--` followed by the original
  command and args at every creation, and a container with no args still
  restores.
- The agent's PID 1 check accepts the proxy with arguments and refuses another
  program.
- The proxy: with the trigger it removes the trigger and
  `exec`s the command from its arguments (a stub `exec` in the test); the trigger wins over
  `restore-complete` and `restore-failed`; no `--`, or no command after it,
  exits 113; a command whose own arguments start with `--` is passed on whole; program not found exits 127; `exec` failure exits 126; and without a
  trigger it behaves as today.
- Starting a cold start: the record is written before the trigger, and the
  condition after it; the condition is written once; the trigger is written
  once; a trigger write failure ends the restore as today, with the "could not
  be prepared" message; a failure to write the record ends every held
  destination as today, with no trigger written; and a failure to write the
  condition keeps the triggers, ends nothing, and writes the condition again.
- Restart recovery, one case for each of the six cases of
  [If the agent restarts midway](#if-the-agent-restarts-midway): the container
  that the entry names is checked, not the container that runs now; a destination
  that the node refused is not killed; a container whose PID 1 is not the proxy
  is never killed; and a condition that was written is not changed.
- A Pod that has a record and no terminal condition is not restored again. The
  agent writes the condition from the record: the reason `RestoreFailed`, or
  `RestoreIncompatible` when every recorded destination was refused, and a
  message that names the destinations that cold start.
- The gate: each of the two conditions false on its own gives today's result.
- A refused Pod that cold started ignores a later `nvidia.com/skip-compat-check`,
  and its container is not touched. The agent emits `RestoreSkipRequestIgnored`
  once. A refused Pod that did not cold start still reopens.
- Classification: each row of the step table, with a failure injected into that
  step; and every restore `Step` has a row, so a new step without one fails the
  test.
- Several destinations: each destination decides alone. A destination that
  failed and can cold start cold starts, also when another destination
  restored. A tainted destination ends as today and does not stop another from
  cold starting. The condition has the reason of the whole Pod, and its message
  names the destinations that cold start.

**End to end.** Each test is slow, so each one covers a scenario that the unit
tests cannot. Three tests:

- A failed restore with the policy `cold-start` ends with the container command
  running as PID 1, `Restored=False` with the fallback sentence, and a restart
  count that did not change. A refused restore does the same. Both also work
  with `restartPolicy: Never`.
- A Pod with two destinations, one that restores and one whose checkpoint is
  damaged, ends with `RestorePartiallySucceeded`, with the second serving the
  container command.
- With the policy `fail`, or no annotation, a failed restore stays failed.

The unit tests cover the other cases: a tainted container fails as today, a
healthy restore is unaffected, and the proxy handles each shape of command.

### Graduation Criteria

* Cold start from the clean steps, with unit and end-to-end tests.

## Alternatives

**Restart the container and start it without the proxy.** The agent sets a
trigger, kills the container, and the NRI plugin lets the kubelet's new container
run as the Pod spec defines. This cannot be dirty: a new container has a fresh
writable layer. It was not chosen because it needs `restartPolicy` `OnFailure` or `Always`, a kubelet restart with its
back-off, and an NRI trigger on the container-creation path that must work when
the `PodSnapshot` is gone. In-place needs none of these, and deciding by the failed step answers its one
weakness, a container the restore has changed.

## Appendix

- #244: the feature request. #247: restore retry (PR #836). #665: metrics.
- SNEP-394: the capture-side retry. PR #174 and PR #906: restore of restarted
  containers.
- `docs/reference/restore-pod-contract.md`: the restore Pod contract, including
  the restore proxy and its exit codes (112, 113).

### Restore steps and cold start

The steps follow the restore in execution order. "Host" steps run in the agent;
"in the container" steps run in `nsrestore`, inside the container's namespaces
(`agent/internal/executor/nsrestore.go`). "Cold start" says whether a failure at
the step can cold start.

| # | Step | Cold start | Why |
| --- | --- | --- | --- |
| 1 | Host: resolve the checkpoint, read the manifest, check compatibility | Yes | Read-only. A refusal (`RestoreIncompatible`) is here. |
| 2 | Host: find the container, check that PID 1 is the proxy | Yes | Read-only. No proxy means no fallback. |
| 3 | Host: mount the bundle, `cuinterpose`, the checkpoint source into the container | No | Changes the container's mounts. |
| 4 | Host: PageBroker stage | No | Changes PageBroker state. |
| 5 | In the container: read the manifest, check the CUDA job file, check LSM labels, build the CRIU options | Yes | Read-only. |
| 6 | In the container: write the inet remap file (`snapshot-inet-remap-*.map`) | No | Writes a file that is never deleted. |
| 7 | In the container: stage the rootfs diff to a temporary file | No | Writes a temporary file. |
| 8 | In the container: apply the rootfs diff (`tar -x` into `/`) | No | Starts writing files and leaves no record of which. With `--skip-old-files` a half-written file is never fixed. |
| 9 | In the container: apply the deleted-files list (`RemoveAll`) | No | Deletes files, and errors are only logged. |
| 10 | In the container: write `/snapshot-control/cuda-job` | No | Writes a file. |
| 11 | In the container: bind-mount GPU device aliases | No | Changes the container's mounts. |
| 12 | In the container: unmount `/dev/shm` | No | Never remounted. |
| 13 | In the container: remount `/proc/sys` read-write | No | Changes a mount. |
| 14 | In the container: mount `securityfs` | No | Changes the container's mounts. |
| 15 | In the container: delete the `restore-*` sentinels and the CRIU `kdat` cache | No | After `executeRestore` starts, every failure is tainted. |
| 16 | In the container: CRIU scratch directory, replacement `files.img` | No | Writes files. |
| 17 | In the container: CRIU, before it calls `PreRestore` | No | After `executeRestore` starts, every failure is tainted. |
| 18 | In the container: CRIU, from `PreRestore` on | No | Processes and mounts are created. |
| 19 | In the container: CUDA restore, unlock, `cuinterpose` | No | Same as CRIU. |
| 20 | Host: PageBroker CustomStorage, GPU restore failed | No | The container is already terminated. |
