<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# SNEP-999: Restore a container again when it starts again

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [User Stories](#user-stories)
    - [Story 1: a restored inference server runs out of memory](#story-1-a-restored-inference-server-runs-out-of-memory)
    - [Story 2: a restore fails while the node is busy](#story-2-a-restore-fails-while-the-node-is-busy)
    - [Story 3: a cluster whose container runtime has no NRI](#story-3-a-cluster-whose-container-runtime-has-no-nri)
  - [Limitations, Risks, and Mitigations](#limitations-risks-and-mitigations)
- [Design Details](#design-details)
  - [Where the results live](#where-the-results-live)
  - [Starting each restore without an earlier result](#starting-each-restore-without-an-earlier-result)
  - [Finding a container that started again](#finding-a-container-that-started-again)
  - [Restoring the container again](#restoring-the-container-again)
  - [Telling the restored process to resume](#telling-the-restored-process-to-resume)
  - [API](#api)
  - [Security](#security)
  - [Performance and Scalability](#performance-and-scalability)
  - [Monitoring](#monitoring)
  - [Dependencies](#dependencies)
  - [Test Plan](#test-plan)
  - [Graduation Criteria](#graduation-criteria)
- [Alternatives](#alternatives)
- [Appendix](#appendix)
<!-- /toc -->

## Summary

A restore Pod's destination container will be restored again from the same `PodSnapshot` each time it starts again after the Pod's restore ended, on every node. Each destination container's `restore-complete` and `restore-failed` will move from the Pod's `snapshot-control` volume to `/tmp/snapshot-restore` in the container's own filesystem, so a new container starts with no result. Once the Pod's restore has ended, the agent will restore again each destination container that has no result.

Waiting on `restore-complete` will be deprecated in the [Workload Contract](../../reference/workload-contract.md), which will recommend an HTTP `lifecycle.postRestore` action instead. Upstream services that wait on `restore-complete` will need an update, to that action or to the new path. There will be no retry limit.

## Motivation

While discussing [SNEP-247](https://github.com/ai-dynamo/snapshot/pull/836), which retries a failed restore in the same Pod, we found a gap for containers that start again after their restore ended. Such a container finds the earlier result and is not restored again. An [earlier design](https://github.com/ai-dynamo/snapshot/blob/8004ac700de3a70fa5b7167f3b99fb79e0af8cf7/docs/design/247-restore-again/README.md), implemented in [#971](https://github.com/ai-dynamo/snapshot/pull/971), set out to fill it. That work showed the restore results themselves need to change. They live on the control volume, which outlives the container, so the earlier result must be removed before a new container reads it. Only the NRI plugin can remove it in time, which leaves nodes without NRI unable to restore again.

### Goals

- A container that starts again after its restore is restored again, in the same Pod.
- Restoring again works on every node, with or without NRI.
- A container's restore results end with the container.

### Non-Goals

- **A retry limit or an opt-out.** Every start after the restore ended gets a new restore. Retrying a failed restore in place, with a limit, is [#247](https://github.com/ai-dynamo/snapshot/issues/247), with its SNEP in [#836](https://github.com/ai-dynamo/snapshot/pull/836).
- **Moving the other files on the control volume.** The source container clears its own `ready-for-snapshot` before it initializes ([Workload Contract](../../reference/workload-contract.md#checkpoint-source-workload)). The restore proxy stays on the volume.

## Proposal

Each container will keep its results in its own `/tmp`, so a new one begins with none. Once the Pod's restore has ended, a destination container with no result has started again, and the agent will restore it again. The flow starts when kubelet reports a destination container as running, and the parts in green are new.

```mermaid
%%{init: {"flowchart": {"wrappingWidth": 400}}}%%
flowchart TD
    Run["kubelet runs a destination container"] --> State{"The Pod's restore"}
    State -->|"not started"| Restore["The agent restores the container<br/>into an empty /tmp/snapshot-restore"]
    State -->|"ended, and the container<br/>has no result"| Again["The restore is set back in progress,<br/>with a RestoreRepeated event"]
    Again --> Restore
    Restore -->|"restored or failed"| Result["The agent writes the result in the container,<br/>then ends the restore"]
    Result -.->|"the container starts again"| Run

    classDef new fill:#dafbe1,stroke:#1a7f37,stroke-width:2px,color:#0f3d1f
    class Restore,Again,Result new
```

Today both results live on the Pod's `snapshot-control` volume, which every container of the Pod sees and which outlives each of them.

With this proposal:

- The Pod's `nvidia.com/Restored` condition returns to `RestoreInProgress` with a `RestoreRepeated` event, then ends as the new restore does.
- In a Pod with several restored containers, only the one that started again is restored again. The others keep their running processes, and their `lifecycle.postRestore` action runs again.
- A container that starts again while the Pod's restore still runs waits, and is restored once that restore ends.
- A restored process learns that its restore ended from its `lifecycle.postRestore` action. Waiting on `restore-complete` still works at its new path, but is deprecated. An image that waits on the old path must move, and its snapshots must be taken again.

### User Stories

#### Story 1: a restored inference server runs out of memory

A platform team runs restored inference replicas under a Deployment. After hours of serving, one replica's server is killed for running out of memory.

Today the container starts again, its proxy finds the earlier result and exits with code 112, and the Pod stays in `CrashLoopBackOff` on its GPUs until someone deletes it. With this proposal, the container is restored again from the same `PodSnapshot` on the same node and GPUs. The team sees a `RestoreRepeated` event before the replica serves again.

#### Story 2: a restore fails while the node is busy

A scale-up lands several replicas on one node, and one restore fails while the node is past its GPU connection limit. The agent kills that container.

Today the container that starts again exits with code 112 and crash-loops. With this proposal, kubelet creates it again after its back-off, and the new restore succeeds in the same Pod once the node has room.

#### Story 3: a cluster whose container runtime has no NRI

A team runs restored replicas on nodes with containerd 2.1, and gives each a liveness probe on the server's API, as the contract asks for such nodes. One restored server stops answering, and the probe kills its container.

Today the container that starts again runs its inert command with nothing restored, and the probe keeps killing it until someone deletes the Pod. With this proposal, the agent finds no result in the new container and restores it again in the same Pod.

### Limitations, Risks, and Mitigations

**Snapshots and images that wait on `restore-complete` stop restoring.** A restored process waits on the path it read at checkpoint time, and such an image waits on `$SNAPSHOT_CONTROL_DIR/restore-complete`. Neither finds its result, and restoring again brings back the same wait. Such images must move to a `lifecycle.postRestore` action or to the new path, and their snapshots must be taken again. `podcontract.Validate`, which the agent runs on every restore Pod ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L788-L794)), will refuse a destination with a probe that reads the old path ([restore_pod.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/api/podcontract/restore_pod.go#L79-L102)). A restore Pod with the old gate then fails with a reason that says to rebuild it. This is accepted at `v1alpha1`.

**The upgrade can cost one restore.** A container created before the agent's upgrade runs the older restore proxy, which waits on the control volume. If the new agent restores it, that proxy does not follow the restored process. The container then runs until a liveness probe or a failed restore kills it, and its next container gets the new proxy.

**`/tmp` can outlive the container.** If a Pod mounts a volume at `/tmp`, the results on it are not deleted with the container. The next container then finds the earlier result and is not restored again. This is accepted.

**A restore that fails every time repeats.** With no limit, it runs again at each container start, at kubelet's back-off of up to 5 minutes, on the node and GPUs the Pod holds. A restore that the node refuses as incompatible also repeats, where today its container waits. This is accepted.

## Design Details

Each restore will leave its result in the container's own filesystem. Once the Pod's restore has ended, a destination container with no result has started again. The agent's restore controller will restore it, as it already does after an agent restart.

The sequence below follows one destination, `main`, through its first restore and one start again. The steps in green are new.

```mermaid
sequenceDiagram
    participant K as kubelet
    participant API as API server
    participant A as Node agent
    participant C as Destination container

    K->>C: Start container C1
    K->>API: Pod status: main runs C1
    API-->>A: Pod update, the restore has not started
    A->>C: Restore C1 into an empty /tmp/snapshot-restore
    alt Restored
        A->>C: Write restore-complete, then run the postRestore action
    else Failed
        A->>C: Write restore-failed, then kill C1
    end
    A->>API: Condition nvidia.com/Restored: True or False

    Note over C: C1 exits, or the agent killed it
    K->>C: Start container C2
    K->>API: Pod status: main runs C2
    API-->>A: Pod update
    rect rgba(46, 160, 67, 0.15)
        A->>C: Look for a result in /tmp/snapshot-restore
        Note over A: No result in C2.<br/>Restore "main" starts again.
        A->>API: Condition nvidia.com/Restored: RestoreInProgress
        A->>API: Event RestoreRepeated: main
    end
    API-->>A: Pod update, the restore is in progress
    A->>C: Restore C2 into its own empty /tmp/snapshot-restore
    A->>C: Finish as in the first restore
    A->>API: Condition nvidia.com/Restored: True or False
```

### Where the results live

Each destination container's `restore-complete` and `restore-failed` will live in `/tmp/snapshot-restore`, in the container's own root filesystem. The path will be `podcontract.RestoreSentinelDirPath`, and the file names and contents stay as today. A container that starts again gets a new root filesystem, and with it no result. The `cold-start` request of [SNEP-322](https://github.com/ai-dynamo/snapshot/pull/800), added in [#1035](https://github.com/ai-dynamo/snapshot/pull/1035), will move there too, so a new container never finds an earlier request either.

- **Write through the container's root.** The agent opens `/snapshot-control` through `/host/proc/<pid>/root`, resolved inside the container's root ([control.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/runtime/control.go#L48-L71)). It will open the new directory the same way, and create it when it is missing.
- **Wait on it in the restore proxy.** The proxy will read the fixed path, instead of the directory it takes from `SNAPSHOT_CONTROL_DIR` today ([proxy.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/restoreproxy/proxy.go#L49-L56)).
- **Gate on it at startup.** `podcontract.Build` will point the startup gate at the new path ([restore_pod.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/api/podcontract/restore_pod.go#L440-L450)).
- **Check it after an agent restart.** Each destination's `restore-complete` decides whether CRIU runs again ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L1284-L1304)). The check will read the new directory. It will also skip CRIU for a container with `cold-start`.
- **Write nothing for a container that is gone.** When a failed restore's container cannot be resolved, the agent writes `restore-failed` through the node's path of the control volume today ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L1355-L1373)). That path does not reach the container's own filesystem. The agent will log the failure. A container that still runs then has no result, and a later controller run restores it again.

### Starting each restore without an earlier result

- **Leave the directory and the `postRestore` file out of the checkpoint.** The checkpoint will leave `/tmp/snapshot-restore` out of the rootfs diff ([checkpoint.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/executor/checkpoint.go#L497-L501)), in addition to `config.overlay.exclusions` ([values.yaml](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/charts/snapshot/values.yaml#L313-L319)). It reads the snapshot's container settings ([checkpoint_readiness.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/checkpoint_readiness.go#L145-L146)), and will also leave out the path of a file-form action. A snapshot of a restored Pod then does not bring back the file, which the agent would count as the notification ([postrestore.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/lifecyclehooks/postrestore.go#L48-L61)).
- **Stop clearing results in the restore.** Today the restore clears both results on the control volume after the diff ([nsrestore.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/executor/nsrestore.go#L226-L236)), since that volume outlives the container. The step will go.

```go
// The checkpoint, building the rootfs diff's exclusions.
overlay.Exclusions = append(slices.Clone(overlay.Exclusions), cuda.CuInterposeSocketPattern, podcontract.RestoreSentinelDirPath)
if req.PostRestoreFile != "" {
    overlay.Exclusions = append(overlay.Exclusions, req.PostRestoreFile)
}
```

### Finding a container that started again

- **Look for a result in each container.** When the controller runs on a Pod whose restore has ended, it will look in `/tmp/snapshot-restore` of each destination container that runs. It finds the destinations as the restore does ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L779-L787)). It reads through the container's root, as the check after an agent restart does ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L1284-L1304)).
- **A container with no result started again.** `restore-complete`, `restore-failed` and the `cold-start` request each show that a restore ran in the container. A container with none of them has started again, and the controller will restore it again.
- **Check again later when the check cannot run.** The controller will skip a destination whose container does not run, or that it cannot resolve. A later controller run checks it again.
- **Keep the `cold-start` request.** The restore proxy of [#1035](https://github.com/ai-dynamo/snapshot/pull/1035) removes `cold-start` when it reads it, so that a restarted container does not find it. In `/tmp/snapshot-restore`, the file ends with its container. The proxy will keep it, so that the agent does not restore a cold-started container again.
- **Leave a result when a restore ends before it reaches a container.** Today a restore that fails its preflight, or that the node refuses as incompatible, ends with no result in the containers, which keep waiting ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L1544-L1553), [controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L1240-L1247)). The agent will write `restore-failed` in each destination container that runs, unless it requests a cold start for it instead. The restore proxy then ends the container, as after any failed restore. Without a result, the next controller run would restore the same container again at once, without end.
- **Check the old location until the next release.** A Pod that an older agent restored has its results on the control volume. When a container has no result in `/tmp/snapshot-restore`, the controller will also look in `/snapshot-control`. With a result there, it will leave the destination alone. The code will have a note to remove this check in the release after this change.

```go
// startedAgain lists the destinations whose running container has no restore result.
func (w *NodeController) startedAgain(ctx context.Context, pod *corev1.Pod) []string {
    var started []string
    for _, destination := range w.restoreDestinations(ctx, pod) { // as the restore finds them
        root, ok := w.runningContainerRoot(ctx, pod, destination) // through /host/proc/<pid>/root
        if !ok {
            continue // not running, or not resolved: a later run checks it again
        }
        if hasRestoreResult(root, podcontract.RestoreSentinelDirPath) { // restore-complete, restore-failed or cold-start
            continue
        }
        // TODO: remove in the release after this change. An older agent left its results on the control volume.
        if hasRestoreResult(root, podcontract.SnapshotControlMountPath) {
            continue
        }
        started = append(started, destination)
    }
    return started
}
```

### Restoring the container again

The agent will restore the containers that started again with the controller run that follows an agent restart. That run restores a destination with no result, and only repeats the `lifecycle.postRestore` action of one with `restore-complete`. A sibling whose restored process still runs keeps it. A sibling that cold started also keeps its process, with no action.

- **Set the restore back in progress.** The controller will set `nvidia.com/Restored` to `RestoreInProgress`, with a `RestoreRepeated` event naming each container that started again. It will also clear its in-memory mark that the Pod's restore was handled ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L1488-L1496)).
- **Read the Pod from the API server.** Until the cached Pod shows the restore in progress, it still shows the ended restore. The controller will then read the Pod from the API server, so it does not set the restore back in progress twice.
- **Continue as a new restore.** The next controller run restores the Pod as it does any restore in progress, and writes the new container's result when it ends.

```go
// The restore controller's run on a Pod, where it skips an ended restore today.
if w.restoreHandled(pod) || isRestoreTerminal(pod) { // handled in memory, or an ended restore after an agent restart
    if started := w.startedAgain(ctx, pod); len(started) > 0 {
        requeue = w.setRestoreInProgress(ctx, pod, started) != nil // clears the mark, and a RestoreRepeated event
        return
    }
}
```

- **Stop waiting on a container that was replaced.** The controller does one run per Pod at a time ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L508-L515)), and a run retries the `postRestore` action for up to 2 hours ([post_restore.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/post_restore.go#L120-L142), [values.yaml](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/charts/snapshot/values.yaml#L330)). Before each retry, it will check the cached Pod status, and stop without a kill once the destination runs another container. The next run then restores the new one.

```go
// retryNotify, between attempts of the postRestore action.
for n := 1; ; n++ {
    if err := notifyFn(ctx); err == nil {
        return nil
    }
    if op.containerReplaced() { // the cached Pod status shows another container for this destination
        return errContainerReplaced // fails this destination without a kill
    }
    if err := waitFn(ctx, period); err != nil {
        return err
    }
}
```

### Telling the restored process to resume

The `lifecycle.postRestore` action will be the recommended way for a restored process to learn that its restore ended. Waiting on `restore-complete` keeps working at the new path, and is deprecated.

- **Deprecate the wait in the contract.** The Workload Contract's step 9 will wait at the new path, marked deprecated ([API](#api)).

### API

- **The [Workload Contract](../../reference/workload-contract.md).** Step 9 will wait on `/tmp/snapshot-restore/restore-complete`, deprecated in favor of an HTTP `lifecycle.postRestore` action. A `postRestore` file will go in the container's own filesystem, not an `emptyDir` ([Lifecycle Hooks](../../reference/workload-contract.md#lifecycle-hooks)).
- **The [Restore Pod Contract](../../reference/restore-pod-contract.md).** It will drop its `restartPolicy: Never` advice and use the new gate in its examples. Exit code 112 will also mean an earlier result was in place. Its cold start section will give the new path of `cold-start`.
- **The [API Reference](../../reference/api.md#the-snapshot-control-volume).** Its control volume section will list `restore-complete` under `/tmp/snapshot-restore`, marked deprecated.

### Security

The results will have the same security properties as today's results on the control volume, which the container also controls.

### Performance and Scalability

A controller run on a Pod whose restore has ended looks up each destination container in the container runtime, and checks one directory in its filesystem. The restore Pod informer resyncs every 30 seconds ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L347-L349)), so the check runs at least that often for each destination. Each new restore is a full restore on the node and GPUs the Pod holds, at most once per kubelet back-off.

### Monitoring

- **The `RestoreRepeated` event** on the Pod when its restore starts again, naming each container that started again.
- **The `nvidia.com/Restored` condition**, which returns to `RestoreInProgress`.
- **Logs.** The agent will log each container that started again, with its container ID.

### Dependencies

N/A

### Test Plan

**Unit.** Each part this design adds or changes will get unit tests.

**Integration.** Agent controller tests, alongside `TestRunRestoreFailureKillsPlaceholder` ([controller_test.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller_test.go#L1782)):

- A controller run that finds a container with no result sets the restore back in progress and restores it. A sibling with a result keeps its restored process and gets its action again.
- A container created during a restore is restored once that restore ends.
- A restore that fails its preflight, or that the node refuses, leaves `restore-failed` in each container, and the next controller run does not restore it again.
- A cold-started container keeps `cold-start`, and the controller run does not restore it again.
- A Pod with its results on the control volume, as an older agent left them, that the controller run leaves alone.

**End-to-end.** In the lifecycle suite ([test_snapshot_lifecycle.py](../../../e2e/tests/test_snapshot_lifecycle.py)), on CPU and GPU nodes, a restore Pod with `restartPolicy: Always` whose restored process exits is restored again in the same Pod. Its container waits on `/tmp/snapshot-restore/restore-complete`. The condition shows `RestoreRepeated`, and the restored process matches the source.

### Graduation Criteria

**GA.** Restoring again will ship straight to GA, once unit and end-to-end tests show a container restored again in the same Pod.

**Deprecation.** Waiting on `restore-complete` will be deprecated from the release that ships this change. Removing it is left to a later change. The check for an older agent's results on the control volume will be removed in the release after this change.

## Alternatives

**Detect the container at creation with the NRI plugin.** This is the [earlier design](https://github.com/ai-dynamo/snapshot/blob/8004ac700de3a70fa5b7167f3b99fb79e0af8cf7/docs/design/247-restore-again/README.md). The plugin removes the earlier result on the control volume and sets the restore back in progress before the new container's process starts. It works only on nodes with NRI, and it puts an API write inside the container's creation, within 500 ms of NRI's 2 s budget. Every reader of the volume also depends on the plugin removing the result first.

**Remove the result files and use the Pod status only.** One change could remove `restore-complete` and `restore-failed`, and have every reader use the `nvidia.com/Restored` condition and the `postRestore` action instead. The restore proxy, the startup gate, the recovery check and every image that waits on `restore-complete` would change together. That is a larger refactor than restoring again needs. This design moves the files instead, and deprecates the wait on `restore-complete`.

**Record the container each restore ran in.** The agent would keep each destination's container ID in memory, and in a `nvidia.com/restore-container-ids` annotation for an agent that restarts. A destination that runs another container would be restored again. This adds a Pod update to each restore, and a second record of the restore next to the results in the container. This design uses the results alone.

## Appendix

- [#999](https://github.com/ai-dynamo/snapshot/issues/999), the tracking issue.
- [#971](https://github.com/ai-dynamo/snapshot/pull/971), restoring again with the results on the control volume, and its [earlier design](https://github.com/ai-dynamo/snapshot/blob/8004ac700de3a70fa5b7167f3b99fb79e0af8cf7/docs/design/247-restore-again/README.md).
- [#247](https://github.com/ai-dynamo/snapshot/issues/247), restore retry with a limit, and its SNEP in [#836](https://github.com/ai-dynamo/snapshot/pull/836).
- [SNEP-883](https://github.com/ai-dynamo/snapshot/pull/884), by [@mohammedabdulwahhab](https://github.com/mohammedabdulwahhab), a similar design for Pods that opt in, after a successful restore. This design takes ideas from it: a restore from the same `PodSnapshot` in the same Pod, and healthy siblings left running.
- [Restore Pod Contract](../../reference/restore-pod-contract.md) and [Workload Contract](../../reference/workload-contract.md).
