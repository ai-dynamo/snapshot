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
  - [Upgrades and interrupted restores](#upgrades-and-interrupted-restores)
  - [Temporary checks for upgrades](#temporary-checks-for-upgrades)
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

A restore Pod's destination container will be restored again from the same `PodSnapshot` each time it starts again after the Pod's restore ended, on every node. The agent will keep the container each destination's restore ran in, in memory, and copy it to the `nvidia.com/restore-container-ids` annotation for an agent that restarts. A destination whose running container is not the recorded one will be restored again.

Each destination container's `restore-complete` and `restore-failed` will move from the Pod's `snapshot-control` volume to `/tmp/snapshot-restore` in the container's own filesystem. A new container then starts with no result. Waiting on `restore-complete` will be deprecated in the [Workload Contract](../../reference/workload-contract.md), which will recommend an HTTP `lifecycle.postRestore` action instead. Upstream services that wait on `restore-complete` will need an update, to that action or to the new path. There will be no limit on how many times a container is restored again.

## Motivation

While discussing [SNEP-247](https://github.com/ai-dynamo/snapshot/pull/836), which retries a failed restore in the same Pod, we found a gap for containers that start again after their restore ended. Such a container finds the earlier result and is not restored again. An [earlier design](https://github.com/ai-dynamo/snapshot/blob/8004ac700de3a70fa5b7167f3b99fb79e0af8cf7/docs/design/247-restore-again/README.md), implemented in [#971](https://github.com/ai-dynamo/snapshot/pull/971), set out to fill it. That work showed the restore results themselves need to change. They live on the control volume, which outlives the container, so the earlier result must be removed before a new container reads it. Only the NRI plugin can remove it in time, which leaves nodes without NRI unable to restore again.

### Goals

- A container that starts again after its restore is restored again, in the same Pod.
- Restoring again works on every node, with or without NRI.
- A container's restore results end with the container.

### Non-Goals

- **A retry limit or an opt-out.** Every start after the restore ended gets a new restore, except in a container whose `postRestore` file is on a volume ([Limitations](#limitations-risks-and-mitigations)). Retrying a failed restore in place, with a limit, is [#247](https://github.com/ai-dynamo/snapshot/issues/247), with its SNEP in [#836](https://github.com/ai-dynamo/snapshot/pull/836).
- **Moving the other files on the control volume.** The source container clears its own `ready-for-snapshot` before it initializes ([Workload Contract](../../reference/workload-contract.md#checkpoint-source-workload)). The restore proxy stays on the volume.
- **Restoring a Pod group member again.** The agent will not restore a group restore Pod again ([Finding a container that started again](#finding-a-container-that-started-again)). The agent's part of group restore, from [SNEP-324](https://github.com/ai-dynamo/snapshot/pull/325), merged in [#934](https://github.com/ai-dynamo/snapshot/pull/934). This change moves its results to the new path too ([Where the results live](#where-the-results-live)), and ends a member's container that starts again.

## Proposal

The agent will record the container that each destination's restore ran in. Once the Pod's restore has ended, a destination whose running container is not the recorded one has started again, and the agent will restore it again. Each container keeps its results in its own `/tmp`, so the new one begins with none. The flow starts when kubelet reports a destination container as running, and the parts in green are new.

```mermaid
%%{init: {"flowchart": {"wrappingWidth": 400}}}%%
flowchart TD
    Run["kubelet runs a destination container"] --> State{"The Pod's restore"}
    State -->|"not started"| Restore["The agent restores the container<br/>into an empty /tmp/snapshot-restore"]
    State -->|"ended, and this is not<br/>the recorded container"| Again["The restore is set back in progress,<br/>with a RestoreRepeated event"]
    Again --> Restore
    Restore -->|"restored or failed"| Record["The agent records the container,<br/>then ends the restore"]
    Record -.->|"the container starts again"| Run

    classDef new fill:#dafbe1,stroke:#1a7f37,stroke-width:2px,color:#0f3d1f
    class Restore,Again,Record new
```

Today both results live on the Pod's `snapshot-control` volume, which every container of the Pod sees and which outlives each of them. The agent keeps no record of the containers it restored.

With this proposal:

- The Pod's `nvidia.com/Restored` condition returns to `RestoreInProgress` with a `RestoreRepeated` event, then ends as the new restore does.
- In a Pod with several restored containers, only the one that started again is restored again. The others keep their running processes, and their `lifecycle.postRestore` action runs again.
- A container that starts again while the Pod's restore still runs waits, and is restored once that restore ends.
- A container whose `postRestore` file is on a volume is not restored again. It exits with code 112, as today, and `Restored` says why.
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

Today the container that starts again runs its inert command with nothing restored, and the probe keeps killing it until someone deletes the Pod. With this proposal, the agent sees a container it did not restore and restores it again in the same Pod.

### Limitations, Risks, and Mitigations

**Snapshots and images that wait on `restore-complete` stop restoring.** A restored process waits on the path it read at checkpoint time, and such an image waits on `$SNAPSHOT_CONTROL_DIR/restore-complete`. Neither finds its result, and restoring again brings back the same wait. Such images must move to a `lifecycle.postRestore` action or to the new path, and their snapshots must be taken again. `podcontract.Validate`, which the agent runs on every restore Pod ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L788-L794)), will refuse a destination with a probe that reads the old path ([restore_pod.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/api/podcontract/restore_pod.go#L79-L102)). A restore Pod with the old gate then fails with a reason that says to rebuild it. This is accepted at `v1alpha1`.

**The upgrade can cost one restore.** A container created before the agent's upgrade runs the older restore proxy, which waits on the control volume. If the new agent restores it, that proxy does not follow the restored process. The container then runs until a liveness probe or a failed restore kills it, and its next container gets the new proxy. In a Pod whose restore by the older agent failed, in full or in part, the new agent can also end a healthy destination. The [check for a container that started again](#temporary-checks-for-upgrades) compares the container's start with the time of the `Restored` condition. That time does not move when a failed restore ends, since the condition was already `False` while the restore ran. So a container that started while that restore ran looks like it started again. Such a Pod already has a destination that cannot run, and must be deleted. The check also misses a container that starts again in the same second as the restore ended, since Pod times keep whole seconds. That container passes its old gate with nothing restored. This is accepted.

**`/tmp` can outlive the container.** If a Pod mounts a volume at `/tmp`, the results on it are not deleted with the container. The next container then finds the earlier result and is not restored again. This is accepted.

**A restore that fails every time repeats.** With no limit, it runs again at each container start, at kubelet's back-off of up to 5 minutes, on the node and GPUs the Pod holds. This is accepted.

**Restoring again needs the `PodSnapshot`.** A repeat restore reads the same `PodSnapshot` and its `PodSnapshotContent`. If either was deleted, the repeat restore fails its preflight, and it is final. This is accepted.

**A container whose `postRestore` file is on a volume is not restored again.** A Pod that keeps its `postRestore` file on an `emptyDir` or another volume still has the earlier file when its container starts again, and the restored process would resume too early. So that container exits with code 112, as today ([Finding a container that started again](#finding-a-container-that-started-again)). To restore it again, the restore Pod must not mount a volume over the file's path. The file then goes in the container's own filesystem, which the checkpoint leaves out ([Starting each restore without an earlier result](#starting-each-restore-without-an-earlier-result)). The agent compares the path with the container's mounts, so it does not catch a link from the root filesystem to a volume. This is accepted.

## Design Details

Each restore will leave two things behind: its results, in the container's own filesystem, and the agent's record of the container it ran in. A destination whose running container is not the recorded one has started again. The agent's restore controller will restore it, as it already does after an agent restart.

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
    rect rgba(46, 160, 67, 0.15)
        A->>API: Annotation nvidia.com/restore-container-ids: main=C1
    end
    A->>API: Condition nvidia.com/Restored: True or False
    rect rgba(46, 160, 67, 0.15)
        Note over A: Keeps main=C1 in memory
    end

    Note over C: C1 exits, or the agent killed it
    K->>C: Start container C2
    K->>API: Pod status: main runs C2
    API-->>A: Pod update
    rect rgba(46, 160, 67, 0.15)
        Note over A: Restored C1, but "main" now runs C2.<br/>Restore "main" starts again.
        A->>API: Condition nvidia.com/Restored: RestoreInProgress
        A->>API: Event RestoreRepeated: main
        Note over A: Drops the record from memory
    end
    API-->>A: Pod update, the restore is in progress
    A->>C: Restore C2 into its own empty /tmp/snapshot-restore
    A->>C: Finish as in the first restore
    rect rgba(46, 160, 67, 0.15)
        A->>API: Annotation nvidia.com/restore-container-ids: main=C2
    end
    A->>API: Condition nvidia.com/Restored: True or False
    rect rgba(46, 160, 67, 0.15)
        Note over A: Keeps main=C2 in memory
    end
```

### Where the results live

Each destination container's `restore-complete` and `restore-failed` will live in `/tmp/snapshot-restore`, in the container's own root filesystem. The path will be `podcontract.RestoreSentinelDirPath`, and the file names and contents stay as today. A container that starts again gets a new root filesystem, and with it no result. The `cold-start` request of [SNEP-322](https://github.com/ai-dynamo/snapshot/pull/800), added in [#1035](https://github.com/ai-dynamo/snapshot/pull/1035), will move there too, so a new container never finds an earlier request either. The agent records a container that cold-started like any other destination that the restore reached. When that container starts again, the agent restores it again, and a failed restore falls back to a cold start again. A restore that ended before it reached its destinations, as on a refusal of the whole Pod, records no container ([Finding a container that started again](#finding-a-container-that-started-again)). A container that cold-started after such a restore waits when it starts again. SNEP-322 leaves that container out of its scope.

- **Write through the container's root.** The agent opens `/snapshot-control` through `/host/proc/<pid>/root`, resolved inside the container's root ([control.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/runtime/control.go#L49-L71)). It will open the new directory inside the container's root too, without following a link, and create it when it is missing ([Security](#security)).
- **Wait on it in the restore proxy.** The proxy will read the fixed path, instead of the directory it takes from `SNAPSHOT_CONTROL_DIR` today ([proxy.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/restoreproxy/proxy.go#L49-L56)).
- **Gate on it at startup.** `podcontract.Build` will point the startup gate at the new path ([restore_pod.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/api/podcontract/restore_pod.go#L440-L450)).
- **Check it after an agent restart.** Each destination's `restore-complete` decides whether the agent restores the container again, or only runs its `lifecycle.postRestore` action ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L1284-L1304)). The check will read the new directory. For a Pod with no `nvidia.com/restore-container-ids` annotation, it will also read the control volume, so it does not restore over a process that an older agent restored. That second read is one of the [Temporary checks for upgrades](#temporary-checks-for-upgrades).
- **Write nothing for a container that is gone.** When a failed restore's container cannot be resolved, the agent writes `restore-failed` through the node's path of the control volume today ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L1352-L1374)). That path does not reach the container's own filesystem. The agent will log the failure, and a container that still runs waits until its startup gate ends it. In a Pod without a startup gate, that container waits until the Pod is deleted.
- **Write a group member's results there too.** A group member uses the same startup gate and restore proxy. The group code will write each member's `restore-complete` and `restore-failed` in its `/tmp/snapshot-restore`, instead of on the control volume ([group_restore_destination.go](https://github.com/ai-dynamo/snapshot/blob/26a5ac0784f31634be68bf58f6331462fe563d7d/agent/internal/controller/group_restore_destination.go#L306-L311), [L382](https://github.com/ai-dynamo/snapshot/blob/26a5ac0784f31634be68bf58f6331462fe563d7d/agent/internal/controller/group_restore_destination.go#L382), [L472](https://github.com/ai-dynamo/snapshot/blob/26a5ac0784f31634be68bf58f6331462fe563d7d/agent/internal/controller/group_restore_destination.go#L472)). The contents stay as today, so the group proxy still checks that `restore-complete` names its own container ([proxy.go](https://github.com/ai-dynamo/snapshot/blob/26a5ac0784f31634be68bf58f6331462fe563d7d/agent/internal/restoreproxy/proxy.go#L144-L147)).
- **Keep the group's release proof on the control volume.** A group member's `restore-complete` is also the agent's proof that it released the member, with the PID, the attempt and the container ID. The agent reads that proof after the container is gone ([group_restore_destination.go](https://github.com/ai-dynamo/snapshot/blob/26a5ac0784f31634be68bf58f6331462fe563d7d/agent/internal/controller/group_restore_destination.go#L184-L193)), so it cannot live in `/tmp`. The agent will write the same contents on the control volume as `restore-released`, before it writes `restore-complete`. A member that its proxy released then always has a proof. Only the agent reads this file, so the reference does not list it. Group restore is in no release yet, so it needs no [temporary check for upgrades](#temporary-checks-for-upgrades).

### Starting each restore without an earlier result

- **Leave the directory and the `postRestore` file out of the checkpoint.** The checkpoint will leave `/tmp/snapshot-restore` out of the rootfs diff ([checkpoint.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/executor/checkpoint.go#L498-L501)), in addition to `config.overlay.exclusions` ([values.yaml](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/charts/snapshot/values.yaml#L341-L354)). It reads the snapshot's container settings ([checkpoint_readiness.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/checkpoint_readiness.go#L143-L152)), and will also leave out the path of a file-form action. A snapshot of a restored Pod then does not bring back the file, which the agent would count as the notification ([postrestore.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/lifecyclehooks/postrestore.go#L48-L61)).
- **Stop clearing results in the restore.** Today the restore clears both results on the control volume after the diff ([nsrestore.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/executor/nsrestore.go#L226-L236)), since that volume outlives the container. The step will go.

```go
// The checkpoint, building the rootfs diff's exclusions.
overlay.Exclusions = append(slices.Clone(overlay.Exclusions), cuda.CuInterposeSocketPattern, podcontract.RestoreSentinelDirPath)
if req.PostRestoreFile != "" {
    overlay.Exclusions = append(overlay.Exclusions, req.PostRestoreFile)
}
```

### Finding a container that started again

- **Record the restored containers.** When a Pod's restore ends, `recordRestoreResults` ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L978-L992)) will write `nvidia.com/restore-container-ids` before the `Restored` condition. It holds `<destination>=<container ID>` pairs, one for each destination the controller run reached. A restore that ends before the run reaches its destinations, on a failed preflight, a refusal of the whole Pod or a panic, writes the annotation with no destination. That replaces the record of an earlier restore, so the restore is final, as today, and the agent does not restore the Pod again. The `nvidia.com/snapshot-skip-compat-check` annotation still reopens a refused restore. A refusal of one destination comes after the agent resolved that destination's container, so the record names that container. When the destination runs a new container, the agent restores it again.
- **Keep the record in memory.** After the condition, the agent will keep the same pairs in memory, as [SNEP-247](https://github.com/ai-dynamo/snapshot/pull/836) keeps its attempt records. They take the place of the agent's in-memory mark that the Pod's ended restore was handled ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L1489-L1496)). An ended restore then stays handled only while each destination runs its recorded container. The Pod cache can lag the agent's own writes, so the agent reads only its memory while it runs.
- **When the controller runs:**
  - It will take the Pod's record from memory. An agent with none, as after a restart, will read it from `nvidia.com/restore-container-ids` once the `nvidia.com/Restored` condition shows a final outcome.
  - It will read each destination's running container ID from the Pod status ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L1702-L1712)).
  - When the running and recorded IDs differ, the destination runs a new container, and the controller will restore it again.
  - It will not restore a destination again when the snapshot's file `postRestore` action writes on a volume, that is, when the file's path is one of the container's mount paths or lies under one. The volume still holds the file from the earlier restore, and the agent counts an existing file as the notification ([postrestore.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/lifecyclehooks/postrestore.go#L48-L61)). The restored process runs while the agent still restores its GPU state ([restore.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/criu/restore.go#L53-L56)), so it would find the file and resume before its restore ends. Instead, the agent will write `restore-failed` in each new container of that destination, so it exits with code 112, as today. It will set `nvidia.com/Restored` to `False` with `RestoreFailed` and a message that names the file, and emit the same warning event.
  - It will leave a Pod without `nvidia.com/restore-container-ids` alone, since an agent older than this change restored it.
  - It will leave a group restore Pod alone. The controller handles only Pods with `nvidia.com/restore-from` ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L501-L507)), and a group restore Pod must not carry it ([restore_group.go](https://github.com/ai-dynamo/snapshot/blob/e2fd29e8f722449957dbe78ac7f2c8dddcc7e1d1/api/podcontract/restore_group.go#L41-L43)). Its `nvidia.com/RestoreStarted` condition already says that the agent never runs CRIU in it again ([restore_status.go](https://github.com/ai-dynamo/snapshot/blob/e2fd29e8f722449957dbe78ac7f2c8dddcc7e1d1/api/podcontract/restore_status.go#L44-L49)). A member's container that starts again finds no result, and the group startup gate does not expire. So when a member runs a container other than the one its `restore-released` names, the group code will write `restore-failed` in that container's `/tmp/snapshot-restore`. Its proxy then exits with code 112, as it does today when it finds the earlier result.

```go
// startedAgain lists the destinations whose running container the record does not name.
func (w *NodeController) startedAgain(pod *corev1.Pod) []string {
    recorded, ok := w.restoreRecord(pod) // the record in memory
    if !ok {
        // After an agent restart. It skips an entry that does not parse.
        if recorded, ok = podcontract.RestoreContainerIDsFromAnnotations(pod.Annotations); !ok {
            return nil // restored by an agent older than this change
        }
        w.keepRestoreRecord(pod, recorded)
    }
    var started []string
    for destination, restoredIn := range recorded {
        running := restoreContainerIDFromStatus(pod, destination)
        if running != "" && running != restoredIn {
            started = append(started, destination)
        }
    }
    return started
}
```

### Restoring the container again

The agent will restore the containers that started again with the controller run that follows an agent restart. That run restores a destination with no `restore-complete`, and only repeats the `lifecycle.postRestore` action of one that has it. A sibling whose restored process still runs keeps it.

- **Set the restore back in progress.** The controller will set `nvidia.com/Restored` to `RestoreInProgress`, with a `RestoreRepeated` event naming each container that started again, and drop the Pod's record from memory.
- **Read the Pod from the API server.** Until the cached Pod shows the restore in progress, it still shows the ended restore and its record. The controller will then read the Pod from the API server, so it does not set the restore back in progress twice.
- **Continue as a new restore.** The next controller run restores the Pod as it does any restore in progress, and records the new container when it ends.

```go
// The restore controller's run on a Pod, where it skips an ended restore today.
if w.restoreHandled(pod) || isRestoreTerminal(pod) { // a record in memory, or an ended restore after an agent restart
    if started := w.startedAgain(pod); len(started) > 0 {
        requeue = w.setRestoreInProgress(ctx, pod, started) != nil // drops the record, and a RestoreRepeated event
        return
    }
}
```

- **Stop waiting on a container that was replaced.** The controller does one run per Pod at a time ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L514-L536)), and a run retries the `postRestore` action for up to 2 hours ([post_restore.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/post_restore.go#L120-L142), [values.yaml](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/charts/snapshot/values.yaml#L366)). Before each retry, it will check the cached Pod status, and stop without a kill once the destination runs another container. The next run then restores the new one.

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

### Upgrades and interrupted restores

Each row is the state of one destination container when its agent stops. The middle column is an agent with this change that restarts. The last column is an older agent, replaced by an upgrade to this change. An older agent writes its results on the control volume, and no `nvidia.com/restore-container-ids` annotation. `Restored` is the Pod's `nvidia.com/Restored` condition.

| State when the agent stops | This change, after an agent restart | After agent upgrade |
| --- | --- | --- |
| **Restored.**<br>1. `Restored` is `True`.<br>2. `restore-complete` is written. | The annotation names the running container, so the agent leaves the Pod alone. A container that starts again is restored again. | 1. `Restored` is `True`.<br>2. `restore-complete` is on the control volume.<br>3. There is no annotation.<br>**Decision:** Leave the Pod alone. A container that starts again exits with code 112, as today, and `Restored` says to delete the Pod ([Temporary checks for upgrades](#temporary-checks-for-upgrades)). |
| **Failed.**<br>1. `Restored` is `False`.<br>2. `restore-failed` is written.<br>3. The container was killed. | The annotation names the killed container, so the container that kubelet starts again is restored again. | 1. `Restored` is `False`.<br>2. `restore-failed` is on the control volume.<br>3. There is no annotation.<br>**Decision:** Leave the Pod alone. A container that starts again exits with code 112, as today, and `Restored` says to delete the Pod ([Temporary checks for upgrades](#temporary-checks-for-upgrades)). |
| **Stopped before a result.**<br>1. `Restored` is `RestoreInProgress`.<br>2. No result is written. | The agent continues the restore, as after any agent restart, and restores the container in full. It writes the annotation. | 1. `Restored` is `RestoreInProgress`.<br>2. No result is written.<br>3. The container runs the older proxy.<br>**Decision:** Restore the container in full, and write the annotation. The older proxy does not follow the restored process ([Limitations](#limitations-risks-and-mitigations)). |
| **Result written, condition not.**<br>1. `Restored` is `RestoreInProgress`.<br>2. `restore-complete` is written. | The agent continues the restore. It finds `restore-complete`, so it only runs the `lifecycle.postRestore` action again. It writes the annotation. | 1. `Restored` is `RestoreInProgress`.<br>2. `restore-complete` is on the control volume.<br>3. There is no annotation.<br>**Decision:** Only run the `lifecycle.postRestore` action again, and write the annotation. |
| **Failure written, condition not.**<br>1. `Restored` is `RestoreInProgress`.<br>2. `restore-failed` is written.<br>3. The container was killed. | The agent continues the restore. The container that kubelet started again has no `restore-complete`, so the agent restores it in full, and writes the annotation. | 1. `Restored` is `RestoreInProgress`.<br>2. `restore-failed` is on the control volume.<br>3. The container that kubelet started again has no `restore-complete`.<br>**Decision:** Restore that container in full, and write the annotation. |
| **Condition written, result not.**<br>1. `Restored` is `False`.<br>2. No result is written.<br>3. The restore failed its preflight, or was refused. | When the restore ended before it reached the container, as on a failed preflight or a refusal of the whole Pod, the annotation names no container, and the agent leaves the Pod alone. When it reached the container, as on a refusal of one destination, the annotation names it, and a container that starts again is restored again. | 1. `Restored` is `False`.<br>2. No result is written.<br>3. There is no annotation.<br>**Decision:** Leave the Pod alone. A container that starts again exits with code 112, and `Restored` says to delete the Pod ([Temporary checks for upgrades](#temporary-checks-for-upgrades)). |
| **Annotation written, condition not.**<br>1. `Restored` is `RestoreInProgress`.<br>2. The restore's results are written.<br>3. `nvidia.com/restore-container-ids` names the container. | The agent reads the annotation only after a restore ends, so it continues the restore, as after any agent restart. It writes the annotation again, then the condition. | N/A |
| **Condition written, annotation not.**<br>1. `Restored` shows an ended restore.<br>2. Any result, or none.<br>3. No `nvidia.com/restore-container-ids`. | The agent writes the annotation before the condition, with no destination when the restore ended early. So this happens only when someone removed the annotation. The agent leaves the Pod alone. | 1. `Restored` shows an ended restore.<br>2. Any result is on the control volume, or none.<br>3. There is no annotation.<br>**Decision:** Leave the Pod alone. A container that starts again exits with code 112, and `Restored` says to delete the Pod ([Temporary checks for upgrades](#temporary-checks-for-upgrades)). |

- **`True` always has `restore-complete`.** The agent writes `restore-complete` before the condition, and a failed write fails the restore ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L1382-L1396)).
- **A Pod with the old startup gate fails the preflight.** After an upgrade, in the rows that continue a restore, the new preflight refuses the gate, with a reason that says to rebuild the Pod. Where `restore-complete` is already written, the restored process keeps running, without its `lifecycle.postRestore` action.
- **A node without NRI has no proxy.** A container that is not restored runs its own command, as today.
- **Other containers take no part.** The agent does not read or write a container that is not a destination, or name it in the annotation, so its starts change nothing in any row. In a Pod with several destinations, each follows its own row.

### Temporary checks for upgrades

These checks exist only for a Pod that an agent older than this change restored. Such a Pod has no `nvidia.com/restore-container-ids` annotation, and the agent does not restore it again. All of these checks will be removed together, in a later release.

- **Read the control volume after an agent restart.** For a Pod with no annotation, the recovery check also reads the control volume, so it does not restore over a process that an older agent restored ([Where the results live](#where-the-results-live)).
- **Fail a Pod that cannot continue.** For a Pod with no annotation whose restore ended, the agent sets `nvidia.com/Restored` to `False`, with a reason that says to delete the Pod, when one of these is true:
  1. A destination's startup gate reads `/tmp/snapshot-restore/restore-complete`. A caller with this change built the Pod, and an older agent restored it. That agent wrote `restore-complete` on the control volume, so the gate never passes.
  2. A destination container started after the restore ended: its `startedAt` in the Pod status is later than the condition's `lastTransitionTime`. The agent also writes `restore-failed` in that container's `/tmp/snapshot-restore`, so its proxy exits with code 112, as today. Without this, a container with the old gate would look started: the gate passes on the earlier `restore-complete` on the control volume, while the proxy waits with nothing restored. The limits of this check are in [Limitations](#limitations-risks-and-mitigations).

The agent cannot delete or replace the Pod. Its owner or a user deletes it, and the new Pod restores on a node with this change.

With these checks, the parts can still be upgraded in any order. A Pod caught between versions fails with a reason that says what to do. A Pod that an older caller built fails on a new agent with a reason that says to rebuild it ([Limitations](#limitations-risks-and-mitigations)). A Pod that a new caller built and an older agent restored fails with a reason that says to delete it. The [upgrade guide](../../operate/upgrade.md#supported-upgrades) will say so.

### API

- **A new annotation.** `nvidia.com/restore-container-ids`, the copy of the agent's record that a restarted agent reads ([Finding a container that started again](#finding-a-container-that-started-again)). The restore Pod contract will name it as the agent's, which callers must not set.
- **The [Workload Contract](../../reference/workload-contract.md).** Step 9 will wait on `/tmp/snapshot-restore/restore-complete`, deprecated in favor of an HTTP `lifecycle.postRestore` action. A `postRestore` file will go in the container's own filesystem, not an `emptyDir` ([Lifecycle Hooks](../../reference/workload-contract.md#lifecycle-hooks)). A container whose file is on a volume is not restored again.
- **The [Restore Pod Contract](../../reference/restore-pod-contract.md).** It will drop its `restartPolicy: Never` advice and use the new gate in its examples. Exit code 112 will also mean an earlier result was in place. Its cold start section will give the new path of `cold-start`.
- **The [API Reference](../../reference/api.md#the-snapshot-control-volume).** Its control volume section will list `restore-complete` under `/tmp/snapshot-restore`, marked deprecated.

### Security

Today the agent writes the results into `/snapshot-control`, a mount point that the workload cannot replace. `/tmp` belongs to the workload, which can make `snapshot-restore` a link to another directory, such as a mounted volume. The agent runs as root, so it will not follow a link on that path:

- It will open `/tmp` with `openat2` and `RESOLVE_IN_ROOT | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS`.
- It will create `snapshot-restore` with `mkdirat` relative to that descriptor, and open it with `O_NOFOLLOW | O_DIRECTORY`.
- It will create the result files relative to that directory, as it does on the control volume today ([control.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/runtime/control.go#L105-L139)).

A link or a file at that name fails the restore, with a reason that names the path.

Anyone who can update the restore Pod can rewrite `nvidia.com/restore-container-ids`. After an agent restart, a rewrite can make the agent restore a running container again, or miss one that started again. It affects only that Pod.

### Performance and Scalability

A controller run on a Pod whose restore has ended compares the record in memory with the container IDs in the Pod status, with no call to the container runtime. Each new restore is a full restore on the node and GPUs the Pod holds, at most once per kubelet back-off. Ending a restore adds one Pod update for the record.

### Monitoring

- **The `RestoreRepeated` event** on the Pod when its restore starts again, naming each container that started again.
- **The `nvidia.com/Restored` condition**, which returns to `RestoreInProgress`. It turns `False` when a container whose `postRestore` file is on a volume starts again.
- **The `nvidia.com/restore-container-ids` annotation**, which shows the container each destination's last restore ran in.
- **Logs.** The agent will log each container that started again, with its recorded and running IDs.

### Dependencies

N/A

### Test Plan

**Unit.** Each part this design adds or changes will get unit tests.

**Integration.** Agent controller tests, alongside `TestRunRestoreFailureKillsPlaceholder` ([controller_test.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller_test.go#L1784)):

- A controller run that finds a container other than the recorded one sets the restore back in progress and restores it. A sibling keeps its restored process and gets its action again.
- A container created during a restore is restored once that restore ends.
- A destination whose `postRestore` file is on an `emptyDir`, whose container starts again. The controller run does not restore it, writes `restore-failed` in the new container, and sets `Restored` to `False`.
- A Pod restored before an agent upgrade, with no record, that the controller run leaves alone.
- A group restore that writes each member's results in its `/tmp/snapshot-restore`, and its release proof on the control volume.
- A group restore Pod whose member's container starts again. The controller run leaves it alone, and the new container exits with code 112.

**End-to-end.** In the lifecycle suite ([test_snapshot_lifecycle.py](../../../e2e/tests/test_snapshot_lifecycle.py)), on CPU and GPU nodes:

- A restore Pod with `restartPolicy: Always` whose restored process exits is restored again in the same Pod. Its container waits on `/tmp/snapshot-restore/restore-complete`. The condition shows `RestoreRepeated`, and the restored process matches the source.
- The same case in the lane without the restore proxy ([e2e-cpu.yaml](../../../.github/workflows/e2e-cpu.yaml), "Run CPU tests without the restore proxy").
- [Story 2](#story-2-a-restore-fails-while-the-node-is-busy): a restore that fails, then a restore in the next container that succeeds.
- An agent restart between the two restores, so the agent reads the annotation.

In the upgrade suite ([e2e-upgrade.yaml](../../../.github/workflows/e2e-upgrade.yaml)), an upgrade from the previous release, with a Pod that the previous release restored.

### Graduation Criteria

**GA.** Restoring again will ship straight to GA, once unit and end-to-end tests show a container restored again in the same Pod.

**Deprecation.** Waiting on `restore-complete` will be deprecated from the release that ships this change. Removing it is left to a later change.

## Alternatives

**Detect the container at creation with the NRI plugin.** This is the [earlier design](https://github.com/ai-dynamo/snapshot/blob/8004ac700de3a70fa5b7167f3b99fb79e0af8cf7/docs/design/247-restore-again/README.md). The plugin removes the earlier result on the control volume and sets the restore back in progress before the new container's process starts. It works only on nodes with NRI, and it puts an API write inside the container's creation, within 500 ms of NRI's 2 s budget. Every reader of the volume also depends on the plugin removing the result first.

**Remove the result files and use the Pod status only.** One change could remove `restore-complete` and `restore-failed`, and have every reader use the `nvidia.com/Restored` condition and the `postRestore` action instead. The restore proxy, the startup gate, the recovery check and every image that waits on `restore-complete` would change together. That is a larger refactor than restoring again needs. This design moves the files instead, and deprecates the wait on `restore-complete`.

**Use the results in the container alone, with no record.** Once a Pod's restore has ended, a running destination container with no result in `/tmp/snapshot-restore` would have started again, and the agent would restore it again. This drops the annotation and the record in memory, but leaves a gap from today. A restore can end before it writes a result in any container, as when its preflight fails on a deleted `PodSnapshot` or the node refuses it ([controller.go](https://github.com/ai-dynamo/snapshot/blob/640147f4ea100674d8df02ed2991f11b6e59fd75/agent/internal/controller/controller.go#L1544-L1553)). Today the agent tries such a restore once, and the container waits until its startup gate times out. With the results alone, the next controller run would find no result and restore the container again at once, and the restore would fail the same way, without end. The agent would have to write `restore-failed` on each path that ends a restore early, and even then the failure would repeat at each container start. This design keeps the record.

## Appendix

- [#999](https://github.com/ai-dynamo/snapshot/issues/999), the tracking issue.
- [#971](https://github.com/ai-dynamo/snapshot/pull/971), restoring again with the results on the control volume, and its [earlier design](https://github.com/ai-dynamo/snapshot/blob/8004ac700de3a70fa5b7167f3b99fb79e0af8cf7/docs/design/247-restore-again/README.md).
- [#247](https://github.com/ai-dynamo/snapshot/issues/247), restore retry with a limit, and its SNEP in [#836](https://github.com/ai-dynamo/snapshot/pull/836).
- [SNEP-883](https://github.com/ai-dynamo/snapshot/pull/884), by [@mohammedabdulwahhab](https://github.com/mohammedabdulwahhab), a similar design for Pods that opt in, after a successful restore. This design takes ideas from it: a Pod annotation that records each destination's container ID, a restore from the same `PodSnapshot` in the same Pod, and healthy siblings left running.
- [Restore Pod Contract](../../reference/restore-pod-contract.md) and [Workload Contract](../../reference/workload-contract.md).
