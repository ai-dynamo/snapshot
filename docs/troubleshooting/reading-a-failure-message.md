<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Reading a Failure Message

Every checkpoint and restore failure names the step it came from. Use this page
to find that message and the step, then look up the step in
[Troubleshoot Checkpoints](checkpoints.md) or
[Troubleshoot Restores](restores.md).

## What a Failure Message Contains

A failure message has the form `while <step>: <cause>`. The step tells you which
part of the flow stopped; the cause is what the tool at that step reported.

Step names often name the component that was running, such as CRIU, PageBroker
or nsenter. Look in that component's log for the detail, and search for the step
name.

Several steps name the placeholder: the restore pod's container, which waits
with no workload of its own until the agent puts the checkpointed process into
it. The [Restore Pod Contract](../reference/restore-pod-contract.md) describes
how it is set up.

## Find the Message

### For a Restore

The message is on the pod's `nvidia.com/Restored` condition and on a
`RestoreWorkerFailed` event, one entry per destination container:

```bash
kubectl get pod <restore-pod> -n <ns> -o jsonpath='{.status.conditions[?(@.type=="nvidia.com/Restored")].message}'
kubectl get events -n <ns> --field-selector involvedObject.name=<restore-pod>
```

With a retry limit above 0, each failed attempt also has a
`RestoreAttemptFailed` event; see
[Troubleshoot Restores](restores.md#restore-attempts-fail-with-restoreattemptfailed).

### For a Checkpoint

The message is on the `PodSnapshotContent` `Failed` condition with reason
`CheckpointFailed`:

```bash
kubectl get podsnapshotcontent <name> -o jsonpath='{.status.conditions[?(@.type=="Failed")].message}'
```

## Read the Agent Log

The agent on the node where the pod ran logs the same failure with a
structured `step` key, so one filter shows every failure at a given step. The
agent runs in the Snapshot release namespace, one pod per node, so find that
node's pod first rather than reading the DaemonSet, which picks an arbitrary
pod:

```bash
node=$(kubectl get pod <restore-pod> -n <ns> -o jsonpath='{.spec.nodeName}')
agent=$(kubectl get pods -n <snapshot-ns> -l app.kubernetes.io/component=snapshot-agent \
  --field-selector spec.nodeName=$node -o name)
kubectl logs $agent -n <snapshot-ns> -c agent | grep '"step"'
```

For a checkpoint, take the node from the source pod instead.

## Get More Detail

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:0c8635cd8cc6e9da8d49c2f9b057c57b225ff9a50b2b551b86593437b1c49eb5 -->

Raise `daemonset.snapshotLogLevel` in the chart values when you need more than
the error lines; it sets the level for the agent and for nsrestore. The agent
log includes nsrestore's stderr and can show key lines from the CRIU restore
log. To keep and retrieve the full log, see
[The Agent Log Has Only Part of the Restore Log](restores.md#the-agent-log-has-only-part-of-the-restore-log).

<!-- /coderabbit-ai-generated:v1 -->

## Next Steps

- [Troubleshoot Checkpoints](checkpoints.md) - Each step a checkpoint can fail at, with the likely causes and what to check
- [Troubleshoot Restores](restores.md) - Each step a restore can fail at, with the likely causes and what to check
