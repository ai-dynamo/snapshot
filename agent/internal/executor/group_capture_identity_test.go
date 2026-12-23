// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/checkpoint-restore/go-criu/v8/crit/images/pstree"
	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"

	"github.com/ai-dynamo/snapshot/agent/internal/cuda"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/coordinatortest"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

// Change the local runtime after the member publishes its admission or after
// the named barrier returns, before the executor resumes.
func changeDuringGroupWait(s coordinator.Session, phase string, change func()) coordinator.Session {
	if phase == "admission" {
		return sessionWithAdmissionHook{s, change}
	}
	return afterBarrier{Session: s, barrier: phase, after: change}
}

type sessionWithAdmissionHook struct {
	coordinator.Session
	change func()
}

func (s sessionWithAdmissionHook) Snapshot() coordinator.Store {
	return storeWithAdmissionHook{s.Session.Snapshot(), s.change}
}

type storeWithAdmissionHook struct {
	coordinator.Store
	change func()
}

func (s storeWithAdmissionHook) Insert(ctx context.Context, key string, value []byte) error {
	err := s.Store.Insert(ctx, key, value)
	if err == nil {
		s.change()
	}
	return err
}

type changingCaptureRuntime struct {
	checkpointImageRuntime
	pid      int
	state    runtimeapi.ContainerState
	stateErr error
}

func (r *changingCaptureRuntime) ContainerState(_ context.Context, id string) (runtimeapi.ContainerState, error) {
	if id != "source" {
		return runtimeapi.ContainerState_CONTAINER_UNKNOWN, errors.New("unexpected container ID")
	}
	return r.state, r.stateErr
}

func (r *changingCaptureRuntime) ResolveContainer(_ context.Context, id string) (int, *specs.Spec, error) {
	if id != "source" {
		return 0, nil, errors.New("unexpected container ID")
	}
	return r.pid, nil, nil
}

func TestGroupCheckpointRechecksTheSource(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "CRI is restarting")
	for _, tc := range []struct {
		name, phase string
		exited      bool
		cancel      bool
		stateErr    error
		wantStep    Step
	}{
		{name: "replacement during admission", phase: "admission", wantStep: StepAdmitGroup},
		{name: "exited during the admitted barrier", phase: group.Admitted, exited: true, wantStep: StepInspectSource},
		{name: "replacement during the admitted barrier", phase: group.Admitted, wantStep: StepInspectSource},
		{name: "replacement during net-freeze", phase: group.NetFreeze, wantStep: StepInspectSource},
		{name: "replacement during net-held", phase: group.NetHeld, wantStep: StepInspectSource},
		{name: "CRI unavailable after net-freeze", phase: group.NetFreeze, stateErr: unavailable, wantStep: StepInspectSource},
		{name: "replacement as net-freeze releases to a canceled capture", phase: group.NetFreeze, cancel: true, wantStep: StepInspectSource},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(groupTestContext(t))
			defer cancel()
			rt := &changingCaptureRuntime{pid: 1, state: runtimeapi.ContainerState_CONTAINER_RUNNING}
			member, peer := joinMembersOver(t, coordinatortest.Start(t), time.Now().Add(time.Minute), func(s coordinator.Session) coordinator.Session {
				return changeDuringGroupWait(s, tc.phase, func() {
					switch {
					case tc.stateErr != nil:
						rt.stateErr = tc.stateErr
					case tc.exited:
						rt.state = runtimeapi.ContainerState_CONTAINER_EXITED
					default:
						rt.pid++
					}
					if tc.cancel {
						cancel()
					}
				})
			})
			peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze, group.NetHeld)
			requests := make(chan string, 4)
			cfg := &types.AgentConfig{
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: recordCheckpointStaging(t, t.TempDir(), requests)},
			}
			req := CheckpointRequest{ContentUID: "content", ContainerName: "main", ContainerID: "source", PodIP: "10.0.0.1", Group: member}
			if tc.phase != group.NetFreeze && tc.phase != group.NetHeld {
				stubCapture(t, func(*types.CheckpointManifest) (*checkpointPhaseTimings, error) {
					t.Error("the GPU checkpoint started")
					return nil, errors.New("unexpected capture")
				})
			} else {
				orig := dumpCheckpointFunc
				t.Cleanup(func() { dumpCheckpointFunc = orig })
				dumpCheckpointFunc = func(context.Context, *criurpc.CriuOpts, *types.CRIUSettings, *types.CheckpointManifest,
					*types.CheckpointContainerSnapshot, string, *checkpointPhaseTimings, logr.Logger,
				) error {
					t.Error("the CRIU dump started")
					return errors.New("unexpected dump")
				}
			}
			_, err := checkpoint(ctx, rt, logr.Discard(), req, cfg, inspectNothing(t))
			require.Equal(t, tc.wantStep, StepOf(err), "%v", err)
			if tc.stateErr != nil {
				require.ErrorIs(t, err, tc.stateErr)
				require.NotErrorIs(t, err, ErrPinnedContainerChanged)
			} else {
				require.ErrorIs(t, err, ErrPinnedContainerChanged)
			}
			_, recoverable := SuspendedSourceOf(err)
			assert.False(t, recoverable)
			assert.Equal(t, []string{"prepare", "abort"}, received(requests))
			outcome := <-peerEnded
			reason := session.ReasonMemberFailed
			if tc.phase == "admission" {
				reason = session.ReasonRefused
			}
			assert.Equal(t, tc.phase != "admission", outcome.committed)
			require.ErrorIs(t, outcome.err, &session.AbortError{Reason: reason})
		})
	}
}

func TestCheckCaptureCUDAProcessesRequiresEveryPIDToStillBelongToTheTree(t *testing.T) {
	child, reap := startCaptureChild(t)
	pids := []int{os.Getpid(), child}
	assert.NoError(t, checkCaptureCUDAProcesses(os.Getpid(), pids))
	reap()
	require.ErrorContains(t, checkCaptureCUDAProcesses(os.Getpid(), pids), "no longer belongs to the source process tree")
}

func startCaptureChild(t *testing.T) (int, func()) {
	t.Helper()
	child := exec.CommandContext(t.Context(), "cat")
	stdin, err := child.StdinPipe()
	require.NoError(t, err)
	require.NoError(t, child.Start())
	reap := sync.OnceFunc(func() {
		_ = stdin.Close()
		_ = child.Wait()
	})
	t.Cleanup(reap)
	return child.Process.Pid, reap
}

func TestGroupCheckpointRequiresCUDAProcessesThroughPublication(t *testing.T) {
	const namespacePID = 42
	originalProc := hostProcPath
	t.Cleanup(func() { hostProcPath = originalProc })
	hostProcPath = "/proc"
	for _, tc := range []struct {
		name       string
		exitPhase  string
		threadOnly bool
		wantStep   Step
		recorded   bool
		captured   bool
	}{
		{name: "process present in dump", recorded: true, captured: true},
		{name: "process exits during the admission exchange", exitPhase: "admission", wantStep: StepAdmitGroup},
		{name: "process exits during relay inspection", exitPhase: "relay inspect", wantStep: StepAdmitGroup},
		{name: "process exits during the admitted barrier", exitPhase: group.Admitted, wantStep: StepInspectSource},
		{name: "process exits while recording Started", exitPhase: "record", wantStep: StepInspectSource, recorded: true},
		{name: "process exits during net-freeze", exitPhase: group.NetFreeze, wantStep: StepInspectSource, recorded: true, captured: true},
		{name: "only a thread has the required ID in the dump", threadOnly: true, wantStep: StepDumpCRIU, recorded: true, captured: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := groupTestContext(t)
			child, reap := startCaptureChild(t)

			member, peer := joinMembersOver(t, coordinatortest.Start(t), time.Now().Add(time.Minute), func(s coordinator.Session) coordinator.Session {
				switch tc.exitPhase {
				case "admission", group.Admitted, group.NetFreeze:
					return changeDuringGroupWait(s, tc.exitPhase, reap)
				}
				return s
			})
			relay := tc.exitPhase == "relay inspect"
			peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2"), RunsRelay: relay}, group.NetFreeze, group.NetHeld)
			if relay {
				stubCuInterpose(t, func(target cuda.CuInterposeTarget) error {
					reap()
					return insertThroughRelay(target.Relay, "inspect.fabric-peers", fabricPeersOfTwo(false))
				})
			}
			rt := &changingCaptureRuntime{pid: os.Getpid(), state: runtimeapi.ContainerState_CONTAINER_RUNNING}
			inspect := func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
				return &types.CheckpointContainerSnapshot{
					PID: rt.pid, RootFS: t.TempDir(), CUDAHostPIDs: []int{child}, CUDANSPIDs: []int{namespacePID},
				}, 0, nil
			}

			captured, dumped := false, false
			stubGPUCheckpoint(t, func(cuda.CuInterposeTarget) error {
				return errors.New("unexpected cuInterpose preparation")
			}, func() { captured = true })
			originalDump := dumpCheckpointFunc
			t.Cleanup(func() { dumpCheckpointFunc = originalDump })
			dumpCheckpointFunc = func(_ context.Context, _ *criurpc.CriuOpts, _ *types.CRIUSettings, _ *types.CheckpointManifest,
				_ *types.CheckpointContainerSnapshot, dir string, _ *checkpointPhaseTimings, _ logr.Logger,
			) error {
				dumped = true
				root := &pstree.PstreeEntry{Pid: proto.Uint32(1), Ppid: proto.Uint32(0), Pgid: proto.Uint32(1), Sid: proto.Uint32(1)}
				if tc.threadOnly {
					root.Threads = []uint32{1, namespacePID}
					writeOverlayTestImage(t, dir, "pstree.img", "PSTREE", root)
				} else {
					child := &pstree.PstreeEntry{Pid: proto.Uint32(namespacePID), Ppid: root.Pid, Pgid: root.Pgid, Sid: root.Sid}
					writeOverlayTestImage(t, dir, "pstree.img", "PSTREE", root, child)
				}
				return nil
			}

			requests := make(chan string, 4)
			cfg := &types.AgentConfig{
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: recordCheckpointStaging(t, t.TempDir(), requests)},
			}
			recorded := false
			req := CheckpointRequest{
				ContentUID: "content", ContainerName: "main", ContainerID: "source", PodIP: "10.0.0.1", Group: member,
				RecordStarted: func(context.Context) error {
					recorded = true
					if tc.exitPhase == "record" {
						reap()
					}
					return nil
				},
			}
			_, err := checkpoint(ctx, rt, logr.Discard(), req, cfg, inspect)
			assert.Equal(t, tc.recorded, recorded)
			assert.Equal(t, tc.captured, captured)
			assert.Equal(t, tc.exitPhase == "", dumped)
			if tc.wantStep == "" {
				require.NoError(t, err)
				assert.Equal(t, []string{"prepare", "commit"}, received(requests))
				require.NoError(t, member.Leave(ctx))
				require.NoError(t, (<-peerEnded).err)
				return
			}
			require.Equal(t, tc.wantStep, StepOf(err), "%v", err)
			if tc.threadOnly {
				require.ErrorContains(t, err, "process 42 is missing from pstree.img")
			} else {
				require.ErrorContains(t, err, "no longer belongs to the source process tree")
			}
			assert.Equal(t, []string{"prepare", "abort"}, received(requests))
			outcome := <-peerEnded
			reason := session.ReasonMemberFailed
			if tc.wantStep == StepAdmitGroup {
				reason = session.ReasonRefused
			}
			assert.Equal(t, tc.wantStep != StepAdmitGroup, outcome.committed)
			require.ErrorIs(t, outcome.err, &session.AbortError{Reason: reason})
		})
	}
}
