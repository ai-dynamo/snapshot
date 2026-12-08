// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"os/exec"
	"testing"
	"time"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"

	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/coordinator"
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
		{name: "CRI unavailable after net-freeze", phase: group.NetFreeze, stateErr: unavailable, wantStep: StepInspectSource},
		{name: "replacement as net-freeze releases to a canceled capture", phase: group.NetFreeze, cancel: true, wantStep: StepInspectSource},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(groupTestContext(t))
			defer cancel()
			rt := &changingCaptureRuntime{pid: 1, state: runtimeapi.ContainerState_CONTAINER_RUNNING}
			member, peer := joinMembersOver(t, time.Now().Add(time.Minute), func(s coordinator.Session) coordinator.Session {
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
			peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze)
			requests := make(chan string, 4)
			cfg := &types.AgentConfig{
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: recordCheckpointStaging(t, t.TempDir(), requests)},
			}
			req := CheckpointRequest{ContentUID: "content", ContainerName: "main", ContainerID: "source", PodIP: "10.0.0.1", Group: member}
			if tc.phase != group.NetFreeze {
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
	child := exec.CommandContext(t.Context(), "cat")
	stdin, err := child.StdinPipe()
	require.NoError(t, err)
	require.NoError(t, child.Start())
	t.Cleanup(func() { _ = stdin.Close() })
	pids := []int{os.Getpid(), child.Process.Pid}
	assert.NoError(t, checkCaptureCUDAProcesses(os.Getpid(), pids))
	require.NoError(t, stdin.Close())
	require.NoError(t, child.Wait())
	require.ErrorContains(t, checkCaptureCUDAProcesses(os.Getpid(), pids), "no longer belongs to the source process tree")
}
