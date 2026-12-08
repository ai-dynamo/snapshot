// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"net/netip"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/testr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"

	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

// The fake runtime changes the process or CRI response while the group waits.
type changingRestoreRuntime struct {
	restoreFakeRuntime
	changed    atomic.Bool
	newPID     int
	state      runtimeapi.ContainerState
	stateErr   error
	resolveErr error
	recoverCRI bool
}

func (r *changingRestoreRuntime) ResolveContainerIDByPod(_ context.Context, _, _, container string) (string, error) {
	r.resolvedByPodContainer = container
	return "placeholder", nil
}

func (r *changingRestoreRuntime) ResolveContainer(ctx context.Context, id string) (int, *specs.Spec, error) {
	pid, spec, err := r.restoreFakeRuntime.ResolveContainer(ctx, id)
	if r.changed.Load() {
		if r.resolveErr != nil {
			return 0, nil, r.resolveErr
		}
		if r.newPID != 0 {
			pid = r.newPID
		}
	}
	return pid, spec, err
}

func (r *changingRestoreRuntime) ContainerState(ctx context.Context, id string) (runtimeapi.ContainerState, error) {
	if r.changed.Load() {
		if r.recoverCRI {
			r.changed.Store(false)
		}
		return r.state, r.stateErr
	}
	return r.restoreFakeRuntime.ContainerState(ctx, id)
}

type restoreStagingHook struct {
	*cleanupMounter
	afterStage func()
}

func (m restoreStagingHook) MountPageBroker(ctx context.Context, bundle nsmount.MountPoint, path string) (nsmount.MountPoint, error) {
	mount, err := m.cleanupMounter.MountPageBroker(ctx, bundle, path)
	if err == nil {
		m.afterStage()
	}
	return mount, err
}

func TestGroupRestoreRechecksThePlaceholder(t *testing.T) {
	running := runtimeapi.ContainerState_CONTAINER_RUNNING
	unavailable := status.Error(codes.Unavailable, "CRI is restarting")
	denied := status.Error(codes.PermissionDenied, "CRI refused access")
	for _, tc := range []struct {
		name, during string
		newPID       int
		state        runtimeapi.ContainerState
		stateErr     error
		resolveErr   error
		recoverCRI   bool
		byPod        bool
		wantStep     Step
		wantErr      error
		wantExec     bool
	}{
		{name: "replacement during admission", during: "admission", byPod: true, newPID: 456, state: running, wantStep: StepAdmitGroup, wantErr: ErrPinnedContainerChanged},
		{name: "replacement during admitted barrier", during: group.Admitted, newPID: 456, state: running, wantStep: StepRecordGroupStart, wantErr: ErrPinnedContainerChanged},
		{name: "exited during admitted barrier", during: group.Admitted, state: runtimeapi.ContainerState_CONTAINER_EXITED, wantStep: StepRecordGroupStart, wantErr: ErrPinnedContainerChanged},
		{name: "unavailable during admitted barrier", during: group.Admitted, stateErr: unavailable, wantStep: StepRecordGroupStart, wantErr: unavailable},
		{name: "replacement during start record", during: "start record", newPID: 456, state: running, wantStep: StepWriteRefreshEnv, wantErr: ErrPinnedContainerChanged},
		{name: "replacement during environment write", during: "environment write", newPID: 456, state: running, wantStep: StepMountBundle, wantErr: ErrPinnedContainerChanged},
		{name: "replacement during staging", during: "staging", newPID: 456, state: running, wantStep: StepRunNSRestore, wantErr: ErrPinnedContainerChanged},
		{name: "removed during staging", during: "staging", state: running, resolveErr: snapshotruntime.ErrContainerNotFound, wantStep: StepRunNSRestore, wantErr: ErrPinnedContainerChanged},
		{name: "permission denied after staging", during: "staging", stateErr: denied, wantStep: StepRunNSRestore, wantErr: denied},
		{name: "transient error after staging", during: "staging", stateErr: unavailable, recoverCRI: true, wantStep: StepRunNSRestore, wantExec: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := &changingRestoreRuntime{newPID: tc.newPID, state: tc.state, stateErr: tc.stateErr, resolveErr: tc.resolveErr, recoverCRI: tc.recoverCRI}
			change := func() { rt.changed.Store(true) }
			member, peer := joinMembersOver(t, time.Now().Add(time.Minute), func(s coordinator.Session) coordinator.Session {
				if tc.during == "admission" || tc.during == group.Admitted {
					return changeDuringGroupWait(s, tc.during, change)
				}
				return s
			})
			peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2"), CaptureID: "capture-1"}, group.Release)
			recorded, wroteEnvironment, executed := false, false, false
			originalWrite := writeRefreshEnvironmentFunc
			t.Cleanup(func() { writeRefreshEnvironmentFunc = originalWrite })
			writeRefreshEnvironmentFunc = func(pid int, _ *specs.Process) error {
				assert.Equal(t, 123, pid)
				wroteEnvironment = true
				if tc.during == "environment write" {
					change()
				}
				return nil
			}
			requests := make(chan string, 4)
			req := RestoreRequest{
				BasePath:   writeGroupArtifact(t, capturedAs("member-0", "member-0", "member-1")),
				ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
				TargetPodIP: "10.0.0.1", WithoutProxy: true, SkipCompatCheck: true, Group: member,
				PageBrokerControlSocketPath: recordCheckpointStaging(t, t.TempDir(), requests), PageBrokerRestoreMode: "staged",
				RecordMemberStarted: func(context.Context) error {
					recorded = true
					if tc.during == "start record" {
						change()
					}
					return nil
				},
			}
			if tc.byPod {
				req.ContainerID = ""
				req.PodName, req.PodNamespace, req.DestinationContainerName = "target", "default", "worker"
			}
			mounts := &cleanupMounter{events: make(chan string, 4)}
			mounter := restoreStagingHook{mounts, func() {
				if tc.during == "staging" {
					change()
				}
			}}
			orig := execNSRestoreFunc
			t.Cleanup(func() { execNSRestoreFunc = orig })
			execNSRestoreFunc = func(context.Context, logr.Logger, RestoreRequest, *types.RestoreContainerSnapshot,
				nsmount.MountPoint, string, *pagebroker.CustomStorageExecution,
			) (*RestoreInNamespaceResult, error) {
				executed = true
				return nil, errors.New("stop at nsrestore")
			}
			_, err := Restore(groupTestContext(t), rt, testr.New(t), req, mounter)
			require.Equal(t, tc.wantStep, StepOf(err), "%v", err)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.NotErrorIs(t, err, context.DeadlineExceeded)
			}
			assert.Equal(t, tc.wantExec, executed)
			assert.Equal(t, tc.during != "admission" && tc.during != group.Admitted, recorded)
			assert.Equal(t, tc.during == "environment write" || tc.during == "staging", wroteEnvironment)
			assert.Equal(t, "placeholder", rt.resolvedID)
			if tc.byPod {
				assert.Equal(t, "worker", rt.resolvedByPodContainer)
			}
			if tc.during == "staging" {
				assert.Equal(t, []string{"staged restore", "abort"}, received(requests))
				assert.Equal(t, 2, mounts.mounted)
				assert.Equal(t, 1, mounts.staging, "release staging")
				assert.Equal(t, 1, mounts.bundle, "release bundle")
			} else {
				assert.Empty(t, received(requests))
				assert.Zero(t, mounts.mounted)
			}
			outcome := <-peerEnded
			reason := session.ReasonMemberFailed
			if tc.during == "admission" {
				reason = session.ReasonRefused
			}
			require.ErrorIs(t, outcome.err, &session.AbortError{Reason: reason})
		})
	}
}

func TestWaitForPinnedRestoreContainerHonorsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		unavailable := status.Error(codes.Unavailable, "CRI is restarting")
		rt := &changingRestoreRuntime{stateErr: unavailable}
		rt.changed.Store(true)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		err := waitForPinnedRestoreContainer(ctx, rt, "placeholder", 123)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorIs(t, err, unavailable)
	})
}
