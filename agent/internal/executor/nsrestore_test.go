// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"cmp"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

const selinuxLSMProfile = "selinux:system_u:system_r:container_t:s0:c14,c29"

// fakeSELinux stands in for criu.ExposeLSMForRestore. Its undo hides SELinux
// once, as the real one does.
type fakeSELinux struct {
	exposeErr error
	profile   string
	visible   bool
}

func (f *fakeSELinux) expose(profile string, _ logr.Logger) (func() error, error) {
	f.profile = profile
	if f.exposeErr != nil {
		return nil, f.exposeErr
	}
	f.visible = true
	return sync.OnceValue(func() error {
		f.visible = false
		return nil
	}), nil
}

// stubCRIURestore replaces the LSM and CRIU calls of runCRIURestore for one
// test. runCRIU gets the pre-restore hook that CRIU would call.
func stubCRIURestore(t *testing.T, selinux *fakeSELinux, runCRIU func(preRestore func() error) (int32, error)) {
	t.Helper()
	originalExpose, originalRestore := exposeLSMForRestoreFunc, executeCRIURestoreFunc
	t.Cleanup(func() { exposeLSMForRestoreFunc, executeCRIURestoreFunc = originalExpose, originalRestore })
	exposeLSMForRestoreFunc = selinux.expose
	executeCRIURestoreFunc = func(_ *criurpc.CriuOpts, _ *types.CheckpointManifest, _, _ string, _ criu.IPMap,
		preRestore, _ func() error, _ logr.Logger) (int32, func() error, time.Duration, time.Duration, error) {
		pid, err := runCRIU(preRestore)
		return pid, func() error { return nil }, 0, 0, err
	}
}

func runSELinuxRestore(t *testing.T) (int32, error) {
	t.Helper()
	pid, _, _, _, err := runCRIURestore(&criurpc.CriuOpts{}, &types.CheckpointManifest{},
		RestoreOptions{LSMProfile: selinuxLSMProfile}, nil, testr.New(t))
	return pid, err
}

// CRIU starts with SELinux visible, and its pre-restore hook hides SELinux
// before any restored process exists.
func TestRunCRIURestoreShowsSELinuxUntilPreRestore(t *testing.T) {
	selinux := &fakeSELinux{}
	stubCRIURestore(t, selinux, func(preRestore func() error) (int32, error) {
		if !selinux.visible {
			t.Error("CRIU started without SELinux visible")
		}
		if err := preRestore(); err != nil {
			return 0, err
		}
		if selinux.visible {
			t.Error("SELinux is still visible after the pre-restore hook")
		}
		return 42, nil
	})

	pid, err := runSELinuxRestore(t)
	if err != nil {
		t.Fatalf("runCRIURestore: %v", err)
	}
	if pid != 42 || selinux.profile != selinuxLSMProfile {
		t.Fatalf("pid %d, profile %q; want 42, %q", pid, selinux.profile, selinuxLSMProfile)
	}
}

// The restore fails at the CRIU step, with SELinux hidden again, when SELinux
// cannot be shown to CRIU or CRIU refuses the SELinux label before its
// pre-restore hook.
func TestRunCRIURestoreFailsWithoutSELinux(t *testing.T) {
	for name, tc := range map[string]struct {
		exposeErr, criuErr error
	}{
		"SELinux cannot be shown to CRIU": {exposeErr: errors.New("mount selinuxfs at /sys/fs/selinux: no such device")},
		"CRIU refuses the SELinux label":  {criuErr: errors.New("selinux LSM specified but selinux not supported by kernel")},
	} {
		t.Run(name, func(t *testing.T) {
			selinux := &fakeSELinux{exposeErr: tc.exposeErr}
			criuRan := false
			stubCRIURestore(t, selinux, func(func() error) (int32, error) {
				criuRan = true
				return 0, tc.criuErr
			})

			_, err := runSELinuxRestore(t)
			want := cmp.Or(tc.exposeErr, tc.criuErr)
			if StepOf(err) != StepRestoreCRIU || !errors.Is(err, want) {
				t.Fatalf("runCRIURestore = %v, want %v at step %q", err, want, StepRestoreCRIU)
			}
			if wantRan := tc.exposeErr == nil; criuRan != wantRan {
				t.Errorf("CRIU ran: %t, want %t", criuRan, wantRan)
			}
			if selinux.visible {
				t.Error("SELinux is still visible after the failed restore")
			}
		})
	}
}

// The cuInterpose coordinator runs once the native CUDA restore has unlocked
// the processes, while the application still waits for restore-complete. A
// coordinator that fails there fails the restore with its own error.
func TestRestoreGPUReportsACoordinatorThatFailsAfterTheCUDARestore(t *testing.T) {
	dir := t.TempDir()
	calls := filepath.Join(dir, "calls")
	helper := filepath.Join(dir, "cuda-checkpoint-helper")
	require.NoError(t, os.WriteFile(helper, []byte("#!/bin/sh\necho \"helper $*\" >> "+calls+"\n"), 0o700))
	coordinator := filepath.Join(dir, "cuinterpose-coordinator")
	require.NoError(t, os.WriteFile(coordinator, []byte("#!/bin/sh\necho \"coordinator $1\" >> "+calls+"\n"+
		"echo 'rank 1 could not import the memory of rank 0' >&2\nexit 3\n"), 0o700))
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	// The CUDA process had PID 7 in the source's PID namespace, and is PID
	// 4242 where nsrestore sees it.
	manifest.CUDA = types.CUDAManifest{PIDs: []int{7}, SourceGPUUUIDs: []string{"GPU-source"}}
	manifest.CuInterpose = testCuInterposeIdentity()
	manifest.CuInterpose.PIDs = []int{7}
	processes := []snapshotruntime.ProcessDetails{
		{ObservedPID: 4242, OutermostPID: 4242, InnermostPID: 7, NamespacePIDs: []int{4242, 7}},
	}
	log := testr.New(t)
	gpuMounts, err := criu.PrepareGPUDeviceMounts(nil, log)
	require.NoError(t, err)

	_, err = restoreGPU(context.Background(), manifest, RestoreOptions{CheckpointPath: dir}, processes, 4242,
		gpuMounts, "", helper, coordinator, log)

	assert.Equal(t, StepRestoreCUDA, StepOf(err), "%v", err)
	require.ErrorContains(t, err,
		"restore cuinterpose: cuinterpose coordinator: exit status 3: rank 1 could not import the memory of rank 0")
	recorded, err := os.ReadFile(calls)
	require.NoError(t, err)
	assert.Equal(t, []string{
		"helper --action restore --pid 4242",
		"helper --action unlock --pid 4242",
		"coordinator --restore",
	}, strings.Split(strings.TrimSpace(string(recorded)), "\n"), "the coordinator runs once CUDA is restored and unlocked")
}
