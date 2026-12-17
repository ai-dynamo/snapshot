// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"cmp"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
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
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/affinity"
	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	"github.com/ai-dynamo/snapshot/agent/internal/cuda"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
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
	executeCRIURestoreFunc = func(_ *criurpc.CriuOpts, _ *types.CheckpointManifest, _, _ string, _ criu.KeepPlan,
		preRestore func() error, _ func(int32) error, _ logr.Logger) (int32, func() error, time.Duration, time.Duration, error) {
		pid, err := runCRIU(preRestore)
		return pid, func() error { return nil }, 0, 0, err
	}
}

func TestAffinityFailureBeforePeerRelease(t *testing.T) {
	r, w, err := os.Pipe()
	require.NoError(t, err)
	defer r.Close()
	defer w.Close()
	opts := RestoreOptions{PeerSync: w, cpuPlan: affinity.Plan{}}
	// A missing root must abort without sending even the first ready byte.
	require.ErrorContains(t, opts.postRestore([]int{1})(-1), "restore CUDA thread affinity")
	require.NoError(t, w.Close())
	data, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Empty(t, data)
	require.Nil(t, RestoreOptions{}.postRestore(nil))
}

func runSELinuxRestore(t *testing.T) (int32, error) {
	t.Helper()
	pid, _, _, _, err := runCRIURestore(&criurpc.CriuOpts{}, &types.CheckpointManifest{},
		RestoreOptions{LSMProfile: selinuxLSMProfile}, testr.New(t))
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
	t.Setenv("RESTORE_TEST_CALLS", calls)
	require.NoError(t, os.WriteFile(helper, []byte(`#!/bin/sh
echo "helper $*" >> "$RESTORE_TEST_CALLS"
`), 0o700))
	coordinator := filepath.Join(dir, "cuinterpose-coordinator")
	require.NoError(t, os.WriteFile(coordinator, []byte(`#!/bin/sh
set -eu
echo "coordinator $1" >> "$RESTORE_TEST_CALLS"
previous=
for arg in "$@"; do
	if [ "$previous" = --session-fd ]; then fd=$arg; fi
	previous=$arg
done
printf '%s\n' "$@" >&"$fd"
echo 'rank 1 could not import the memory of rank 0' >&2
exit 3
`), 0o700))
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

	peer, socket := restoreSessionSocket(t)
	relay := &cuda.CuInterposeRelay{Session: socket, Args: []string{"--rank", "1", "--relay-ranks", "0,1", "--deadline", "2000000000"}}
	_, err = restoreGPU(context.Background(), manifest, RestoreOptions{CheckpointPath: dir, Relay: relay}, processes, 4242,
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
	require.NoError(t, socket.Close())
	args, err := io.ReadAll(peer)
	require.NoError(t, err)
	require.Equal(t, []string{"--restore", "--checkpoint-dir", dir, "--socket-dir", "/tmp",
		"--process", "7", "--session-fd", "3", "--rank", "1", "--relay-ranks", "0,1", "--deadline", "2000000000"},
		strings.Split(strings.TrimSuffix(string(args), "\n"), "\n"))
}

func TestNSRestoreChildReceivesRelaySocketAndArgs(t *testing.T) {
	// The namespace, binary, and root already occupy the first three extra descriptors.
	directory, err := os.Open(t.TempDir())
	require.NoError(t, err)
	defer directory.Close()
	peer, socket := restoreSessionSocket(t)

	cmd := exec.Command("sh", "-eu", "-c", `
while [ "$#" -gt 0 ]; do
	case "$1" in
		--relay-session-fd) fd=$2 ;;
		--relay-args) args=$2 ;;
		*) exit 1 ;;
	esac
	shift 2
done
printf '%s' "$args" >&"$fd"
`, "nsrestore")
	cmd.ExtraFiles = []*os.File{directory, directory, directory}
	inheritRelay(cmd, &group.Relay{File: socket, Args: []string{"--rank", "1", "--relay-ranks", "0,1", "--deadline", "2000000000"}})
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	// Closing the parent's copy makes a missing write show up as EOF.
	require.NoError(t, socket.Close())
	got, err := io.ReadAll(peer)
	require.NoError(t, err)
	require.Equal(t, "--rank 1 --relay-ranks 0,1 --deadline 2000000000", string(got))
}

func restoreSessionSocket(t *testing.T) (peer, socket *os.File) {
	t.Helper()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	require.NoError(t, err)
	peer = os.NewFile(uintptr(fds[0]), "agent")
	socket = os.NewFile(uintptr(fds[1]), "relay")
	t.Cleanup(func() {
		peer.Close()
		socket.Close()
	})
	return peer, socket
}
