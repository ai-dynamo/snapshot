// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/restorelogs"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/snapshotstore"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

func TestRestoreLogsAreKeptOnlyWhenEnabled(t *testing.T) {
	for name, enabled := range map[string]bool{"enabled": true, "disabled": false} {
		t.Run(name, func(t *testing.T) {
			cfg := &types.AgentConfig{Restore: types.RestoreSpec{
				PreserveLogs: types.PreserveLogsSpec{Enabled: enabled, MaxTotalBytes: 1, MaxFiles: 1},
			}}
			w := newDefaultController(cfg, nil, nil, nil, &fakeRuntime{}, noopInjector{}, logr.Discard())
			assert.Equal(t, enabled, w.restoreLogs != nil)
		})
	}
}

// sendRestoreLog hands a restore log over as nsrestore does.
func sendRestoreLog(t *testing.T, req executor.RestoreRequest) {
	t.Helper()
	workDir := t.TempDir()
	name, err := restorelogs.Send(req.RestoreLog, workDir)
	if assert.NoError(t, err) {
		assert.NoError(t, os.WriteFile(filepath.Join(workDir, name), []byte("log\n"), 0o600))
	}
}

// keptRestoreLog waits for the one log in the store in dir, and returns its
// directory and its outcome.
func keptRestoreLog(t *testing.T, store *restorelogs.Store, dir string) (logDir, outcome string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, store.Drain(ctx))
	logs, err := filepath.Glob(filepath.Join(dir, "*", "*", "*", "*.log"))
	require.NoError(t, err)
	require.Len(t, logs, 1)
	logDir, err = filepath.Rel(dir, filepath.Dir(logs[0]))
	require.NoError(t, err)
	name := strings.TrimSuffix(filepath.Base(logs[0]), ".log")
	return logDir, name[strings.LastIndex(name, "-")+1:]
}

func TestStandaloneRestoreLogOutcome(t *testing.T) {
	for _, tc := range []struct {
		name        string
		restoreErr  error
		completeErr error
		want        string
	}{
		{name: "released", want: "succeeded"},
		{name: "released with a cleanup error", restoreErr: executor.NewRestoreCleanupError(errors.New("busy")), want: "succeeded"},
		{name: "restore failed", restoreErr: errors.New("CRIU restore failed"), want: "failed"},
		{name: "restored but not released", completeErr: errors.New("read-only file system"), want: "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			w := makeTestController(t, pod)
			w.runtime = &fakeRuntime{resolveContainerPID: 4242}
			dir := t.TempDir()
			w.restoreLogs = restorelogs.New(dir, 1024, 10)
			go w.restoreLogs.Run(testr.New(t))
			w.restoreFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
				sendRestoreLog(t, req)
				return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 77}, tc.restoreErr
			}
			w.writeRestoreSentinelFn = func(_ int, name string, _ []byte) error {
				if name == podcontract.RestoreCompleteFile {
					return tc.completeErr
				}
				return nil
			}
			artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}

			err := w.runRestore(t.Context(), pod, &restorePlan{artifact: artifact}, "main", "ctr-abc", time.Time{}, false)

			assert.Equal(t, tc.want == "failed", err != nil, "%v", err)
			logDir, outcome := keptRestoreLog(t, w.restoreLogs, dir)
			assert.Equal(t, filepath.Join("content-uid", pod.Namespace, pod.Name), logDir)
			assert.Equal(t, tc.want, outcome)
		})
	}
}

// A member is restored only once its release is published.
func TestGroupRestoreLogOutcome(t *testing.T) {
	for _, tc := range []struct {
		name       string
		restoreErr error
		// expires is when the attempt's deadline passes.
		expires string
		want    string
	}{
		{name: "released", want: "succeeded"},
		{name: "restore failed", restoreErr: errors.New("CRIU restore failed"), want: "failed"},
		{name: "deadline before the release", expires: "after the restore", want: "failed"},
		{name: "deadline while the release is confirmed", expires: "after the release", want: "succeeded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
			expire := func() { h.at(rg.restore.Status.FormedTime.Add(10 * time.Minute)) }
			dir := t.TempDir()
			store := restorelogs.New(dir, 1024, 10)
			h.setup().restoreLogs = store
			h.setup().restore = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
				if err := req.RecordMemberStarted(ctx); err != nil {
					return executor.RestoreResult{}, err
				}
				sendRestoreLog(t, req)
				if tc.expires == "after the restore" {
					expire()
				}
				return executor.RestoreResult{RestoredPID: 42, PlaceholderHostPID: 7}, tc.restoreErr
			}
			h.markers.write = func(ctx context.Context, uid, container, name string, data []byte) error {
				err := h.volumes.Write(ctx, uid, container, name, data)
				if name == podcontract.RestoreCompleteFile && tc.expires == "after the release" {
					expire()
					return errors.New("the write was not confirmed")
				}
				return err
			}

			h.step()
			h.reconcile(pod)

			released, err := h.marker(pod, podcontract.RestoreCompleteFile)
			require.NoError(t, err)
			assert.Equal(t, tc.want == "succeeded", len(released) > 0)
			_, outcome := keptRestoreLog(t, store, dir)
			assert.Equal(t, tc.want, outcome)
		})
	}
}

// The container is gone by the time the next agent starts, so this is the last
// chance to keep the log of a restore that shutdown interrupts.
func TestRunWaitsForTheLogOfAnInterruptedRestore(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	w.writeRestoreSentinelFn = func(int, string, []byte) error { return nil }
	w.dynClient = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		podSnapshotContentGVR: "PodSnapshotContentList",
		snapshotstore.GVR:     "SnapshotStoreList",
	})
	dir := t.TempDir()
	w.restoreLogs = restorelogs.New(dir, 1024, 10)
	restoring, cleanedUp := make(chan struct{}), make(chan struct{})
	w.restoreFn = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		sendRestoreLog(t, req)
		close(restoring)
		<-cleanedUp
		return executor.RestoreResult{}, ctx.Err()
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}
	go func() {
		_ = w.runRestore(ctx, pod, &restorePlan{artifact: artifact}, "main", "ctr-abc", time.Time{}, false)
	}()
	<-restoring
	stopped := make(chan error, 1)
	go func() { stopped <- w.Run(ctx) }()

	cancel()

	select {
	case err := <-stopped:
		t.Fatalf("Run returned %v before the restore ended", err)
	case <-time.After(200 * time.Millisecond):
	}
	close(cleanedUp)
	<-stopped
	_, outcome := keptRestoreLog(t, w.restoreLogs, dir)
	assert.Equal(t, "failed", outcome)
}

// The log drain stops at the deadline it shares with the pod groups' drain,
// which runs first at shutdown and can use up the budget.
func TestRestoreLogDrainStopsAtTheSharedDeadline(t *testing.T) {
	store := restorelogs.New(t.TempDir(), 1024, 10)
	attempt := store.Begin(logr.Discard(), restorelogs.Source{})
	defer attempt.End(false)
	var logged strings.Builder
	w := &NodeController{restoreLogs: store, log: funcr.New(func(_, args string) { logged.WriteString(args) }, funcr.Options{})}

	start := time.Now()
	w.drainRestoreLogs(t.Context(), start)

	assert.Less(t, time.Since(start), time.Second)
	assert.Contains(t, logged.String(), "Stopping before every restore log was kept")
}
