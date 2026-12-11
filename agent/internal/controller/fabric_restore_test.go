// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"bufio"
	"context"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

// The restoring application waits for a file on its control volume. Keep the
// importer in RestoreUnicast while both agents and their Rust coordinators run,
// then observe which marker each application actually receives.
func TestFabricImportControlsGroupRestoreCompletion(t *testing.T) {
	for _, tc := range []struct {
		name       string
		failImport bool
	}{
		{"accepted import", false},
		{"rejected import", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			members, runRelay, importReached, releaseImport := newFabricRestoreAttempt(t, tc.failImport)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			defer releaseImport()

			var controls [2]string
			var restores [2]chan error
			var applications [2]*bufio.Reader
			for rank, member := range members {
				controls[rank] = t.TempDir()
				control := controls[rank]
				applications[rank] = startWaitingApplication(t, ctx, control)

				pid := 40 + rank
				pod := restorePod(nil)
				pod.Name = member.ID()
				w := makeTestController(t, pod)
				w.runtime = &fakeRuntime{resolveContainerPID: pid}
				w.writeControlSentinelFn = func(target int, name string, data []byte) error {
					if target != pid {
						return fmt.Errorf("sentinel addressed to PID %d, want %d", target, pid)
					}
					return os.WriteFile(filepath.Join(control, name), data, 0o600)
				}
				// Replace CRIU and the physical GPU with the coordinator running
				// against this member's relay and its scripted CUDA participant.
				w.restoreFn = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, _ executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
					ip := netip.AddrFrom4([4]byte{10, 0, 0, byte(rank + 1)})
					if err := member.Admit(ctx, group.Admission{PodIP: ip, RunsRelay: true}); err != nil {
						return executor.RestoreResult{}, err
					}
					if err := member.Barrier(ctx, group.Admitted); err != nil {
						return executor.RestoreResult{}, err
					}
					if err := runRelay(ctx, rank); err != nil {
						return executor.RestoreResult{}, err
					}
					if err := member.Barrier(ctx, group.Release); err != nil {
						return executor.RestoreResult{}, err
					}
					return executor.RestoreResult{PlaceholderHostPID: pid, RestoredPID: pid + 1}, nil
				}
				restores[rank] = make(chan error, 1)
				done := restores[rank]
				go func() {
					plan := &restorePlan{artifact: &restoreArtifact{SourceContainerName: "main"}}
					done <- w.runRestore(ctx, pod, plan, "main", member.ID(), time.Time{}, false)
				}()
			}

			select {
			case <-importReached:
			case err := <-restores[0]:
				t.Fatalf("rank 0 returned before its peer tried the import: %v", err)
			case err := <-restores[1]:
				t.Fatalf("rank 1 returned before trying the import: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			for _, control := range controls {
				require.NoFileExists(t, filepath.Join(control, podcontract.RestoreCompleteFile))
			}
			releaseImport()

			var reports [2]error
			for rank := range members {
				select {
				case reports[rank] = <-restores[rank]:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				state, err := applications[rank].ReadString('\n')
				require.NoError(t, err)
				if tc.failImport {
					require.Error(t, reports[rank])
					require.Equal(t, "paused\n", state)
					require.NoFileExists(t, filepath.Join(controls[rank], podcontract.RestoreCompleteFile))
				} else {
					require.NoError(t, reports[rank])
					require.Equal(t, "resumed\n", state)
				}
			}
			if tc.failImport {
				require.ErrorContains(t, reports[1], "scripted FABRIC import failed")
				// Only the Rust relay's fail request can have ended this session.
				check, stop := context.WithTimeout(ctx, 2*time.Second)
				defer stop()
				err := members[0].Barrier(check, group.Release)
				require.ErrorIs(t, err, &session.AbortError{Reason: session.ReasonMemberFailed})
			}
		})
	}
}

// TestFabricImportControlsGroupWorkerRelease covers the group worker's handoff
// from the cuInterpose relay to publication on the verified Pod volume.
func TestFabricImportControlsGroupWorkerRelease(t *testing.T) {
	for _, tc := range []struct {
		name       string
		failImport bool
	}{
		{name: "accepted import"},
		{name: "rejected import", failImport: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Start the real relay with two scripted participants and two claimed restore Pods")
			rg := newRestoreGroup(t)
			ids := [2]string{rg.restore.Status.Members[0].ID, rg.restore.Status.Members[1].ID}
			members, runRelay, importReached, releaseImport := newFabricRestoreSession(t, rg.restore.UID, ids, tc.failImport)
			defer releaseImport()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			h := newRestoreHarness(t, rg)
			h.setup().join = func(_ context.Context, cfg coordinator.Config) (*group.Member, error) {
				for _, member := range members {
					if cfg.Attempt == member.Attempt() && cfg.Member == member.ID() {
						return member, nil
					}
				}
				return nil, fmt.Errorf("unexpected join for %s in attempt %s", cfg.Member, cfg.Attempt)
			}
			h.setup().restore = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
				member := req.Group
				if member == nil {
					return executor.RestoreResult{}, fmt.Errorf("restore of %s has no group session", req.PodName)
				}
				if err := member.Admit(ctx, group.Admission{PodIP: netip.MustParseAddr(req.TargetPodIP), CaptureID: string(capturedGroup), RunsRelay: true}); err != nil {
					return executor.RestoreResult{}, err
				}
				if err := member.Barrier(ctx, group.Admitted); err != nil {
					return executor.RestoreResult{}, err
				}
				if err := req.RecordMemberStarted(ctx); err != nil {
					return executor.RestoreResult{}, err
				}
				if err := runRelay(ctx, member); err != nil {
					return executor.RestoreResult{}, err
				}
				if err := member.Barrier(ctx, group.Release); err != nil {
					return executor.RestoreResult{}, err
				}
				return executor.RestoreResult{RestoredPID: 45 + member.Rank()}, nil
			}
			var applications [2]*bufio.Reader
			var controls [2]string
			for rank, pod := range rg.pods {
				controls[rank] = filepath.Join(testRestoreVolumePath(h.volumes, string(pod.UID)), "engine")
				require.NoError(t, os.MkdirAll(controls[rank], 0o700))
				applications[rank] = startWaitingApplication(t, ctx, controls[rank])
			}
			h.step()
			done := make(chan []bool, 1)
			go func() { done <- h.reconcileTargets(rg.pods) }()

			t.Log("Hold the importer and check that neither Pod has been released")
			select {
			case <-importReached:
			case <-done:
				t.Fatal("the worker returned before the import")
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			for _, control := range controls {
				require.NoFileExists(t, filepath.Join(control, podcontract.RestoreCompleteFile))
			}

			t.Log("Let the import finish and observe the marker and Pod outcome")
			releaseImport()
			select {
			case retries := <-done:
				require.Equal(t, []bool{false, false}, retries)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			for rank, pod := range rg.pods {
				state, err := applications[rank].ReadString('\n')
				require.NoError(t, err)
				live := h.live(pod)
				result := findRestoredCondition(live)
				require.NotNil(t, result)
				if tc.failImport {
					assert.Equal(t, "paused\n", state)
					assert.Equal(t, podcontract.RestoreReasonFailed, result.Reason)
					assert.NoFileExists(t, filepath.Join(controls[rank], podcontract.RestoreCompleteFile))
				} else {
					assert.Equal(t, "resumed\n", state)
					assert.Equal(t, podcontract.RestoreReasonSucceeded, result.Reason)
				}
			}
		})
	}
}

// An application resumes only on restore-complete. On restore-failed it
// acknowledges the marker and remains in its wait loop until cleanup.
func startWaitingApplication(t *testing.T, ctx context.Context, control string) *bufio.Reader {
	t.Helper()
	cmd := exec.CommandContext(ctx, "sh", "-c", `
reported=
while [ ! -f "$1" ]; do
  if [ -f "$2" ] && [ -z "$reported" ]; then echo paused; reported=1; fi
  sleep 0.02
done
echo resumed`,
		"app", podcontract.RestoreCompleteFile, podcontract.RestoreFailedFile)
	cmd.Dir = control
	output, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	return bufio.NewReader(output)
}
