// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/session"

	"github.com/go-logr/logr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
	clientgotesting "k8s.io/client-go/testing"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/targetstatus"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func mountTestRestoreVolume(t *testing.T, volumes snapshotruntime.PodControlVolumes, uid string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(testRestoreVolumePath(volumes, uid), 0o700))
}

func testRestoreVolumePath(volumes snapshotruntime.PodControlVolumes, uid string) string {
	return filepath.Join(volumes.PodsDir, uid, "volumes", "kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
}

func TestGroupRestoreRefreshEnvironmentUsesTheVerifiedVolume(t *testing.T) {
	for _, scenario := range []string{"original container", "disk-backed volume", "replacement during volume lookup", "runtime container absent", "runtime container exited"} {
		t.Run(scenario, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			for i := range pod.Spec.Volumes {
				volume := &pod.Spec.Volumes[i]
				if volume.Name == podcontract.SnapshotControlVolumeName && scenario == "disk-backed volume" {
					volume.EmptyDir.Medium = corev1.StorageMediumDefault
				}
			}
			h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
			const hostUID = "host-pod-uid"
			h.runtime.podUID = hostUID
			mountTestRestoreVolume(t, h.volumes, hostUID)
			process := &specs.Process{
				User: specs.User{UID: uint32(os.Geteuid()), GID: uint32(os.Getegid())},
				Env:  []string{"POD_NAME=restore-pod"},
			}
			var writeErr error
			calls := 0
			h.setup().restore = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
				calls++
				if err := req.RecordMemberStarted(ctx); err != nil {
					return executor.RestoreResult{}, err
				}
				switch scenario {
				case "replacement during volume lookup":
					h.beforePodUID(func() { h.observeStart(pod, "engine", "containerd://new-destination") })
				case "runtime container absent":
					h.runtime.podUIDFn = func(context.Context, string) (string, error) {
						return "", status.Error(codes.NotFound, "container absent")
					}
				case "runtime container exited":
					h.runtime.containerStateFn = func(context.Context, string) (runtimeapi.ContainerState, error) {
						return runtimeapi.ContainerState_CONTAINER_EXITED, nil
					}
				}
				writeErr = req.GroupDestination.WriteRefreshEnvironment(ctx, process)
				return executor.RestoreResult{}, errors.New("stop after the environment write")
			}
			h.step()
			h.reconcile(pod)

			require.Equal(t, 1, calls)
			events := eventsForReason(h.pods, controlVolumeOnDiskReason)
			if scenario == "disk-backed volume" {
				require.Len(t, events, 1)
				assert.Equal(t, corev1.EventTypeWarning, events[0].Type)
			} else {
				assert.Empty(t, events)
			}
			apiPath := filepath.Join(testRestoreVolumePath(h.volumes, string(pod.UID)), "engine", podcontract.RefreshEnvironmentFile)
			hostPath := filepath.Join(testRestoreVolumePath(h.volumes, hostUID), "engine", podcontract.RefreshEnvironmentFile)
			require.NoFileExists(t, apiPath)
			if scenario == "replacement during volume lookup" || scenario == "runtime container absent" || scenario == "runtime container exited" {
				require.ErrorIs(t, writeErr, errDestinationChanged)
				require.NoFileExists(t, hostPath)
				return
			}
			require.NoError(t, writeErr)
			data, err := os.ReadFile(hostPath)
			require.NoError(t, err)
			require.Equal(t, "POD_NAME=restore-pod\x00", string(data))
		})
	}
}

func TestGroupRestoreWaitsForVerifiedControlVolume(t *testing.T) {
	for _, scenario := range []string{"CRI NotFound on vCluster", "missing kubelet root", "volume not mounted yet", "volume gone after start"} {
		t.Run(scenario, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			if scenario == "volume gone after start" {
				markStarted(pod)
			} else {
				failRestoreAttempt(rg)
			}
			pod.Finalizers = []string{restorePodFinalizer}
			if scenario == "volume not mounted yet" {
				pod.Status.ContainerStatuses = nil
				rg.unpin()
			}
			t.Log("Reconcile a restore without a verified control volume (r4794760535)")
			h := newRestoreHarness(t, rg)
			require.NoError(t, os.RemoveAll(testRestoreVolumePath(h.volumes, string(pod.UID))))
			if scenario == "CRI NotFound on vCluster" {
				require.NoError(t, os.RemoveAll(filepath.Join(h.volumes.PodsDir, string(pod.UID))))
				h.runtime.podUIDFn = func(context.Context, string) (string, error) {
					return "", status.Error(codes.NotFound, "container absent")
				}
			}
			if scenario == "missing kubelet root" {
				require.NoError(t, os.RemoveAll(h.volumes.PodsDir))
			}
			h.step()
			assert.True(t, h.reconcile(pod))
			marker, err := h.volumes.Read(string(pod.UID), "engine", podcontract.RestoreFailedFile)
			require.ErrorIs(t, err, fs.ErrNotExist)
			assert.Empty(t, marker)
			live := h.live(pod)
			assert.Empty(t, h.stops.list())
			if scenario == "volume gone after start" {
				require.True(t, restoreStarted(live))
				require.Equal(t, podcontract.RestoreReasonInProgress, findRestoredCondition(live).Reason)
			} else {
				assert.Nil(t, findRestoredCondition(live))
			}
			assert.Contains(t, live.Finalizers, restorePodFinalizer)
			if scenario == "CRI NotFound on vCluster" {
				t.Log("Deleting the Pod wakes finalizer cleanup even while volume ownership is unknown")
				now := metav1.Now()
				live.DeletionTimestamp = &now
				h.apply(live)
				h.observed(pod, func(current *corev1.Pod) bool { return current.DeletionTimestamp != nil })
				h.reconcile(pod)
				assert.NotContains(t, h.live(pod).Finalizers, restorePodFinalizer)
				assert.Empty(t, h.stops.list())
			}
		})
	}
}

// See SNEP-411, Restore and release.
// TestUnreleasedRestoreAfterVClusterVolumeDisappears requires proof that the
// exact pin is gone before finishing without a control volume.
func TestUnreleasedRestoreAfterVClusterVolumeDisappears(t *testing.T) {
	for _, scenario := range []string{"absent", "unknown", "replacement", "malformed marker"} {
		t.Run(scenario, func(t *testing.T) {
			t.Log("Reconcile a failed restore whose original runtime container is absent")
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			markStarted(pod)
			failRestoreAttempt(rg)
			pod.Finalizers = []string{restorePodFinalizer}
			if scenario == "replacement" {
				pod.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
			}
			h := newRestoreHarness(t, rg)
			if scenario == "malformed marker" {
				require.NoError(t, h.volumes.Write(t.Context(), string(pod.UID), "engine",
					podcontract.RestoreCompleteFile, []byte("invalid release marker")))
			} else if scenario != "replacement" {
				require.NoError(t, os.RemoveAll(filepath.Join(h.volumes.PodsDir, string(pod.UID))))
				h.runtime.podUIDFn = func(context.Context, string) (string, error) {
					return "", status.Error(codes.NotFound, "container gone")
				}
			}
			h.runtime.containerStateFn = func(_ context.Context, id string) (runtimeapi.ContainerState, error) {
				assert.Equal(t, firstDestination, id)
				if scenario == "unknown" {
					return runtimeapi.ContainerState_CONTAINER_UNKNOWN, errors.New("runtime unavailable")
				}
				return runtimeapi.ContainerState_CONTAINER_UNKNOWN, status.Error(codes.NotFound, "container gone")
			}
			h.step()
			pending := scenario == "unknown" || scenario == "malformed marker"
			assert.Equal(t, pending, h.reconcile(pod))
			live := h.live(pod)
			assert.Empty(t, h.stops.list())
			if pending {
				assert.False(t, isRestoreTerminal(live))
				assert.Contains(t, live.Finalizers, restorePodFinalizer)
				return
			}
			if restored := findRestoredCondition(live); assert.NotNil(t, restored) {
				assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
			}
			assert.NotContains(t, live.Finalizers, restorePodFinalizer)
			if scenario == "replacement" {
				marker, err := h.marker(pod, podcontract.RestoreFailedFile)
				require.NoError(t, err)
				assert.NotEmpty(t, marker)
			}
		})
	}
}

func TestGroupPostRestoreCleanupResumesWithoutNotifyingAgain(t *testing.T) {
	for _, scenario := range []string{"retry stop", "lost pending write response", "agent restarts after stop", "rejected intent then attempt deleted", "failed stop then attempt deleted", "agent restarts before stop, then attempt deleted", "terminal success wins"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rg := newRestoreGroup(t)
				pod := rg.pods[0]
				pod.Finalizers = []string{restorePodFinalizer}
				markStarted(pod)
				withPostRestore(rg, intstr.FromInt32(8000))
				t.Log("Observe a released destination whose post-restore notification fails")
				h := newRestoreHarness(t, rg)
				h.release(pod, firstDestination)

				notifications := 0
				hook := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
					notifications++
					return nil, errors.New("application refused the action")
				})}
				h.setup().hookHTTP = hook
				h.setup().postWait = func(context.Context, time.Duration) error { return context.DeadlineExceeded }
				rejectIntent := scenario == "rejected intent then attempt deleted" || scenario == "terminal success wins"
				restartBeforeStop := scenario == "agent restarts before stop, then attempt deleted"
				deleteAfterStopFailure := restartBeforeStop || scenario == "failed stop then attempt deleted"
				permitStop := scenario != "retry stop" && !deleteAfterStopFailure
				intents := &notificationStatusWrites{pods: h.pods, pod: pod, effect: rejectedCleanup}
				if rejectIntent {
					h.prependPodReactor("patch", intents.patch)
				}
				attempted := 0
				h.runtime.terminateContainerFn = func(ctx context.Context, id string) error {
					attempted++
					live := h.live(pod)
					require.NotNil(t, findRestoredCondition(live))
					require.Equal(t, podcontract.RestoreReasonPostRestoreCleanupPending, findRestoredCondition(live).Reason)
					if !permitStop {
						return errors.New("container runtime is unavailable")
					}
					if len(h.stops.list()) != 0 {
						return status.Error(codes.NotFound, "already stopped")
					}
					return h.stops.stop(ctx, id)
				}
				if scenario != "retry stop" {
					loseCleanupResponse(t, h.pods, pod, scenario)
				}

				h.step()
				h.reconcile(pod)
				pending := h.live(pod)
				if rejectIntent {
					require.Equal(t, 1, intents.intents)
					assert.False(t, hasPostRestoreCleanup(pending))
				} else {
					require.True(t, hasPostRestoreCleanup(pending))
				}
				assert.Contains(t, pending.Finalizers, restorePodFinalizer)
				assert.Equal(t, 1, notifications)
				if scenario == "lost pending write response" || rejectIntent {
					assert.Zero(t, attempted)
				} else {
					assert.Positive(t, attempted)
				}
				t.Log("Resume cleanup without running the notification again")
				if restartBeforeStop {
					h = h.crash()
					before := attempted
					require.True(t, h.reconcile(pod))
					require.Greater(t, attempted, before, "the restarted agent read the pin and attempted the stop")
				}
				permitStop = true
				if scenario == "terminal success wins" {
					live := h.live(pod)
					setPodCondition(&live.Status, corev1.PodCondition{Type: podcontract.RestoredCondition,
						Status: corev1.ConditionTrue, Reason: podcontract.RestoreReasonSucceeded})
					h.apply(live)
					h.observed(pod, isRestoreSucceeded)
				}
				if scenario == "rejected intent then attempt deleted" || deleteAfterStopFailure {
					require.NoError(t, h.snapshots.Delete(t.Context(), rg.restore))
					require.Eventually(t, func() bool {
						_, found, err := cachedGroupRestore(h.controller.groupRestore.attempts, rg.restore.Namespace, rg.restore.UID)
						return err == nil && !found
					}, time.Second, time.Millisecond)
				}
				if deleteAfterStopFailure {
					require.NoError(t, os.RemoveAll(testRestoreVolumePath(h.volumes, string(pod.UID))))
				}
				if scenario == "agent restarts after stop" {
					h = h.crash()
				}
				assert.False(t, h.reconcile(pod))
				result := h.live(pod)
				require.NotNil(t, findRestoredCondition(result))
				if scenario == "terminal success wins" {
					assert.True(t, isRestoreSucceeded(result))
					assert.Equal(t, 1, intents.intents, "do not retry intent after success")
					assert.Empty(t, h.stops.list())
					assert.NotContains(t, result.Finalizers, restorePodFinalizer)
					return
				}
				assert.Equal(t, podcontract.RestoreReasonFailed, findRestoredCondition(result).Reason)
				assert.NotContains(t, result.Finalizers, restorePodFinalizer)
				assert.Equal(t, []string{"target-0-engine"}, h.stops.list())
				assert.Equal(t, 1, notifications)
				marker, err := h.marker(pod, podcontract.RestoreFailedFile)
				if deleteAfterStopFailure {
					require.ErrorIs(t, err, fs.ErrNotExist)
				} else {
					require.NoError(t, err)
				}
				assert.Nil(t, marker)
			})
		})
	}
}

// TestGroupPostRestoreCleanupPreservesTheGroupReason restarts between the
// intent write and the stop, with and without the original attempt.
func TestGroupPostRestoreCleanupPreservesTheGroupReason(t *testing.T) {
	for _, attemptGone := range []bool{false, true} {
		t.Run(fmt.Sprintf("attempt gone=%t", attemptGone), func(t *testing.T) {
			t.Log("Persist cleanup for a released destination whose IP changed")
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			markStarted(pod)
			pod.Finalizers = []string{restorePodFinalizer}
			h := newRestoreHarness(t, rg)
			h.release(pod, firstDestination)
			h.runtime.terminateContainerFn = func(context.Context, string) error {
				return errors.New("runtime temporarily unavailable")
			}
			h.step()
			w := h.controller.groupRestore
			target := w.targets.forMember(h.live(pod), rg.restore, restoreMemberOf(rg.restore, pod.UID))
			require.Error(t, w.recordPostRestoreCleanup(h.ctx, target, targetstatus.ErrPodIPChanged))
			live := h.live(pod)
			require.True(t, hasPostRestoreCleanup(live))
			if reason := restorePodCondition(live, podcontract.GroupRestoreFailedCondition); assert.NotNil(t, reason) {
				assert.Equal(t, snapshotv1alpha1.PodGroupReasonPodIPChanged, reason.Reason)
			}

			t.Log("Restart before the stop and report the same group reason")
			if attemptGone {
				require.NoError(t, h.snapshots.Delete(h.ctx, rg.restore))
			}
			h.runtime.terminateContainerFn = h.stops.stop
			h = h.crash()
			assert.False(t, h.reconcile(pod))
			live = h.live(pod)
			require.Equal(t, podcontract.RestoreReasonFailed, findRestoredCondition(live).Reason)
			reason := restorePodCondition(live, podcontract.GroupRestoreFailedCondition)
			require.NotNil(t, reason)
			assert.Equal(t, snapshotv1alpha1.PodGroupReasonPodIPChanged, reason.Reason)
			assert.Equal(t, []string{firstDestination}, h.stops.list())
		})
	}
}

func loseCleanupResponse(t *testing.T, api *fake.Clientset, pod *corev1.Pod, scenario string) {
	t.Helper()
	resource := corev1.SchemeGroupVersion.WithResource("pods")
	failOnce := true
	api.PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		if !failOnce || action.GetSubresource() != "status" {
			return false, nil, nil
		}
		body := action.(clientgotesting.PatchAction).GetPatch()
		if scenario == "agent restarts after stop" && bytes.Contains(body, []byte(podcontract.RestoreReasonFailed)) {
			failOnce = false
			return true, nil, errors.New("agent lost the final write")
		}
		if scenario != "lost pending write response" || !bytes.Contains(body, []byte(podcontract.RestoreReasonPostRestoreCleanupPending)) {
			return false, nil, nil
		}
		failOnce = false
		obj, err := api.Tracker().Get(resource, pod.Namespace, pod.Name)
		require.NoError(t, err)
		live := obj.(*corev1.Pod)
		setPodCondition(&live.Status, corev1.PodCondition{Type: podcontract.RestoredCondition,
			Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonPostRestoreCleanupPending,
			Message: "application refused the action"})
		require.NoError(t, api.Tracker().Update(resource, live, pod.Namespace))
		return true, nil, errors.New("response lost after the apply")
	})
}

// TestGroupReleaseKeepsItsReconstructionAcrossAPIErrors exercises the release
// and exact-container cleanup fence in review thread r4813896337.
func TestGroupReleaseKeepsItsReconstructionAcrossAPIErrors(t *testing.T) {
	for _, row := range []struct {
		name         string
		pastDeadline bool
	}{
		{name: "API recovers"},
		{name: "API unavailable through the deadline", pastDeadline: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Log("Reconstruct once, then make the live Pod read fail during release")
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
			fault := &releasePodReadFault{h: h, formed: rg.restore.Status.FormedTime.Time, pastDeadline: row.pastDeadline}
			h.prependPodReactor("get", fault.get)
			h.setup().restore = fault.restore

			h.step()
			retry := h.reconcile(pod)
			fault.active = false

			assert.Equal(t, 1, fault.runs)
			assert.GreaterOrEqual(t, fault.failedReads, 2)
			result := findRestoredCondition(h.live(pod))
			require.NotNil(t, result)
			complete, err := h.marker(pod, podcontract.RestoreCompleteFile)
			require.NoError(t, err)
			failed, err := h.marker(pod, podcontract.RestoreFailedFile)
			require.NoError(t, err)
			assert.Nil(t, failed)
			assert.Empty(t, h.stops.list())
			if !row.pastDeadline {
				assert.Equal(t, podcontract.RestoreReasonSucceeded, result.Reason)
				proof, err := podcontract.ParseRestoreComplete(complete)
				require.NoError(t, err)
				assert.Equal(t, firstDestination, proof.ContainerID)
				return
			}
			assert.True(t, retry)
			assert.Equal(t, podcontract.RestoreReasonInProgress, result.Reason)
			assert.Nil(t, complete)

			t.Log("Once ownership is known, write the failure marker and stop the original container")
			h.observed(pod, restoreStarted)
			assert.False(t, h.reconcile(pod))
			failed, err = h.marker(pod, podcontract.RestoreFailedFile)
			require.NoError(t, err)
			assert.NotEmpty(t, failed)
			assert.Equal(t, []string{firstDestination}, h.stops.list())
			assert.Equal(t, 1, fault.runs)
			outcome := findRestoredCondition(h.live(pod))
			require.NotNil(t, outcome)
			assert.Equal(t, podcontract.RestoreReasonFailed, outcome.Reason)
		})
	}
}

type releasePodReadFault struct {
	h                    *groupHarness
	formed               time.Time
	active, pastDeadline bool
	failedReads, runs    int
}

func (f *releasePodReadFault) get(clientgotesting.Action) (bool, runtime.Object, error) {
	if !f.active || (!f.pastDeadline && f.failedReads >= 2) {
		return false, nil, nil
	}
	f.failedReads++
	if f.pastDeadline && f.failedReads == 2 {
		f.h.at(f.formed.Add(10 * time.Minute))
	}
	return true, nil, errors.New("the API server is temporarily unavailable")
}

func (f *releasePodReadFault) restore(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
	f.runs++
	if err := req.RecordMemberStarted(ctx); err != nil {
		return executor.RestoreResult{}, err
	}
	f.active = true
	return executor.RestoreResult{RestoredPID: 42}, nil
}

// TestRunLeavesAReleasedMemberDuringShutdown checks that draining publication
// records the departure before closing the member's session.
// See SNEP-324, Failure handling and recovery (agent shutdown).
func TestRunLeavesAReleasedMemberDuringShutdown(t *testing.T) {
	for _, phase := range []string{"publication", "departure"} {
		t.Run(phase, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			rg.pods[1].Spec.NodeName = "another-node"
			srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
			peer, err := coordinator.Connect(within(t), srv.Config(restoreGroupUID, "worker"))
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, peer.Close()) })
			require.NoError(t, peer.Leave(t.Context()))

			t.Log("Run the restore and interrupt it during publication or departure")
			h := newRestoreHarness(t, rg, withCoordinator(srv))
			h.setup().restore = (&successfulMemberRestore{}).restore
			departure := &heldGroupDeparture{entered: make(chan context.Context, 1), proceed: make(chan struct{})}
			if phase == "departure" {
				h.setup().join = func(ctx context.Context, cfg coordinator.Config) (*group.Member, error) {
					connected, err := coordinator.Connect(ctx, cfg)
					if err != nil {
						return nil, err
					}
					departure.Session = connected
					return group.NewMember(departure, cfg.Attempt, cfg.Member), nil
				}
			}
			if phase == "publication" {
				h.markers.write = func(ctx context.Context, uid, dest, name string, data []byte) error {
					if err := h.volumes.Write(ctx, uid, dest, name, data); err != nil {
						return err
					}
					if name == podcontract.RestoreCompleteFile {
						h.cancel()
					}
					return nil
				}
			}
			h.start()
			if phase == "departure" {
				select {
				case leave := <-departure.entered:
					h.cancel()
					require.NoError(t, leave.Err(), "shutdown must leave the departure call running")
					want := rg.restore.Status.FormedTime.Add(time.Duration(rg.restore.Spec.DeadlineSeconds) * time.Second)
					deadline, ok := leave.Deadline()
					require.True(t, ok)
					assert.Equal(t, want.Unix(), deadline.Unix(), "departure uses the attempt deadline")
					close(departure.proceed)
				case <-time.After(5 * time.Second):
					t.Fatal("the member did not start departing")
				}
			} else {
				select {
				case <-h.done:
				case <-time.After(5 * time.Second):
					t.Fatal("publication did not finish during Run")
				}
			}
			h.stop()
			data, err := h.volumes.Read(string(pod.UID), "engine", podcontract.RestoreCompleteFile)
			require.NoError(t, err)
			proof, err := podcontract.ParseRestoreComplete(data)
			require.NoError(t, err)
			assert.Equal(t, firstDestination, proof.ContainerID)
			assert.Empty(t, h.stops.list())

			t.Log("The other member sees the coordinator close with every member done")
			// The coordinator uses real sockets. Done drives the assertion;
			// this wall-clock bound only detects a missing departure.
			select {
			case <-peer.Done():
				require.ErrorIs(t, peer.Err(), session.ErrClosed)
			case <-time.After(2 * time.Second):
				t.Fatal("the coordinator did not see the released member leave")
			}
		})
	}
}

// successfulMemberRestore records an executor request and invokes the real
// start callback before returning reconstructed state.
type successfulMemberRestore struct{ calls atomic.Int32 }

func (r *successfulMemberRestore) restore(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
	r.calls.Add(1)
	if err := req.RecordMemberStarted(ctx); err != nil {
		return executor.RestoreResult{}, err
	}
	return executor.RestoreResult{RestoredPID: 42, PlaceholderHostPID: 7}, nil
}

func restorePodCondition(pod *corev1.Pod, name string) *corev1.PodCondition {
	for i := range pod.Status.Conditions {
		if string(pod.Status.Conditions[i].Type) == name {
			return &pod.Status.Conditions[i]
		}
	}
	return nil
}

// heldGroupDeparture delays the real coordinator write and honors the
// operation's context, so the old two-second cap prevents departure.
type heldGroupDeparture struct {
	coordinator.Session
	entered chan context.Context
	proceed chan struct{}
}

func (s *heldGroupDeparture) Leave(ctx context.Context) error {
	s.entered <- ctx
	select {
	case <-s.proceed:
		return s.Session.Leave(ctx)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// TestRemovedGroupRestoreKeyForgetsBackoff covers a previously retried key
// that leaves through the cache-miss branch.
// See SNEP-324, Failure handling and recovery.
func TestRemovedGroupRestoreKeyForgetsBackoff(t *testing.T) {
	t.Log("A live read failure makes the group Pod retry")
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	h := newRestoreHarness(t, rg)
	h.prependPodReactor("get", func(clientgotesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("temporarily unavailable")
	})
	h.step()
	require.True(t, h.reconcile(pod))

	t.Log("Deliver the deletion and process the previously queued key")
	require.NoError(t, h.pods.CoreV1().Pods(pod.Namespace).Delete(t.Context(), pod.Name, metav1.DeleteOptions{}))
	h.observedPodDeleted(pod)
	assert.False(t, h.reconcile(pod))
	assert.Zero(t, h.restoreRetries(pod))
}

// See SNEP-324, Goals (standalone restore compatibility).
func TestRestoreQueueSerializesARoutingChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Log("Hold the failed group member's stop while its Pod changes to a standalone declaration")
		rg := newRestoreGroup(t)
		failRestoreAttempt(rg)
		pod := rg.pods[0]
		rg.pods[1].Spec.NodeName = "another-node"
		h := newRestoreHarness(t, rg)
		snapshot, content := readySnapshotObjects()
		h.apply(snapshot, content)
		prepareStandaloneArtifact(t, h, content)
		h.restoreEnqueues = &queueAdds[client.ObjectKey]{}
		stop := &heldContainerStop{entered: make(chan string, 1), permit: make(chan struct{})}
		h.runtime.terminateContainerFn = stop.stop
		h.start()
		release := sync.OnceFunc(func() { close(stop.permit) })
		defer release()
		select {
		case stopping := <-stop.entered:
			require.Equal(t, firstDestination, stopping)
		case <-time.After(5 * time.Second):
			t.Fatal("the group stop did not start")
		}

		updated := h.live(pod)
		updated.Annotations = map[string]string{
			podcontract.RestoreFromAnnotation: "snapshot-a", podcontract.RestoreContainerMapAnnotation: "main=engine",
		}
		key := client.ObjectKeyFromObject(pod)
		additions := h.restoreEnqueues.count(key)
		h.apply(updated)
		require.Eventually(t, func() bool { return h.restoreEnqueues.count(key) > additions }, 5*time.Second, time.Millisecond)
		synctest.Wait()
		assert.Nil(t, findRestoredCondition(h.live(pod)), "the second route cannot run while the first owns the queue key")

		t.Log("Release the first worker and observe the queued standalone route")
		release()
		require.Eventually(t, func() bool {
			live, err := h.savedPod(pod)
			return err == nil && isRestoreSucceeded(live)
		}, 5*time.Second, time.Millisecond)
		assert.EqualValues(t, 1, stop.calls.Load())
		result := findRestoredCondition(h.live(pod))
		assert.Equal(t, podcontract.RestoreReasonSucceeded, result.Reason)
	})
}

type heldContainerStop struct {
	entered chan string
	permit  chan struct{}
	calls   atomic.Int32
}

func (s *heldContainerStop) stop(ctx context.Context, id string) error {
	if s.calls.Add(1) != 1 {
		return errors.New("unexpected second container stop")
	}
	s.entered <- id
	select {
	case <-s.permit:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// See SNEP-324, Goals (standalone restore compatibility).
func TestStaleGroupRouteDoesNotRefuseALiveStandaloneRestore(t *testing.T) {
	rg := newRestoreGroup(t)
	live := rg.pods[0]
	delete(live.Annotations, podcontract.RestoreGroupUIDAnnotation)

	h := newRestoreHarness(t, rg)

	t.Log("Hold the stale group declaration while the Pod becomes a standalone target")
	deliver := h.holdPodUpdates()
	defer deliver()
	h.step()
	h.observed(live, isGroupRestorePod)
	live = h.live(live)
	live.Annotations = map[string]string{podcontract.RestoreFromAnnotation: "another-snapshot"}
	h.apply(live)
	h.pods.ClearActions()

	h.reconcile(live)
	require.Contains(t, podActionVerbs(h.pods), "get", "the group route checked the live Pod")

	assert.NotContains(t, podActionVerbs(h.pods), "patch")
	assert.Empty(t, h.stops.list())
	assert.Nil(t, findRestoredCondition(h.live(live)))
}

// See SNEP-324, Failure handling and recovery.
func TestGroupReleaseStopsWhenASeenPeerFailureFollowsReconstruction(t *testing.T) {
	t.Log("Deliver the peer failure after reconstruction while the live Pod read fails")
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
	peer, err := group.Join(within(t), srv.Config(restoreGroupUID, "worker"))
	require.NoError(t, err)
	h := newRestoreHarness(t, rg, withCoordinator(srv))
	h.setup().restore = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		if err := req.RecordMemberStarted(ctx); err != nil {
			return executor.RestoreResult{}, err
		}
		first := true
		h.prependPodReactor("get", func(clientgotesting.Action) (bool, runtime.Object, error) {
			if !first {
				return false, nil, nil
			}
			first = false
			require.NoError(t, peer.Fail(ctx))
			// Wait for the real coordinator connection to deliver the end;
			// the wall-clock bound only detects a missing notification.
			require.Eventually(t, func() bool { return req.Group.Err() != nil }, time.Second, time.Millisecond)
			return true, nil, errors.New("the live Pod read is temporarily unavailable")
		})
		return executor.RestoreResult{RestoredPID: 42}, nil
	}

	h.step()
	h.reconcile(pod)

	restored := findRestoredCondition(h.live(pod))
	require.NotNil(t, restored)
	assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
	assert.Contains(t, restored.Message, "the group ended before the member released")
	complete, err := h.volumes.Read(string(pod.UID), "engine", podcontract.RestoreCompleteFile)
	require.NoError(t, err)
	assert.Nil(t, complete)
	failed, err := h.volumes.Read(string(pod.UID), "engine", podcontract.RestoreFailedFile)
	require.NoError(t, err)
	assert.NotEmpty(t, failed)
	assert.Equal(t, []string{"target-0-engine"}, h.stops.list())
}

// A disagreement in the informer copy is resolved using the live Pod before
// an agent starts the member.
// See SNEP-324, Group restore.
func TestGroupRestoreUsesTheLivePin(t *testing.T) {
	for _, changed := range []string{"cached IP", "live IP", "live container"} {
		t.Run(changed, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			switch changed {
			case "cached IP", "live IP":
				pod.Status.PodIP = "10.9.9.9"
			case "live container":
				pod.Status.ContainerStatuses[0].ContainerID = "containerd://another"
			}
			h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
			var deliver func()
			if changed == "cached IP" {
				deliver = h.holdPodUpdates()
			}
			runs := 0
			h.setup().restore = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
				runs++
				return executor.RestoreResult{RestoredPID: 42}, req.RecordMemberStarted(ctx)
			}
			joins := 0
			h.setup().join = func(ctx context.Context, config coordinator.Config) (*group.Member, error) {
				joins++
				return group.Join(ctx, config)
			}
			h.step()
			if deliver != nil {
				h.observed(pod, func(cached *corev1.Pod) bool { return cached.Status.PodIP == "10.9.9.9" })
				live := h.live(pod)
				live.Status.PodIP = rg.restore.Status.Members[0].TargetPodIP
				h.apply(live)
			}

			t.Log("The queue compares the original pin to the live Pod")
			h.reconcile(pod)

			live := h.live(pod)
			condition := findRestoredCondition(live)
			require.NotNil(t, condition)
			if changed != "cached IP" {
				assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason)
				group := restorePodCondition(live, podcontract.GroupRestoreFailedCondition)
				require.NotNil(t, group)
				assert.Equal(t, snapshotv1alpha1.PodGroupReasonPodIPChanged, group.Reason)
				assert.Zero(t, joins)
				assert.Zero(t, runs)
				marker, err := h.marker(pod, podcontract.RestoreCompleteFile)
				require.NoError(t, err)
				assert.Empty(t, marker)
				return
			}
			assert.Equal(t, podcontract.RestoreReasonSucceeded, condition.Reason)
			assert.Equal(t, 1, runs)
		})
	}
}

// See SNEP-324, Group restore.
func TestGroupRestoreStopsBeforeStartingADeletingPod(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	mounted := false
	h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
	h.setup().restore = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		live := h.live(pod)
		require.Contains(t, live.Finalizers, restorePodFinalizer)
		now := metav1.Now()
		live.DeletionTimestamp = &now
		_, err := h.pods.CoreV1().Pods(pod.Namespace).Update(ctx, live, metav1.UpdateOptions{})
		require.NoError(t, err)
		if err := req.RecordMemberStarted(ctx); err != nil {
			return executor.RestoreResult{}, err
		}
		mounted = true
		return executor.RestoreResult{}, errors.New("unexpected restore")
	}

	t.Log("Change the live Pod to deleting before the start callback")
	h.step()
	h.reconcile(pod)

	assert.False(t, mounted)
	live := h.live(pod)
	require.NotNil(t, live.DeletionTimestamp)
	assert.False(t, restoreStarted(live))
	assert.NotContains(t, live.Finalizers, restorePodFinalizer)
	for _, name := range []string{podcontract.RestoreCompleteFile, podcontract.RestoreFailedFile} {
		data, err := h.volumes.Read(string(pod.UID), "engine", name)
		require.NoError(t, err)
		assert.Nil(t, data)
	}
	assert.Empty(t, h.stops.list())
}

// See SNEP-411, Restore and release.
func TestGroupFileNotificationWaitsForLiveOwnership(t *testing.T) {
	t.Log("Resume the saved file notification while a live ownership read fails")
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	markStarted(pod)
	rg.contents[0].Spec.Containers = []snapshotv1alpha1.ContainerSnapshotConfig{{
		Name: "main", Lifecycle: &snapshotv1alpha1.SnapshotLifecycle{PostRestore: filePostRestoreSpec("/tmp/released")},
	}}
	h := newRestoreHarness(t, rg)
	require.NoError(t, h.volumes.Write(t.Context(), string(pod.UID), "engine", podcontract.RestoreCompleteFile,
		podcontract.FormatRestoreComplete(podcontract.RestoreComplete{PID: 42, Attempt: restoreGroupUID, ContainerID: "target-0-engine"})))
	exec := &groupFileActionRecorder{}
	h.setup().hookExec = exec
	allow := false
	var outage bool
	h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{
		Get: func(ctx context.Context, upstream client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok && !allow {
				outage = true
			}
			return upstream.Get(ctx, key, obj, opts...)
		},
	}))
	h.prependPodReactor("get", func(clientgotesting.Action) (bool, runtime.Object, error) {
		if outage && !allow {
			return true, nil, errors.New("the API server is unavailable")
		}
		return false, nil, nil
	})

	h.step()
	h.reconcile(pod)
	require.True(t, outage, "the member read the action before ownership checking failed")
	assert.Empty(t, exec.destinations)
	assert.Positive(t, h.restoreRetries(pod))

	allow = true
	h.reconcile(pod)
	assert.Equal(t, podcontract.RestoreReasonSucceeded, findRestoredCondition(h.live(pod)).Reason)
	assert.Equal(t, []string{"target-0-engine"}, exec.destinations)
	assert.Empty(t, h.stops.list())
}

// See SNEP-324, Group restore.
func TestRestoreRankZeroUsesTheRecordedMembership(t *testing.T) {
	t.Log("Find the coordinator from the source rank and the recorded destination pin")
	for _, tc := range []struct {
		name string
		edit func(*restoreGroup)
		want string
	}{
		{name: "status order differs", edit: func(rg *restoreGroup) {
			rg.restore.Status.Members[0], rg.restore.Status.Members[1] = rg.restore.Status.Members[1], rg.restore.Status.Members[0]
			rg.restore.Status.Members[0].NodeName = "another-node"
		}, want: testNodeName},
		{name: "content was replaced", edit: func(rg *restoreGroup) { rg.captured.UID = "replacement" }},
		{name: "member count differs", edit: func(rg *restoreGroup) { rg.restore.Status.Members = rg.restore.Status.Members[:1] }},
		{name: "member IDs differ", edit: func(rg *restoreGroup) { rg.restore.Status.Members[1].ID = "different" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			tc.edit(rg)
			assert.Equal(t, tc.want, restoreRankZero(rg.restore, rg.captured))
		})
	}
}

type groupFileActionRecorder struct{ destinations []string }

func (e *groupFileActionRecorder) ExecSync(_ context.Context, id string, cmd []string, _ time.Duration) ([]byte, []byte, error) {
	if cmd[len(cmd)-1] == "/tmp/released" {
		e.destinations = append(e.destinations, id)
	}
	return nil, nil, nil
}
