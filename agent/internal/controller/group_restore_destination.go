// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"sync"

	specs "github.com/opencontainers/runtime-spec/specs-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ktypes "k8s.io/apimachinery/pkg/types"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/lifecyclehooks"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/targetstatus"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

var (
	errDestinationChanged       = errors.New("the claimed restore destination changed")
	errDestinationReleased      = errors.New("the restore destination has already been released")
	errDestinationVolumeMissing = errors.New("the restore destination control volume is missing")
)

type podControlVolumes interface {
	VerifyPod(string) error
	Read(uid, container, name string) ([]byte, error)
	Write(ctx context.Context, uid, container, name string, data []byte) error
	WriteRefreshEnvironment(ctx context.Context, uid, container string, process *specs.Process) error
}

// destinationFactory holds the inputs used to verify and act on group
// targets. All targets on the node share the NRI observations.
type destinationFactory struct {
	pods                     client.Reader
	nodeName                 string
	runtime                  snapshotruntime.Runtime
	podVolumes               podControlVolumes
	startedRestoreContainers *sync.Map
	withoutProxy             bool
	writeRestoreSentinel     func(int, string, []byte) error
	restoreSentinelExists    func(int, string) (bool, error)
}

// forMember uses the operator's pin when it exists. An orphan has only the
// original Pod contract and its verified control volume for cleanup.
func (f destinationFactory) forMember(pod *corev1.Pod, attempt *snapshotv1alpha1.PodGroupRestore, member *restoreMember) destination {
	d := destination{host: f, pod: pod, orphan: attempt == nil, claim: ktypes.UID(pod.Annotations[podcontract.RestoreGroupUIDAnnotation])}
	if member == nil {
		d.name, d.mapped = groupDestinationToEnd(pod, attempt)
		return d
	}
	d.name = member.mapping.Destination
	d.mapped = d.name != ""
	if member.pin != nil {
		d.container = pinnedContainer(member)
		d.id, d.ip = pinnedContainerID(member), member.pin.TargetPodIP
	}
	return d
}

func (w *NodeController) destinations() destinationFactory {
	return destinationFactory{
		pods: w.client, nodeName: w.config.NodeName, runtime: w.runtime,
		podVolumes: w.podVolumes, startedRestoreContainers: &w.startedRestoreContainers, withoutProxy: w.withoutProxy,
		writeRestoreSentinel: w.writeRestoreSentinelFn, restoreSentinelExists: w.restoreSentinelExistsFn,
	}
}

// destination owns changes to a claimed group target. Irreversible operations
// confirm the live Pod and its container before using its node control volume.
type destination struct {
	host      destinationFactory
	pod       *corev1.Pod
	claim     ktypes.UID
	name      string
	mapped    bool
	id        string
	ip        string
	orphan    bool
	container *snapshotv1alpha1.PodGroupRestoreContainerStatus
}

// fence binds a report to the Pod and its claim. Failures may still be reported
// on that Pod when its original container has exited or been replaced.
func (d destination) fence() targetstatus.Fence {
	return targetstatus.Fence{UID: d.pod.UID, Attempt: d.claim}
}

// pinnedFence also verifies the container on start, cleanup intent and success.
func (d destination) pinnedFence() targetstatus.Fence {
	fence := d.fence()
	fence.Container = d.container
	fence.Identity = d
	return fence
}

type ownedDestination struct {
	pod        *corev1.Pod
	id         string
	volume     string
	volumeGone bool
	exited     bool
	released   bool
}

// claimedPod checks the live Pod before any action on its control volume.
func (d destination) claimedPod(ctx context.Context) (*corev1.Pod, error) {
	pod, found, err := d.host.readClaimedGroupPod(ctx, d.pod, d.claim)
	switch {
	case err != nil:
		return nil, fmt.Errorf("read the claimed restore Pod: %w", err)
	case !found:
		return nil, fmt.Errorf("%w: the original claimed restore Pod is gone or its claim changed", errDestinationChanged)
	case pod.DeletionTimestamp != nil:
		return nil, fmt.Errorf("%w: the restore Pod is being deleted", errDestinationChanged)
	default:
		return pod, nil
	}
}

func (d destination) live(ctx context.Context, expectedID string) (*corev1.Pod, string, error) {
	pod, err := d.claimedPod(ctx)
	if err != nil {
		return nil, "", err
	}
	var observedID string
	container := containerStatus(pod, d.name)
	if container != nil && (expectedID != "" || container.State.Running != nil) {
		observedID = container.ContainerID
	}
	if expectedID == "" {
		if started := d.host.nriContainerID(pod.UID, d.name); started != "" {
			expectedID = started
		} else {
			expectedID = snapshotruntime.StripCRIScheme(observedID)
		}
	}
	_, err = d.host.checkRestoreContainerObservation(pod.UID, d.name, expectedID, observedID)
	if err != nil {
		if d.id == "" {
			return nil, "", fmt.Errorf("the unpinned destination changed; checking again: %v", err)
		}
		return nil, "", fmt.Errorf("%w: %w", errDestinationChanged, err)
	}
	return pod, expectedID, nil
}

func (d destination) runtimePodUID(ctx context.Context, id string) (string, error) {
	uid, err := d.host.runtime.ResolveContainerPodUID(ctx, id)
	if err != nil {
		return "", err
	}
	if uid == "" {
		return "", fmt.Errorf("runtime did not identify the Pod of container %q", id)
	}
	return uid, nil
}

func (d destination) volume(ctx context.Context, pod *corev1.Pod, id string) (string, error) {
	if id != "" {
		uid, err := d.runtimePodUID(ctx, id)
		switch status.Code(err) {
		case codes.OK:
			return uid, nil
		case codes.NotFound:
			// A local Pod directory can outlive the CRI container.
		default:
			return "", err
		}
	}
	uid := string(pod.UID)
	return uid, d.host.podVolumes.VerifyPod(uid)
}

// releaseProof reads the marker only from a verified Pod control volume.
// Its callers decide whether a missing proof may be used for cleanup.
func (d destination) releaseProof(volume string) (podcontract.RestoreComplete, bool, error) {
	data, err := d.host.podVolumes.Read(volume, d.name, podcontract.RestoreCompleteFile)
	if err != nil || data == nil {
		return podcontract.RestoreComplete{}, false, err
	}
	proof, err := podcontract.ParseRestoreComplete(data)
	return proof, err == nil, err
}

func (d destination) verify(ctx context.Context) (ownedDestination, error) {
	pod, id, err := d.live(ctx, d.id)
	if err != nil {
		return ownedDestination{}, err
	}
	owned, err := d.inspectVolume(ctx, pod, id)
	if err != nil {
		return ownedDestination{}, err
	}
	live, currentID, err := d.live(ctx, id)
	if err != nil {
		return ownedDestination{}, err
	}
	if currentID != id {
		return ownedDestination{}, errors.New("the restore destination appeared while checking its control volume")
	}
	owned.pod = live
	owned.exited = groupDestinationExited(live, d.name, d.id)
	return owned, nil
}

// inspectVolume resolves the Pod's control volume before a final live check.
func (d destination) inspectVolume(ctx context.Context, pod *corev1.Pod, id string) (ownedDestination, error) {
	volumeID := id
	if c := containerStatus(pod, d.name); c != nil && volumeID == "" {
		volumeID = snapshotruntime.StripCRIScheme(c.ContainerID)
	}
	uid, err := d.volume(ctx, pod, volumeID)
	if errors.Is(err, fs.ErrNotExist) {
		return ownedDestination{}, fmt.Errorf("%w: %w", errDestinationVolumeMissing, err)
	}
	if err != nil {
		return ownedDestination{}, err
	}
	proof, hasProof, err := d.releaseProof(uid)
	gone := errors.Is(err, fs.ErrNotExist)
	if gone {
		if err := d.host.podVolumes.VerifyPod(uid); err != nil {
			return ownedDestination{}, err
		}
		if !destinationHasStarted(pod, d.name) {
			return ownedDestination{}, fmt.Errorf("waiting for the restore destination's control volume: %w", err)
		}
	} else if err != nil {
		return ownedDestination{}, fmt.Errorf("read restore completion marker: %w", err)
	}
	released := hasProof && proof.Attempt == d.claim
	if released && id != "" && proof.ContainerID != "" && proof.ContainerID != id {
		return ownedDestination{}, fmt.Errorf("%w: the completion marker belongs to container %q", errDestinationChanged, proof.ContainerID)
	}
	return ownedDestination{pod: pod, id: id, volume: uid, volumeGone: gone, released: released}, nil
}

func destinationHasStarted(pod *corev1.Pod, name string) bool {
	c := containerStatus(pod, name)
	return c != nil && (c.State.Running != nil || c.State.Terminated != nil || c.LastTerminationState.Terminated != nil)
}

// prepareRelease reads the proof and runtime state before the worker checks the attempt.
func (d destination) prepareRelease(ctx context.Context) (ownedDestination, error) {
	owned, err := d.inspectVolume(ctx, d.pod, d.id)
	if err == nil && !owned.released {
		err = d.checkReleaseContainer(ctx, owned)
	}
	return owned, err
}

// confirmRelease checks the live destination after preparation and the attempt read.
func (d destination) confirmRelease(ctx context.Context, owned ownedDestination, prepareErr error) (ownedDestination, error) {
	// A confirmed replacement wins even if the original's runtime or
	// volume could not be read.
	live, _, err := d.live(ctx, d.id)
	if err != nil {
		return ownedDestination{}, err
	}
	if prepareErr != nil {
		return ownedDestination{}, prepareErr
	}
	if !owned.released {
		if live.Status.PodIP == "" {
			return ownedDestination{}, errors.New("waiting to confirm the restore Pod's IP")
		}
		if err := targetstatus.CheckPodIP(live, d.ip); err != nil {
			return ownedDestination{}, err
		}
	}
	owned.pod = live
	return owned, nil
}

func (d destination) checkReleaseContainer(ctx context.Context, owned ownedDestination) error {
	if owned.volumeGone || owned.id == "" {
		return errors.New("the restore destination has no control volume or container")
	}
	return d.checkRunningContainer(ctx, owned.id)
}

func (d destination) checkRunningContainer(ctx context.Context, id string) error {
	state, err := d.host.runtime.ContainerState(ctx, id)
	if err != nil {
		return err
	}
	if state == runtimeapi.ContainerState_CONTAINER_EXITED {
		return fmt.Errorf("%w: the original destination container %q exited", errDestinationChanged, id)
	}
	if state != runtimeapi.ContainerState_CONTAINER_RUNNING {
		return fmt.Errorf("the runtime does not report container %q as running", id)
	}
	return nil
}

// publishRelease writes a container-bound marker after prepareRelease and the
// worker's attempt check. It has no session or deadline policy of its own.
// The restore proxy and the startup gate read the copy in the container. The
// copy on the volume is the proof of release, so it is written last.
func (d destination) publishRelease(ctx context.Context, owned ownedDestination, pid int) error {
	marker := podcontract.FormatRestoreComplete(podcontract.RestoreComplete{PID: pid, Attempt: d.claim, ContainerID: owned.id})
	if err := d.writeContainerResult(ctx, owned.id, podcontract.RestoreCompleteFile, marker); err != nil {
		return err
	}
	return d.host.podVolumes.Write(ctx, owned.volume, d.name, podcontract.RestoreCompleteFile, marker)
}

// writeContainerResult writes a restore result in the container's own
// RestoreSentinelDirPath, where its restore proxy and startup gate read it.
func (d destination) writeContainerResult(ctx context.Context, id, name string, data []byte) error {
	hostPID, _, err := d.host.runtime.ResolveContainer(ctx, id)
	if err != nil {
		return fmt.Errorf("resolve restore container %q: %w", id, err)
	}
	if err := d.host.writeRestoreSentinel(hostPID, name, data); err != nil {
		return fmt.Errorf("write %s in restore container %q: %w", name, id, err)
	}
	return nil
}

// writeContainerFailure writes restore-failed in the container. A container
// the runtime no longer runs has no proxy left to read it.
func (d destination) writeContainerFailure(ctx context.Context, id string) error {
	err := d.writeContainerResult(ctx, id, podcontract.RestoreFailedFile, restoreFailedSentinelContents)
	if err != nil && d.host.containerGone(ctx, id) {
		return nil
	}
	return err
}

// containerGone reports whether the runtime no longer runs the container.
func (f destinationFactory) containerGone(ctx context.Context, id string) bool {
	state, err := f.runtime.ContainerState(ctx, id)
	return status.Code(err) == codes.NotFound || err == nil && state == runtimeapi.ContainerState_CONTAINER_EXITED
}

// verifiedPod returns the live Pod only after confirming the pinned container.
func (d destination) verifiedPod(ctx context.Context) (*corev1.Pod, error) {
	pod, _, err := d.live(ctx, d.id)
	return pod, err
}

// WriteRefreshEnvironment writes an unreleased destination's environment
// after the start record. The runtime must still identify the original
// container's Pod, and the live Pod must still match the pin after that lookup.
func (d destination) WriteRefreshEnvironment(ctx context.Context, process *specs.Process) error {
	if d.id == "" {
		return errors.New("the restore destination has no pinned container")
	}
	uid, err := d.runtimePodUID(ctx, d.id)
	if status.Code(err) == codes.NotFound {
		return fmt.Errorf("%w: identify the original destination's Pod: %w", errDestinationChanged, err)
	}
	if err != nil {
		return err
	}
	if err := d.checkRunningContainer(ctx, d.id); err != nil {
		return err
	}
	pod, _, err := d.live(ctx, d.id)
	if err != nil {
		return err
	}
	if groupDestinationExited(pod, d.name, d.id) {
		return fmt.Errorf("%w: the original destination container exited", errDestinationChanged)
	}
	return d.host.podVolumes.WriteRefreshEnvironment(ctx, uid, d.name, process)
}

// MarkFailed writes the marker before PageBroker aborts. Only the controller
// stops the container, once the executor has finished cleaning up.
func (d destination) MarkFailed(ctx context.Context) error {
	pod, err := d.claimedPod(ctx)
	if err != nil {
		return err
	}
	var volumeID string
	running := false
	if c := containerStatus(pod, d.name); c != nil {
		volumeID = snapshotruntime.StripCRIScheme(c.ContainerID)
		running = c.State.Running != nil
	}
	uid, err := d.volume(ctx, pod, volumeID)
	if err != nil {
		return err
	}
	proof, hasProof, err := d.releaseProof(uid)
	if errors.Is(err, fs.ErrNotExist) {
		if checkErr := d.host.podVolumes.VerifyPod(uid); checkErr != nil {
			return checkErr
		}
		if destinationHasStarted(pod, d.name) {
			return nil // The verified Pod's volume has already been removed.
		}
	}
	if err != nil {
		return err
	}
	if hasProof && proof.Attempt == d.claim {
		if d.id != "" && proof.ContainerID != "" && proof.ContainerID != d.id {
			return fmt.Errorf("%w: the completion marker belongs to container %q", errDestinationChanged, proof.ContainerID)
		}
		return errDestinationReleased
	}
	if _, err := d.claimedPod(ctx); err != nil {
		return err
	}
	if err := d.host.podVolumes.Write(ctx, uid, d.name, podcontract.RestoreFailedFile, restoreFailedSentinelContents); err != nil {
		return err
	}
	if !running || volumeID == "" {
		return nil
	}
	return d.writeContainerFailure(ctx, volumeID)
}

// EndUnreleased leaves a released destination running. A known replacement may
// receive only the marker in the original Pod's verified volume.
func (d destination) EndUnreleased(ctx context.Context, cause error) error {
	switch classifyDestinationError(cause) {
	case destinationChanged, destinationGone:
		return d.endChangedDestination(ctx, cause)
	}

	owned, err := d.verify(ctx)
	if classifyDestinationError(err) == destinationChanged {
		return d.endChangedDestination(ctx, err)
	}
	if errors.Is(err, errDestinationVolumeMissing) && d.id != "" {
		return d.finishUnreleasedWithoutVolume(ctx, err)
	}
	if err != nil {
		return err
	}
	if err := d.markUnreleased(ctx, owned); err != nil {
		return err
	}
	if owned.exited {
		return nil
	}

	// The proxy ends a started orphan after seeing the marker. Without
	// the proxy, the current inert container must be stopped explicitly.
	if d.orphan && d.id == "" && restoreStarted(owned.pod) && !d.host.withoutProxy {
		return errors.New("waiting for the restore proxy to exit")
	}
	if owned.id == "" {
		return errors.New("waiting to identify the restore container to stop")
	}
	if _, _, err := d.live(ctx, owned.id); err != nil {
		return err
	}
	return snapshotruntime.StopContainer(ctx, d.host.runtime, owned.id)
}

// finishUnreleasedWithoutVolume settles a failed restore whose original
// container is gone. Its release cannot be checked, and its workload no
// longer runs. A replacement still needs the normal marker check.
func (d destination) finishUnreleasedWithoutVolume(ctx context.Context, volumeErr error) error {
	state, err := d.host.runtime.ContainerState(ctx, d.id)
	switch {
	case status.Code(err) == codes.NotFound, err == nil && state == runtimeapi.ContainerState_CONTAINER_EXITED:
	case err != nil:
		return fmt.Errorf("check the pinned restore container: %w", err)
	default:
		return volumeErr
	}

	// Confirm the claim again after the runtime call. With no current ID we
	// cannot rule out a replacement that still needs the failure marker.
	pod, _, err := d.live(ctx, d.id)
	if classifyDestinationError(err) == destinationChanged {
		return d.endChangedDestination(ctx, err)
	}
	if err != nil {
		return err
	}
	if current := containerStatus(pod, d.name); current == nil || snapshotruntime.StripCRIScheme(current.ContainerID) != d.id {
		return volumeErr
	}
	return nil
}

// endChangedDestination keeps the container replacement error even if
// the marker proves the original container was released.
func (d destination) endChangedDestination(ctx context.Context, cause error) error {
	err := d.MarkFailed(ctx)
	if err == nil || errors.Is(err, errDestinationReleased) && errors.Is(cause, targetstatus.ErrContainerChanged) {
		return cause
	}
	return err
}

func (d destination) markUnreleased(ctx context.Context, owned ownedDestination) error {
	if owned.released {
		return errDestinationReleased
	}
	if owned.volumeGone {
		if owned.exited {
			return nil
		}
		return errors.New("waiting to establish whether the running destination was released")
	}
	if err := d.host.podVolumes.Write(ctx, owned.volume, d.name, podcontract.RestoreFailedFile, restoreFailedSentinelContents); err != nil {
		return err
	}
	if owned.exited || owned.id == "" {
		return nil
	}
	return d.writeContainerFailure(ctx, owned.id)
}

// EndReleased stops a released destination only after its own failed action
// has been recorded. It writes no marker that could affect a replacement.
func (d destination) EndReleased(ctx context.Context) error {
	var owned ownedDestination
	var err error
	if d.id != "" {
		// The recorded cleanup intent proves release for this pin.
		var pod *corev1.Pod
		pod, err = d.verifiedPod(ctx)
		if err == nil {
			owned = ownedDestination{pod: pod, id: d.id, exited: groupDestinationExited(pod, d.name, d.id)}
		}
	} else {
		owned, err = d.releasedWithoutPin(ctx)
	}
	if err != nil {
		return err
	}
	if !hasPostRestoreCleanup(owned.pod) {
		return errors.New("the restore Pod has no recorded post-restore cleanup")
	}
	if owned.exited {
		return nil
	}
	if owned.id == "" {
		return errors.New("waiting to identify the released container to stop")
	}
	state, err := d.host.runtime.ContainerState(ctx, owned.id)
	if status.Code(err) == codes.NotFound || err == nil && state == runtimeapi.ContainerState_CONTAINER_EXITED {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the released container's runtime state: %w", err)
	}

	// The CRI read can block. Recheck the claim, exact container and durable
	// cleanup intent before sending the stop on its detached context.
	live, _, err := d.live(ctx, owned.id)
	if err != nil {
		return err
	}
	if !hasPostRestoreCleanup(live) {
		return errors.New("the restore Pod has no recorded post-restore cleanup")
	}
	if groupDestinationExited(live, d.name, owned.id) {
		return nil
	}
	return snapshotruntime.StopContainer(ctx, d.host.runtime, owned.id)
}

// releasedWithoutPin recovers the original ID from a completion file after
// a live lookup confirmed the attempt is gone. The Pod's saved cleanup
// intent and an independent observation must agree before the caller stops it.
func (d destination) releasedWithoutPin(ctx context.Context) (ownedDestination, error) {
	pod, err := d.claimedPod(ctx)
	if err != nil {
		return ownedDestination{}, err
	}
	if !hasPostRestoreCleanup(pod) || !d.mapped {
		return ownedDestination{}, errors.New("waiting to identify the released destination")
	}
	if groupDestinationTerminated(pod, d.name) {
		return ownedDestination{pod: pod, exited: true}, nil
	}
	var volumeID string
	if c := containerStatus(pod, d.name); c != nil {
		volumeID = snapshotruntime.StripCRIScheme(c.ContainerID)
		if volumeID == "" && c.LastTerminationState.Terminated != nil {
			volumeID = snapshotruntime.StripCRIScheme(c.LastTerminationState.Terminated.ContainerID)
		}
	}
	if volumeID == "" {
		volumeID = d.host.nriContainerID(pod.UID, d.name)
	}
	uid, err := d.volume(ctx, pod, volumeID)
	if err != nil {
		return ownedDestination{}, err
	}
	proof, hasProof, err := d.releaseProof(uid)
	if err != nil {
		return ownedDestination{}, fmt.Errorf("read released container proof: %w", err)
	}
	if !hasProof {
		return ownedDestination{}, errors.New("waiting for the released container's completion marker")
	}
	if proof.Attempt != d.claim || proof.ContainerID == "" {
		return ownedDestination{}, errors.New("the completion marker does not identify the released container")
	}
	live, err := d.claimedPod(ctx)
	if err != nil {
		return ownedDestination{}, err
	}
	if !d.observesContainer(live, proof.ContainerID) {
		state, err := d.host.runtime.ContainerState(ctx, proof.ContainerID)
		if status.Code(err) == codes.NotFound || err == nil && state == runtimeapi.ContainerState_CONTAINER_EXITED {
			return ownedDestination{pod: live, exited: true, released: true}, nil
		}
		if err != nil {
			return ownedDestination{}, fmt.Errorf("read the released container's runtime state: %w", err)
		}
		return ownedDestination{}, errors.New("waiting to confirm the released container ID")
	}
	return ownedDestination{pod: live, id: proof.ContainerID, released: true}, nil
}

func (d destination) observesContainer(pod *corev1.Pod, expected string) bool {
	if d.host.nriContainerID(pod.UID, d.name) == expected {
		return true
	}
	c := containerStatus(pod, d.name)
	if c == nil {
		return false
	}
	if snapshotruntime.StripCRIScheme(c.ContainerID) == expected {
		return true
	}
	last := c.LastTerminationState.Terminated
	return last != nil && snapshotruntime.StripCRIScheme(last.ContainerID) == expected
}

func (d destination) httpAddress(live *corev1.Pod) (string, error) {
	if live.Status.PodIP != "" {
		if err := targetstatus.CheckPodIP(live, d.ip); err != nil {
			return "", err
		}
	}
	c := containerStatus(live, d.name)
	if c == nil || c.ContainerID == "" || c.State.Running == nil {
		return "", fmt.Errorf("waiting to confirm the pinned container %q is running", d.name)
	}
	return lifecyclehooks.HTTPTarget(live)
}

// Check verifies the pinned container against NRI as well as Pod status on
// every attempt to publish a condition.
func (d destination) Check(pod *corev1.Pod) error {
	_, err := d.host.checkRestoreIdentity(pod, d.pod.UID, d.pod.Spec.NodeName, d.name, d.id,
		restoreContainerIDFromStatus(pod, d.name))
	return err
}

// readClaimedGroupPod verifies that the same Pod on this node still
// carries the claim that authorizes its group restore.
func (w destinationFactory) readClaimedGroupPod(ctx context.Context, pod *corev1.Pod, claim ktypes.UID) (*corev1.Pod, bool, error) {
	live := &corev1.Pod{}
	err := w.pods.Get(ctx, client.ObjectKeyFromObject(pod), live)
	if apierrors.IsNotFound(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if live.UID != pod.UID || live.Spec.NodeName != w.nodeName ||
		live.Annotations[podcontract.RestoreGroupUIDAnnotation] != string(claim) {
		return nil, false, nil
	}
	return live, true, nil
}

// checkRestoreIdentity compares the Pod with its expected identity and the
// caller's kubelet observation. NRI can detect a replacement before kubelet
// reports it, or supply an ID when kubelet hasn't reported one yet.
func (w destinationFactory) checkRestoreIdentity(pod *corev1.Pod, uid ktypes.UID, node, destination, expected, observed string) (string, error) {
	if pod.UID != uid {
		return "", fmt.Errorf("%w: the restore Pod is %s, expected %s", targetstatus.ErrReplaced, pod.UID, uid)
	}
	if pod.Spec.NodeName != node {
		return "", fmt.Errorf("%w: the restore Pod is on node %q, expected %q", targetstatus.ErrReplaced, pod.Spec.NodeName, node)
	}
	return w.checkRestoreContainerObservation(uid, destination, expected, observed)
}

func (w destinationFactory) nriContainerID(uid ktypes.UID, name string) string {
	id, _ := w.startedRestoreContainers.Load(restoreContainerKey(uid, name))
	if id == nil {
		return ""
	}
	return id.(string)
}

// checkRestoreContainerObservation compares independent kubelet and NRI
// observations. An empty kubelet observation still allows NRI to prove a
// replacement when the API cannot be reached.
func (w destinationFactory) checkRestoreContainerObservation(uid ktypes.UID, destination, expected, observed string) (string, error) {
	if id := w.nriContainerID(uid, destination); id != "" {
		if expected != "" && id != expected {
			return "", fmt.Errorf("%w: NRI saw container %q with ID %s, expected %s",
				targetstatus.ErrContainerChanged, destination, id, expected)
		}
		if observed == "" {
			return id, nil
		}
	}
	if observed != "" && snapshotruntime.StripCRIScheme(observed) != expected {
		return "", fmt.Errorf("%w: container %q is %s, expected %s", targetstatus.ErrContainerChanged, destination, observed, expected)
	}
	return snapshotruntime.StripCRIScheme(observed), nil
}

type destinationErrorKind uint8

const (
	destinationOK destinationErrorKind = iota
	destinationGone
	destinationChanged
	destinationIPChanged
	destinationReleased
	destinationUnknown
)

// classifyDestinationError distinguishes a confirmed change from an observation
// that failed. A missing artifact or control-volume read is not a missing Pod.
func classifyDestinationError(err error) destinationErrorKind {
	switch {
	case err == nil:
		return destinationOK
	case errors.Is(err, errDestinationReleased):
		return destinationReleased
	case errors.Is(err, targetstatus.ErrPodIPChanged):
		return destinationIPChanged
	case errors.Is(err, targetstatus.ErrReplaced), errors.Is(err, targetstatus.ErrPodDeleting):
		return destinationGone
	case errors.Is(err, errDestinationChanged), errors.Is(err, targetstatus.ErrClaimChanged),
		errors.Is(err, targetstatus.ErrContainerChanged), errors.Is(err, executor.ErrPinnedContainerChanged):
		return destinationChanged
	default:
		return destinationUnknown
	}
}

var errGroupPinChanged = errors.New("the Pod differs from its restore pin")

// matchPin compares pod with m's pin, whose destination container is pinned.
// It returns the destination container's ID when they match, a
// restorePendingError for an IP or a container ID that pod does not have yet,
// and PodIPChanged for a Pod, an IP or a container that differs.
func (w destinationFactory) matchPin(pod *corev1.Pod, m *restoreMember, pinned string) (string, error) {
	pin, destination := m.pin, m.mapping.Destination
	if pinned == "" {
		return "", fmt.Errorf("%w: PodGroupRestore %s pins no container %q", errGroupPinChanged, m.restore.Name, destination)
	}
	current, err := w.checkRestoreIdentity(pod, pin.Pod.UID, pin.NodeName, destination, pinned,
		restoreContainerIDFromStatus(pod, destination))
	if err != nil {
		return "", fmt.Errorf("%w: %w", errGroupPinChanged, err)
	}
	if pod.Status.PodIP == "" {
		return "", newRestorePendingError(podcontract.RestoreReasonGroupPending, "Waiting for the Pod's IP")
	}
	if err := targetstatus.CheckPodIP(pod, pin.TargetPodIP); err != nil {
		return "", fmt.Errorf("%w: %w", errGroupPinChanged, err)
	}
	if current == "" {
		return "", newRestorePendingError(podcontract.RestoreReasonGroupPending, fmt.Sprintf("Waiting for container %s to run", destination))
	}
	return current, nil
}
