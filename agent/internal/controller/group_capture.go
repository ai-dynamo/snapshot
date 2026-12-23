// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"encoding/json"
	"net/http"
	"sync"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/lifecyclehooks"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"

	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/go-logr/logr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// memberCapture owns one group member's checkpoint and recovery.
type memberCapture struct {
	config              *types.AgentConfig
	client              client.Client
	startClient         client.Client
	clientset           kubernetes.Interface
	contentIndexer      cache.Indexer
	checkpointGates     *sync.Map
	hookExec            lifecyclehooks.Execer
	hookHTTP            *http.Client
	captureStatus       contentStatus
	readiness           checkpointReadiness
	staging             stagingGuard
	storage             *storeAccess
	podGroups           *podGroups
	now                 func() time.Time
	runtime             snapshotruntime.Runtime
	checkpoint          func(context.Context, CheckpointParams) (executor.CheckpointResult, error)
	captureQueue        workqueue.TypedRateLimitingInterface[string]
	capturingContainers *sync.Map
	startedCaptures     *sync.Map
	deletedMu           sync.Mutex
	deleted             map[string]map[ktypes.UID]*snapshotv1alpha1.PodSnapshotContent
	outcomes            sync.Map
}

func (w *NodeController) newMemberCapture() *memberCapture {
	return &memberCapture{
		config: w.config, client: w.client, clientset: w.clientset, contentIndexer: w.contentIndexer,
		startClient:     client.WithFieldValidation(w.client, client.FieldValidation(metav1.FieldValidationStrict)),
		checkpointGates: &w.checkpointGates, hookExec: w.hookExec, hookHTTP: w.hookHTTP,
		captureStatus: w.captureStatus, readiness: w.readiness, staging: w.staging, storage: &w.storage, podGroups: w.podGroups, now: w.nowFn,
		runtime: w.runtime, checkpoint: w.checkpointMemberFn, captureQueue: w.captureQueue,
		capturingContainers: &w.capturingContainers, startedCaptures: &w.startedCaptures,
		deleted: make(map[string]map[ktypes.UID]*snapshotv1alpha1.PodSnapshotContent),
	}
}

type captureMember struct {
	// group names the PodGroupSnapshot, and attempt is its UID, which names
	// the session.
	group   client.ObjectKey
	attempt ktypes.UID
	// id is the member's ID.
	id string
	// pinnedAndBound means the group pins the child snapshot and the child is bound to this content.
	pinnedAndBound bool
	// deadline is the PodGroupSnapshot's creation plus spec.deadlineSeconds.
	deadline time.Time
}

// invalidMemberError reports a PodSnapshotContent with invalid group membership.
type invalidMemberError struct{ message string }

func (e *invalidMemberError) Error() string { return e.message }

func invalidMember(format string, args ...any) error {
	return &invalidMemberError{message: fmt.Sprintf(format, args...)}
}

// captureMemberRetryInterval paces registration checks while the group
// controller records the child's identity.
const captureMemberRetryInterval = time.Second

// captureMemberOf resolves content's immutable membership and reports absence for
// standalone content. A member waits for its status pin and child binding,
// bounded by the member's deadline.
func (w *memberCapture) captureMemberOf(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) (*captureMember, bool, error) {
	ref := content.Spec.PodGroup
	if ref == nil {
		return nil, false, nil
	}
	if w.podGroups == nil {
		return nil, false, invalidMember("content %s names a pod group, but pod groups are off", content.Name)
	}
	snapshot := content.Spec.PodSnapshotRef
	if snapshot.UID == "" {
		return nil, false, invalidMember("group member content %s has no PodSnapshot UID", content.Name)
	}
	groupContent := &snapshotv1alpha1.PodGroupSnapshotContent{}
	contentKey := client.ObjectKey{Name: ref.Name}
	if err := w.client.Get(ctx, contentKey, groupContent); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, invalidMember("PodGroupSnapshotContent %s is gone", ref.Name)
		}
		return nil, false, fmt.Errorf("read PodGroupSnapshotContent %s: %w", ref.Name, err)
	}
	if groupContent.UID != ref.UID {
		return nil, false, invalidMember("PodGroupSnapshotContent %s has UID %s, not %s", ref.Name, groupContent.UID, ref.UID)
	}
	if !slices.ContainsFunc(groupContent.Spec.Members, func(m snapshotv1alpha1.PodGroupSnapshotContentMember) bool {
		return m.ID == ref.MemberID
	}) {
		return nil, false, invalidMember("PodGroupSnapshotContent %s has no member %q", ref.Name, ref.MemberID)
	}

	child := &snapshotv1alpha1.PodSnapshot{}
	childKey := client.ObjectKey{Namespace: snapshot.Namespace, Name: snapshot.Name}
	if err := w.client.Get(ctx, childKey, child); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, invalidMember("PodSnapshot %s is gone", childKey)
		}
		return nil, false, fmt.Errorf("read PodSnapshot %s: %w", childKey, err)
	}
	if child.UID != snapshot.UID {
		return nil, false, invalidMember("PodSnapshot %s has UID %s, not %s", childKey, child.UID, snapshot.UID)
	}
	owner := metav1.GetControllerOf(child)
	if owner == nil || owner.APIVersion != snapshotv1alpha1.GroupVersion.String() || owner.Kind != snapshotv1alpha1.KindPodGroupSnapshot {
		return nil, false, invalidMember("PodSnapshot %s has no PodGroupSnapshot controller", childKey)
	}
	key := client.ObjectKey{Namespace: snapshot.Namespace, Name: owner.Name}
	podGroup := &snapshotv1alpha1.PodGroupSnapshot{}
	if err := w.client.Get(ctx, key, podGroup); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, invalidMember("PodGroupSnapshot %s of content %s is gone", key, content.Name)
		}
		return nil, false, fmt.Errorf("read PodGroupSnapshot %s: %w", key, err)
	}
	if podGroup.UID != owner.UID {
		return nil, false, invalidMember("PodGroupSnapshot %s has UID %s, not %s", key, podGroup.UID, owner.UID)
	}
	if bound := podGroup.Status.BoundGroupContentRef; bound == nil || bound.Name != ref.Name || bound.UID != ref.UID {
		return nil, false, invalidMember("PodGroupSnapshot %s is not bound to PodGroupSnapshotContent %s (UID %s)", key, ref.Name, ref.UID)
	}
	rank := slices.IndexFunc(podGroup.Spec.Members, func(m snapshotv1alpha1.PodGroupSnapshotMember) bool {
		return m.ID == ref.MemberID
	})
	if rank < 0 {
		return nil, false, invalidMember("PodGroupSnapshot %s has no member %q", key, ref.MemberID)
	}
	member := &captureMember{
		group: key, attempt: podGroup.UID, id: ref.MemberID,
		deadline: podGroup.CreationTimestamp.Add(time.Duration(podGroup.Spec.DeadlineSeconds) * time.Second),
	}
	i := slices.IndexFunc(podGroup.Status.Members, func(m snapshotv1alpha1.PodGroupSnapshotMemberStatus) bool {
		return m.ID == ref.MemberID
	})
	if i < 0 || podGroup.Status.Members[i].PodSnapshot == nil {
		return member, true, nil
	}
	pin := podGroup.Status.Members[i].PodSnapshot
	if pin.Name != snapshot.Name || pin.UID != snapshot.UID {
		return nil, false, invalidMember("member %q of PodGroupSnapshot %s pins PodSnapshot %s (uid %s), not %s (uid %s)",
			ref.MemberID, key, pin.Name, pin.UID, snapshot.Name, snapshot.UID)
	}
	if !snapshotv1alpha1.PodGroupMemberSourceMatches(
		*podGroup.Spec.Members[rank].Source.PodRef, podGroup.Status.Members[i].SourcePod, content.Spec.Source.PodRef,
	) {
		return nil, false, invalidMember("member %q of PodGroupSnapshot %s does not match the recorded source Pod", ref.MemberID, key)
	}
	// The operator can still reject and delete content before binding the child.
	member.pinnedAndBound = ptr.Deref(child.Status.BoundPodSnapshotContentName, "") == content.Name
	return member, true, nil
}

// captureSessionNode reads the rank-0 placement from the original group.
type captureSessionNode struct {
	reader client.Reader
	key    client.ObjectKey
	uid    ktypes.UID
}

func (r captureSessionNode) Node(ctx context.Context) (string, error) {
	podGroup := &snapshotv1alpha1.PodGroupSnapshot{}
	if err := r.reader.Get(ctx, r.key, podGroup); err != nil {
		if apierrors.IsNotFound(err) {
			return "", fmt.Errorf("PodGroupSnapshot %s: %w", r.key, group.ErrNoAttempt)
		}
		return "", err
	}
	if podGroup.UID != r.uid {
		return "", fmt.Errorf("PodGroupSnapshot %s was replaced: %w", r.key, group.ErrNoAttempt)
	}
	return captureRankZeroNode(podGroup), nil
}

func captureRankZeroNode(podGroup *snapshotv1alpha1.PodGroupSnapshot) string {
	if len(podGroup.Spec.Members) == 0 {
		return ""
	}
	rankZero := podGroup.Spec.Members[0].ID
	for _, status := range podGroup.Status.Members {
		if status.ID == rankZero && status.SourcePod != nil {
			return status.SourcePod.NodeName
		}
	}
	return ""
}

// captureOutcome is the end of a member's capture that this agent ran.
type captureOutcome struct {
	uid ktypes.UID
	// ready is set for a capture that committed its artifact.
	ready         bool
	artifactPath  string
	containerName string
	artifact      *pagebroker.PublishedArtifact
	// The failed capture's source and the reason recorded on its content.
	pod           *corev1.Pod
	sourceStopped bool
	reason        string
	cause         error
	cleanup       *captureSource
	// startFailed means the callback returned before the source changed.
	startFailed bool
}

// settleCaptureOutcome writes outcome on content, and keeps it until the
// content is final, so a write that does not land is sent again rather than
// the member checkpointed again.
func (w *memberCapture) settleCaptureOutcome(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, outcome *captureOutcome) error {
	w.rememberCaptureOutcome(content.Name, outcome)
	if source := outcome.cleanup; source != nil {
		stopped, err := w.endRecordedSource(ctx, content, source)
		if err != nil {
			return fmt.Errorf("end the failed checkpoint's source: %w", err)
		}
		outcome.pod = source.pod
		outcome.sourceStopped = stopped
		outcome.cleanup = nil
	}

	var err error
	if outcome.ready {
		err = w.markCheckpointReady(ctx, content, outcome.artifactPath, outcome.containerName, outcome.artifact)
	} else {
		err = w.captureStatus.markCheckpointFailed(ctx, content, outcome.reason, outcome.cause)
	}
	if err == nil || apierrors.IsNotFound(err) {
		if err == nil && outcome.pod != nil {
			logger := logr.FromContextOrDiscard(ctx)
			if outcome.sourceStopped {
				emitRecoveryEvent(ctx, w.clientset, logger, outcome.pod, reasonSourcePodTerminated,
					"Terminated the recorded source container after the checkpoint failed")
			}
			emitPodEvent(ctx, w.clientset, logger, outcome.pod, snapshotEventComponent, corev1.EventTypeWarning,
				outcome.reason, fmt.Sprintf("Checkpoint failed: %v", outcome.cause))
		}
		w.forgetCaptureOutcome(content.Name)
		if err == nil {
			return w.removeSourceFinalizer(ctx, content)
		}
		return nil
	}
	return err
}

// markCheckpointReady retries publication only on the member's original content.
func (w *memberCapture) markCheckpointReady(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, artifactPath, containerName string, artifact *pagebroker.PublishedArtifact) error {
	source := w.captureStatus.checkpointSource(ctx, content, artifactPath, artifact)
	current := content

	// A conflict permits another write only on the original content.
	return retry.OnError(wait.Backoff{Steps: readyStatusConflictLimit}, apierrors.IsConflict, func() error {
		err := w.captureStatus.setSnapshotContentSucceeded(ctx, current, source, containerName, artifact)
		if !apierrors.IsConflict(err) {
			return err
		}
		live := &snapshotv1alpha1.PodSnapshotContent{}
		if readErr := w.client.Get(ctx, client.ObjectKeyFromObject(content), live); readErr != nil {
			return readErr
		}
		if live.UID != content.UID {
			return apierrors.NewNotFound(podSnapshotContentGVR.GroupResource(), content.Name)
		}
		if isContentTerminal(live) {
			return nil
		}
		current = live
		return err
	})
}

func (w *memberCapture) recoverCommittedArtifact(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, contentUID, containerName, artifactPath string) (bool, error) {
	if content.Spec.Storage != nil {
		return false, nil
	}
	if present, err := artifactPresent(artifactPath, contentUID, containerName); !present || err != nil {
		return false, err
	}
	return true, w.markCheckpointReady(ctx, content, artifactPath, "", nil)
}

// pendingCaptureOutcome returns the outcome this agent holds for content, or
// nil.
func (w *memberCapture) pendingCaptureOutcome(content *snapshotv1alpha1.PodSnapshotContent) *captureOutcome {
	outcome, found := w.captureOutcome(content.Name)
	if !found || outcome.uid != content.UID {
		return nil
	}
	return outcome
}

func (w *memberCapture) captureOutcome(name string) (*captureOutcome, bool) {
	held, found := w.outcomes.Load(name)
	if !found {
		return nil, false
	}
	return held.(*captureOutcome), true
}

func (w *memberCapture) rememberCaptureOutcome(name string, outcome *captureOutcome) {
	w.outcomes.Store(name, outcome)
}

func (w *memberCapture) forgetCaptureOutcome(name string) {
	w.outcomes.Delete(name)
}

// hasWork includes retired member work that may outlive its original content.
func (w *memberCapture) hasWork(name string, content *snapshotv1alpha1.PodSnapshotContent) bool {
	if content != nil && content.Spec.PodGroup != nil {
		return true
	}
	_, outcome := w.captureOutcome(name)
	w.deletedMu.Lock()
	deleted := len(w.deleted[name]) > 0
	w.deletedMu.Unlock()
	return outcome || deleted
}

// failInterruptedCapture ends only the container recorded before the member
// started. That container may still be suspended. It never runs a second dump.
func (w *memberCapture) failInterruptedCapture(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod) error {
	source, found, err := w.recordedSource(content, pod)
	if err != nil {
		return err
	}
	outcome := &captureOutcome{
		uid: content.UID, pod: pod, reason: reasonCheckpointInterrupted,
		cause: errors.New("the member already recorded Started; a member that started is never checkpointed again"),
	}
	if found {
		outcome.cleanup = source
	}
	return w.settleCaptureOutcome(ctx, content, outcome)
}

func (w *memberCapture) recordedSource(content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod) (*captureSource, bool, error) {
	id := content.Status.StartedContainerID
	if id == "" {
		return nil, false, nil
	}
	name, err := singleTargetContainer(content.Spec.Source.PodRef.Containers)
	if err != nil {
		return nil, false, err
	}
	return &captureSource{client: w.client, runtime: w.runtime, pod: pod, node: w.config.NodeName, name: name, id: id}, true, nil
}

type memberCaptureTarget struct {
	store                captureStore
	pod                  *corev1.Pod
	artifact             captureArtifact
	container            captureContainer
	cuInterposeRequested bool
}

// runGroupCheckpoint checkpoints a pod group member: it joins the attempt and
// runs the dump as the member's part in the group's capture. The attempt
// commits at the admitted barrier, and the member records that it started,
// the Started condition on its content, before its first irreversible step.
// The attempt's deadline alone bounds the member, not checkpoint.timeoutSeconds,
// so a member that runs out of time fails as the group does.
//
// The session is single-use, and a member that fails fails the attempt for
// every member. On success the member leaves off the queue worker.
//
// A failed member reports its own reason, or the attempt's when it failed
// because the attempt ended. A member that never started is left as Snapshot
// found it, without the capture-eligible label. For a member that started,
// the agent stops the source unless the completed dump already ended it.
// A panic after the member joined fails it in the same way.
func (w *memberCapture) runGroupCheckpoint(
	ctx context.Context,
	content *snapshotv1alpha1.PodSnapshotContent,
	member *captureMember,
	target memberCaptureTarget,
) error {
	pod := target.pod
	params := CheckpointParams{
		Pod: pod, ContainerName: target.artifact.container, ContainerID: target.container.id,
		ContainerPID: target.container.pid, ContentUID: target.artifact.uid, HostPath: target.artifact.path,
		CuInterposeRequested: target.cuInterposeRequested,
	}
	if action := postRestoreAction(content, target.artifact.container); action != nil && action.File != nil {
		params.PostRestoreFile = action.File.Path
	}
	logger := logr.FromContextOrDiscard(ctx).WithValues("attempt", member.attempt, "member", member.id)
	ctx = logr.NewContext(ctx, logger)
	captureCtx, cancel := context.WithDeadline(ctx, member.deadline)
	defer cancel()

	session, err := w.podGroups.joiner.Join(captureCtx, string(member.attempt), member.id, captureSessionNode{reader: w.client, key: member.group, uid: member.attempt})
	if err != nil {
		reason, _ := joinFailureReason(err, member.deadline, w.now())
		w.leaveSourceAsFound(ctx, pod)
		return w.failGroupCheckpoint(ctx, logger, content, pod, reason, fmt.Errorf("join the pod group's attempt: %w", err))
	}
	logger.Info("Joined the pod group's attempt", "rank", session.Rank())

	left := false
	defer failMemberOnPanic(ctx, session, &left)
	budget := w.config.Checkpoint.ResolveRetryLimit(content.Spec.CheckpointRetryLimit)
	start := memberCaptureStart{worker: w, content: content, containerID: target.container.runtimeID}
	params.StartedAt = time.Now()
	params.StoreID = target.store.id
	params.Storage = target.store.backend
	params.Origin = target.store.origin
	// The executor checks capacity before admission if the capture needs staging.
	params.CheckStagingCapacity = func() error { return w.staging.checkStagingCapacity(captureCtx, target.container.pid) }
	params.DumpRetriesRemaining = budget
	params.DumpWorthRepeating = w.staging.dumpWorthRepeating(ctx, params.ContainerPID)
	params.OnDumpRepeat = func(repeat int, dumpErr error) {
		failure, _ := w.staging.refineFullStaging(ctx, classifyCaptureFailure(dumpErr), dumpErr, params.ContainerPID)
		reportAttemptFailed(ctx, w.clientset, logger, pod, failure.reason, repeat, budget, dumpErr)
	}
	params.Group = session
	params.RecordStarted = start.record
	result, err := w.checkpoint(captureCtx, params)
	if err == nil {
		left = true
		leaveAttempt(ctx, logger, session)
		return w.settleCaptureOutcome(ctx, content, &captureOutcome{
			uid: content.UID, ready: true, artifactPath: params.HostPath, containerName: params.ContainerName, artifact: result.Artifact,
		})
	}
	if errors.Is(err, errContentSettled) {
		w.leaveSourceAsFound(ctx, pod)
		return nil
	}
	if errors.Is(err, errCaptureAlreadyStarted) {
		return w.recoverStartedMember(ctx, content)
	}
	failure, err := w.staging.refineFullStaging(ctx, classifyCaptureFailure(err), err, params.ContainerPID)
	reason := failure.reason
	if ended := attemptEndReason(err, member.deadline, w.now()); ended != "" {
		reason = ended
	}
	if start.failed {
		w.rememberCaptureOutcome(content.Name, &captureOutcome{
			uid: content.UID, pod: pod, reason: reason,
			cause: fmt.Errorf("the checkpoint never changed the source: %w", err), startFailed: true,
		})
		return err
	}
	return w.endFailedMember(ctx, logger, content, pod, session, reason, err, result.SourceEnded)
}

// endFailedMember ends a member whose capture failed after it joined its
// attempt. It fails the attempt, which closes the session. It terminates the
// container recorded when the member started unless the completed dump
// already ended it. It leaves any other source as found, then records the
// failure on the content.
func (w *memberCapture) endFailedMember(
	ctx context.Context, logger logr.Logger, content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod,
	session *group.Member, reason string, cause error, sourceEnded bool,
) error {
	session.FailAttempt(ctx, logger)
	if !contentStarted(content) {
		w.leaveSourceAsFound(ctx, pod)
	} else if !sourceEnded {
		source, found, err := w.recordedSource(content, pod)
		if err != nil {
			return err
		}
		if found {
			outcome := &captureOutcome{uid: content.UID, reason: reason, cause: cause, cleanup: source}
			return w.settleCaptureOutcome(ctx, content, outcome)
		}
	}
	return w.failGroupCheckpoint(ctx, logger, content, pod, reason, cause)
}

type endingSourceClaim ktypes.UID

// endRecordedSource keeps the source reserved across stop retries. A separate
// work order must wait even if the failed content has left the cache.
func (w *memberCapture) endRecordedSource(
	ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, source *captureSource,
) (bool, error) {
	key := captureContainerKey(source.pod.UID, source.name)
	// Transfer the running capture's claim to cleanup. Its defer can now
	// release only a claim that cleanup has not taken over.
	claim := endingSourceClaim(content.UID)
	holder, held := w.capturingContainers.LoadOrStore(key, claim)
	if held && holder != claim && !w.capturingContainers.CompareAndSwap(key, content.Name, claim) {
		return false, fmt.Errorf("work order %s is using the source container", holder)
	}
	stopped, err := source.End(ctx)
	if err != nil && !errors.Is(err, errSourceStatusUnknown) {
		return false, err
	}

	// A successful exact-ID stop settles the container. A skipped stop
	// needs runtime evidence, including when kubelet has no status for the ID.
	if !stopped {
		if err := w.confirmRecordedSourceExited(ctx, source.id); err != nil {
			return false, err
		}
	}
	w.releaseSourceClaim(ctx, key, claim, content.UID, source.pod)
	return stopped, nil
}

// confirmRecordedSourceExited checks the exact runtime ID when no stop was sent.
func (w *memberCapture) confirmRecordedSourceExited(ctx context.Context, id string) error {
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), sourceCleanupReadTimeout)
	defer cancel()
	state, err := w.runtime.ContainerState(check, id)
	switch {
	case status.Code(err) == codes.NotFound, err == nil && state == runtimeapi.ContainerState_CONTAINER_EXITED:
		return nil
	case err != nil:
		return fmt.Errorf("check recorded source container %q: %w", id, err)
	default:
		return fmt.Errorf("waiting for recorded source container %q to exit", id)
	}
}

// failBeforeJoin fails content before its capture starts. A pod group member
// that fails here never joins its attempt: its source is left as Snapshot
// found it. Once the group's status records the failure, the coordinator ends
// the attempt with its group reason, or Refused for a member-specific reason.
func (w *memberCapture) failBeforeJoin(
	ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod, reason string, cause error,
) error {
	w.leaveSourceAsFound(ctx, pod)
	return w.captureStatus.setSnapshotContentFailed(ctx, content, reason, cause)
}

// enqueueDeleted retires a member's source claim and label on the capture queue instead of
// blocking its informer. The tombstone carries the original source identity.
func (w *memberCapture) enqueueDeleted(content *snapshotv1alpha1.PodSnapshotContent) {
	w.deletedMu.Lock()
	if w.deleted[content.Name] == nil {
		w.deleted[content.Name] = make(map[ktypes.UID]*snapshotv1alpha1.PodSnapshotContent)
	}
	w.deleted[content.Name][content.UID] = content
	w.deletedMu.Unlock()
	w.captureQueue.Add(content.Name)
}

// reconcileRetiredCapture drops state for work orders that left the cache.
// Current is nil when the cache has no work order with this name.
func (w *memberCapture) reconcileRetiredCapture(ctx context.Context, name string, current *snapshotv1alpha1.PodSnapshotContent) error {
	// Informer events can arrive while this pass is checking the API.
	w.deletedMu.Lock()
	removed := maps.Clone(w.deleted[name])
	w.deletedMu.Unlock()

	var errs []error
	for uid, content := range removed {
		var released bool
		if current == nil || current.UID != uid {
			var err error
			released, err = w.retireSourceClaim(ctx, content)
			if err != nil {
				errs = append(errs, err)
				continue
			}

			// Only an unstarted member can have an unused source label.
			if !released && !contentStarted(content) && content.Spec.Source.NodeName == w.config.NodeName {
				cleanup, cancel := context.WithTimeout(ctx, sourceCleanupReadTimeout)
				err := w.releaseRetiredSourceLabel(cleanup, content)
				cancel()
				if err != nil {
					errs = append(errs, err)
					continue
				}
			}
		}

		// Leave any newer event in the queue's pending records.
		w.deletedMu.Lock()
		if w.deleted[name][uid] == content {
			delete(w.deleted[name], uid)
			if len(w.deleted[name]) == 0 {
				delete(w.deleted, name)
			}
		}
		w.deletedMu.Unlock()
		if released {
			wakeSourceCaptures(ctx, w.contentIndexer, w.captureQueue, uid, pinnedMemberSourcePod(content))
		}
	}
	if outcome, found := w.captureOutcome(name); found && (current == nil || outcome.uid != current.UID || isContentTerminal(current)) {
		w.forgetCaptureOutcome(name)
	}
	if current == nil || isContentTerminal(current) {
		w.startedCaptures.Delete(name)
	}
	return errors.Join(errs...)
}

// retireSourceClaim releases an absent work order's claim, if it still has one.
func (w *memberCapture) retireSourceClaim(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) (bool, error) {
	// Only work orders with one target container can own a claim.
	source := content.Spec.Source.PodRef
	name, err := singleTargetContainer(source.Containers)
	if err != nil {
		return false, nil
	}
	key := captureContainerKey(source.UID, name)
	claim := endingSourceClaim(content.UID)
	if holder, held := w.capturingContainers.Load(key); !held || holder != claim {
		return false, nil
	}

	// The node label can remove a live order from the informer. Only a live
	// read distinguishes that case from deletion. Retry through the queue
	// while the same UID is outside the informer, because it has no watch.
	read, cancel := context.WithTimeout(ctx, sourceCleanupReadTimeout)
	defer cancel()
	live := &snapshotv1alpha1.PodSnapshotContent{}
	err = w.client.Get(read, client.ObjectKeyFromObject(content), live)
	switch {
	case apierrors.IsNotFound(err), err == nil && live.UID != content.UID:
		return w.capturingContainers.CompareAndDelete(key, claim), nil
	case err != nil:
		return false, fmt.Errorf("confirm retirement of work order %s: %w", content.Name, err)
	default:
		return false, fmt.Errorf("work order %s still holds its source cleanup claim outside the node informer", content.Name)
	}
}

// sourceCleanupRequired reports that the work order still protects a started source.
func sourceCleanupRequired(content *snapshotv1alpha1.PodSnapshotContent) bool {
	return content.Spec.PodGroup != nil && contentStarted(content) &&
		slices.Contains(content.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer)
}

func sourceRecoveryUnknown(content *snapshotv1alpha1.PodSnapshotContent) bool {
	return sourceCleanupRequired(content) && content.Status.StartedContainerID == ""
}

// removeSourceFinalizer releases the work order after the source is settled.
func (w *memberCapture) removeSourceFinalizer(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) error {
	if sourceRecoveryUnknown(content) || !slices.Contains(content.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer) {
		return nil
	}
	current := content.DeepCopy()
	patch := client.MergeFromWithOptions(content, client.MergeFromWithOptimisticLock{})
	current.Finalizers = slices.DeleteFunc(current.Finalizers, func(finalizer string) bool {
		return finalizer == snapshotv1alpha1.SnapshotSourceCleanupFinalizer
	})
	return client.IgnoreNotFound(w.client.Patch(ctx, current, patch))
}

// finalizeDeletingMember settles the source while its work order is visible.
func (w *memberCapture) finalizeDeletingMember(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) error {
	if sourceRecoveryUnknown(content) {
		logr.FromContextOrDiscard(ctx).V(1).Info("Source cleanup needs the missing startedContainerID")
		return nil
	}
	if !contentStarted(content) {
		// A pre-start finalizer protects no source. An unrelated finalizer
		// can still hold the terminating work order, so release its label here.
		if err := w.removeSourceFinalizer(ctx, content); err != nil {
			return err
		}
		return w.releaseRetiredSourceLabel(ctx, content)
	}

	outcome := w.pendingCaptureOutcome(content)
	settledHere := outcome != nil && (outcome.ready || outcome.startFailed && w.ownsAbortedStart(content))
	if !settledHere {
		source, found, err := w.recordedSource(content, pinnedMemberSourcePod(content))
		if err != nil {
			return err
		}
		if found {
			if _, err := w.endRecordedSource(ctx, content, source); err != nil {
				return fmt.Errorf("end the deleting checkpoint's source: %w", err)
			}
		}
	}
	return w.removeSourceFinalizer(ctx, content)
}

// pinnedMemberSourcePod carries the immutable source identity when the live
// Pod can no longer be read. A runtime observation must still settle the ID.
func pinnedMemberSourcePod(content *snapshotv1alpha1.PodSnapshotContent) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: content.Spec.Source.PodRef.Name, Namespace: content.Spec.PodSnapshotRef.Namespace,
		UID: content.Spec.Source.PodRef.UID,
	}}
}

// releaseSourceClaim gives waiters another pass only when this owner released its claim.
func (w *memberCapture) releaseSourceClaim(ctx context.Context, key string, holder any, owner ktypes.UID, pod *corev1.Pod) {
	if w.capturingContainers.CompareAndDelete(key, holder) {
		wakeSourceCaptures(ctx, w.contentIndexer, w.captureQueue, owner, pod)
	}
}

// wakeSourceCaptures enqueues work that can take ownership of the source.
func wakeSourceCaptures(ctx context.Context, index cache.Indexer, queue workqueue.TypedRateLimitingInterface[string], owner ktypes.UID, pod *corev1.Pod) {
	waiting, err := activeSourceCaptures(index, owner, pod)
	if err != nil {
		logr.FromContextOrDiscard(ctx).Error(err, "Failed to look up captures waiting for the source")
		return
	}
	for _, name := range waiting {
		queue.Add(name)
	}
}

// activeSourceCaptures finds other work orders using the same source Pod.
func activeSourceCaptures(index cache.Indexer, contentUID ktypes.UID, pod *corev1.Pod) ([]string, error) {
	candidates, err := index.ByIndex(podRefIndex, pod.Namespace+"/"+pod.Name)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, candidate := range candidates {
		work, ok := contentFromInformerObj(candidate)
		if !ok || work.UID == contentUID || work.DeletionTimestamp != nil || isContentTerminal(work) {
			continue
		}
		if reason, _ := classifySourcePodIdentity(work, pod); reason == "" {
			names = append(names, work.Name)
		}
	}
	return names, nil
}

// releaseRetiredSourceLabel clears a deleted, unstarted member's label if
// no other work order needs it.
func (w *memberCapture) releaseRetiredSourceLabel(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) error {
	pod, err := readCapturePod(ctx, w.client, content)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if reason, _ := classifySourcePodIdentity(content, pod); reason != "" || pod.Spec.NodeName != content.Spec.Source.NodeName {
		return nil
	}
	key := client.ObjectKeyFromObject(pod)
	newer, err := activeSourceCaptures(w.contentIndexer, content.UID, pod)
	if err != nil {
		return fmt.Errorf("check whether another checkpoint owns the source Pod %s: %w", key, err)
	}
	if len(newer) != 0 {
		return nil
	}
	if _, labeled := pod.Labels[snapshotv1alpha1.CaptureEligibleLabel]; !labeled {
		return nil
	}
	if err := w.patchMemberCaptureLabel(ctx, pod, nil); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("remove the member's capture label from Pod %s: %w", key, err)
	}

	// A work order may have arrived during the patch. Wake it if it could
	// have observed the old label and gone back to waiting.
	newer, err = activeSourceCaptures(w.contentIndexer, content.UID, pod)
	if err != nil {
		return fmt.Errorf("look up capture work orders after removing the source label from Pod %s: %w", key, err)
	}
	for _, name := range newer {
		w.captureQueue.Add(name)
	}
	return nil
}

// leaveSourceAsFound removes the capture-eligible label from the source of a
// member that never started. reconcileCapture added it before the readiness
// wait, to the Pod on the API server rather than to pod, so it is removed
// whatever pod's labels say.
func (w *memberCapture) leaveSourceAsFound(ctx context.Context, pod *corev1.Pod) {
	labeled := podLabelPatchBase(pod)
	labeled.UID = pod.UID
	if labeled.Labels == nil {
		labeled.Labels = map[string]string{}
	}
	labeled.Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
	w.removeMemberCaptureEligibleLabel(ctx, labeled)
}

// failGroupCheckpoint records a member's failure on its content, and tells the
// source Pod's owner, as failCheckpoint does for a Pod checkpointed on its
// own.
func (w *memberCapture) failGroupCheckpoint(
	ctx context.Context, logger logr.Logger, content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod, reason string, cause error,
) error {
	logWithStep(logger, cause).Error(cause, "Pod group member's checkpoint failed", "reason", reason)
	return w.settleCaptureOutcome(ctx, content, &captureOutcome{uid: content.UID, pod: pod, reason: reason, cause: cause})
}

type memberCaptureStart struct {
	worker      *memberCapture
	content     *snapshotv1alpha1.PodSnapshotContent
	containerID string
	failed      bool
}

func (s *memberCaptureStart) record(ctx context.Context) error {
	// Check the live state before the first write. A stale initial list could
	// otherwise hide a start from a previous agent. Only one agent may work
	// on the node. An overlapping agent invalidates same-process attribution.
	if err := s.protectSource(ctx); err != nil {
		s.failed = errors.Is(err, errReadCaptureState)
		return err
	}

	const message = "Every member of the pod group passed admission; checkpointing this member"
	sent, err := recordStarted(ctx, s.worker.startClient, s.content, s.containerID, message)
	if apierrors.IsBadRequest(err) || apierrors.IsInvalid(err) {
		// The API rejected the whole write. The existing aborted-start path
		// settles the work order without stopping the source.
		s.failed = true
		return err
	}
	if sent {
		// A successful response is the stored object. If it differs, the
		// callback still aborts before the executor changes the source.
		recordedID := s.containerID
		if err == nil {
			recordedID = s.content.Status.StartedContainerID
			switch {
			case !contentStarted(s.content):
				err = errors.New("the API did not store the Started condition")
			case recordedID != s.containerID:
				err = fmt.Errorf("the API stored source container ID %q, expected %q", recordedID, s.containerID)
			}
		}
		s.worker.startedCaptures.Store(s.content.Name, startedCapture{uid: s.content.UID, containerID: recordedID})
	}
	s.failed = errors.Is(err, errReadCaptureState) || sent && err != nil
	return err
}

// protectSource confirms the work order and holds it before recording Started.
// A lost reply can be resolved only while the original callback is running.
func (s *memberCaptureStart) protectSource(ctx context.Context) error {
	if err := s.readCurrent(ctx); err != nil {
		return err
	}
	for attempt := 0; attempt < readyStatusConflictLimit; attempt++ {
		if slices.Contains(s.content.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer) {
			return nil
		}

		current := s.content.DeepCopy()
		current.Finalizers = append(current.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer)
		patch := client.MergeFromWithOptions(s.content, client.MergeFromWithOptimisticLock{})
		patchErr := s.worker.client.Patch(ctx, current, patch)
		if patchErr == nil {
			*s.content = *current
			return nil
		}

		// Recheck after a conflict or a reply that could hide a committed
		// write. The live read also recognizes deletion and replacement.
		if err := s.readCurrent(ctx); err != nil {
			return err
		}
		if !apierrors.IsConflict(patchErr) && !slices.Contains(s.content.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer) {
			return fmt.Errorf("hold the work order for source cleanup: %w", patchErr)
		}
	}
	return errors.New("the work order changed while adding its source cleanup finalizer")
}

// readCurrent confirms the original work order before the member writes Started.
func (s *memberCaptureStart) readCurrent(ctx context.Context) error {
	live := &snapshotv1alpha1.PodSnapshotContent{}
	err := s.worker.client.Get(ctx, client.ObjectKeyFromObject(s.content), live)
	switch {
	case apierrors.IsNotFound(err):
		return errContentSettled
	case err != nil:
		return fmt.Errorf("%w for PodSnapshotContent %s: %w", errReadCaptureState, s.content.Name, err)
	case live.UID != s.content.UID || isContentTerminal(live) || live.DeletionTimestamp != nil:
		return errContentSettled
	}

	*s.content = *live
	if contentStarted(live) {
		return errCaptureAlreadyStarted
	}
	return nil
}

// ownsAbortedStart compares the recorded start with the one this process sent.
// Callers also require a failed start callback before skipping the stop.
func (w *memberCapture) ownsAbortedStart(content *snapshotv1alpha1.PodSnapshotContent) bool {
	value, found := w.startedCaptures.Load(content.Name)
	if !found {
		return false
	}
	start := value.(startedCapture)
	return start.uid == content.UID && start.containerID == content.Status.StartedContainerID
}

func (w *memberCapture) removeMemberCaptureEligibleLabel(ctx context.Context, pod *corev1.Pod) {
	if _, ok := pod.Labels[snapshotv1alpha1.CaptureEligibleLabel]; !ok {
		return
	}
	if err := w.patchMemberCaptureLabel(ctx, pod, nil); err != nil {
		logr.FromContextOrDiscard(ctx).Error(err, "Failed to remove the member's capture label", "pod", pod.Name)
	}
}

func (w *memberCapture) patchMemberCaptureLabel(ctx context.Context, pod *corev1.Pod, value any) error {
	body, err := json.Marshal(map[string]map[string]any{"metadata": {
		"uid":    pod.UID,
		"labels": map[string]any{snapshotv1alpha1.CaptureEligibleLabel: value},
	}})
	if err != nil {
		return err
	}
	return w.client.Patch(ctx, podLabelPatchBase(pod), client.RawPatch(ktypes.MergePatchType, body))
}

// Reconcile processes a single member's immutable work order.
func (w *memberCapture) Reconcile(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) (err error) {
	name := content.Name
	logger := logr.FromContextOrDiscard(ctx)
	defer recoverPanic(logger, "group checkpoint", func(cause error) {
		err = cause
	}, "content", name)

	if content.Spec.Source.NodeName != w.config.NodeName {
		w.checkpointGates.Delete(name)
		return nil
	}
	if isContentTerminal(content) {
		w.checkpointGates.Delete(name)
		return w.removeSourceFinalizer(ctx, content)
	}
	if content.DeletionTimestamp != nil {
		w.checkpointGates.Delete(name)
		return w.finalizeDeletingMember(ctx, content)
	}
	// A pod group member's capture runs once: what this agent already
	// concluded is recorded again rather than checkpointed again.
	if outcome := w.pendingCaptureOutcome(content); outcome != nil {
		if outcome.startFailed {
			if contentStarted(content) && !w.ownsAbortedStart(content) {
				return w.recoverStartedMember(ctx, content)
			}
			w.leaveSourceAsFound(ctx, outcome.pod)
		}
		return w.settleCaptureOutcome(ctx, content, outcome)
	}
	// A started member has only recovery left, even if its group is gone.
	if contentStarted(content) {
		return w.recoverStartedMember(ctx, content)
	}
	member, found, err := w.captureMemberOf(ctx, content)
	if err != nil {
		if errors.As(err, new(*invalidMemberError)) {
			return w.captureStatus.setSnapshotContentFailed(ctx, content, reasonInvalidPodGroupMember, err)
		}
		return err
	}
	if !found {
		return fmt.Errorf("content %s is not a group member", name)
	}

	if !member.pinnedAndBound {
		now := w.now()
		if !now.Before(member.deadline) {
			return w.captureStatus.setSnapshotContentFailed(ctx, content, session.ReasonDeadlineExceeded, context.DeadlineExceeded)
		}
		w.captureQueue.AddAfter(name, min(captureMemberRetryInterval, member.deadline.Sub(now)))
		return nil
	}

	artifact, pod, err := w.resolveMemberSource(ctx, content)
	if pod == nil || err != nil {
		return err
	}
	containerName := artifact.container

	// Several work orders can name one pod, and everything below draws conclusions from live pod
	// state — including a sweep that SIGKILLs its containers. Only the owner may. A non-owner
	// reading the source mid-dump would kill the container the owner is dumping, so it waits:
	// ownership passes when the owner goes terminal.
	chosen, err := captureOwnerForPod(w.contentIndexer, pod)
	if err != nil {
		return err
	}
	if chosen != content.Name {
		logger.V(1).Info("Another work order owns this source pod", "pod", pod.Name, "owner", chosen)
		return w.waitForSource(ctx, content, member.deadline)
	}
	// The choice above can change while a dump runs, and two dumps of one container fail both.
	claim := captureContainerKey(pod.UID, containerName)
	if holder, held := w.capturingContainers.LoadOrStore(claim, content.Name); held {
		logger.V(1).Info("Another work order is checkpointing this target container",
			"pod", pod.Name, "container", containerName, "owner", holder)
		return w.waitForSource(ctx, content, member.deadline)
	}
	defer w.releaseSourceClaim(ctx, claim, content.Name, content.UID, pod)

	if handled, err := w.failMemberOnContainerExit(ctx, content, pod); handled {
		return err
	}
	if reason, msg := classifySourcePodLiveness(pod); reason != "" {
		err := w.captureStatus.setSnapshotContentFailed(ctx, content, reason, errors.New(msg))
		w.removeMemberCaptureEligibleLabel(ctx, pod)
		return err
	}

	if !w.now().Before(member.deadline) {
		return w.failBeforeJoin(ctx, content, pod, session.ReasonDeadlineExceeded,
			context.DeadlineExceeded)
	}

	// Check the opt-in before labeling the source and waiting for readiness, so a misconfigured
	// Pod fails without waiting for its workload to become ready.
	cuInterposeRequested, err := preflightCuInterpose(pod, containerName)
	if err != nil {
		return w.failBeforeJoin(ctx, content, pod, "CuInterposeMisconfigured", err)
	}

	// The source-pod informer keys on this label, so the patch is what makes pod status changes
	// reach the queue instead of waiting for the resync. Failing it strands the work order.
	if pod.Labels[snapshotv1alpha1.CaptureEligibleLabel] != "true" {
		if err := w.patchMemberCaptureLabel(ctx, pod, "true"); err != nil {
			return fmt.Errorf("mark source pod %s capture-eligible: %w", client.ObjectKeyFromObject(pod), err)
		}
	}

	gate, err := w.readiness.getCheckpointGate(ctx, content, pod, containerName, w.hookExec, w.hookHTTP)
	if gate == nil {
		w.leaveSourceAsFound(ctx, pod)
		return err
	}
	// Both the probe timeout and the attempt deadline bound the request.
	probeCtx, cancel := context.WithDeadline(ctx, member.deadline)
	source := containerStatus(pod, containerName)
	ready, next := gate.runProbeIfDue(probeCtx, pod, source, w.now())
	cancel()

	// Use the worker context for the terminal report, even if the probe
	// delivered a success concurrently with expiry.
	now := w.now()
	if !now.Before(member.deadline) {
		return w.failBeforeJoin(ctx, content, pod, session.ReasonDeadlineExceeded, context.DeadlineExceeded)
	}
	if !ready {
		// Pod events wake the work order more often than the period, so the
		// gate paces the checks and says when the next one is due.
		if next.IsZero() || member.deadline.Before(next) {
			next = member.deadline
		}
		if !next.IsZero() {
			w.captureQueue.AddAfter(name, next.Sub(now))
		}
		return nil
	}
	w.checkpointGates.Delete(name)
	logger.Info("Source container is ready for checkpoint", "pod", pod.Name, "container", containerName)

	// Both lookups precede Join and leave the source as found on expiry.
	lookupCtx, cancelLookups := context.WithDeadline(ctx, member.deadline)
	defer cancelLookups()
	container, err := resolveCaptureContainer(lookupCtx, w.runtime, pod, containerName)
	if expired, reportErr := w.failExpiredBeforeJoin(ctx, content, pod, member.deadline); expired {
		return reportErr
	}
	if err != nil {
		return w.failBeforeJoin(ctx, content, pod, "ContainerNotResolved", err)
	}

	store, err := w.storage.forCapture(lookupCtx, content)
	cancelLookups()
	if expired, reportErr := w.failExpiredBeforeJoin(ctx, content, pod, member.deadline); expired {
		return reportErr
	}
	if err != nil {
		return fmt.Errorf("resolve the member's capture store: %w", err)
	}
	return w.runGroupCheckpoint(ctx, content, member, memberCaptureTarget{
		store: store, pod: pod, artifact: artifact, container: container, cuInterposeRequested: cuInterposeRequested,
	})
}

// failExpiredBeforeJoin records the deadline with the worker context, even
// when a lookup returns at the deadline before its timer fires.
func (w *memberCapture) failExpiredBeforeJoin(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod, deadline time.Time) (bool, error) {
	if w.now().Before(deadline) {
		return false, nil
	}
	return true, w.failBeforeJoin(ctx, content, pod, session.ReasonDeadlineExceeded, context.DeadlineExceeded)
}

// waitForSource lets the predecessor's wakeup unblock work before expiry.
// A timeout updates only the waiter, since the predecessor may own the label.
func (w *memberCapture) waitForSource(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, deadline time.Time) error {
	if remaining := deadline.Sub(w.now()); remaining > 0 {
		w.captureQueue.AddAfter(content.Name, remaining)
		return nil
	}
	return w.captureStatus.setSnapshotContentFailed(ctx, content, session.ReasonDeadlineExceeded, context.DeadlineExceeded)
}

// recoverStartedMember settles the original capture without joining a session.
func (w *memberCapture) recoverStartedMember(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) error {
	if sourceRecoveryUnknown(content) {
		return w.captureStatus.setSnapshotContentFailed(ctx, content, reasonCheckpointInterrupted,
			errors.New("the work order has no startedContainerID; verify that the source container stopped before removing the nvidia.com/snapshot-source-cleanup finalizer"))
	}
	_, pod, err := w.resolveMemberSource(ctx, content)
	if pod == nil || err != nil {
		return err
	}
	return w.failInterruptedCapture(ctx, content, pod)
}

// resolveMemberSource returns the source and artifact for work that can proceed.
// An absent Pod without an error means recovery or terminal failure was recorded.
func (w *memberCapture) resolveMemberSource(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) (captureArtifact, *corev1.Pod, error) {
	artifact, reason, err := resolveCaptureArtifact(w.config.Storage.BasePath, content)
	if err != nil {
		if contentStarted(content) && slices.Contains(content.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer) {
			// An invalid artifact path cannot settle a started source.
			return captureArtifact{}, nil, err
		}
		return captureArtifact{}, nil, w.captureStatus.setSnapshotContentFailed(ctx, content, reason, err)
	}
	contentUID, containerName, artifactPath := artifact.uid, artifact.container, artifact.path

	pod, err := readCapturePod(ctx, w.client, content)
	if err != nil && !apierrors.IsNotFound(err) {
		return captureArtifact{}, nil, err
	}

	// The atomic artifact commit can precede the source's deletion or
	// replacement. Its verified manifest is enough to publish Ready.
	if recovered, err := w.recoverCommittedArtifact(ctx, content, contentUID, containerName, artifactPath); recovered || err != nil {
		return captureArtifact{}, nil, err
	}
	if apierrors.IsNotFound(err) {
		if contentStarted(content) {
			return artifact, pinnedMemberSourcePod(content), nil
		}
		return captureArtifact{}, nil, w.captureStatus.setSnapshotContentFailed(ctx, content, "SourcePodNotFound", capturePodNotFound(content))
	}
	if reason, msg := classifySourcePodIdentity(content, pod); reason != "" {
		if contentStarted(content) {
			return artifact, pinnedMemberSourcePod(content), nil
		}
		return captureArtifact{}, nil, w.captureStatus.setSnapshotContentFailed(ctx, content, reason, errors.New(msg))
	}
	return artifact, pod, nil
}

func (w *memberCapture) failMemberOnContainerExit(
	ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod,
) (bool, error) {
	failed := failedCheckpointContainer(pod)
	if failed == nil {
		return false, nil
	}
	message := checkpointContainerExitMessage(failed)
	term := failed.State.Terminated
	logger := logr.FromContextOrDiscard(ctx).WithValues("container", failed.Name)
	logger.Info("Checkpoint container failed", "exit_code", term.ExitCode, "reason", term.Reason)
	err := w.failBeforeJoin(ctx, content, pod, "CheckpointContainerFailed", errors.New(message))
	if err != nil {
		return true, fmt.Errorf("write PodSnapshotContent failed status %q: %w", content.Name, err)
	}
	emitPodEvent(ctx, w.clientset, logger, pod, snapshotEventComponent, corev1.EventTypeWarning, "CheckpointFailed", message)
	return true, nil
}
