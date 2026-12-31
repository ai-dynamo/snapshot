// SPDX-FileCopyrightText: Copyright (c) 2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/maintenance"
	operatortypes "github.com/ai-dynamo/snapshot/operator/internal/types"
)

const (
	// podSnapshotFinalizer is set on the PodSnapshot so that the delete of its bound
	// PodSnapshotContent starts before the PodSnapshot is removed.
	podSnapshotFinalizer = "nvidia.com/podsnapshotcontent-cleanup"

	// testCaptureFailureReadyRequeue keeps the test-only failure hook from racing
	// workload-defined readiness.
	testCaptureFailureReadyRequeue = time.Second

	// podSnapshotSourcePodNameField indexes PodSnapshots by their namespaced source-pod name.
	// List calls using this field are also scoped to the pod's namespace.
	podSnapshotSourcePodNameField = "spec.source.podRef.name"

	// podSnapshotReasonSourcePodGone is the pending-checkpoint failure written when the source pod
	// is Failed or deleting, there is no checkpoint result, and the pod records no time at which it
	// ended. Without that time, the checkpoint completion grace cannot be measured.
	podSnapshotReasonSourcePodGone = "SourcePodGone"

	// podSnapshotReasonCheckpointResultTimeout is the pending-checkpoint failure written when the
	// source pod is Failed or deleting and the node agent publishes no checkpoint result before the
	// checkpoint completion grace expires.
	podSnapshotReasonCheckpointResultTimeout = "CheckpointResultTimeout"
)

// errPodSnapshotPodUnscheduled signals that the source pod is not yet scheduled to a node — expected
// pending state, not a failure.
var errPodSnapshotPodUnscheduled = errors.New("source pod is not yet scheduled to a node")

// errPodSnapshotStalePodRef signals the live pod is a same-named recreation (UID mismatch) — a
// terminal mismatch, not a retryable condition.
var errPodSnapshotStalePodRef = errors.New("source pod UID does not match the pinned PodSnapshot source")

// errContentConflict marks an existing PodSnapshotContent that does not belong to this PodSnapshot.
var errContentConflict = errors.New("existing PodSnapshotContent belongs to another PodSnapshot")

// PodSnapshotReconciler reconciles a PodSnapshot: it creates the bound, cluster-scoped
// PodSnapshotContent work order for the node agent, mirrors the agent's terminal status
// back to the PodSnapshot, and cascades deletion to the PodSnapshotContent.
type PodSnapshotReconciler struct {
	client.Client
	NonCacheReadClient    client.Reader
	Recorder              record.EventRecorder
	TestFailureAnnotation string
	// BindNewContents binds new content to a store through the store its
	// PodSnapshot names. When off, new content has no store binding.
	BindNewContents bool
	// DefaultStoreName is the store of a PodSnapshot that names none.
	DefaultStoreName string
	// Checkpoint holds the operator's checkpoint settings. Its CompletionGrace must be positive;
	// the operator sets it from the --checkpoint-completion-grace flag (default
	// types.DefaultCheckpointCompletionGrace).
	Checkpoint operatortypes.CheckpointConfig
}

// +kubebuilder:rbac:groups=nvidia.com,resources=podsnapshots,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=nvidia.com,resources=podsnapshots/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=nvidia.com,resources=podsnapshots/finalizers,verbs=update
// +kubebuilder:rbac:groups=nvidia.com,resources=podsnapshotcontents,verbs=create;get;list;watch;update;patch;delete
// +kubebuilder:rbac:groups=nvidia.com,resources=podsnapshotcontents/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotstores,verbs=create;get;list;watch
// +kubebuilder:rbac:groups=nvidia.com,resources=sharedsnapshots,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch

// Reconcile drives a PodSnapshot through binding, status mirroring, and cascade deletion. It is a thin
// orchestrator: each branch delegates to a helper that owns that path's detail.
func (sr *PodSnapshotReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	snap := &snapshotv1alpha1.PodSnapshot{}
	if err := sr.Get(ctx, req.NamespacedName, snap); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !snap.GetDeletionTimestamp().IsZero() {
		return sr.handleDelete(ctx, snap)
	}
	if added, err := sr.ensureFinalizer(ctx, snap); err != nil || added {
		return ctrl.Result{}, err
	}
	if isPodSnapshotTerminal(snap) {
		return ctrl.Result{}, nil
	}

	// A PodSnapshot that names a SharedSnapshot checkpoints no pod. It binds
	// to the content of the SharedSnapshot. The paths below it checkpoint a
	// source Pod.
	if snap.Spec.Source.SharedSnapshotRef != nil {
		return sr.reconcileSharedSnapshotSource(ctx, snap)
	}
	if snap.Spec.Source.PodRef == nil {
		return ctrl.Result{}, nil
	}

	// Once a PodSnapshotContent is bound it drives the capture result. Its pending path also observes
	// source-pod termination so an abandoned capture reaches a concrete terminal state.
	if boundName := ptr.Deref(snap.Status.BoundPodSnapshotContentName, ""); boundName != "" {
		return sr.mirrorBoundContent(ctx, snap, boundName)
	}
	return sr.captureFromSourcePod(ctx, snap)
}

// isPodSnapshotTerminal reports whether the snapshot has reached a terminal, sticky state. Only Failed
// is terminal: a failed snapshot never recovers, so we stop re-evaluating it. Ready is intentionally
// NOT terminal — it mirrors the content's status and may still change, so a Ready snapshot keeps
// reconciling (and re-mirroring) on later content-watch events.
func isPodSnapshotTerminal(snap *snapshotv1alpha1.PodSnapshot) bool {
	return meta.IsStatusConditionTrue(snap.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
}

// ensureFinalizer adds the cleanup finalizer when absent, reporting added=true when it patched (the
// caller returns early; the resulting watch event re-enqueues — so a fake-client test must reconcile
// twice when it does not pre-seed the finalizer).
func (sr *PodSnapshotReconciler) ensureFinalizer(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot) (bool, error) {
	if controllerutil.ContainsFinalizer(snap, podSnapshotFinalizer) {
		return false, nil
	}
	original := snap.DeepCopy()
	controllerutil.AddFinalizer(snap, podSnapshotFinalizer)
	if err := sr.Patch(ctx, snap, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{})); err != nil {
		return false, fmt.Errorf("add snapshot finalizer: %w", err)
	}
	return true, nil
}

// mirrorBoundContent loads the bound PodSnapshotContent and mirrors its status onto the PodSnapshot.
// A terminal content result is sufficient on its own. While content is pending, the source pod is
// also observed so its terminal event can close a capture whose agent never published a result.
func (sr *PodSnapshotReconciler) mirrorBoundContent(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, boundName string) (ctrl.Result, error) {
	content := &snapshotv1alpha1.PodSnapshotContent{}
	if err := sr.Get(ctx, client.ObjectKey{Name: boundName}, content); err != nil {
		return ctrl.Result{}, fmt.Errorf("get bound PodSnapshotContent %q: %w", boundName, err)
	}
	// Content from before status.boundPodSnapshots existed does not list the
	// PodSnapshot that asked for the checkpoint. Add it. A failed write does
	// not stop this pass: until the write succeeds, content with an empty
	// list still admits this PodSnapshot.
	retryFill := false
	if content.IsCheckpointOf(snap) && !content.ListsPodSnapshot(snap) {
		if err := sr.addPodSnapshotToContent(ctx, snap, content); err != nil {
			// A list with other entries does not admit this PodSnapshot until
			// the write succeeds. Return the error and try again: the check
			// below would fail the PodSnapshot for good.
			if !content.AdmitsPodSnapshot(snap) {
				return ctrl.Result{}, err
			}
			// A conflict means that the content changed, and its watch event
			// runs the reconcile again. No event follows any other error, so
			// ask for another pass.
			retryFill = !apierrors.IsConflict(err)
			log.FromContext(ctx).V(1).Info("PodSnapshot is not listed on its content yet",
				"content", content.Name, "error", err.Error())
		}
	}
	result, err := sr.mirrorAdmittedContent(ctx, snap, content)
	if err == nil && retryFill && result.RequeueAfter == 0 {
		result.RequeueAfter = contentListRetryRequeue
	}
	return result, err
}

// mirrorAdmittedContent checks that the content admits the PodSnapshot and
// mirrors the status of the content onto it.
func (sr *PodSnapshotReconciler) mirrorAdmittedContent(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent) (ctrl.Result, error) {
	// Defense-in-depth: the content must list this snapshot. It never triggers an extra API read
	// (the Get in the caller is needed anyway).
	if err := verifyContentBacklink(snap, content); err != nil {
		return sr.failPodSnapshot(ctx, snap, "ContentConflict", err)
	}
	if snapshotv1alpha1.IsPodSnapshotContentSucceeded(content) || snapshotv1alpha1.IsPodSnapshotContentFailed(content) {
		return sr.propagateStatus(ctx, snap, content)
	}
	return sr.resolvePendingBoundContent(ctx, snap, content)
}

// resolvePendingBoundContent uses the cache while the source still looks live because staying
// Pending is reversible. Only a cached terminal or missing source needs authoritative confirmation
// before it can cause a permanent capture failure.
func (sr *PodSnapshotReconciler) resolvePendingBoundContent(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, cachedContent *snapshotv1alpha1.PodSnapshotContent) (ctrl.Result, error) {
	pod, err := sr.getSourcePod(ctx, snap)
	if err == nil {
		if _, cause := pendingCaptureSourceFailure(snap, cachedContent, pod); cause == nil {
			return sr.propagateStatus(ctx, snap, cachedContent)
		}
	} else if !apierrors.IsNotFound(err) {
		return ctrl.Result{}, fmt.Errorf("get source pod for pending capture: %w", err)
	}

	return sr.confirmPendingCaptureTerminal(ctx, snap, cachedContent)
}

// confirmPendingCaptureTerminal bypasses the informer cache before writing sticky failure. The
// pod is read before the content: the agent persists content Ready before releasing the source
// process, so a pod observed terminal guarantees the content read cannot miss a raced Ready.
func (sr *PodSnapshotReconciler) confirmPendingCaptureTerminal(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, cachedContent *snapshotv1alpha1.PodSnapshotContent) (ctrl.Result, error) {
	pod, podErr := sr.readAuthoritativeSourcePod(ctx, snap)
	if podErr != nil && !apierrors.IsNotFound(podErr) {
		return ctrl.Result{}, podErr
	}

	content, err := sr.readAuthoritativeBoundContent(ctx, snap, cachedContent)
	if err != nil {
		if errors.Is(err, errContentConflict) {
			return sr.failPodSnapshot(ctx, snap, "ContentConflict", err)
		}
		return ctrl.Result{}, err
	}
	if snapshotv1alpha1.IsPodSnapshotContentSucceeded(content) || snapshotv1alpha1.IsPodSnapshotContentFailed(content) {
		return sr.propagateStatus(ctx, snap, content)
	}

	if apierrors.IsNotFound(podErr) {
		key := client.ObjectKey{Namespace: snap.Namespace, Name: snap.Spec.Source.PodRef.Name}
		return sr.failPodSnapshot(ctx, snap, "SourcePodNotFound",
			fmt.Errorf("source pod %q disappeared before checkpoint success or failure was recorded", key.String()))
	}

	reason, cause := pendingCaptureSourceFailure(snap, content, pod)
	if cause == nil {
		return sr.propagateStatus(ctx, snap, content)
	}
	if reason == podSnapshotReasonSourcePodGone {
		// A checkpoint that terminates its source fails the pod before the agent
		// writes content Ready; wait out the grace window instead of racing it.
		return sr.awaitCheckpointResult(ctx, snap, content, pod, cause)
	}
	return sr.failPodSnapshot(ctx, snap, reason, cause)
}

// awaitCheckpointResult waits for the result of a pending checkpoint whose source pod is Failed or
// deleting. The wait starts at podTerminalTime and lasts for the checkpoint completion grace. A
// Ready or Failed result from the agent ends it early. If the grace expires first, the PodSnapshot
// fails with CheckpointResultTimeout. The start time is read from the pod on every reconcile, not
// held in memory, so the wait survives operator restarts. If the pod records no such time, the
// PodSnapshot fails at once with SourcePodGone and sourceGone as the cause.
func (sr *PodSnapshotReconciler) awaitCheckpointResult(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot,
	content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod, sourceGone error) (ctrl.Result, error) {
	terminalAt := podTerminalTime(pod)
	if terminalAt.IsZero() {
		// Requeueing on a clock with no start would never expire. Nothing was timed,
		// so report the pod state rather than a timeout.
		return sr.failPodSnapshot(ctx, snap, podSnapshotReasonSourcePodGone, sourceGone)
	}
	grace := sr.Checkpoint.CompletionGrace
	if remaining := time.Until(terminalAt.Add(grace)); remaining > 0 {
		return ctrl.Result{RequeueAfter: remaining}, nil
	}
	return sr.failPodSnapshot(ctx, snap, podSnapshotReasonCheckpointResultTimeout,
		fmt.Errorf("PodSnapshotContent %q reported no checkpoint result within %v of source pod %q becoming terminal",
			content.Name, grace, client.ObjectKeyFromObject(pod).String()))
}

// podTerminalTime returns the latest observable time at which the source pod
// turned terminal: the newest container termination, else the deletion stamp.
// Zero means the transition time is not observable from pod status.
func podTerminalTime(pod *corev1.Pod) time.Time {
	var latest time.Time
	for _, statuses := range [][]corev1.ContainerStatus{pod.Status.ContainerStatuses, pod.Status.InitContainerStatuses} {
		for i := range statuses {
			if terminated := statuses[i].State.Terminated; terminated != nil && terminated.FinishedAt.Time.After(latest) {
				latest = terminated.FinishedAt.Time
			}
		}
	}
	if latest.IsZero() && pod.DeletionTimestamp != nil {
		latest = pod.DeletionTimestamp.Time
	}
	return latest
}

func (sr *PodSnapshotReconciler) readAuthoritativeBoundContent(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, cachedContent *snapshotv1alpha1.PodSnapshotContent) (*snapshotv1alpha1.PodSnapshotContent, error) {
	content := &snapshotv1alpha1.PodSnapshotContent{}
	if err := sr.NonCacheReadClient.Get(ctx, client.ObjectKeyFromObject(cachedContent), content); err != nil {
		return nil, fmt.Errorf("re-read pending PodSnapshotContent %q: %w", cachedContent.Name, err)
	}
	if err := verifyContentBacklink(snap, content); err != nil {
		return nil, fmt.Errorf("%w: %v", errContentConflict, err)
	}
	return content, nil
}

func (sr *PodSnapshotReconciler) readAuthoritativeSourcePod(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot) (*corev1.Pod, error) {
	pod := &corev1.Pod{}
	key := client.ObjectKey{Namespace: snap.Namespace, Name: snap.Spec.Source.PodRef.Name}
	if err := sr.NonCacheReadClient.Get(ctx, key, pod); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, err
		}
		return nil, fmt.Errorf("re-read source pod %q for pending capture: %w", key.String(), err)
	}
	return pod, nil
}

func pendingCaptureSourceFailure(snap *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod) (string, error) {
	key := client.ObjectKeyFromObject(pod)
	wantUID := snap.Spec.Source.PodRef.UID
	if wantUID == "" && content.Spec.Source != nil {
		wantUID = content.Spec.Source.PodRef.UID
	}
	if wantUID != "" && pod.UID != wantUID {
		return snapshotv1alpha1.ReasonStalePodReference,
			fmt.Errorf("source pod %q UID %q does not match the checkpointed pod UID %q", key.String(), pod.UID, wantUID)
	}

	switch {
	case pod.Status.Phase == corev1.PodSucceeded:
		return snapshotv1alpha1.ReasonSourceCompletedWithoutCapture,
			fmt.Errorf("source pod %q completed before PodSnapshotContent %q reported checkpoint success or failure", key.String(), content.Name)
	case pod.Status.Phase == corev1.PodFailed || pod.DeletionTimestamp != nil:
		return podSnapshotReasonSourcePodGone,
			fmt.Errorf("source pod %q became unavailable before PodSnapshotContent %q reported checkpoint success or failure", key.String(), content.Name)
	default:
		return "", nil
	}
}

// captureFromSourcePod is the no-content path: it resolves and validates the live source pod, then
// creates the PodSnapshotContent and records the binding.
func (sr *PodSnapshotReconciler) captureFromSourcePod(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot) (ctrl.Result, error) {
	ready := meta.FindStatusCondition(snap.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady)
	wasUnscheduled := ready != nil && ready.Status == metav1.ConditionFalse && ready.Reason == snapshotv1alpha1.ReasonSourcePodUnscheduled
	pod, err := sr.getSourcePod(ctx, snap)
	if apierrors.IsNotFound(err) {
		// A missing Pod fails the capture permanently, so confirm the cache miss.
		pod, err = sr.readAuthoritativeSourcePod(ctx, snap)
		if apierrors.IsNotFound(err) {
			// A checkpoint stops its source, so content of an earlier reconcile
			// can hold the result of a source pod that is gone.
			if bound, result, err := sr.bindLeftoverContent(ctx, snap); bound || err != nil {
				return result, err
			}
			message := fmt.Sprintf("source pod %q no longer exists", snap.Spec.Source.PodRef.Name)
			if wasUnscheduled {
				message += " (last observed waiting to be scheduled)"
			}
			return sr.failPodSnapshot(ctx, snap, podSnapshotReasonSourcePodNotFound, errors.New(message))
		}
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if err = validateSourcePod(*snap.Spec.Source.PodRef, pod); err != nil {
		if errors.Is(err, errPodSnapshotPodUnscheduled) {
			// The Pod watch re-enqueues this snapshot when the source is scheduled.
			return ctrl.Result{}, sr.recordPendingReason(ctx, snap, snapshotv1alpha1.ReasonSourcePodUnscheduled,
				fmt.Sprintf("waiting for source pod %q to be scheduled to a node", pod.Name))
		}
		if errors.Is(err, errPodSnapshotStalePodRef) {
			if bound, result, bindErr := sr.bindLeftoverContent(ctx, snap); bound || bindErr != nil {
				return result, bindErr
			}
			return sr.failPodSnapshot(ctx, snap, snapshotv1alpha1.ReasonStalePodReference, err)
		}
		return ctrl.Result{}, fmt.Errorf("validate source pod: %w", err)
	}
	// If binding fails and the Pod disappears before the next reconcile, its
	// last recorded observation must already reflect the node assignment.
	if wasUnscheduled {
		if err := sr.recordPendingReason(ctx, snap, "Pending",
			fmt.Sprintf("source pod %q is scheduled to node %q", pod.Name, pod.Spec.NodeName)); err != nil {
			return ctrl.Result{}, err
		}
	}
	if annotation := sr.TestFailureAnnotation; annotation != "" && pod.Annotations[annotation] == "true" {
		target := snap.Spec.Source.PodRef.Containers[0]
		if !containerReady(pod, target) {
			return ctrl.Result{RequeueAfter: testCaptureFailureReadyRequeue}, nil
		}
		return sr.failPodSnapshot(ctx, snap, "TestCaptureFailure",
			fmt.Errorf("test-only checkpoint failure requested by source pod annotation %q", annotation))
	}
	resolution, err := resolveSnapshotStore(ctx, sr.Client, snap.Namespace, snap.Spec.SnapshotStoreName, sr.DefaultStoreName, sr.BindNewContents)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !resolution.Usable() {
		if bound, result, err := sr.bindLeftoverContent(ctx, snap); bound || err != nil {
			return result, err
		}
		return ctrl.Result{}, sr.recordPendingReason(ctx, snap, resolution.Reason, resolution.Message)
	}
	content, created, err := sr.ensurePodSnapshotContent(ctx, snap, podSnapshotContentName(snap), pod, resolution.Store)
	if err != nil {
		if errors.Is(err, errContentConflict) {
			return sr.failPodSnapshot(ctx, snap, "ContentConflict", err)
		}
		return ctrl.Result{}, err
	}
	if !content.DeletionTimestamp.IsZero() {
		// Content that a store check deleted is still being removed.
		return ctrl.Result{RequeueAfter: deletedContentRequeue}, nil
	}
	// The agent may have started the checkpoint of content that an earlier
	// reconcile created, so only content created here is checked and deleted.
	if created && resolution.Store != nil {
		if err := confirmStoreStillUsable(ctx, sr.NonCacheReadClient, sr.Client, resolution.Store.Name, content); err != nil {
			return sr.waitForStore(ctx, snap, err)
		}
	}
	return sr.bindContent(ctx, snap, content)
}

// deletedContentRequeue is the wait for content of this PodSnapshot that is
// being deleted, before new content is created.
const deletedContentRequeue = 5 * time.Second

// contentListRetryRequeue is the wait before another try to add a PodSnapshot
// to the list of its content, after a write that failed without a conflict.
const contentListRetryRequeue = 30 * time.Second

// waitForStore records why the content of the PodSnapshot was deleted: its
// store is terminating, gone or replaced. The PodSnapshot waits for a usable
// store, as it does when the store cannot be resolved. Any other error is
// returned for a retry.
func (sr *PodSnapshotReconciler) waitForStore(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, err error) (ctrl.Result, error) {
	switch {
	case errors.Is(err, errStoreTerminating):
		return ctrl.Result{}, sr.recordPendingReason(ctx, snap, ReasonStoreTerminating, err.Error())
	case errors.Is(err, errStoreGone), errors.Is(err, errStoreReplaced):
		return ctrl.Result{}, sr.recordPendingReason(ctx, snap, ReasonStoreNotFound, err.Error())
	}
	return ctrl.Result{}, err
}

// bindLeftoverContent binds the content that an earlier reconcile created for
// the PodSnapshot, if there is one. It reports whether it did.
func (sr *PodSnapshotReconciler) bindLeftoverContent(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot) (bool, ctrl.Result, error) {
	leftover, err := sr.leftoverContent(ctx, snap)
	if err != nil || leftover == nil {
		return false, ctrl.Result{}, err
	}
	result, err := sr.bindContent(ctx, snap, leftover)
	return true, result, err
}

// leftoverContent returns the content that an earlier reconcile created for
// the PodSnapshot and did not bind, or nil. The agent may have started its
// checkpoint, so it is bound and not deleted, whatever the state of its store.
// Content that is being deleted is not returned.
func (sr *PodSnapshotReconciler) leftoverContent(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot) (*snapshotv1alpha1.PodSnapshotContent, error) {
	content := &snapshotv1alpha1.PodSnapshotContent{}
	if err := sr.NonCacheReadClient.Get(ctx, client.ObjectKey{Name: podSnapshotContentName(snap)}, content); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read PodSnapshotContent %q: %w", podSnapshotContentName(snap), err)
	}
	if verifyCheckpointContent(snap, content) != nil || !content.DeletionTimestamp.IsZero() {
		return nil, nil
	}
	return content, nil
}

func containerReady(pod *corev1.Pod, name string) bool {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == name {
			return status.Ready
		}
	}
	return false
}

// verifyContentBacklink errors when the content does not admit this PodSnapshot. The content
// admits a PodSnapshot that status.boundPodSnapshots names by namespace, name, and UID. Content
// with an empty list admits the PodSnapshot that asked for the checkpoint. The check is pod-free:
// the content↔pod relationship is the PodSnapshotContent's own concern, not the PodSnapshot
// reconciler's.
func verifyContentBacklink(snap *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent) error {
	if content.AdmitsPodSnapshot(snap) {
		return nil
	}
	return fmt.Errorf("PodSnapshotContent %q does not list PodSnapshot %s/%s (uid %q) as bound",
		content.Name, snap.Namespace, snap.Name, snap.UID)
}

// verifyCheckpointContent errors when the content is not the checkpoint that this PodSnapshot
// asked for: spec.snapshotRef must name it by namespace, name, and UID. It decides which content
// a checkpoint PodSnapshot adopts and enters. verifyContentBacklink decides the use of content
// after that.
func verifyCheckpointContent(snap *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent) error {
	if content.IsCheckpointOf(snap) {
		return nil
	}
	ref := ptr.Deref(content.Spec.PodSnapshotRef, snapshotv1alpha1.PodSnapshotReference{})
	return fmt.Errorf("PodSnapshotContent %q holds the snapshot of %s/%s (uid %q), not %s/%s (uid %q)",
		content.Name, ref.Namespace, ref.Name, ref.UID, snap.Namespace, snap.Name, snap.UID)
}

// getSourcePod loads the source pod referenced by the PodSnapshot.
func (sr *PodSnapshotReconciler) getSourcePod(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot) (*corev1.Pod, error) {
	pod := &corev1.Pod{}
	key := client.ObjectKey{Namespace: snap.Namespace, Name: snap.Spec.Source.PodRef.Name}
	if err := sr.Get(ctx, key, pod); err != nil {
		return nil, err
	}
	return pod, nil
}

// validateSourcePod requires the pod, when the source reference pins a pod UID, to match it
// (rejecting a same-named recreation), and to be scheduled. It returns one of two sentinels:
// errPodSnapshotStalePodRef (terminal) or errPodSnapshotPodUnscheduled (pending). The UID check
// comes first: a stale reference is terminal whether or not the replacement ever schedules.
// PodGroupSnapshot admission applies the same checks to each member's source.
func validateSourcePod(ref snapshotv1alpha1.PodReference, pod *corev1.Pod) error {
	if wantUID := ref.UID; wantUID != "" && pod.UID != wantUID {
		return fmt.Errorf("%w: live pod %q UID %q, want %q", errPodSnapshotStalePodRef, pod.Name, pod.UID, wantUID)
	}
	if pod.Spec.NodeName == "" {
		return errPodSnapshotPodUnscheduled
	}
	return nil
}

// ensurePodSnapshotContent creates the PodSnapshotContent trigger. The bound-content check already ran,
// so the content almost never exists here — assume it does not and Create it. The only way it can
// already exist is a prior reconcile that created it but crashed before the status write, surfaced as
// AlreadyExists; only then do we re-fetch, confirm it is ours (the spec is immutable), and adopt it.
// The second result is true when this call created the content. Adopted content is read from the
// API server, so content that is being deleted is seen as such.
func (sr *PodSnapshotReconciler) ensurePodSnapshotContent(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, contentName string, pod *corev1.Pod, store *snapshotv1alpha1.SnapshotStore) (*snapshotv1alpha1.PodSnapshotContent, bool, error) {
	content := sr.buildPodSnapshotContent(snap, contentName, pod, store)
	if err := sr.Create(ctx, content); err != nil {
		if apierrors.IsAlreadyExists(err) {
			existing := &snapshotv1alpha1.PodSnapshotContent{}
			// A NotFound here is a benign delete/recreate race; the returned error just requeues and the
			// next Create succeeds.
			if err := sr.NonCacheReadClient.Get(ctx, client.ObjectKey{Name: contentName}, existing); err != nil {
				return nil, false, fmt.Errorf("get existing PodSnapshotContent %q: %w", contentName, err)
			}
			if err := verifyCheckpointContent(snap, existing); err != nil {
				// %v on the inner: only errContentConflict needs to be unwrappable by the caller.
				return nil, false, fmt.Errorf("%w: %v", errContentConflict, err)
			}
			return existing, false, nil
		}
		sr.Recorder.Event(snap, corev1.EventTypeWarning, "SnapshotContentCreateFailed", err.Error())
		return nil, false, fmt.Errorf("create PodSnapshotContent %q: %w", contentName, err)
	}
	return content, true, nil
}

// errStoreTerminating means the store is terminating.
var errStoreTerminating = errors.New("snapshot store is being deleted")

// errStoreGone means the store does not exist.
var errStoreGone = errors.New("snapshot store does not exist")

// errStoreReplaced means another store has taken the name.
var errStoreReplaced = errors.New("snapshot store was replaced by a store with another store ID")

// confirmStoreStillUsable reads the store from the API server before the content
// is bound. If the store is terminating or gone, or has another store ID than
// the content, it deletes the content, unless the content changed after it was
// created. It is called only for content created in the same reconcile.
// The store finalizer lists content live, so a store that is still there cannot
// be released before the content goes.
func confirmStoreStillUsable(
	ctx context.Context, apiReader client.Reader, writer client.Writer, storeName string, content *snapshotv1alpha1.PodSnapshotContent,
) error {
	store := &snapshotv1alpha1.SnapshotStore{}
	err := apiReader.Get(ctx, client.ObjectKey{Name: storeName}, store)
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("re-read SnapshotStore %q: %w", storeName, err)
	}
	var reason error
	switch {
	case err != nil:
		reason = errStoreGone
	case !store.DeletionTimestamp.IsZero():
		reason = errStoreTerminating
	case content.Spec.Storage != nil && content.Spec.Storage.StoreID != store.Status.StoreID:
		reason = errStoreReplaced
	default:
		return nil
	}
	// A content that changed after it was created may hold a capture that the
	// agent started or finished, so it is kept and bound.
	err = writer.Delete(ctx, content, client.Preconditions{UID: &content.UID, ResourceVersion: &content.ResourceVersion})
	switch {
	case apierrors.IsConflict(err):
		return nil
	case err != nil && !apierrors.IsNotFound(err):
		return fmt.Errorf("delete PodSnapshotContent %q of store %q: %w", content.Name, storeName, err)
	}
	return fmt.Errorf("%w: store %q", reason, storeName)
}

// buildPodSnapshotContent constructs the desired cluster-scoped PodSnapshotContent for a PodSnapshot.
func (sr *PodSnapshotReconciler) buildPodSnapshotContent(snap *snapshotv1alpha1.PodSnapshot, contentName string, pod *corev1.Pod, store *snapshotv1alpha1.SnapshotStore) *snapshotv1alpha1.PodSnapshotContent {
	var storage *snapshotv1alpha1.CheckpointStorageBinding
	labels := map[string]string{snapshotv1alpha1.SnapshotNodeLabel: pod.Spec.NodeName}
	if store != nil {
		storage = &snapshotv1alpha1.CheckpointStorageBinding{
			StoreID:           store.Status.StoreID,
			SnapshotStoreName: store.Name,
			ReclaimPolicy:     store.Spec.ReclaimPolicy,
		}
		labels[snapshotv1alpha1.SnapshotStoreLabel] = store.Name
	}
	return &snapshotv1alpha1.PodSnapshotContent{
		TypeMeta: metav1.TypeMeta{
			APIVersion: snapshotv1alpha1.GroupVersion.String(),
			Kind:       snapshotv1alpha1.KindPodSnapshotContent,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:       contentName,
			Finalizers: []string{maintenance.PodSnapshotContentArtifactCleanupFinalizer},
			Labels:     labels,
		},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{
				Namespace: snap.Namespace,
				Name:      snap.Name,
				UID:       snap.UID,
			},
			Source: &snapshotv1alpha1.PodSnapshotContentSource{
				PodRef:   snapshotv1alpha1.PodReference{Name: pod.Name, UID: pod.UID, Containers: snap.Spec.Source.PodRef.Containers},
				NodeName: pod.Spec.NodeName,
			},
			Storage:              storage,
			CheckpointRetryLimit: snap.Spec.CheckpointRetryLimit,
			Containers:           copyContainerSettings(snap.Spec.Containers),
			PodGroup:             snap.Spec.PodGroup.DeepCopy(),
		},
	}
}

// bindContent records the one-time binding of the created/adopted PodSnapshotContent. It writes
// the content before the PodSnapshot. If it stops between the two writes, the next reconcile
// adopts the content (ensurePodSnapshotContent, or bindLeftoverContent when the source pod or the
// store can no longer be used), finds the PodSnapshot listed, and completes the binding. The
// reverse order could leave a bound PodSnapshot that the content does not list. Mirroring the content's status is the bound path's
// job (mirrorBoundContent), driven by the content watch.
func (sr *PodSnapshotReconciler) bindContent(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent) (ctrl.Result, error) {
	if err := sr.addPodSnapshotToContent(ctx, snap, content); err != nil {
		return ctrl.Result{}, err
	}
	snap.Status.BoundPodSnapshotContentName = ptr.To(content.Name)
	if err := sr.Status().Update(ctx, snap); err != nil {
		return ctrl.Result{}, fmt.Errorf("record bound PodSnapshotContent %q: %w", content.Name, err)
	}
	return ctrl.Result{}, nil
}

// propagateStatus mirrors the bound PodSnapshotContent's status onto the PodSnapshot, defaulting to a
// Pending condition until the agent writes a result. It receives the content resolved by the bound
// path, so it never re-Gets it, and writes status only when a condition actually changed.
func (sr *PodSnapshotReconciler) propagateStatus(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent) (ctrl.Result, error) {
	var changed bool
	switch {
	case snapshotv1alpha1.IsPodSnapshotContentSucceeded(content):
		cond := meta.FindStatusCondition(content.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady)
		changed = sr.markReady(snap, cond.Reason, cond.Message)
	case snapshotv1alpha1.IsPodSnapshotContentFailed(content):
		cond := meta.FindStatusCondition(content.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
		changed = sr.markFailed(snap, cond.Reason, cond.Message)
	default:
		changed = sr.markPending(snap, "Pending", "Waiting for the node agent to take the snapshot")
	}

	if !changed {
		return ctrl.Result{}, nil
	}
	if err := sr.Status().Update(ctx, snap); err != nil {
		return ctrl.Result{}, fmt.Errorf("update snapshot status: %w", err)
	}
	return ctrl.Result{}, nil
}

// setCondition sets a status condition and reports whether it changed.
func (sr *PodSnapshotReconciler) setCondition(snap *snapshotv1alpha1.PodSnapshot, condType string, status metav1.ConditionStatus, reason, message string) bool {
	return meta.SetStatusCondition(&snap.Status.Conditions, metav1.Condition{
		Type:    condType,
		Status:  status,
		Reason:  reason,
		Message: message,
	})
}

// Ready and Failed are kept as a coherent, mutually-exclusive pair: at most one is True. Both
// False is the in-progress (Pending) state. markReady/markFailed set both ends so the snapshot can
// never report Ready=True and Failed=True simultaneously.

// markReady records terminal success: Ready=True, Failed=False.
func (sr *PodSnapshotReconciler) markReady(snap *snapshotv1alpha1.PodSnapshot, reason, message string) bool {
	changed := sr.setCondition(snap, snapshotv1alpha1.PodSnapshotConditionReady, metav1.ConditionTrue, reason, message)
	return sr.setCondition(snap, snapshotv1alpha1.PodSnapshotConditionFailed, metav1.ConditionFalse, reason, message) || changed
}

// markFailed records terminal failure: Failed=True, Ready=False. Failed is sticky (the reconcile
// short-circuits on a terminal snapshot, so it never transitions back to Ready).
func (sr *PodSnapshotReconciler) markFailed(snap *snapshotv1alpha1.PodSnapshot, reason, message string) bool {
	changed := sr.setCondition(snap, snapshotv1alpha1.PodSnapshotConditionFailed, metav1.ConditionTrue, reason, message)
	return sr.setCondition(snap, snapshotv1alpha1.PodSnapshotConditionReady, metav1.ConditionFalse, reason, message) || changed
}

// markPending records the in-progress state: Ready=False, Failed left absent (both-False). It never
// needs to clear Failed because Failed is terminal — isPodSnapshotTerminal short-circuits the reconcile
// before reaching here once Failed is set, so this is only hit while Failed is absent or False.
func (sr *PodSnapshotReconciler) markPending(snap *snapshotv1alpha1.PodSnapshot, reason, message string) bool {
	return sr.setCondition(snap, snapshotv1alpha1.PodSnapshotConditionReady, metav1.ConditionFalse, reason, message)
}

// recordPendingReason persists a Pending reason, writing status only when it changed.
func (sr *PodSnapshotReconciler) recordPendingReason(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, reason, message string) error {
	if !sr.markPending(snap, reason, message) {
		return nil
	}
	if err := sr.Status().Update(ctx, snap); err != nil {
		return fmt.Errorf("record pending reason %s: %w", reason, err)
	}
	return nil
}

// failPodSnapshot marks the PodSnapshot Failed terminally (Failed=True, Ready=False) and records
// an event.
func (sr *PodSnapshotReconciler) failPodSnapshot(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, reason string, cause error) (ctrl.Result, error) {
	sr.Recorder.Event(snap, corev1.EventTypeWarning, reason, cause.Error())
	sr.markFailed(snap, reason, cause.Error())
	if err := sr.Status().Update(ctx, snap); err != nil {
		return ctrl.Result{}, fmt.Errorf("mark snapshot failed: %w", err)
	}
	return ctrl.Result{}, nil
}

// handleDelete removes the PodSnapshot from its PodSnapshotContent and deletes the content when
// no other object uses it. It then drops the PodSnapshot finalizer. It does not wait until the
// content is gone: content that is being deleted takes no new user, and the artifact cleanup
// finalizer of the content removes the stored data without the PodSnapshot.
func (sr *PodSnapshotReconciler) handleDelete(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(snap, podSnapshotFinalizer) {
		return ctrl.Result{}, nil
	}

	// status.BoundPodSnapshotContentName is the authoritative record of the content we created;
	// cascade-delete keys off it (we do NOT reconstruct the name from the PodSnapshot UID, because
	// a future bring-your-own-content mode will let the content name diverge from podsnapshotcontent-
	// <uid>). If it is unset, a PodSnapshot with a source pod is not bound, so drop the finalizer.
	// A PodSnapshot that names a SharedSnapshot is looked up in the lists of the contents first.
	//
	// Accepted orphan risk (deemed acceptable, not guarded here): a content created via Create whose
	// status write did not land before the process crashed AND the PodSnapshot was deleted during
	// that downtime would leak. A future GC/cleanup policy will reclaim unbound content.
	contentName := ptr.Deref(snap.Status.BoundPodSnapshotContentName, "")
	if contentName == "" {
		// A PodSnapshot that names a SharedSnapshot can be in the list of a
		// content before its status names that content.
		var err error
		if contentName, err = sr.contentOfUnboundSharedPodSnapshot(ctx, snap); err != nil {
			return ctrl.Result{}, err
		}
		if contentName == "" {
			return ctrl.Result{}, sr.removeSnapshotFinalizer(ctx, snap)
		}
		// Save the name before removing the only record of the binding.
		// A retry must still find the content if the user check or delete fails.
		snap.Status.BoundPodSnapshotContentName = ptr.To(contentName)
		if err := sr.Status().Update(ctx, snap); err != nil {
			return ctrl.Result{}, fmt.Errorf("record bound PodSnapshotContent %q before deletion: %w", contentName, err)
		}
	}

	// The content is read from the API server, not from the cache. The cache of the content can
	// be behind the cache of the PodSnapshot. A cache that does not have the content yet would
	// release the PodSnapshot and leave the content with no object to delete it. A cache with an
	// old list would leave the entry of this PodSnapshot in the list.
	content := &snapshotv1alpha1.PodSnapshotContent{}
	if err := sr.NonCacheReadClient.Get(ctx, client.ObjectKey{Name: contentName}, content); apierrors.IsNotFound(err) {
		return ctrl.Result{}, sr.removeSnapshotFinalizer(ctx, snap)
	} else if err != nil {
		return ctrl.Result{}, fmt.Errorf("get PodSnapshotContent %q: %w", contentName, err)
	}
	// Content that is being deleted takes no new user, and nothing is written to it. Its
	// artifact cleanup finalizer can hold it for a while. The PodSnapshot does not wait for it.
	if !content.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, sr.removeSnapshotFinalizer(ctx, snap)
	}

	if err := sr.removeBoundPodSnapshot(ctx, snap, content); err != nil {
		return ctrl.Result{}, err
	}
	inUse, err := contentHasUser(ctx, sr.Client, sr.NonCacheReadClient, content, snap.UID)
	if err != nil {
		return ctrl.Result{}, err
	}
	if inUse {
		log.FromContext(ctx).V(1).Info("PodSnapshotContent has another user and is kept", "content", contentName)
		return ctrl.Result{}, sr.removeSnapshotFinalizer(ctx, snap)
	}

	// The precondition on the resource version makes the delete fail with a conflict when the
	// content changed after it was read, for example because a new user was added. The
	// PodSnapshot is then not released: the error runs the reconcile again, and the next pass
	// reads the content again.
	err = sr.Delete(ctx, content, client.Preconditions{UID: &content.UID, ResourceVersion: &content.ResourceVersion})
	if err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, fmt.Errorf("delete PodSnapshotContent %q: %w", contentName, err)
	}
	// The API server accepted the delete, so the content takes no new user.
	return ctrl.Result{}, sr.removeSnapshotFinalizer(ctx, snap)
}

func (sr *PodSnapshotReconciler) removeSnapshotFinalizer(ctx context.Context, snap *snapshotv1alpha1.PodSnapshot) error {
	original := snap.DeepCopy()
	controllerutil.RemoveFinalizer(snap, podSnapshotFinalizer)
	if err := sr.Patch(ctx, snap, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("remove snapshot finalizer: %w", err)
	}
	return nil
}

// SetupWithManager wires content and source-pod events to their PodSnapshots. The source-pod
// index keeps pod-event mapping namespace-scoped and avoids scanning all PodSnapshots.
func (sr *PodSnapshotReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if sr.NonCacheReadClient == nil {
		return errors.New("pod snapshot reconciler requires a non-cache read client")
	}
	if err := mgr.GetFieldIndexer().IndexField(
		context.Background(),
		&snapshotv1alpha1.PodSnapshot{},
		podSnapshotSourcePodNameField,
		podSnapshotSourcePodIndexValues,
	); err != nil {
		return fmt.Errorf("index PodSnapshots by source pod: %w", err)
	}
	if err := mgr.GetFieldIndexer().IndexField(
		context.Background(),
		&snapshotv1alpha1.PodSnapshot{},
		podSnapshotBoundContentField,
		podSnapshotBoundContentIndexValues,
	); err != nil {
		return fmt.Errorf("index PodSnapshots by bound content: %w", err)
	}
	if err := mgr.GetFieldIndexer().IndexField(
		context.Background(),
		&snapshotv1alpha1.PodSnapshot{},
		podSnapshotSharedSnapshotField,
		podSnapshotSharedSnapshotIndexValues,
	); err != nil {
		return fmt.Errorf("index PodSnapshots by SharedSnapshot: %w", err)
	}
	if err := mgr.GetFieldIndexer().IndexField(
		context.Background(),
		&snapshotv1alpha1.PodSnapshotContent{},
		contentBoundPodSnapshotField,
		contentBoundPodSnapshotIndexValues,
	); err != nil {
		return fmt.Errorf("index PodSnapshotContents by bound PodSnapshot: %w", err)
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&snapshotv1alpha1.PodSnapshot{}).
		Watches(
			&snapshotv1alpha1.PodSnapshotContent{},
			handler.EnqueueRequestsFromMapFunc(sr.contentToPodSnapshots),
		).
		Watches(
			&corev1.Pod{},
			handler.EnqueueRequestsFromMapFunc(sr.sourcePodToPodSnapshots),
			builder.WithPredicates(sourcePodCapturePredicate()),
		).
		Watches(
			&snapshotv1alpha1.SnapshotStore{},
			handler.EnqueueRequestsFromMapFunc(sr.storeToWaitingPodSnapshots),
		).
		Watches(
			&snapshotv1alpha1.SharedSnapshot{},
			handler.EnqueueRequestsFromMapFunc(sr.sharedSnapshotToPodSnapshots),
		).
		Complete(sr)
}

// storeToWaitingPodSnapshots returns the PodSnapshots that are not bound yet
// and use the store that changed.
func (sr *PodSnapshotReconciler) storeToWaitingPodSnapshots(ctx context.Context, obj client.Object) []reconcile.Request {
	store, ok := obj.(*snapshotv1alpha1.SnapshotStore)
	if !ok {
		return nil
	}
	snaps := &snapshotv1alpha1.PodSnapshotList{}
	if err := sr.List(ctx, snaps); err != nil {
		log.FromContext(ctx).Error(err, "Failed to list PodSnapshots for a SnapshotStore change", "store", store.Name)
		return nil
	}
	var requests []reconcile.Request
	for i := range snaps.Items {
		snap := &snaps.Items[i]
		// A PodSnapshot that names a SharedSnapshot names no store.
		if ptr.Deref(snap.Status.BoundPodSnapshotContentName, "") != "" || isPodSnapshotTerminal(snap) ||
			snap.Spec.Source.PodRef == nil {
			continue
		}
		name := snap.Spec.SnapshotStoreName
		if name == "" {
			name = sr.DefaultStoreName
		}
		if name == store.Name {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(snap)})
		}
	}
	return requests
}

func podSnapshotSourcePodIndexValues(obj client.Object) []string {
	snap, ok := obj.(*snapshotv1alpha1.PodSnapshot)
	// A PodSnapshot that names a SharedSnapshot has no source pod.
	if !ok || snap.Spec.Source.PodRef == nil || snap.Spec.Source.PodRef.Name == "" {
		return nil
	}
	return []string{snap.Spec.Source.PodRef.Name}
}

// sourcePodToPodSnapshots maps a pod event to PodSnapshots in the same namespace that pin that
// source name. UID validation remains in reconciliation so a same-name recreation wakes and fails
// a stale work order instead of being silently ignored.
func (sr *PodSnapshotReconciler) sourcePodToPodSnapshots(ctx context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		log.FromContext(ctx).Error(fmt.Errorf("expected *Pod, got %T", obj), "Failed to map source Pod to PodSnapshots")
		return nil
	}

	snaps := &snapshotv1alpha1.PodSnapshotList{}
	if err := sr.List(ctx, snaps,
		client.InNamespace(pod.Namespace),
		client.MatchingFields{podSnapshotSourcePodNameField: pod.Name},
	); err != nil {
		log.FromContext(ctx).Error(err, "Failed to list PodSnapshots for source Pod", "pod", client.ObjectKeyFromObject(pod))
		return nil
	}

	requests := make([]reconcile.Request, 0, len(snaps.Items))
	for i := range snaps.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&snaps.Items[i])})
	}
	return requests
}

// sourcePodCapturePredicate admits only events that can unblock initial binding or close a pending
// capture. Ordinary pod status churn does not need to re-read PodSnapshotContent.
func sourcePodCapturePredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, oldOK := e.ObjectOld.(*corev1.Pod)
			newPod, newOK := e.ObjectNew.(*corev1.Pod)
			if !oldOK || !newOK {
				return false
			}
			return oldPod.Spec.NodeName != newPod.Spec.NodeName ||
				oldPod.Status.Phase != newPod.Status.Phase ||
				(oldPod.DeletionTimestamp == nil) != (newPod.DeletionTimestamp == nil)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// podSnapshotContentToPodSnapshot returns the PodSnapshots that an event on a PodSnapshotContent
// wakes: the one in spec.snapshotRef, and each one in status.boundPodSnapshots. Imported content
// has no spec.snapshotRef. A PodSnapshot can be in both places: controller-runtime adds equal
// requests to the queue one time. It also takes the object out of a delete-event tombstone
// before it calls this function.
func podSnapshotContentToPodSnapshot(_ context.Context, obj client.Object) []reconcile.Request {
	content, ok := obj.(*snapshotv1alpha1.PodSnapshotContent)
	if !ok {
		return nil
	}
	var requests []reconcile.Request
	if ref := content.Spec.PodSnapshotRef; ref != nil {
		requests = append(requests, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name},
		})
	}
	for _, bound := range content.Status.BoundPodSnapshots {
		requests = append(requests, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: bound.Namespace, Name: bound.Name},
		})
	}
	return requests
}

// podSnapshotContentName composes the deterministic cluster-scoped PodSnapshotContent name from
// the PodSnapshot UID, following the Kubernetes convention for naming a cluster-scoped object
// bound to a namespaced one (a dynamically provisioned PV is pvc-<PVC.UID>; an external-snapshotter
// content is snapcontent-<VolumeSnapshot.UID>). The UID-derived name is collision-proof cluster-wide
// and stable for the PodSnapshot's lifetime, so re-reconcile after a partial create Gets the same
// content rather than creating a duplicate.
func podSnapshotContentName(snap *snapshotv1alpha1.PodSnapshot) string {
	return "podsnapshotcontent-" + string(snap.UID)
}
