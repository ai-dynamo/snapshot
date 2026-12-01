// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// errPodSnapshotNameConflict marks an existing PodSnapshot at the SnapshotJob's
// deterministic name that is not owned by this SnapshotJob — a terminal name
// collision, not a cache race.
var errPodSnapshotNameConflict = errors.New("existing PodSnapshot is not owned by this SnapshotJob")

// sourcePodRequeueBackstop is only a safety net for a missed Job event; the
// owned-Job watch is the normal signal that a source Pod may now exist.
const sourcePodRequeueBackstop = 30 * time.Second

// createPodSnapshotForSourceJob waits for the source Pod, then creates the
// deterministic PodSnapshot. The lookup is cache-first: waiting is reversible,
// so a cached miss just requeues (the caller already ruled out a terminal Job).
func (r *SnapshotJobReconciler) createPodSnapshotForSourceJob(ctx context.Context, sj *snapshotv1alpha1.SnapshotJob, job *batchv1.Job) (snapshotJobObservation, ctrl.Result, error) {
	observed := snapshotJobObservation{job: job}
	pod, found, err := findSourcePod(ctx, r.Client, job)
	if err != nil {
		return snapshotJobObservation{}, ctrl.Result{}, fmt.Errorf("find source pod for Job %q: %w", job.Name, err)
	}
	if !found {
		observed.sourcePodMissing = true
		return observed, ctrl.Result{RequeueAfter: sourcePodRequeueBackstop}, nil
	}

	desired, failure := desiredPodSnapshot(sj, pod)
	if failure != nil {
		observed.failure = failure
		return observed, ctrl.Result{}, nil
	}
	snap, err := r.createPodSnapshot(ctx, sj, desired)
	if errors.Is(err, errPodSnapshotNameConflict) {
		observed.failure = &snapshotJobFailure{reason: snapshotv1alpha1.ReasonPodSnapshotNameConflict, cause: err}
		return observed, ctrl.Result{}, nil
	}
	if err != nil {
		return snapshotJobObservation{}, ctrl.Result{}, err
	}

	observed.podSnapshot = snap
	return observed, ctrl.Result{}, nil
}

// findSourcePod returns the source Job's pod and whether it exists yet. A
// successful list with no controlled Pod is expected pending domain state, not
// an API NotFound error. This is a read triggered by a Job status change, not a
// pod watch — the controller does not watch pods (design: "SnapshotJob observes
// the Job, not the Pod, for failure status").
func findSourcePod(ctx context.Context, reader client.Reader, job *batchv1.Job) (*corev1.Pod, bool, error) {
	var pods corev1.PodList
	if err := reader.List(ctx, &pods,
		client.InNamespace(job.Namespace),
		client.MatchingLabels{batchv1.JobNameLabel: job.Name},
	); err != nil {
		return nil, false, err
	}
	return controlledPodForJob(pods.Items, job)
}

// findSourcePodConfirmed resolves the source pod cache-first, only paying for
// a live read when accept reports the cached result cannot be trusted for
// what the caller does next. accept sees the cached (pod, found) and returns
// whether that result is safe to act on as-is; returning false triggers one
// authoritative re-read via nonCache, whose result is returned unconditionally
// (accept is not consulted again — the live read is always trusted).
func findSourcePodConfirmed(
	ctx context.Context,
	cache, nonCache client.Reader,
	job *batchv1.Job,
	accept func(pod *corev1.Pod, found bool) bool,
) (*corev1.Pod, bool, error) {
	pod, found, err := findSourcePod(ctx, cache, job)
	if err != nil {
		return nil, false, err
	}
	if accept(pod, found) {
		return pod, found, nil
	}
	return findSourcePod(ctx, nonCache, job)
}

// controlledPodForJob selects the Pod controlled by job from the label-matched
// candidates and rejects the invalid case where the Job controls multiple Pods.
func controlledPodForJob(pods []corev1.Pod, job *batchv1.Job) (*corev1.Pod, bool, error) {
	var controlledPod *corev1.Pod
	controlledCount := 0
	for i := range pods {
		pod := &pods[i]
		if metav1.IsControlledBy(pod, job) {
			controlledPod = pod
			controlledCount++
		}
	}
	switch controlledCount {
	case 0:
		return nil, false, nil
	case 1:
		return controlledPod, true, nil
	default:
		return nil, false, fmt.Errorf("source Job %q controls %d pods; expected exactly one", job.Name, controlledCount)
	}
}

// findOwnedPodSnapshot returns the PodSnapshot at this SnapshotJob's deterministic
// namespace/name and verifies that it belongs to this SnapshotJob incarnation.
// Differently named objects are unrelated even if they carry the same owner
// labels; a same-name object with mismatched ownership is a terminal conflict.
func (r *SnapshotJobReconciler) findOwnedPodSnapshot(ctx context.Context, sj *snapshotv1alpha1.SnapshotJob) (*snapshotv1alpha1.PodSnapshot, error) {
	return readOwnedPodSnapshot(ctx, r.Client, sj)
}

func (r *SnapshotJobReconciler) readAuthoritativeOwnedPodSnapshot(ctx context.Context, sj *snapshotv1alpha1.SnapshotJob) (*snapshotv1alpha1.PodSnapshot, error) {
	snap, err := readOwnedPodSnapshot(ctx, r.NonCacheReadClient, sj)
	if err != nil {
		return nil, fmt.Errorf("authoritatively read recorded PodSnapshot %q: %w", sj.Name, err)
	}
	return snap, nil
}

func readOwnedPodSnapshot(ctx context.Context, reader client.Reader, sj *snapshotv1alpha1.SnapshotJob) (*snapshotv1alpha1.PodSnapshot, error) {
	snap := &snapshotv1alpha1.PodSnapshot{}
	if err := reader.Get(ctx, client.ObjectKey{Namespace: sj.Namespace, Name: sj.Name}, snap); err != nil {
		return nil, err
	}
	if err := validatePodSnapshotOwnership(sj, snap); err != nil {
		return nil, err
	}
	return snap, nil
}

// validatePodSnapshotForAdoption closes the create/status-write crash window.
// Before the child UID has been persisted, mutable owner labels are insufficient:
// the immutable source identity must also match the Pod controlled by this Job.
func (r *SnapshotJobReconciler) validatePodSnapshotForAdoption(ctx context.Context, sj *snapshotv1alpha1.SnapshotJob, job *batchv1.Job, snap *snapshotv1alpha1.PodSnapshot) (*snapshotJobFailure, error) {
	pod, found, err := findSourcePod(ctx, r.NonCacheReadClient, job)
	if err != nil {
		return nil, fmt.Errorf("find source Pod before adopting PodSnapshot %q: %w", snap.Name, err)
	}
	if !found {
		return &snapshotJobFailure{
			reason: snapshotv1alpha1.ReasonPodSnapshotNameConflict,
			cause: fmt.Errorf("cannot safely adopt PodSnapshot %q because its source Pod is no longer available",
				snap.Name),
		}, nil
	}

	desired, failure := desiredPodSnapshot(sj, pod)
	if failure != nil {
		return failure, nil
	}
	if !podSnapshotHasExpectedIdentity(snap, desired) {
		return &snapshotJobFailure{
			reason: snapshotv1alpha1.ReasonPodSnapshotNameConflict,
			cause: fmt.Errorf("existing PodSnapshot %q does not carry the immutable source identity expected for this SnapshotJob",
				snap.Name),
		}, nil
	}
	return nil, nil
}

// desiredPodSnapshot builds the PodSnapshot that a SnapshotJob wants for its
// source Pod, for creation and for adoption alike. The spec is immutable, so a
// template the controller refuses stays refused: the refusal fails the
// SnapshotJob with InvalidSpec instead of retrying.
func desiredPodSnapshot(sj *snapshotv1alpha1.SnapshotJob, pod *corev1.Pod) (*snapshotv1alpha1.PodSnapshot, *snapshotJobFailure) {
	snap, err := buildPodSnapshot(sj, pod)
	if err != nil {
		return nil, &snapshotJobFailure{reason: snapshotv1alpha1.ReasonInvalidSpec, cause: err}
	}
	return snap, nil
}

// buildPodSnapshot constructs the desired PodSnapshot for a SnapshotJob's source
// pod. The name is the SnapshotJob's own name (bounded by the same DNS-1123
// validation already applied to the source Job); SnapshotJobOwnerLabel is the
// lookup key. The source pod's UID is pinned so PodSnapshotReconciler rejects a
// same-named recreation instead of capturing the wrong workload.
//
// Deliberately no ownerReference: SnapshotJob does not own PodSnapshot or
// PodSnapshotContent — artifacts must outlive the SnapshotJob, and a controller
// ownerRef would make Kubernetes GC delete this artifact along with its owner.
func buildPodSnapshot(sj *snapshotv1alpha1.SnapshotJob, pod *corev1.Pod) (*snapshotv1alpha1.PodSnapshot, error) {
	targetContainers := sj.Spec.PodSnapshotTemplate.TargetContainers
	if _, err := snapshotJobTargetContainer(sj); err != nil {
		return nil, err
	}
	labels, annotations, err := podSnapshotTemplateMetadata(sj)
	if err != nil {
		return nil, err
	}
	return &snapshotv1alpha1.PodSnapshot{
		TypeMeta: metav1.TypeMeta{
			APIVersion: snapshotv1alpha1.GroupVersion.String(),
			Kind:       snapshotv1alpha1.KindPodSnapshot,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:        sj.Name,
			Namespace:   sj.Namespace,
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: snapshotv1alpha1.PodSnapshotSpec{
			Source: snapshotv1alpha1.PodSnapshotSource{
				PodRef: snapshotv1alpha1.PodReference{
					Name:       pod.Name,
					UID:        pod.UID,
					Containers: slices.Clone(targetContainers),
				},
			},
			CheckpointRetryLimit: sj.Spec.PodSnapshotTemplate.CheckpointRetryLimit,
			Containers:           copyContainerSettings(sj.Spec.PodSnapshotTemplate.Containers),
		},
	}, nil
}

func podSnapshotTemplateMetadata(sj *snapshotv1alpha1.SnapshotJob) (map[string]string, map[string]string, error) {
	if err := validatePodSnapshotTemplateMetadata(sj); err != nil {
		return nil, nil, err
	}
	metadata := sj.Spec.PodSnapshotTemplate.Metadata
	var labels, annotations map[string]string
	if metadata != nil {
		labels = maps.Clone(metadata.Labels)
		annotations = maps.Clone(metadata.Annotations)
	}
	if labels == nil {
		labels = make(map[string]string, 2)
	}
	labels[snapshotv1alpha1.SnapshotJobOwnerLabel] = sj.Name
	labels[snapshotv1alpha1.SnapshotJobOwnerUIDLabel] = string(sj.UID)
	if sj.Spec.NonTargetArtifacts != nil {
		if annotations == nil {
			annotations = make(map[string]string)
		}
		annotations[podcontract.NonTargetArtifactContainersAnnotation] = strings.Join(sj.Spec.NonTargetArtifacts.Containers, ",")
	} else if nonTargets, legacy := sj.Spec.PodTemplate.Annotations[podcontract.NonTargetArtifactContainersAnnotation]; legacy {
		if annotations == nil {
			annotations = make(map[string]string)
		}
		annotations[podcontract.NonTargetArtifactContainersAnnotation] = nonTargets
	}
	return labels, annotations, nil
}

// createPodSnapshot creates desired, this SnapshotJob's PodSnapshot. The caller
// has confirmed via findOwnedPodSnapshot that none exists, so this is a pure
// create. On AlreadyExists the object at the deterministic name is classified:
// cache lag (ours) is adopted; a foreign owner is terminal.
func (r *SnapshotJobReconciler) createPodSnapshot(ctx context.Context, sj *snapshotv1alpha1.SnapshotJob, desired *snapshotv1alpha1.PodSnapshot) (*snapshotv1alpha1.PodSnapshot, error) {
	if err := r.Create(ctx, desired); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return r.classifyExistingPodSnapshot(ctx, sj, desired, err)
		}
		r.Recorder.Event(sj, corev1.EventTypeWarning, "PodSnapshotCreateFailed", err.Error())
		return nil, fmt.Errorf("create PodSnapshot %q: %w", desired.Name, err)
	}
	return desired, nil
}

// classifyExistingPodSnapshot resolves what holds the SnapshotJob's deterministic
// PodSnapshot name after a Create AlreadyExists. Cache lag (the object is ours
// but the informer hasn't synced) is harmless: return the existing object so the
// caller can observe it without an extra reconcile. A foreign owner is a
// permanent name collision: return errPodSnapshotNameConflict (terminal). A
// re-read NotFound means the cache is still behind: surface the original
// AlreadyExists so the caller requeues.
func (r *SnapshotJobReconciler) classifyExistingPodSnapshot(ctx context.Context, sj *snapshotv1alpha1.SnapshotJob, desired *snapshotv1alpha1.PodSnapshot, createErr error) (*snapshotv1alpha1.PodSnapshot, error) {
	existing := &snapshotv1alpha1.PodSnapshot{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(desired), existing); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("PodSnapshot %q already exists but is not yet in cache, requeueing: %w", desired.Name, createErr)
		}
		return nil, fmt.Errorf("get existing PodSnapshot %q: %w", desired.Name, err)
	}
	if err := validatePodSnapshotOwnership(sj, existing); err != nil {
		return nil, err
	}
	if !podSnapshotHasExpectedIdentity(existing, desired) {
		return nil, fmt.Errorf("%w: PodSnapshot %q does not match the expected source identity",
			errPodSnapshotNameConflict, desired.Name)
	}
	return existing, nil
}

func validatePodSnapshotOwnership(sj *snapshotv1alpha1.SnapshotJob, snap *snapshotv1alpha1.PodSnapshot) error {
	if !podSnapshotBelongsToSnapshotJob(snap, sj) {
		return fmt.Errorf("%w: PodSnapshot %q belongs to a different SnapshotJob incarnation",
			errPodSnapshotNameConflict, snap.Name)
	}
	if expectedUID := sj.Status.PodSnapshotUID; expectedUID != "" && snap.UID != expectedUID {
		return fmt.Errorf("%w: PodSnapshot %q was replaced: found uid %q, expected %q",
			errPodSnapshotNameConflict, snap.Name, snap.UID, expectedUID)
	}
	return nil
}

func podSnapshotHasExpectedIdentity(actual, desired *snapshotv1alpha1.PodSnapshot) bool {
	actualSource := actual.Spec.Source.PodRef
	desiredSource := desired.Spec.Source.PodRef
	if actualSource.Name != desiredSource.Name || actualSource.UID != desiredSource.UID ||
		len(actualSource.Containers) != len(desiredSource.Containers) ||
		!ptr.Equal(actual.Spec.PodGroup, desired.Spec.PodGroup) {
		return false
	}
	for i := range actualSource.Containers {
		if actualSource.Containers[i] != desiredSource.Containers[i] {
			return false
		}
	}
	return true
}

func podSnapshotBelongsToSnapshotJob(snap *snapshotv1alpha1.PodSnapshot, sj *snapshotv1alpha1.SnapshotJob) bool {
	return snap.Labels[snapshotv1alpha1.SnapshotJobOwnerLabel] == sj.Name &&
		snap.Labels[snapshotv1alpha1.SnapshotJobOwnerUIDLabel] == string(sj.UID)
}

// mapPodSnapshotToSnapshotJob maps the already-unwrapped client.Object back to
// its SnapshotJob via SnapshotJobOwnerLabel.
func mapPodSnapshotToSnapshotJob(ctx context.Context, obj client.Object) []reconcile.Request {
	ref, err := snapshotJobOwnerFromPodSnapshotObj(obj)
	if err != nil {
		log.FromContext(ctx).Error(err, "Failed to map PodSnapshot to SnapshotJob")
		return nil
	}
	if ref.Name == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: ref}}
}

// snapshotJobOwnerFromPodSnapshotObj extracts the owning SnapshotJob's
// namespace/name. controller-runtime unwraps delete tombstones before invoking
// EnqueueRequestsFromMapFunc.
func snapshotJobOwnerFromPodSnapshotObj(obj client.Object) (types.NamespacedName, error) {
	snap, ok := obj.(*snapshotv1alpha1.PodSnapshot)
	if !ok {
		return types.NamespacedName{}, fmt.Errorf("expected *PodSnapshot, got %T", obj)
	}
	return types.NamespacedName{Namespace: snap.Namespace, Name: snap.Labels[snapshotv1alpha1.SnapshotJobOwnerLabel]}, nil
}
