// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// Re-emit waiting Events before they expire while the Pod is still waiting.
const restoreWaitingEventInterval = 10 * time.Minute

// +kubebuilder:rbac:groups=nvidia.com,resources=podgrouprestores,verbs=create;get;list;watch
// +kubebuilder:rbac:groups=nvidia.com,resources=podgroupsnapshots,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch

// PodGroupRestoreCreator makes sure a declared restore Pod has an attempt
// for its snapshot and group key.
type PodGroupRestoreCreator struct {
	client.Client
	Recorder         record.EventRecorder
	RestoreDeadline  time.Duration
	FormationTimeout time.Duration
}

// Reconcile derives the attempt from the cached declaration and snapshot.
// Concurrent creates use the same name. Their watch resolves a name race.
func (r *PodGroupRestoreCreator) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	pod, snapshot, declaration, err := readRestoreInputs(ctx, r.Client, req.NamespacedName)
	if err != nil || pod == nil {
		return ctrl.Result{}, err
	}

	existing := &snapshotv1alpha1.PodGroupRestore{}
	if snapshot != nil && snapshot.DeletionTimestamp.IsZero() {
		key := client.ObjectKey{Namespace: snapshot.Namespace, Name: podGroupRestoreName(snapshot.Name, snapshot.UID, declaration.GroupKey)}
		if err := r.Get(ctx, key, existing); err == nil {
			return r.reconcileExistingRestore(pod, existing, snapshot, declaration.MatchLabels), nil
		} else if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
	}

	if snapshot == nil || !snapshot.DeletionTimestamp.IsZero() {
		key := client.ObjectKey{Namespace: pod.Namespace, Name: declaration.SnapshotName}
		suffix := ""
		if snapshot != nil {
			suffix = ", which is being deleted"
		}
		r.Recorder.Eventf(pod, corev1.EventTypeNormal, podcontract.RestoreReasonSnapshotPending,
			"Waiting for PodGroupSnapshot %s%s", key, suffix)
		return ctrl.Result{RequeueAfter: restoreWaitingEventInterval}, nil
	}
	restore := r.newRestore(snapshot, declaration)
	err = r.Create(ctx, restore)
	if apierrors.IsAlreadyExists(err) {
		// A relist can miss an attempt that was created and deleted between watches.
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	return ctrl.Result{}, err
}

// readRestoreInputs returns a Pod only if it is unclaimed, not terminating,
// and declares a valid group restore. Its snapshot may be missing or deleting.
func readRestoreInputs(
	ctx context.Context, reader client.Reader, key client.ObjectKey,
) (*corev1.Pod, *snapshotv1alpha1.PodGroupSnapshot, podcontract.GroupRestoreDeclaration, error) {
	pod := &corev1.Pod{}
	if err := reader.Get(ctx, key, pod); err != nil {
		return nil, nil, podcontract.GroupRestoreDeclaration{}, client.IgnoreNotFound(err)
	}
	_, claimed, _ := podcontract.RestoreGroupClaimOf(pod.Annotations)
	if claimed || !pod.DeletionTimestamp.IsZero() {
		return nil, nil, podcontract.GroupRestoreDeclaration{}, nil
	}
	declaration, err := podcontract.ParseGroupRestoreDeclaration(pod.Annotations, pod.Labels)
	if err != nil {
		// The agent reports malformed declarations on the Pod.
		return nil, nil, podcontract.GroupRestoreDeclaration{}, nil
	}
	snapshot := &snapshotv1alpha1.PodGroupSnapshot{}
	key = client.ObjectKey{Namespace: pod.Namespace, Name: declaration.SnapshotName}
	if err := reader.Get(ctx, key, snapshot); err != nil {
		return pod, nil, declaration, client.IgnoreNotFound(err)
	}
	return pod, snapshot, declaration, nil
}

// reconcileExistingRestore reports why the existing attempt occupies the name.
func (r *PodGroupRestoreCreator) reconcileExistingRestore(
	pod *corev1.Pod, existing *snapshotv1alpha1.PodGroupRestore, snapshot *snapshotv1alpha1.PodGroupSnapshot, matchLabels map[string]string,
) ctrl.Result {
	if existing.Spec.SnapshotRef.Name != snapshot.Name || existing.Spec.SnapshotRef.UID != snapshot.UID ||
		!maps.Equal(existing.Spec.Selector.MatchLabels, matchLabels) {
		r.Recorder.Eventf(pod, corev1.EventTypeWarning, "PodGroupRestoreConflict",
			"PodGroupRestore %q already exists for a different snapshot or group key", existing.Name)
		return ctrl.Result{}
	}
	if restoreAcceptsPods(existing) {
		return ctrl.Result{}
	}
	r.Recorder.Eventf(pod, corev1.EventTypeNormal, podcontract.RestoreReasonGroupPending,
		"Waiting for PodGroupRestore %q to be removed before a new attempt can start", existing.Name)
	return ctrl.Result{RequeueAfter: restoreWaitingEventInterval}
}

// newRestore sets the immutable spec and the labels used to find the attempt.
func (r *PodGroupRestoreCreator) newRestore(
	snapshot *snapshotv1alpha1.PodGroupSnapshot, declaration podcontract.GroupRestoreDeclaration,
) *snapshotv1alpha1.PodGroupRestore {
	labels := maps.Clone(declaration.MatchLabels)
	labels[snapshotv1alpha1.PodGroupSnapshotLabel] = snapshot.Name
	return &snapshotv1alpha1.PodGroupRestore{
		ObjectMeta: metav1.ObjectMeta{
			Name:       podGroupRestoreName(snapshot.Name, snapshot.UID, declaration.GroupKey),
			Namespace:  snapshot.Namespace,
			Labels:     labels,
			Finalizers: []string{snapshotv1alpha1.PodGroupInUseFinalizer},
		},
		Spec: snapshotv1alpha1.PodGroupRestoreSpec{
			SnapshotRef:             snapshotv1alpha1.ObjectIdentity{Name: snapshot.Name, UID: snapshot.UID},
			Selector:                metav1.LabelSelector{MatchLabels: declaration.MatchLabels},
			FormationTimeoutSeconds: int64(r.FormationTimeout / time.Second),
			DeadlineSeconds:         int64(r.RestoreDeadline / time.Second),
		},
	}
}

// podGroupRestoreName uses the first 80 bits of SHA-256 over the snapshot UID
// and the canonical group key. Both formats must stay stable so the same
// group always finds its attempt, including after an operator upgrade.
func podGroupRestoreName(snapshot string, uid types.UID, groupKey string) string {
	hash := sha256.Sum256([]byte(string(uid) + "\n" + groupKey))
	return snapshot + "-" + hex.EncodeToString(hash[:10])
}

// groupRestorePodPredicate wakes the creator when a Pod declares or changes
// its restore group. The Pod's status does not affect creation.
func groupRestorePodPredicate() predicate.Predicate {
	hasSource := func(pod client.Object) bool {
		return strings.TrimSpace(pod.GetAnnotations()[podcontract.RestoreFromGroupAnnotation]) != ""
	}
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return hasSource(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return hasSource(e.ObjectNew) && (!maps.Equal(e.ObjectOld.GetAnnotations(), e.ObjectNew.GetAnnotations()) ||
				!maps.Equal(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()))
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// SetupWithManager wakes waiting Pods when their snapshot appears or an attempt
// is created, stops accepting Pods, or releases its name.
func (r *PodGroupRestoreCreator) SetupWithManager(mgr ctrl.Manager) error {
	snapshotEvents := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		return r.podsRestoringSnapshot(ctx, client.ObjectKeyFromObject(obj))
	})
	restoreEvents := handler.EnqueueRequestsFromMapFunc(r.restoreToPods)
	return ctrl.NewControllerManagedBy(mgr).
		Named("podgrouprestore-creator").
		For(&corev1.Pod{}, builder.WithPredicates(groupRestorePodPredicate())).
		Watches(&snapshotv1alpha1.PodGroupSnapshot{}, handler.Funcs{CreateFunc: snapshotEvents.Create}).
		Watches(&snapshotv1alpha1.PodGroupRestore{}, restoreEvents, builder.WithPredicates(predicate.Funcs{
			UpdateFunc: func(e event.UpdateEvent) bool {
				return restoreAcceptsPods(e.ObjectOld.(*snapshotv1alpha1.PodGroupRestore)) &&
					!restoreAcceptsPods(e.ObjectNew.(*snapshotv1alpha1.PodGroupRestore))
			},
		})).
		Complete(r)
}

// restoreToPods wakes Pods waiting on this attempt's name, including a foreign
// attempt that occupies a name derived from another snapshot.
func (r *PodGroupRestoreCreator) restoreToPods(ctx context.Context, obj client.Object) []reconcile.Request {
	restore := obj.(*snapshotv1alpha1.PodGroupRestore)
	name := restore.Spec.SnapshotRef.Name
	if split := strings.LastIndexByte(restore.Name, '-'); split > 0 && len(restore.Name)-split-1 == 20 {
		if _, err := hex.DecodeString(restore.Name[split+1:]); err == nil {
			name = restore.Name[:split]
		}
	}
	return r.podsRestoringSnapshot(ctx, client.ObjectKey{Namespace: restore.Namespace, Name: name})
}

// podsRestoringSnapshot uses the cache index to look up Pods in a snapshot's namespace.
func (r *PodGroupRestoreCreator) podsRestoringSnapshot(ctx context.Context, key client.ObjectKey) []reconcile.Request {
	return listRequests(ctx, r.Client, &corev1.PodList{}, client.InNamespace(key.Namespace),
		client.MatchingFields{podGroupRestoreSourceField: key.Name})
}
