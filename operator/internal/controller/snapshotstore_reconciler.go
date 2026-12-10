// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/storageprobe"
)

const (
	// SnapshotStoreProtectionFinalizer keeps a store while content uses it.
	SnapshotStoreProtectionFinalizer = "nvidia.com/snapshotstore-protection"

	ReasonStoreReachable         = "StoreReachable"
	ReasonInvalidLocation        = "InvalidLocation"
	ReasonDuplicateStore         = "DuplicateStore"
	ReasonClaimNotMounted        = "ClaimNotMounted"
	ReasonStoreUnreachable       = "StoreUnreachable"
	ReasonCredentialsUnavailable = "CredentialsUnavailable"
	// ReasonRestoreSettingsMismatch is on an S3 store whose CA bundle differs
	// from the one PageBroker started with. The native restore engine trusts
	// only the startup bundle, so such a store could checkpoint and never
	// restore.
	ReasonRestoreSettingsMismatch = "RestoreSettingsMismatch"
	// ReasonStoreTerminating is on a store that is being deleted while
	// content uses it.
	ReasonStoreTerminating = "StoreTerminating"

	defaultStoreCheckInterval = 10 * time.Minute
	defaultStoreCheckTimeout  = 2 * time.Minute
	storeRetryBase            = 10 * time.Second
	storeRetryMax             = 5 * time.Minute
	// agentRoleRetryInterval is the wait after a failed Role update on a store
	// that is Ready.
	agentRoleRetryInterval = 30 * time.Second
	// storeTerminatingRecheck is a backstop; a deleted content wakes the
	// store at once.
	storeTerminatingRecheck = 5 * time.Minute
	storeWorkers            = 4
)

// SnapshotStoreReconciler sets the store ID and the Ready condition of
// each store. A store is Ready when its location is valid, no earlier store
// has the same location, and a test object can be written, read, listed and
// deleted there. A finalizer keeps a store while content uses it.
// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotstores,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotstores/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotstores/finalizers,verbs=update
// +kubebuilder:rbac:groups=nvidia.com,resources=podsnapshotcontents,verbs=list
// +kubebuilder:rbac:groups="",resources=secrets;configmaps,verbs=get;list;watch
type SnapshotStoreReconciler struct {
	client.Client
	// APIReader reads without a cache.
	APIReader client.Reader
	Recorder  record.EventRecorder
	Prober    storageprobe.Prober

	// Namespace is the Snapshot namespace.
	Namespace string
	ClusterID string
	// DefaultStoreName is the only store reconciled while binding is off.
	DefaultStoreName string
	BindingEnabled   bool
	// MountPath returns the mount path of a claim.
	MountPath func(claimName string) (string, bool)
	// StartupCABundle is the CA bundle that PageBroker started with. Empty
	// means the system roots.
	StartupCABundle func() ([]byte, error)
	// AgentAccess keeps the Role that lets the agent read the Secret of a store.
	// Nil leaves the Role alone.
	AgentAccess *AgentStoreAccess

	CheckInterval time.Duration
	CheckTimeout  time.Duration

	mu       sync.Mutex
	failures map[string]int
}

func (r *SnapshotStoreReconciler) SetupWithManager(mgr ctrl.Manager) error {
	createOrDelete := predicate.Funcs{
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	deleteOnly := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("snapshotstore").
		WithOptions(controller.Options{MaxConcurrentReconciles: storeWorkers}).
		For(&snapshotv1alpha1.SnapshotStore{}, builder.WithPredicates(storeSpecOrDeletionChanged)).
		Watches(&snapshotv1alpha1.SnapshotStore{},
			handler.EnqueueRequestsFromMapFunc(r.storesToRecheck), builder.WithPredicates(createOrDelete)).
		Watches(&snapshotv1alpha1.PodSnapshotContent{},
			handler.EnqueueRequestsFromMapFunc(r.storesOfContent), builder.WithPredicates(deleteOnly)).
		Watches(&corev1.Secret{}, r.referenceHandler(r.storesUsingSecret), builder.OnlyMetadata).
		Watches(&corev1.ConfigMap{}, r.referenceHandler(r.storesUsingConfigMap), builder.OnlyMetadata).
		Complete(r)
}

// storeSpecOrDeletionChanged drops updates that change only status or
// metadata, so the controller's own status write does not queue the store
// ahead of its retry delay.
var storeSpecOrDeletionChanged = predicate.Funcs{
	UpdateFunc: func(e event.UpdateEvent) bool {
		if e.ObjectOld == nil || e.ObjectNew == nil {
			return false
		}
		return e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() ||
			e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero()
	},
}

func (r *SnapshotStoreReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	store := &snapshotv1alpha1.SnapshotStore{}
	if err := r.Get(ctx, req.NamespacedName, store); err != nil {
		r.forget(req.Name)
		if apierrors.IsNotFound(err) {
			// A deleted store no longer needs its Secret to be readable.
			return ctrl.Result{}, r.AgentAccess.Ensure(ctx)
		}
		return ctrl.Result{}, err
	}
	if !store.DeletionTimestamp.IsZero() {
		return r.reconcileDeletion(ctx, store)
	}
	if !r.reconciled(store.Name) {
		// A store that is not reconciled still names a Secret and a CA bundle that the agent reads.
		return ctrl.Result{}, r.AgentAccess.Ensure(ctx)
	}
	if err := r.addFinalizer(ctx, store); err != nil {
		return ctrl.Result{}, err
	}
	// The Role follows the references that stores declare. It is refreshed before any exit, so a
	// store that changed its Secret and then fails a check no longer keeps the grant of the old one.
	roleErr := r.AgentAccess.Ensure(ctx)
	if roleErr != nil {
		log.FromContext(ctx).Error(roleErr, "Unable to refresh the agent Role", "store", store.Name)
	}

	storeID, err := storeIDOf(store, r.Namespace)
	if err != nil {
		return r.fail(ctx, store, "", ReasonInvalidLocation, err.Error(), false)
	}
	duplicateOf, err := r.earlierStoreAtTheSameLocation(ctx, store, storeID)
	if err != nil {
		return ctrl.Result{}, err
	}
	if duplicateOf != "" {
		return r.fail(ctx, store, storeID, ReasonDuplicateStore,
			fmt.Sprintf("store %q, created earlier, has the same location", duplicateOf), false)
	}

	nestedIn, err := r.earlierStoreThatContains(ctx, store)
	if err != nil {
		return ctrl.Result{}, err
	}
	if nestedIn != "" {
		return r.fail(ctx, store, storeID, ReasonInvalidLocation,
			fmt.Sprintf("the location is inside the artifacts directory of store %q, created earlier", nestedIn), false)
	}

	reason, message := r.checkStore(ctx, store)
	if reason != "" {
		return r.fail(ctx, store, storeID, reason, message, true)
	}
	// The agent must read the Secret and the CA bundle that the store names before any binding uses
	// the store. A store that names neither needs no grant, so a failed Role update leaves it Ready.
	// The failure count stays until the Role works, so a persistent failure backs off.
	if roleErr != nil && namesObjectForTheAgent(store) {
		return r.fail(ctx, store, storeID, ReasonCredentialsUnavailable,
			"the agent Role could not be updated, so the agent cannot read the Secret or the CA bundle of the store", true)
	}
	r.forget(store.Name)
	if err := r.setReady(ctx, store, storeID, metav1.ConditionTrue, ReasonStoreReachable,
		"a test object was written, read, listed and deleted in the store"); err != nil {
		return ctrl.Result{}, err
	}
	// A failed Role update can leave a grant that no store needs, so the next
	// refresh does not wait for a full check interval.
	requeue := r.checkInterval()
	if roleErr != nil {
		requeue = min(requeue, agentRoleRetryInterval)
	}
	return ctrl.Result{RequeueAfter: requeue}, nil
}

func (r *SnapshotStoreReconciler) reconciled(name string) bool {
	return r.BindingEnabled || name == r.DefaultStoreName
}

func (r *SnapshotStoreReconciler) addFinalizer(ctx context.Context, store *snapshotv1alpha1.SnapshotStore) error {
	base := store.DeepCopy()
	if !controllerutil.AddFinalizer(store, SnapshotStoreProtectionFinalizer) {
		return nil
	}
	return r.Patch(ctx, store, client.MergeFrom(base))
}

func (r *SnapshotStoreReconciler) fail(ctx context.Context, store *snapshotv1alpha1.SnapshotStore,
	storeID, reason, message string, retry bool,
) (ctrl.Result, error) {
	previousReason := readyReason(store)
	if err := r.setReady(ctx, store, storeID, metav1.ConditionFalse, reason, message); err != nil {
		return ctrl.Result{}, err
	}
	if previousReason != reason {
		r.Recorder.Event(store, corev1.EventTypeWarning, reason, message)
	}
	if !retry {
		return ctrl.Result{}, nil
	}
	return ctrl.Result{RequeueAfter: r.nextRetry(store.Name)}, nil
}

func readyReason(store *snapshotv1alpha1.SnapshotStore) string {
	if cond := meta.FindStatusCondition(store.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady); cond != nil {
		return cond.Reason
	}
	return ""
}

// setReady writes the store ID and the Ready condition. An empty store ID
// clears a stale one.
func (r *SnapshotStoreReconciler) setReady(ctx context.Context, store *snapshotv1alpha1.SnapshotStore,
	storeID string, status metav1.ConditionStatus, reason, message string,
) error {
	base := store.DeepCopy()
	store.Status.StoreID = storeID
	meta.SetStatusCondition(&store.Status.Conditions, metav1.Condition{
		Type:               snapshotv1alpha1.PodSnapshotConditionReady,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: store.Generation,
	})
	if reflect.DeepEqual(base.Status, store.Status) {
		return nil
	}
	return r.Status().Patch(ctx, store, client.MergeFrom(base))
}

func (r *SnapshotStoreReconciler) checkInterval() time.Duration {
	if r.CheckInterval > 0 {
		return r.CheckInterval
	}
	return defaultStoreCheckInterval
}

func (r *SnapshotStoreReconciler) checkTimeout() time.Duration {
	if r.CheckTimeout > 0 {
		return r.CheckTimeout
	}
	return defaultStoreCheckTimeout
}
