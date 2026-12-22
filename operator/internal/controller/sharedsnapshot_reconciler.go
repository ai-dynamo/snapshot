// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/maintenance"
)

const (
	// sharedSnapshotFinalizer keeps a SharedSnapshot until the operator removed
	// it from its content and deleted content that has no other user.
	sharedSnapshotFinalizer = "nvidia.com/sharedsnapshot-content-release"

	// importedContentNamePrefix starts the name of content that an import
	// creates. A hash of the store ID and the artifact handles follows it.
	importedContentNamePrefix = "podsnapshotcontent-import-"

	// defaultArtifactCheckTimeout bounds the check of the artifact handles of
	// one SharedSnapshot in the store.
	defaultArtifactCheckTimeout = 30 * time.Second

	// ReasonSnapshotReady is on a SharedSnapshot whose content is Ready.
	ReasonSnapshotReady = "SnapshotReady"
	// ReasonContentNotReady means that the content exists and is not Ready.
	ReasonContentNotReady = "ContentNotReady"
	// ReasonContentNotUsable means that the content cannot serve the
	// SharedSnapshot, or that it is gone and cannot be created again.
	ReasonContentNotUsable = "ContentNotUsable"
	// ReasonContainerSettingsDiffer means that the content of the artifact has
	// other container settings than the SharedSnapshot.
	ReasonContainerSettingsDiffer = "ContainerSettingsDiffer"
	// ReasonSharedSnapshotLimitReached means that the content already lists the
	// maximum number of SharedSnapshots.
	ReasonSharedSnapshotLimitReached = "SharedSnapshotLimitReached"
	// ReasonArtifactNotFound means that the store holds no complete snapshot
	// at an artifact handle.
	ReasonArtifactNotFound = "ArtifactNotFound"
	// ReasonArtifactHandleInvalid means that an artifact handle does not name
	// the artifact of a container.
	ReasonArtifactHandleInvalid = "ArtifactHandleInvalid"
	// ReasonArtifactFound is on imported content that the operator marked
	// Ready: the store holds the snapshot at each artifact handle.
	ReasonArtifactFound = "ArtifactFound"

	// contentArtifactField indexes PodSnapshotContents by the store ID and the
	// artifact handle of each published artifact.
	contentArtifactField = "status.storage.artifacts.storeAndHandle"
	// sharedSnapshotHandleField indexes SharedSnapshots by the artifact handles
	// of source.storage.
	sharedSnapshotHandleField = "spec.source.storage.artifacts.artifactHandle"
	// sharedSnapshotStoreField indexes SharedSnapshots by the SnapshotStore of
	// source.storage. An empty name is indexed as the default store.
	sharedSnapshotStoreField = "spec.source.storage.snapshotStoreName"
)

// artifactChecker reports whether a store holds a complete artifact at an
// artifact handle. The maintenance queue is the implementation.
type artifactChecker interface {
	ArtifactExists(ctx context.Context, store *snapshotv1alpha1.SnapshotStore, handle string) (bool, error)
}

// SharedSnapshotReconciler resolves a SharedSnapshot to a PodSnapshotContent
// and reports the result in the Ready condition.
//
// source.storage imports a snapshot by its artifact handles. The content is
// the one that already has the same store and handles, or new content with no
// source pod. The operator marks new content Ready when the store holds the
// artifact at each handle.
//
// source.podSnapshotRef shares the snapshot of a PodSnapshot of this cluster.
// The content is the one that the PodSnapshot is bound to.
// +kubebuilder:rbac:groups=nvidia.com,resources=sharedsnapshots,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=nvidia.com,resources=sharedsnapshots/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=nvidia.com,resources=sharedsnapshots/finalizers,verbs=update
// +kubebuilder:rbac:groups=nvidia.com,resources=podsnapshotcontents,verbs=create;get;list;watch;delete
// +kubebuilder:rbac:groups=nvidia.com,resources=podsnapshotcontents/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotstores,verbs=get;list;watch
// +kubebuilder:rbac:groups=nvidia.com,resources=podsnapshots,verbs=get;list;watch
type SharedSnapshotReconciler struct {
	client.Client
	// APIReader reads without a cache.
	APIReader client.Reader
	// Artifacts checks whether a store holds the artifact at a handle.
	Artifacts artifactChecker
	// ArtifactCheckTimeout bounds the artifact check of one SharedSnapshot.
	// Zero means defaultArtifactCheckTimeout.
	ArtifactCheckTimeout time.Duration

	// DefaultStoreName is the store of an import that names none.
	DefaultStoreName string
	// BindingEnabled says whether the operator binds content to stores. An
	// import needs it, because imported content always has a store.
	BindingEnabled bool

	mu       sync.Mutex
	failures map[string]int
}

// sharedSnapshotPending says why a SharedSnapshot is not Ready. With retry, the
// operator tries again after a delay that grows. Without it, the next attempt
// waits for a change of the SharedSnapshot, its store or its content.
type sharedSnapshotPending struct {
	reason  string
	message string
	retry   bool
}

func (r *SharedSnapshotReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.APIReader == nil || r.Artifacts == nil {
		return errors.New("shared snapshot reconciler requires a non-cache reader and an artifact checker")
	}
	indexer := mgr.GetFieldIndexer()
	if err := indexer.IndexField(context.Background(), &snapshotv1alpha1.PodSnapshotContent{},
		contentArtifactField, contentArtifactIndexValues); err != nil {
		return fmt.Errorf("index PodSnapshotContents by artifact handle: %w", err)
	}
	if err := indexer.IndexField(context.Background(), &snapshotv1alpha1.SharedSnapshot{},
		sharedSnapshotHandleField, sharedSnapshotHandleIndexValues); err != nil {
		return fmt.Errorf("index SharedSnapshots by artifact handle: %w", err)
	}
	if err := indexer.IndexField(context.Background(), &snapshotv1alpha1.SharedSnapshot{},
		sharedSnapshotStoreField, sharedSnapshotStoreIndexValues(r.DefaultStoreName)); err != nil {
		return fmt.Errorf("index SharedSnapshots by store: %w", err)
	}
	if err := indexer.IndexField(context.Background(), &snapshotv1alpha1.SharedSnapshot{},
		sharedSnapshotPodSnapshotField, sharedSnapshotPodSnapshotIndexValues); err != nil {
		return fmt.Errorf("index SharedSnapshots by PodSnapshot: %w", err)
	}
	if err := indexer.IndexField(context.Background(), &snapshotv1alpha1.SharedSnapshot{},
		sharedSnapshotContentField, sharedSnapshotContentIndexValues); err != nil {
		return fmt.Errorf("index SharedSnapshots by content: %w", err)
	}
	// The predicate drops the status writes of this controller. Without it, a
	// write of the Ready condition would start the next attempt at once, ahead
	// of the retry delay.
	return ctrl.NewControllerManagedBy(mgr).
		Named("sharedsnapshot").
		For(&snapshotv1alpha1.SharedSnapshot{}, builder.WithPredicates(storeSpecOrDeletionChanged)).
		Watches(&snapshotv1alpha1.PodSnapshotContent{}, handler.EnqueueRequestsFromMapFunc(r.contentToSharedSnapshots)).
		Watches(&snapshotv1alpha1.SnapshotStore{}, handler.EnqueueRequestsFromMapFunc(r.storeToSharedSnapshots)).
		Watches(&snapshotv1alpha1.PodSnapshot{}, handler.EnqueueRequestsFromMapFunc(r.podSnapshotToSharedSnapshots)).
		Complete(r)
}

func (r *SharedSnapshotReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	shared := &snapshotv1alpha1.SharedSnapshot{}
	if err := r.Get(ctx, req.NamespacedName, shared); err != nil {
		r.resetRetry(req.Name)
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !shared.DeletionTimestamp.IsZero() {
		r.resetRetry(shared.Name)
		return ctrl.Result{}, r.handleDelete(ctx, shared)
	}
	if err := r.addFinalizer(ctx, shared); err != nil {
		return ctrl.Result{}, err
	}
	if shared.Spec.Source.Storage == nil {
		return r.reconcilePodSnapshotSource(ctx, shared)
	}

	store, pending, err := r.storeOfImport(ctx, shared)
	if err != nil {
		return ctrl.Result{}, err
	}
	if pending != nil {
		return r.notReady(ctx, shared, pending)
	}
	content, pending, err := r.resolveContent(ctx, shared, store)
	if err != nil {
		return ctrl.Result{}, err
	}
	if pending != nil {
		return r.notReady(ctx, shared, pending)
	}
	pending, err = r.addSharedSnapshotToContent(ctx, shared, content)
	if err != nil {
		return ctrl.Result{}, err
	}
	if pending != nil {
		return r.notReady(ctx, shared, pending)
	}

	pending, err = r.contentReadiness(ctx, shared, store, content)
	if err != nil {
		return ctrl.Result{}, err
	}
	if pending != nil {
		return r.notReady(ctx, shared, pending)
	}
	r.resetRetry(shared.Name)
	return ctrl.Result{}, r.setReady(ctx, shared, metav1.ConditionTrue, ReasonSnapshotReady,
		fmt.Sprintf("PodSnapshotContent %q is Ready", content.Name))
}

// addSharedSnapshotToContent adds the SharedSnapshot to status.sharedSnapshots
// of the content. It returns the reason to wait when the list is full.
func (r *SharedSnapshotReconciler) addSharedSnapshotToContent(
	ctx context.Context, shared *snapshotv1alpha1.SharedSnapshot, content *snapshotv1alpha1.PodSnapshotContent,
) (*sharedSnapshotPending, error) {
	err := addBoundSharedSnapshot(ctx, r.Client, shared, content)
	if errors.Is(err, errSharedSnapshotLimit) {
		return &sharedSnapshotPending{
			reason: ReasonSharedSnapshotLimitReached,
			message: fmt.Sprintf("PodSnapshotContent %q already lists %d SharedSnapshots",
				content.Name, maxBoundSharedSnapshots),
		}, nil
	}
	return nil, err
}

// storeOfImport returns the SnapshotStore that an import names, or the default
// store. An import has no namespace, so allowedNamespaces of the store is not
// read.
func (r *SharedSnapshotReconciler) storeOfImport(
	ctx context.Context, shared *snapshotv1alpha1.SharedSnapshot,
) (*snapshotv1alpha1.SnapshotStore, *sharedSnapshotPending, error) {
	name := shared.Spec.Source.Storage.SnapshotStoreName
	if name == "" {
		name = r.DefaultStoreName
	}
	if !r.BindingEnabled {
		return nil, &sharedSnapshotPending{
			reason:  ReasonStoreNotReady,
			message: "the operator cannot import a snapshot while new contents are not bound to a store",
		}, nil
	}
	if name == "" {
		return nil, &sharedSnapshotPending{
			reason:  ReasonStoreNotFound,
			message: "source.storage names no store and the operator has no default store",
		}, nil
	}
	store := &snapshotv1alpha1.SnapshotStore{}
	if err := r.Get(ctx, client.ObjectKey{Name: name}, store); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, &sharedSnapshotPending{
				reason:  ReasonStoreNotFound,
				message: fmt.Sprintf("store %q does not exist", name),
			}, nil
		}
		return nil, nil, fmt.Errorf("get SnapshotStore %q: %w", name, err)
	}
	if resolution := storeReadiness(store); !resolution.Usable() {
		return nil, &sharedSnapshotPending{reason: resolution.Reason, message: resolution.Message}, nil
	}
	return store, nil, nil
}

// resolveContent returns the content of the SharedSnapshot, or the reason why
// the SharedSnapshot cannot use it.
func (r *SharedSnapshotReconciler) resolveContent(
	ctx context.Context, shared *snapshotv1alpha1.SharedSnapshot, store *snapshotv1alpha1.SnapshotStore,
) (*snapshotv1alpha1.PodSnapshotContent, *sharedSnapshotPending, error) {
	name, pending, err := r.contentName(ctx, shared, store)
	if err != nil || pending != nil {
		return nil, pending, err
	}
	content, pending, err := r.getOrCreateContent(ctx, shared, store, name)
	if err != nil || pending != nil {
		return nil, pending, err
	}
	return content, contentUsability(shared, content, store), nil
}

// contentName returns the name in status.contentName. The first pass chooses
// the name and records it there, and the field is write-once. The name is the
// one of the content that already has the same store and artifact handles, or
// a name derived from them. Two imports of one snapshot therefore resolve to
// one content.
//
// The name is recorded before the content is created. If the SharedSnapshot is
// deleted before the content lists it, its finalizer still finds the content
// by that name.
func (r *SharedSnapshotReconciler) contentName(
	ctx context.Context, shared *snapshotv1alpha1.SharedSnapshot, store *snapshotv1alpha1.SnapshotStore,
) (string, *sharedSnapshotPending, error) {
	if shared.Status.ContentName != "" {
		return shared.Status.ContentName, nil, nil
	}
	artifacts := shared.Spec.Source.Storage.Artifacts
	name := importedContentName(store.Status.StoreID, artifacts)
	existing, err := r.contentOfArtifacts(ctx, store.Status.StoreID, artifacts)
	if err != nil {
		return "", nil, err
	}
	if existing != nil {
		// Content that cannot serve this SharedSnapshot is not recorded.
		// When that content is gone, the SharedSnapshot gets its own.
		if pending := contentUsability(shared, existing, store); pending != nil {
			return "", pending, nil
		}
		name = existing.Name
	}
	if err := r.recordContentName(ctx, shared, name); err != nil {
		return "", nil, err
	}
	return name, nil, nil
}

// recordContentName writes the name of the content to status.contentName,
// which is write-once.
func (r *SharedSnapshotReconciler) recordContentName(
	ctx context.Context, shared *snapshotv1alpha1.SharedSnapshot, name string,
) error {
	base := shared.DeepCopy()
	shared.Status.ContentName = name
	if err := r.Status().Patch(ctx, shared, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("record PodSnapshotContent %q on SharedSnapshot %q: %w", name, shared.Name, err)
	}
	return nil
}

// getOrCreateContent returns the content with the recorded name. It creates
// the content of an import that does not exist yet.
func (r *SharedSnapshotReconciler) getOrCreateContent(
	ctx context.Context, shared *snapshotv1alpha1.SharedSnapshot, store *snapshotv1alpha1.SnapshotStore, name string,
) (*snapshotv1alpha1.PodSnapshotContent, *sharedSnapshotPending, error) {
	content := &snapshotv1alpha1.PodSnapshotContent{}
	err := r.Get(ctx, client.ObjectKey{Name: name}, content)
	if err == nil {
		return content, nil, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, nil, fmt.Errorf("get PodSnapshotContent %q: %w", name, err)
	}
	if name != importedContentName(store.Status.StoreID, shared.Spec.Source.Storage.Artifacts) {
		// The recorded name is not the name of an import from this store: the
		// content took a checkpoint in this cluster, or the store has another
		// ID now. The name is fixed on the SharedSnapshot, and content with
		// that name cannot be created here.
		return nil, &sharedSnapshotPending{
			reason: ReasonContentNotUsable,
			message: fmt.Sprintf("PodSnapshotContent %q does not exist; delete this SharedSnapshot and create it again",
				name),
		}, nil
	}
	content = importedContent(shared, name, store)
	err = r.Create(ctx, content)
	if apierrors.IsAlreadyExists(err) {
		// Another SharedSnapshot created the content and the cache does not
		// have it yet.
		if err := r.APIReader.Get(ctx, client.ObjectKey{Name: name}, content); err != nil {
			return nil, nil, fmt.Errorf("get PodSnapshotContent %q: %w", name, err)
		}
		return content, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("create PodSnapshotContent %q: %w", name, err)
	}
	// The store came from the cache. As for a checkpoint, it is read again
	// from the API server, and content of a store that is gone, terminating
	// or replaced is deleted. The next pass reports the store.
	if err := confirmStoreStillUsable(ctx, r.APIReader, r.Client, store.Name, content); err != nil {
		return nil, nil, err
	}
	return content, nil, nil
}

// contentOfArtifacts returns content that has the store ID and the artifact
// handles, or nil. Content that took the checkpoint comes before imported
// content, so an import in the cluster that took the snapshot resolves to the
// content that owns the data. Content that is being deleted is returned too:
// its cleanup can still delete the data, so the import waits until it is gone.
func (r *SharedSnapshotReconciler) contentOfArtifacts(
	ctx context.Context, storeID string, artifacts []snapshotv1alpha1.PublishedContainerArtifact,
) (*snapshotv1alpha1.PodSnapshotContent, error) {
	contents := &snapshotv1alpha1.PodSnapshotContentList{}
	key := artifactIndexKey(storeID, artifacts[0].ArtifactHandle)
	if err := r.List(ctx, contents, client.MatchingFields{contentArtifactField: key}); err != nil {
		return nil, fmt.Errorf("list PodSnapshotContents by artifact handle: %w", err)
	}
	candidates := slices.DeleteFunc(contents.Items, func(content snapshotv1alpha1.PodSnapshotContent) bool {
		return !sameArtifacts(content.Status.Storage.Artifacts, artifacts)
	})
	if len(candidates) == 0 {
		return nil, nil
	}
	slices.SortFunc(candidates, func(a, b snapshotv1alpha1.PodSnapshotContent) int {
		if a.IsImported() != b.IsImported() {
			if a.IsImported() {
				return 1
			}
			return -1
		}
		return strings.Compare(a.Name, b.Name)
	})
	return &candidates[0], nil
}

// contentUsability says why the content cannot serve the SharedSnapshot, or
// nil when it can.
func contentUsability(
	shared *snapshotv1alpha1.SharedSnapshot, content *snapshotv1alpha1.PodSnapshotContent, store *snapshotv1alpha1.SnapshotStore,
) *sharedSnapshotPending {
	notUsable := func(why string) *sharedSnapshotPending {
		return &sharedSnapshotPending{
			reason:  ReasonContentNotUsable,
			message: fmt.Sprintf("PodSnapshotContent %q %s", content.Name, why),
		}
	}
	if pending := contentCannotBeShared(content); pending != nil {
		return pending
	}
	artifacts := shared.Spec.Source.Storage.Artifacts
	switch {
	case content.Spec.Storage == nil || content.Spec.Storage.StoreID != store.Status.StoreID:
		return notUsable(fmt.Sprintf("is not in store %q", store.Name))
	case content.Status.Storage == nil && !content.IsImported():
		return notUsable("records no artifact handle")
	case content.Status.Storage != nil && !sameArtifacts(content.Status.Storage.Artifacts, artifacts):
		return notUsable("records other artifact handles")
	// Content that took the checkpoint can hold a checkpoint readiness probe,
	// which a SharedSnapshot cannot set. A restore does not use the probe, so
	// the comparison leaves it out. A list that is absent equals an empty one.
	case !apiequality.Semantic.DeepEqual(restoreSettings(content.Spec.Containers), restoreSettings(shared.Spec.Containers)):
		return &sharedSnapshotPending{
			reason: ReasonContainerSettingsDiffer,
			message: fmt.Sprintf("spec.containers differs from the container settings of PodSnapshotContent %q, "+
				"which already holds this snapshot; spec.containers is immutable, so create this SharedSnapshot "+
				"again with the same settings", content.Name),
		}
	}
	return nil
}

// contentCannotBeShared says why no SharedSnapshot can use the content, or nil
// when one can. The rules are the same for the two sources.
func contentCannotBeShared(content *snapshotv1alpha1.PodSnapshotContent) *sharedSnapshotPending {
	switch {
	// Content that is being deleted is reported first. When it is gone, its
	// other properties do not matter.
	case !content.DeletionTimestamp.IsZero():
		return &sharedSnapshotPending{
			reason:  ReasonContentNotReady,
			message: fmt.Sprintf("PodSnapshotContent %q is being deleted", content.Name),
		}
	case content.Spec.PodGroup != nil:
		return &sharedSnapshotPending{
			reason:  ReasonContentNotUsable,
			message: fmt.Sprintf("PodSnapshotContent %q is a member of a pod group, which cannot be shared", content.Name),
		}
	}
	return nil
}

// contentReadiness says why the content is not Ready, or nil when it is.
// Imported content has no agent to mark it: the operator marks it Ready when
// the store holds the artifact at each artifact handle. Ready then means that
// the artifacts were found. It does not mean that a restore on a given node
// works.
func (r *SharedSnapshotReconciler) contentReadiness(
	ctx context.Context, shared *snapshotv1alpha1.SharedSnapshot, store *snapshotv1alpha1.SnapshotStore,
	content *snapshotv1alpha1.PodSnapshotContent,
) (*sharedSnapshotPending, error) {
	if snapshotv1alpha1.IsPodSnapshotContentSucceeded(content) {
		return nil, nil
	}
	if !content.IsImported() {
		return contentNotReady(content), nil
	}
	pending := r.artifactsPending(ctx, shared, store, content)
	// The content names the same reason as the SharedSnapshot.
	condition := metav1.Condition{
		Type:               snapshotv1alpha1.PodSnapshotConditionReady,
		Status:             metav1.ConditionTrue,
		Reason:             ReasonArtifactFound,
		Message:            "the store holds the snapshot at each artifact handle",
		ObservedGeneration: content.Generation,
	}
	if pending != nil {
		condition.Status, condition.Reason, condition.Message = metav1.ConditionFalse, pending.reason, pending.message
	}
	base := content.DeepCopy()
	if meta.SetStatusCondition(&content.Status.Conditions, condition) {
		if err := r.Status().Patch(ctx, content, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			return nil, fmt.Errorf("write the Ready condition of PodSnapshotContent %q: %w", content.Name, err)
		}
	}
	return pending, nil
}

// contentNotReady is the reason for content that took a checkpoint and is not
// Ready. The agent marks that content, so the operator only waits.
func contentNotReady(content *snapshotv1alpha1.PodSnapshotContent) *sharedSnapshotPending {
	message := fmt.Sprintf("PodSnapshotContent %q is not Ready", content.Name)
	if snapshotv1alpha1.IsPodSnapshotContentFailed(content) {
		message = fmt.Sprintf("PodSnapshotContent %q failed", content.Name)
	}
	return &sharedSnapshotPending{reason: ReasonContentNotReady, message: message}
}

func (r *SharedSnapshotReconciler) artifactCheckTimeout() time.Duration {
	if r.ArtifactCheckTimeout > 0 {
		return r.ArtifactCheckTimeout
	}
	return defaultArtifactCheckTimeout
}

// artifactsPending says why the artifact at an artifact handle was not
// found in the store, or nil when the store holds each one.
//
// The check has a timeout. The S3 client has none of its own, and this
// controller has one worker, so a store that does not answer would stop the
// work on every SharedSnapshot.
func (r *SharedSnapshotReconciler) artifactsPending(
	ctx context.Context, shared *snapshotv1alpha1.SharedSnapshot, store *snapshotv1alpha1.SnapshotStore,
	content *snapshotv1alpha1.PodSnapshotContent,
) *sharedSnapshotPending {
	ctx, cancel := context.WithTimeout(ctx, r.artifactCheckTimeout())
	defer cancel()
	// The content records the same handles as the SharedSnapshot.
	for _, artifact := range shared.Spec.Source.Storage.Artifacts {
		found, err := r.Artifacts.ArtifactExists(ctx, store, artifact.ArtifactHandle)
		switch {
		case errors.Is(err, maintenance.ErrInvalidHandle):
			return &sharedSnapshotPending{
				reason:  ReasonArtifactHandleInvalid,
				message: fmt.Sprintf("the artifact handle of container %q is not valid: %v", artifact.ContainerName, err),
			}
		case err != nil:
			// The message does not have the error. The text of a store error
			// can change with each attempt, for example with a request ID. A
			// new message changes the content, and that change starts the
			// next attempt at once, ahead of the retry delay.
			log.FromContext(ctx).Error(err, "Unable to check an artifact handle in the store",
				"store", store.Name, "content", content.Name, "container", artifact.ContainerName)
			return &sharedSnapshotPending{
				reason: ReasonStoreUnreachable,
				message: fmt.Sprintf("the artifact handle of container %q could not be checked in store %q; "+
					"the operator log has the error", artifact.ContainerName, store.Name),
				retry: true,
			}
		case !found:
			return &sharedSnapshotPending{
				reason: ReasonArtifactNotFound,
				message: fmt.Sprintf("store %q holds no complete snapshot at the artifact handle of container %q",
					store.Name, artifact.ContainerName),
				retry: true,
			}
		}
	}
	return nil
}

// handleDelete removes the SharedSnapshot from its content and deletes the
// content when no other object uses it. It finds the content by
// status.contentName, so it also finds content that does not list the
// SharedSnapshot yet.
func (r *SharedSnapshotReconciler) handleDelete(ctx context.Context, shared *snapshotv1alpha1.SharedSnapshot) error {
	if !controllerutil.ContainsFinalizer(shared, sharedSnapshotFinalizer) {
		return nil
	}
	if shared.Status.ContentName != "" {
		if err := r.releaseContent(ctx, shared); err != nil {
			return err
		}
	}
	base := shared.DeepCopy()
	controllerutil.RemoveFinalizer(shared, sharedSnapshotFinalizer)
	if err := r.Patch(ctx, shared, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("remove the finalizer of SharedSnapshot %q: %w", shared.Name, err)
	}
	return nil
}

func (r *SharedSnapshotReconciler) releaseContent(ctx context.Context, shared *snapshotv1alpha1.SharedSnapshot) error {
	name := shared.Status.ContentName
	// The content is read from the API server, as in the delete of a
	// PodSnapshot: a cache that is behind would leave the entry of this
	// SharedSnapshot in the list, or would not see the content at all.
	content := &snapshotv1alpha1.PodSnapshotContent{}
	if err := r.APIReader.Get(ctx, client.ObjectKey{Name: name}, content); apierrors.IsNotFound(err) {
		return nil
	} else if err != nil {
		return fmt.Errorf("get PodSnapshotContent %q: %w", name, err)
	}
	if !content.DeletionTimestamp.IsZero() {
		return nil
	}
	if err := removeBoundSharedSnapshot(ctx, r.Client, shared, content); err != nil {
		return err
	}
	inUse, err := contentHasUser(ctx, r.Client, r.APIReader, content, shared.UID)
	if err != nil || inUse {
		return err
	}
	// The precondition on the resource version makes the delete fail when the
	// content changed after it was read, for example because a new user was
	// added. The next pass reads it again.
	err = r.Delete(ctx, content, client.Preconditions{UID: &content.UID, ResourceVersion: &content.ResourceVersion})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete PodSnapshotContent %q: %w", name, err)
	}
	return nil
}

func (r *SharedSnapshotReconciler) addFinalizer(ctx context.Context, shared *snapshotv1alpha1.SharedSnapshot) error {
	base := shared.DeepCopy()
	if !controllerutil.AddFinalizer(shared, sharedSnapshotFinalizer) {
		return nil
	}
	if err := r.Patch(ctx, shared, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("add the finalizer of SharedSnapshot %q: %w", shared.Name, err)
	}
	return nil
}

func (r *SharedSnapshotReconciler) notReady(
	ctx context.Context, shared *snapshotv1alpha1.SharedSnapshot, pending *sharedSnapshotPending,
) (ctrl.Result, error) {
	if err := r.setReady(ctx, shared, metav1.ConditionFalse, pending.reason, pending.message); err != nil {
		return ctrl.Result{}, err
	}
	if !pending.retry {
		r.resetRetry(shared.Name)
		return ctrl.Result{}, nil
	}
	return ctrl.Result{RequeueAfter: r.nextRetry(shared.Name)}, nil
}

func (r *SharedSnapshotReconciler) setReady(ctx context.Context, shared *snapshotv1alpha1.SharedSnapshot,
	status metav1.ConditionStatus, reason, message string,
) error {
	base := shared.DeepCopy()
	if !meta.SetStatusCondition(&shared.Status.Conditions, metav1.Condition{
		Type:               snapshotv1alpha1.PodSnapshotConditionReady,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: shared.Generation,
	}) {
		return nil
	}
	return r.Status().Patch(ctx, shared, client.MergeFrom(base))
}

// nextRetry returns the delay before the next attempt for the SharedSnapshot.
// It grows with each attempt that fails, as the delay of a store check does.
func (r *SharedSnapshotReconciler) nextRetry(name string) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failures == nil {
		r.failures = map[string]int{}
	}
	r.failures[name]++
	return retryDelay(r.failures[name])
}

// resetRetry drops the count of failed attempts for the SharedSnapshot. The
// next attempt that fails waits the shortest delay again.
func (r *SharedSnapshotReconciler) resetRetry(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.failures, name)
}

// importedContent builds the content of an import. It has no source pod and no
// PodSnapshot, so no agent takes a checkpoint for it. It has no node label and
// no artifact cleanup finalizer. Its reclaim policy is Retain, whatever the
// policy of the store is: the data belongs to the content that took the
// checkpoint.
func importedContent(
	shared *snapshotv1alpha1.SharedSnapshot, name string, store *snapshotv1alpha1.SnapshotStore,
) *snapshotv1alpha1.PodSnapshotContent {
	return &snapshotv1alpha1.PodSnapshotContent{
		TypeMeta: metav1.TypeMeta{
			APIVersion: snapshotv1alpha1.GroupVersion.String(),
			Kind:       snapshotv1alpha1.KindPodSnapshotContent,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: map[string]string{snapshotv1alpha1.SnapshotStoreLabel: store.Name},
		},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			Storage: &snapshotv1alpha1.CheckpointStorageBinding{
				StoreID:           store.Status.StoreID,
				SnapshotStoreName: store.Name,
				ReclaimPolicy:     snapshotv1alpha1.ReclaimPolicyRetain,
			},
			Containers: copyContainerSettings(shared.Spec.Containers),
		},
	}
}

// importedContentName derives the name of imported content from the store ID
// and the artifact handles, so that two imports of one artifact name the same
// content.
func importedContentName(storeID string, artifacts []snapshotv1alpha1.PublishedContainerArtifact) string {
	sorted := slices.Clone(artifacts)
	slices.SortFunc(sorted, func(a, b snapshotv1alpha1.PublishedContainerArtifact) int {
		return strings.Compare(a.ContainerName, b.ContainerName)
	})
	hash := sha256.New()
	// Each part is followed by a zero byte, which no part can hold.
	write := func(part string) { hash.Write(append([]byte(part), 0)) }
	write(storeID)
	for _, artifact := range sorted {
		write(artifact.ContainerName)
		write(artifact.ArtifactHandle)
	}
	return importedContentNamePrefix + hex.EncodeToString(hash.Sum(nil))[:32]
}

func sameArtifacts(a, b []snapshotv1alpha1.PublishedContainerArtifact) bool {
	if len(a) != len(b) {
		return false
	}
	for _, artifact := range a {
		if !slices.Contains(b, artifact) {
			return false
		}
	}
	return true
}

func artifactIndexKey(storeID, handle string) string {
	return storeID + "\n" + handle
}

func contentArtifactIndexValues(obj client.Object) []string {
	content, ok := obj.(*snapshotv1alpha1.PodSnapshotContent)
	if !ok || content.Spec.Storage == nil || content.Spec.Storage.StoreID == "" || content.Status.Storage == nil {
		return nil
	}
	values := make([]string, 0, len(content.Status.Storage.Artifacts))
	for _, artifact := range content.Status.Storage.Artifacts {
		values = append(values, artifactIndexKey(content.Spec.Storage.StoreID, artifact.ArtifactHandle))
	}
	return values
}

func sharedSnapshotHandleIndexValues(obj client.Object) []string {
	shared, ok := obj.(*snapshotv1alpha1.SharedSnapshot)
	if !ok || shared.Spec.Source.Storage == nil {
		return nil
	}
	values := make([]string, 0, len(shared.Spec.Source.Storage.Artifacts))
	for _, artifact := range shared.Spec.Source.Storage.Artifacts {
		values = append(values, artifact.ArtifactHandle)
	}
	return values
}

func sharedSnapshotStoreIndexValues(defaultStoreName string) client.IndexerFunc {
	return func(obj client.Object) []string {
		shared, ok := obj.(*snapshotv1alpha1.SharedSnapshot)
		if !ok || shared.Spec.Source.Storage == nil {
			return nil
		}
		name := shared.Spec.Source.Storage.SnapshotStoreName
		if name == "" {
			name = defaultStoreName
		}
		if name == "" {
			return nil
		}
		return []string{name}
	}
}

// contentToSharedSnapshots returns the SharedSnapshots that a change of the
// content can affect: the ones that the content lists, the ones that recorded
// the content in status.contentName, and the ones that import an artifact
// handle of the content. The second group includes a SharedSnapshot of a
// PodSnapshot that waits for a place in the list. The third group includes an
// import that waits for a place, and one whose container settings differ from
// this content.
func (r *SharedSnapshotReconciler) contentToSharedSnapshots(ctx context.Context, obj client.Object) []reconcile.Request {
	content, ok := obj.(*snapshotv1alpha1.PodSnapshotContent)
	if !ok {
		return nil
	}
	names := map[string]struct{}{}
	for _, bound := range content.Status.SharedSnapshots {
		names[bound.Name] = struct{}{}
	}
	recorded := &snapshotv1alpha1.SharedSnapshotList{}
	if err := r.List(ctx, recorded, client.MatchingFields{sharedSnapshotContentField: content.Name}); err != nil {
		log.FromContext(ctx).Error(err, "Unable to list SharedSnapshots of a content", "content", content.Name)
	}
	for i := range recorded.Items {
		names[recorded.Items[i].Name] = struct{}{}
	}
	if content.Status.Storage != nil {
		for _, artifact := range content.Status.Storage.Artifacts {
			shared := &snapshotv1alpha1.SharedSnapshotList{}
			if err := r.List(ctx, shared, client.MatchingFields{sharedSnapshotHandleField: artifact.ArtifactHandle}); err != nil {
				log.FromContext(ctx).Error(err, "Unable to list SharedSnapshots of an artifact handle", "content", content.Name)
				continue
			}
			for i := range shared.Items {
				names[shared.Items[i].Name] = struct{}{}
			}
		}
	}
	return sharedSnapshotRequests(names)
}

// storeToSharedSnapshots returns the SharedSnapshots that import from the
// store that changed.
func (r *SharedSnapshotReconciler) storeToSharedSnapshots(ctx context.Context, obj client.Object) []reconcile.Request {
	shared := &snapshotv1alpha1.SharedSnapshotList{}
	if err := r.List(ctx, shared, client.MatchingFields{sharedSnapshotStoreField: obj.GetName()}); err != nil {
		log.FromContext(ctx).Error(err, "Unable to list SharedSnapshots of a store", "store", obj.GetName())
		return nil
	}
	names := map[string]struct{}{}
	for i := range shared.Items {
		names[shared.Items[i].Name] = struct{}{}
	}
	return sharedSnapshotRequests(names)
}

func sharedSnapshotRequests(names map[string]struct{}) []reconcile.Request {
	requests := make([]reconcile.Request, 0, len(names))
	for name := range names {
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
	}
	return requests
}
