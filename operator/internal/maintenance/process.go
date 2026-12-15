// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package maintenance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ai-dynamo/snapshot/api/storage/coordination"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/maintenance/backends"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apitypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// storeKey returns the coordination.Key this content's maintenance work must
// serialize under. Legacy content without a store still gets a stable key.
func storeKey(content *snapshotv1alpha1.PodSnapshotContent) coordination.Key {
	storeID := ""
	if content.Spec.Storage != nil {
		storeID = content.Spec.Storage.StoreID
	}
	return coordination.Key{StoreID: storeID, ArtifactUID: string(content.UID)}
}

// processDeleteContent is idempotent: a content that's already gone, already
// missing the finalizer, or recreated under the same name with a different
// UID is a completed no-op, not an error.
func (q *Queue) processDeleteContent(ctx context.Context, key WorkItemKey) error {
	content := &snapshotv1alpha1.PodSnapshotContent{}
	err := q.client.Get(ctx, apitypes.NamespacedName{Name: key.Name}, content)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get PodSnapshotContent %s: %w", key.Name, err)
	}
	if content.UID != key.UID {
		return nil
	}
	if content.DeletionTimestamp.IsZero() {
		return nil
	}
	if !controllerutil.ContainsFinalizer(content, PodSnapshotContentArtifactCleanupFinalizer) {
		return nil
	}
	// Imported content has no directory of its own in the store: its handles are
	// below the directory of the content that took the checkpoint. The operator
	// adds no finalizer to it. One that has the finalizer is released here, and
	// nothing is read from the store or written to it.
	if content.IsImported() {
		return q.removeFinalizer(ctx, content)
	}

	backend, err := q.backendForContent(ctx, content)
	if err != nil {
		if errors.Is(err, errStoreInactive) {
			if len(recordedHandles(content)) == 0 {
				// Nothing was recorded for the content, so there is no handle to
				// resolve. The next sweep removes what a publication left.
				return q.removeFinalizer(ctx, content)
			}
			q.recorder.Eventf(content, corev1.EventTypeWarning, StoreInactiveReason,
				"Artifact cleanup waits for the store of the content: %v", err)
		}
		return err
	}
	unlock := q.locker.Lock(storeKey(content))
	defer unlock()

	// An unsafe artifact root, or a store that cannot create a marker, blocks every step below, and
	// an administrator has to look at it.
	blocked := func(err error) error {
		switch {
		case errors.Is(err, backends.ErrUnsafeArtifact):
			q.recorder.Eventf(content, corev1.EventTypeWarning, ArtifactCleanupBlockedReason,
				"Artifact cleanup is blocked by an unsafe artifact root; remove it manually after verification: %v", err)
		case errors.Is(err, backends.ErrNoAtomicMarker), errors.Is(err, backends.ErrMarkerNotSupported):
			q.recorder.Eventf(content, corev1.EventTypeWarning, ArtifactCleanupBlockedReason,
				"Artifact cleanup is blocked because the store cannot create the marker of the directory: %v", err)
		}
		return err
	}
	done, err := q.keepOrSkip(ctx, backend, content)
	if err != nil {
		return blocked(err)
	}
	if done {
		return q.removeFinalizer(ctx, content)
	}
	if q.config.ClusterID != "" {
		// A content that is deleted before its origin was written leaves files that
		// the next sweep may only remove when `.origin` names this cluster.
		data, err := q.originRecord(content)
		if err != nil {
			return err
		}
		if _, err := backend.WriteMarker(ctx, string(content.UID), backends.MarkerOrigin, data); err != nil {
			return blocked(fmt.Errorf("write the origin of content %s: %w", content.Name, err))
		}
	}
	if err := backend.DeleteHandles(ctx, string(content.UID), recordedHandles(content)); err != nil {
		return blocked(err)
	}
	return q.removeFinalizer(ctx, content)
}

func (q *Queue) removeFinalizer(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) error {
	before := content.DeepCopy()
	controllerutil.RemoveFinalizer(content, PodSnapshotContentArtifactCleanupFinalizer)
	return q.client.Patch(ctx, content, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}

// keepOrSkip decides whether the deletion of a content leaves its directory.
// It reports true when the directory stays: it is retained, by the policy of
// the content or by a `.retained` file that an administrator or an earlier
// deletion created, or it names another cluster.
func (q *Queue) keepOrSkip(ctx context.Context, backend Backend, content *snapshotv1alpha1.PodSnapshotContent) (bool, error) {
	uid := string(content.UID)
	_, retained, err := backend.ReadMarker(ctx, uid, backends.MarkerRetained)
	if err != nil {
		return false, err
	}
	policy := snapshotv1alpha1.ReclaimPolicyDelete
	if content.Spec.Storage != nil && content.Spec.Storage.ReclaimPolicy != "" {
		policy = content.Spec.Storage.ReclaimPolicy
	}
	if retained || policy == snapshotv1alpha1.ReclaimPolicyRetain {
		if !retained {
			record := retainedRecord{Version: markerVersion, ClusterID: q.config.ClusterID, Time: time.Now().UTC()}
			if content.Spec.Storage != nil {
				record.StoreName = content.Spec.Storage.SnapshotStoreName
				record.StoreID = content.Spec.Storage.StoreID
			}
			data, err := json.Marshal(record)
			if err != nil {
				return false, err
			}
			if _, err := backend.WriteMarker(ctx, uid, backends.MarkerRetained, data); err != nil {
				return false, fmt.Errorf("mark the artifacts of content %s as retained: %w", content.Name, err)
			}
		}
		q.recorder.Eventf(content, corev1.EventTypeNormal, SnapshotsRetainedReason,
			"The data of the snapshot stays in the store at %s", artifactDirectory(uid))
		return true, nil
	}
	if q.config.ClusterID == "" {
		return false, nil
	}
	origin, found, err := backend.ReadMarker(ctx, uid, backends.MarkerOrigin)
	if err != nil {
		return false, err
	}
	if found && !originNamesCluster(origin, q.config.ClusterID) {
		q.recorder.Eventf(content, corev1.EventTypeWarning, OtherClusterSnapshotsSkippedReason,
			"The directory %s names another cluster and stays in the store", artifactDirectory(uid))
		return true, nil
	}
	return false, nil
}

func artifactDirectory(contentUID string) string { return "artifacts/" + contentUID }

// recordedHandles returns the handles that the content records.
func recordedHandles(content *snapshotv1alpha1.PodSnapshotContent) []string {
	if content.Status.Storage == nil {
		return nil
	}
	handles := make([]string, 0, len(content.Status.Storage.Artifacts))
	for _, published := range content.Status.Storage.Artifacts {
		handles = append(handles, published.ArtifactHandle)
	}
	return handles
}

// processEnsureOrigin writes `.origin` in the directory of a content that has
// none. A content bound after this release gets it at binding; content bound
// before gets it here, so that no later sweep takes the directory for a
// leftover of another release.
func (q *Queue) processEnsureOrigin(ctx context.Context, key WorkItemKey) error {
	content := &snapshotv1alpha1.PodSnapshotContent{}
	err := q.client.Get(ctx, apitypes.NamespacedName{Name: key.Name}, content)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get PodSnapshotContent %s: %w", key.Name, err)
	}
	if content.UID != key.UID || !content.DeletionTimestamp.IsZero() {
		return nil
	}
	// The record names the PodSnapshot of the content. Content with no
	// PodSnapshot, such as imported content, gets no record.
	if content.Spec.PodSnapshotRef == nil {
		return nil
	}
	backend, err := q.backendForContent(ctx, content)
	if err != nil {
		return err
	}
	data, err := q.originRecord(content)
	if err != nil {
		return err
	}
	unlock := q.locker.Lock(storeKey(content))
	defer unlock()
	if _, err := backend.WriteMarker(ctx, string(content.UID), backends.MarkerOrigin, data); err != nil {
		return fmt.Errorf("write the origin of content %s: %w", content.Name, err)
	}
	q.originEnsured.Store(content.UID, struct{}{})
	return nil
}

// originRecord returns the content of `.origin` for a content.
func (q *Queue) originRecord(content *snapshotv1alpha1.PodSnapshotContent) ([]byte, error) {
	if content.Spec.PodSnapshotRef == nil {
		return nil, fmt.Errorf("PodSnapshotContent %s has no backlink to a PodSnapshot", content.Name)
	}
	return json.Marshal(originRecord{
		Version:   markerVersion,
		ClusterID: q.config.ClusterID,
		Time:      content.CreationTimestamp.UTC(),
		Namespace: content.Spec.PodSnapshotRef.Namespace,
		Name:      content.Spec.PodSnapshotRef.Name,
	})
}

// sweepTarget is one store that a sweep visits.
type sweepTarget struct {
	name    string
	storeID string
	backend Backend
}

// sweepTargets returns the stores of one sweep: the Ready and terminating
// SnapshotStores, and the storage base path when no SnapshotStore describes it.
func (q *Queue) sweepTargets(ctx context.Context) ([]sweepTarget, error) {
	var targets []sweepTarget
	var errs []error
	configuredCovered := false
	if q.stores != nil {
		stores, err := q.stores.sweepable(ctx)
		errs = append(errs, err)
		for _, store := range stores {
			targets = append(targets, sweepTarget{name: store.Name, storeID: store.StoreID, backend: store.Backend})
			if store.StoreID == q.config.StoreID {
				configuredCovered = true
			}
		}
	}
	if backend, registered := q.registry.Get(q.configuredBackend); registered && !configuredCovered {
		targets = append(targets, sweepTarget{storeID: q.config.StoreID, backend: backend})
	}
	return targets, errors.Join(errs...)
}

// processSweep reschedules pending finalization and removes up to
// config.BatchSize confirmed orphans from each store. A sweep never crosses
// stores: it reads one store's `artifacts` directory and deletes there.
func (q *Queue) processSweep(ctx context.Context, logger logr.Logger) error {
	targets, targetsErr := q.sweepTargets(ctx)
	if len(targets) == 0 && targetsErr != nil {
		return targetsErr
	}

	// Enumerate before listing content so new artifacts aren't mistaken for orphans.
	candidates := make([]map[string]struct{}, len(targets))
	var enumerationErrs []error
	for i, target := range targets {
		found, err := target.backend.Candidates(ctx, logger)
		if err != nil {
			enumerationErrs = append(enumerationErrs, fmt.Errorf("enumerate store %q: %w", target.name, err))
			continue
		}
		candidates[i] = found
	}
	scanResult, err := collectContentScanResult(ctx, q.apiReader, q.config.ListAttempts)
	if err != nil {
		return errors.Join(targetsErr, errors.Join(enumerationErrs...), err)
	}
	// Retry pending finalizers even when artifacts are absent or enumeration failed.
	for _, key := range scanResult.PendingDeletes {
		q.EnqueueDeleteContent(key.Name, key.UID)
	}

	sweepErrors := append([]error{targetsErr}, enumerationErrs...)
	for i, target := range targets {
		sweepErrors = append(sweepErrors, q.sweepStore(ctx, logger, target, candidates[i], scanResult)...)
	}
	return errors.Join(sweepErrors...)
}

func (q *Queue) sweepStore(ctx context.Context, logger logr.Logger, target sweepTarget,
	candidates map[string]struct{}, scanResult *contentScanResult,
) []error {
	var sweepErrors []error
	processed := 0
	for uid := range candidates {
		if !backends.IsContentUID(uid) {
			continue
		}
		if _, protected := scanResult.ExistingUIDs[apitypes.UID(uid)]; protected {
			continue
		}
		if processed == q.config.BatchSize {
			break
		}
		unlock := q.locker.Lock(coordination.Key{StoreID: target.storeID, ArtifactUID: uid})
		reclaimed, err := q.reclaimOrphan(ctx, logger, target, uid)
		unlock()
		if err != nil {
			sweepErrors = append(sweepErrors, err)
			logger.Error(err, "Unable to reclaim orphan PodSnapshotContent artifact root",
				"store", target.name, "content_uid", uid)
			continue
		}
		if reclaimed {
			// Only a deleted directory uses the batch. A directory that the sweep keeps is read again
			// at every scan and must not crowd out the orphans behind it.
			processed++
			logger.Info("Reclaimed orphan PodSnapshotContent artifact root", "store", target.name, "content_uid", uid)
		}
	}
	return sweepErrors
}

// reclaimOrphan deletes the directory of uid when it is an orphan of this
// cluster that nothing keeps. It reads `.retained` right before the deletion,
// after the content check, because a deletion writes the file when it
// retains a directory. A directory is deleted only when its `.origin` names this
// cluster, so an operator with no cluster ID deletes nothing.
func (q *Queue) reclaimOrphan(ctx context.Context, logger logr.Logger, target sweepTarget, uid string) (bool, error) {
	if q.config.ClusterID == "" {
		logger.V(1).Info("Keeping an artifact root because the cluster ID is unknown",
			"store", target.name, "content_uid", uid)
		return false, nil
	}
	origin, found, err := target.backend.ReadMarker(ctx, uid, backends.MarkerOrigin)
	if err != nil {
		return false, err
	}
	if !found || !originNamesCluster(origin, q.config.ClusterID) {
		logger.V(1).Info("Keeping an artifact root that does not name this cluster",
			"store", target.name, "content_uid", uid)
		return false, nil
	}
	_, retained, err := target.backend.ReadMarker(ctx, uid, backends.MarkerRetained)
	if err != nil {
		return false, err
	}
	if retained {
		return false, nil
	}
	if err := target.backend.Delete(ctx, uid); err != nil {
		return false, err
	}
	return true, nil
}
