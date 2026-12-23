// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

type contentStatus struct {
	client    client.Client
	manifests *artifactManifestReader
}

// setSnapshotContentSucceeded patches status with Ready, the recorded source,
// and the published artifact descriptor for bound content.
func (w contentStatus) setSnapshotContentSucceeded(
	ctx context.Context,
	content *snapshotv1alpha1.PodSnapshotContent,
	source *snapshotv1alpha1.CheckpointSource,
	containerName string,
	publishedArtifact *pagebroker.PublishedArtifact,
) error {
	patch := client.MergeFromWithOptions(content.DeepCopy(), client.MergeFromWithOptimisticLock{})
	meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
		Type:    snapshotv1alpha1.PodSnapshotConditionReady,
		Status:  metav1.ConditionTrue,
		Reason:  "Captured",
		Message: "Checkpoint captured and verified",
	})
	if source != nil {
		content.Status.Source = source
	}
	if publishedArtifact != nil {
		if content.Status.Storage == nil {
			content.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{}
		}
		recorded := snapshotv1alpha1.PublishedContainerArtifact{
			ContainerName:  containerName,
			ArtifactHandle: publishedArtifact.GetArtifactHandle(),
		}
		replaced := false
		for i, existing := range content.Status.Storage.Artifacts {
			if existing.ContainerName == containerName {
				content.Status.Storage.Artifacts[i] = recorded
				replaced = true
				break
			}
		}
		if !replaced {
			content.Status.Storage.Artifacts = append(content.Status.Storage.Artifacts, recorded)
		}
	}
	return w.client.Status().Patch(ctx, content, patch)
}

// readyStatusConflictLimit caps Ready-patch retries after optimistic-lock conflicts so a
// livelock of non-terminal status writes cannot spin forever.
const readyStatusConflictLimit = 8

// setSnapshotContentFailed patches status with the Failed condition. Uses optimistic locking so
// that a concurrent failure write wins and this patch is rejected rather than overwriting it.
func (w contentStatus) setSnapshotContentFailed(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, reason string, cause error) error {
	patch := client.MergeFromWithOptions(content.DeepCopy(), client.MergeFromWithOptimisticLock{})
	meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
		Type:    snapshotv1alpha1.PodSnapshotConditionFailed,
		Status:  metav1.ConditionTrue,
		Reason:  reason,
		Message: cause.Error(),
	})
	return w.client.Status().Patch(ctx, content, patch)
}

// recoverCommittedArtifact promotes a legacy capture that committed before this reconcile — the
// agent died, or the Ready write was lost — to Ready, which is the case when its directory
// exists on the shared filesystem. Bound content has no equivalent: its publication lives in
// PageBroker's store, and the capture is Ready only through the Commit reply. The bool says
// Ready was written (or is being written).
func (w contentStatus) recoverCommittedArtifact(
	ctx context.Context,
	content *snapshotv1alpha1.PodSnapshotContent,
	contentUID, containerName, artifactPath string,
) (bool, error) {
	if content.Spec.Storage != nil {
		return false, nil
	}
	// A lookup that failed is retried. Taken for an absence, it would stop the source and fail a
	// checkpoint that may have committed.
	if present, err := artifactPresent(artifactPath, contentUID, containerName); !present || err != nil {
		return false, err
	}
	return true, w.markCheckpointReady(ctx, content, artifactPath, "", nil)
}

// markCheckpointReady makes the committed capture durable in the API. The source process is
// already dead — the dump terminates it — so no release step follows and no live PID is needed,
// which lets the artifact-recovery paths call this after the source pod turned terminal. On a
// Ready-patch conflict, re-read and retry until Ready lands or a terminal state is observed: an
// already-Failed work order is sticky and wins; Ready already set means another holder finished
// the write.
//
// The Ready write also publishes what the capture ran on, read from the artifact's manifest once
// rather than per retry. An unreadable manifest costs those values, never the capture: Ready is
// written regardless, because the artifact is already committed.
// containerName and publishedArtifact are set only for a just-committed bound checkpoint.
func (w contentStatus) markCheckpointReady(
	ctx context.Context,
	content *snapshotv1alpha1.PodSnapshotContent,
	artifactPath string,
	containerName string,
	publishedArtifact *pagebroker.PublishedArtifact,
) error {
	source := w.checkpointSource(ctx, content, artifactPath, publishedArtifact)
	return w.markCheckpointReadyWithSource(ctx, content, source, containerName, publishedArtifact)
}

func (w contentStatus) markCheckpointReadyWithSource(
	ctx context.Context,
	content *snapshotv1alpha1.PodSnapshotContent,
	source *snapshotv1alpha1.CheckpointSource,
	containerName string,
	publishedArtifact *pagebroker.PublishedArtifact,
) error {
	logger := logr.FromContextOrDiscard(ctx)
	ready := content
	for attempt := 0; attempt < readyStatusConflictLimit; attempt++ {
		if err := w.setSnapshotContentSucceeded(ctx, ready, source, containerName, publishedArtifact); err != nil {
			if !apierrors.IsConflict(err) {
				logger.Error(err, "Failed to write PodSnapshotContent ready status", "content", content.Name)
				return err
			}
			current := &snapshotv1alpha1.PodSnapshotContent{}
			if getErr := w.client.Get(ctx, client.ObjectKey{Name: content.Name}, current); getErr != nil {
				logger.Error(getErr, "Failed to re-read PodSnapshotContent after Ready conflict", "content", content.Name)
				return getErr
			}
			if snapshotv1alpha1.IsPodSnapshotContentFailed(current) {
				logger.Info("Skipping Ready write; work order already failed", "content", content.Name)
				return nil
			}
			if snapshotv1alpha1.IsPodSnapshotContentSucceeded(current) {
				return nil
			}
			ready = current
			continue
		}
		return nil
	}
	return fmt.Errorf("write PodSnapshotContent ready status %q: exceeded conflict retries", content.Name)
}

// checkpointSource reads the committed manifest once, before retrying status.
func (w contentStatus) checkpointSource(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, artifactPath string, publishedArtifact *pagebroker.PublishedArtifact) *snapshotv1alpha1.CheckpointSource {
	logger := logr.FromContextOrDiscard(ctx)
	var source *snapshotv1alpha1.CheckpointSource
	if publishedArtifact == nil {
		var err error
		source, err = checkpointSourceAtPath(artifactPath)
		if err != nil {
			logger.Error(err, "Failed to read the captured source; marking Ready without it",
				"content", content.Name,
				"artifactPath", artifactPath,
			)
		}
	} else if w.manifests.fetch != nil {
		manifest, err := w.manifests.fetch(ctx, publishedArtifact)
		if err != nil {
			logger.Error(err, "Failed to read the published manifest; marking Ready without the source",
				"content", content.Name,
				"artifactHandle", publishedArtifact.GetArtifactHandle(),
			)
		} else {
			source = checkpointSourceFromManifest(manifest)
		}
	}
	return source
}

// markCheckpointFailed makes a failed attempt terminal.
func (w contentStatus) markCheckpointFailed(
	ctx context.Context,
	content *snapshotv1alpha1.PodSnapshotContent,
	reason string,
	cause error,
) error {
	logWithStep(logr.FromContextOrDiscard(ctx), cause).Error(cause, "Checkpoint failed")
	if patchErr := w.setSnapshotContentFailed(ctx, content, reason, cause); patchErr != nil {
		return fmt.Errorf("write PodSnapshotContent failed status %q: %w", content.Name, patchErr)
	}
	return nil
}
