// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func bindingJobReconciler(r *SnapshotJobReconciler) *SnapshotJobReconciler {
	r.BindNewContents = true
	r.DefaultStoreName = "default"
	return r
}

func snapshotJobAfterReconcile(t *testing.T, r *SnapshotJobReconciler, sj *snapshotv1alpha1.SnapshotJob) *snapshotv1alpha1.SnapshotJob {
	t.Helper()
	_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err)
	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	return updated
}

func sourceJobCount(t *testing.T, r *SnapshotJobReconciler) int {
	t.Helper()
	jobs := &batchv1.JobList{}
	require.NoError(t, r.List(context.Background(), jobs))
	return len(jobs.Items)
}

func TestSnapshotJobStartsWhenTheStoreIsReady(t *testing.T) {
	sj := minimalSnapshotJob()
	r := bindingJobReconciler(makeSnapshotJobReconciler(snapshotJobReconcilerScheme(), sj, readyStore("default")))

	updated := snapshotJobAfterReconcile(t, r, sj)

	assert.False(t, snapshotv1alpha1.IsSnapshotJobFailed(updated))
	assert.Equal(t, 1, sourceJobCount(t, r))
}

func TestSnapshotJobWaitsForAStoreThatIsNotReady(t *testing.T) {
	notReady := readyStore("default")
	notReady.Status.Conditions[0].Status = metav1.ConditionFalse
	notReady.Status.Conditions[0].Reason = ReasonStoreUnreachable
	notReady.Status.Conditions[0].Message = "write: denied"
	sj := minimalSnapshotJob()
	r := bindingJobReconciler(makeSnapshotJobReconciler(snapshotJobReconcilerScheme(), sj, notReady))

	updated := snapshotJobAfterReconcile(t, r, sj)

	assert.False(t, snapshotv1alpha1.IsSnapshotJobFailed(updated), "a store that is not ready is a wait, not a failure")
	running := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionRunning)
	require.NotNil(t, running)
	assert.Equal(t, metav1.ConditionFalse, running.Status)
	assert.Equal(t, ReasonStoreNotReady, running.Reason)
	assert.Contains(t, running.Message, "StoreUnreachable: write: denied")
	assert.Zero(t, sourceJobCount(t, r), "no source pod starts before the store can be used")
}

func TestSnapshotJobWaitsForAStoreThatCleanupDoesNotServe(t *testing.T) {
	sj := minimalSnapshotJob()
	r := bindingJobReconciler(makeSnapshotJobReconciler(snapshotJobReconcilerScheme(), sj, readyStore("default")))
	r.CleanupStoreID = "store-v1-" + strings.Repeat("b", 64)

	updated := snapshotJobAfterReconcile(t, r, sj)

	assert.False(t, snapshotv1alpha1.IsSnapshotJobFailed(updated))
	running := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionRunning)
	require.NotNil(t, running)
	assert.Equal(t, ReasonStoreNotReady, running.Reason)
	assert.Contains(t, running.Message, "artifact cleanup serves only that store")
	assert.Zero(t, sourceJobCount(t, r))
}

func TestSnapshotJobWaitsForAStoreThatIsMissing(t *testing.T) {
	sj := minimalSnapshotJob()
	r := bindingJobReconciler(makeSnapshotJobReconciler(snapshotJobReconcilerScheme(), sj))

	updated := snapshotJobAfterReconcile(t, r, sj)

	assert.False(t, snapshotv1alpha1.IsSnapshotJobFailed(updated), "a store that is applied with the job can arrive after it")
	running := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionRunning)
	require.NotNil(t, running)
	assert.Equal(t, metav1.ConditionFalse, running.Status)
	assert.Equal(t, ReasonStoreNotFound, running.Reason)
	assert.Zero(t, sourceJobCount(t, r))

	require.NoError(t, r.Create(context.Background(), readyStore("default")))
	updated = snapshotJobAfterReconcile(t, r, sj)

	assert.False(t, snapshotv1alpha1.IsSnapshotJobFailed(updated))
	assert.Equal(t, 1, sourceJobCount(t, r), "the job starts when the store appears")
}

func TestSnapshotJobWaitsForAStoreThatDoesNotAllowItsNamespace(t *testing.T) {
	sj := minimalSnapshotJob()
	store := readyStore("default")
	store.Spec.AllowedNamespaces = &snapshotv1alpha1.AllowedNamespaces{From: snapshotv1alpha1.NamespacesFromList, Names: []string{"another"}}
	r := bindingJobReconciler(makeSnapshotJobReconciler(snapshotJobReconcilerScheme(), sj, store))

	updated := snapshotJobAfterReconcile(t, r, sj)

	assert.False(t, snapshotv1alpha1.IsSnapshotJobFailed(updated))
	running := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionRunning)
	require.NotNil(t, running)
	assert.Equal(t, ReasonNamespaceNotAllowed, running.Reason)
	assert.Zero(t, sourceJobCount(t, r))

	require.NoError(t, r.Get(context.Background(), client.ObjectKey{Name: "default"}, store))
	store.Spec.AllowedNamespaces.Names = []string{"another", sj.Namespace}
	require.NoError(t, r.Update(context.Background(), store))
	updated = snapshotJobAfterReconcile(t, r, sj)

	assert.Equal(t, 1, sourceJobCount(t, r), "the job starts when its namespace is added")
}

func TestSnapshotJobFailsForAStoreThatIsTerminating(t *testing.T) {
	terminating := readyStore("default")
	terminating.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	terminating.Finalizers = []string{SnapshotStoreProtectionFinalizer}
	sj := minimalSnapshotJob()
	r := bindingJobReconciler(makeSnapshotJobReconciler(snapshotJobReconcilerScheme(), sj, terminating))

	updated := snapshotJobAfterReconcile(t, r, sj)

	assert.True(t, snapshotv1alpha1.IsSnapshotJobFailed(updated))
	failed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, snapshotv1alpha1.ReasonInvalidSpec, failed.Reason)
	assert.Contains(t, failed.Message, ReasonStoreTerminating)
	assert.Zero(t, sourceJobCount(t, r))
}

func TestSnapshotJobContinuesWithASourceJobTheCacheDoesNotShowWhenTheStoreIsTerminating(t *testing.T) {
	terminating := readyStore("default")
	terminating.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	terminating.Finalizers = []string{SnapshotStoreProtectionFinalizer}
	sj := minimalSnapshotJob()
	scheme := snapshotJobReconcilerScheme()
	r := bindingJobReconciler(makeSnapshotJobReconciler(scheme, sj, terminating))
	job, err := buildSourceJob(sj, r.SourcePodSeccompProfile)
	require.NoError(t, err)
	require.NoError(t, controllerutil.SetControllerReference(sj, job, scheme))
	job.UID = "source-job-uid"
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(scheme).WithObjects(job).Build()

	updated := snapshotJobAfterReconcile(t, r, sj)

	assert.False(t, snapshotv1alpha1.IsSnapshotJobFailed(updated), "the source Job exists, so the job is not failed for its store")
	assert.EqualValues(t, "source-job-uid", updated.Status.SourceJobUID)
}

func TestSnapshotJobUsesTheStoreItsTemplateNames(t *testing.T) {
	sj := minimalSnapshotJob()
	sj.Spec.PodSnapshotTemplate.SnapshotStoreName = "gold"
	r := bindingJobReconciler(makeSnapshotJobReconciler(snapshotJobReconcilerScheme(), sj, readyStore("gold")))

	snapshotJobAfterReconcile(t, r, sj)

	assert.Equal(t, 1, sourceJobCount(t, r), "the default store does not exist, and the named one is ready")
}

func TestSnapshotJobBindingOffWaitsForAStoreOtherThanTheDefault(t *testing.T) {
	sj := minimalSnapshotJob()
	sj.Spec.PodSnapshotTemplate.SnapshotStoreName = "gold"
	r := makeSnapshotJobReconciler(snapshotJobReconcilerScheme(), sj, readyStore("gold"))
	r.DefaultStoreName = "default"

	updated := snapshotJobAfterReconcile(t, r, sj)

	running := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionRunning)
	require.NotNil(t, running)
	assert.Equal(t, ReasonStoreNotReady, running.Reason)
	assert.Contains(t, running.Message, "not bound to a store")
	assert.Zero(t, sourceJobCount(t, r))
}

func TestSnapshotJobBindingOffStartsWithoutAStoreObject(t *testing.T) {
	sj := minimalSnapshotJob()
	r := makeSnapshotJobReconciler(snapshotJobReconcilerScheme(), sj)
	r.DefaultStoreName = "default"

	snapshotJobAfterReconcile(t, r, sj)

	assert.Equal(t, 1, sourceJobCount(t, r))
}

func TestPodSnapshotFromAJobCarriesTheTemplateStore(t *testing.T) {
	sj := minimalSnapshotJob()
	sj.Spec.PodSnapshotTemplate.SnapshotStoreName = "gold"
	pod := sourcePodForJob(&batchv1.Job{})
	pod.Name = "source"

	snap, err := buildPodSnapshot(sj, pod)

	require.NoError(t, err)
	assert.Equal(t, "gold", snap.Spec.SnapshotStoreName)
}

func TestStoreChangeWakesOnlyTheJobsThatHaveNotStarted(t *testing.T) {
	unnamed := minimalSnapshotJob()
	unnamed.Name = "unnamed"
	named := minimalSnapshotJob()
	named.Name = "named"
	named.Spec.PodSnapshotTemplate.SnapshotStoreName = "gold"
	started := minimalSnapshotJob()
	started.Name = "started"
	started.Status.SourceJobUID = "job-uid"
	r := bindingJobReconciler(makeSnapshotJobReconciler(snapshotJobReconcilerScheme(), unnamed, named, started))

	byDefault := r.storeToWaitingSnapshotJobs(context.Background(), readyStore("default"))
	byName := r.storeToWaitingSnapshotJobs(context.Background(), readyStore("gold"))

	require.Len(t, byDefault, 1)
	assert.Equal(t, "unnamed", byDefault[0].Name)
	require.Len(t, byName, 1)
	assert.Equal(t, "named", byName[0].Name)
}
