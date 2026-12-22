// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/maintenance"
)

const (
	importStoreName = "models"
	importStoreID   = "store-id-models"
	importHandle    = "artifacts/origin-uid/containers/main"
)

// fakeArtifacts answers the artifact check from a set of handles. With
// noAnswer, it waits until the context of the check ends.
type fakeArtifacts struct {
	found    map[string]bool
	err      error
	noAnswer bool
	calls    []string
}

func (p *fakeArtifacts) ArtifactExists(ctx context.Context, store *snapshotv1alpha1.SnapshotStore, handle string) (bool, error) {
	p.calls = append(p.calls, store.Name+" "+handle)
	if p.noAnswer {
		<-ctx.Done()
		return false, ctx.Err()
	}
	if p.err != nil {
		return false, p.err
	}
	return p.found[handle], nil
}

type sharedFixture struct {
	r       *SharedSnapshotReconciler
	c       client.Client
	inStore *fakeArtifacts
}

func newSharedFixture(t *testing.T, objects ...client.Object) *sharedFixture {
	t.Helper()
	return newSharedFixtureWithInterceptor(t, interceptor.Funcs{}, objects...)
}

func newSharedFixtureWithInterceptor(t *testing.T, funcs interceptor.Funcs, objects ...client.Object) *sharedFixture {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, snapshotv1alpha1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).
		WithStatusSubresource(&snapshotv1alpha1.SharedSnapshot{}, &snapshotv1alpha1.PodSnapshotContent{}).
		WithIndex(&snapshotv1alpha1.PodSnapshotContent{}, contentArtifactField, contentArtifactIndexValues).
		WithIndex(&snapshotv1alpha1.SharedSnapshot{}, sharedSnapshotHandleField, sharedSnapshotHandleIndexValues).
		WithIndex(&snapshotv1alpha1.SharedSnapshot{}, sharedSnapshotStoreField, sharedSnapshotStoreIndexValues("default")).
		WithIndex(&snapshotv1alpha1.SharedSnapshot{}, sharedSnapshotPodSnapshotField, sharedSnapshotPodSnapshotIndexValues).
		WithIndex(&snapshotv1alpha1.SharedSnapshot{}, sharedSnapshotContentField, sharedSnapshotContentIndexValues).
		WithIndex(&snapshotv1alpha1.PodSnapshot{}, podSnapshotBoundContentField, podSnapshotBoundContentIndexValues).
		WithInterceptorFuncs(funcs).Build()
	inStore := &fakeArtifacts{found: map[string]bool{importHandle: true}}
	return &sharedFixture{
		r: &SharedSnapshotReconciler{
			Client: c, APIReader: c, Artifacts: inStore, DefaultStoreName: "default", BindingEnabled: true,
		},
		c: c, inStore: inStore,
	}
}

func (f *sharedFixture) reconcile(t *testing.T, name string) ctrl.Result {
	t.Helper()
	result, err := f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: name}})
	require.NoError(t, err)
	return result
}

func (f *sharedFixture) shared(t *testing.T, name string) *snapshotv1alpha1.SharedSnapshot {
	t.Helper()
	shared := &snapshotv1alpha1.SharedSnapshot{}
	require.NoError(t, f.c.Get(t.Context(), types.NamespacedName{Name: name}, shared))
	return shared
}

// content returns the stored content, or nil when it does not exist.
func (f *sharedFixture) content(t *testing.T, name string) *snapshotv1alpha1.PodSnapshotContent {
	t.Helper()
	content := &snapshotv1alpha1.PodSnapshotContent{}
	err := f.c.Get(t.Context(), types.NamespacedName{Name: name}, content)
	if apierrors.IsNotFound(err) {
		return nil
	}
	require.NoError(t, err)
	return content
}

func (f *sharedFixture) contents(t *testing.T) []snapshotv1alpha1.PodSnapshotContent {
	t.Helper()
	contents := &snapshotv1alpha1.PodSnapshotContentList{}
	require.NoError(t, f.c.List(t.Context(), contents))
	return contents.Items
}

// delete marks the SharedSnapshot as deleted and runs the reconcile that
// releases it.
func (f *sharedFixture) delete(t *testing.T, name string) {
	t.Helper()
	require.NoError(t, f.c.Delete(t.Context(), f.shared(t, name)))
	f.reconcile(t, name)
}

func (f *sharedFixture) assertGone(t *testing.T, name string) {
	t.Helper()
	err := f.c.Get(t.Context(), types.NamespacedName{Name: name}, &snapshotv1alpha1.SharedSnapshot{})
	assert.True(t, apierrors.IsNotFound(err), "the SharedSnapshot is released: %v", err)
}

func readyCondition(conditions []metav1.Condition) metav1.Condition {
	if cond := meta.FindStatusCondition(conditions, snapshotv1alpha1.PodSnapshotConditionReady); cond != nil {
		return *cond
	}
	return metav1.Condition{}
}

func assertSharedNotReady(t *testing.T, f *sharedFixture, name, reason string) metav1.Condition {
	t.Helper()
	cond := readyCondition(f.shared(t, name).Status.Conditions)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, reason, cond.Reason)
	return cond
}

func assertSharedReady(t *testing.T, f *sharedFixture, name string) {
	t.Helper()
	cond := readyCondition(f.shared(t, name).Status.Conditions)
	assert.Equal(t, metav1.ConditionTrue, cond.Status, cond.Message)
	assert.Equal(t, ReasonSnapshotReady, cond.Reason)
}

func importStore(name, storeID string) *snapshotv1alpha1.SnapshotStore {
	return &snapshotv1alpha1.SnapshotStore{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid")},
		Spec:       snapshotv1alpha1.SnapshotStoreSpec{ReclaimPolicy: snapshotv1alpha1.ReclaimPolicyDelete},
		Status: snapshotv1alpha1.SnapshotStoreStatus{
			StoreID: storeID,
			Conditions: []metav1.Condition{{
				Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: ReasonStoreReachable,
			}},
		},
	}
}

// importOf returns a SharedSnapshot that imports the artifact of container
// main at importHandle from the store models.
func importOf(name string, mutate ...func(*snapshotv1alpha1.SharedSnapshot)) *snapshotv1alpha1.SharedSnapshot {
	shared := &snapshotv1alpha1.SharedSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid")},
		Spec: snapshotv1alpha1.SharedSnapshotSpec{
			AllowedNamespaces: snapshotv1alpha1.AllowedNamespaces{From: snapshotv1alpha1.NamespacesFromAll},
			Source: snapshotv1alpha1.SharedSnapshotSource{Storage: &snapshotv1alpha1.SharedSnapshotStorageSource{
				SnapshotStoreName: importStoreName,
				Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{
					{ContainerName: "main", ArtifactHandle: importHandle},
				},
			}},
		},
	}
	for _, m := range mutate {
		m(shared)
	}
	return shared
}

func withContainerSettings(period int32) func(*snapshotv1alpha1.SharedSnapshot) {
	return func(shared *snapshotv1alpha1.SharedSnapshot) {
		shared.Spec.Containers = []snapshotv1alpha1.ContainerSnapshotConfig{{
			Name: "main",
			Lifecycle: &snapshotv1alpha1.SnapshotLifecycle{
				PostRestore: &snapshotv1alpha1.PostRestoreAction{PeriodSeconds: period},
			},
		}}
	}
}

// checkpointContent returns content that took a checkpoint into the store
// models and published importHandle.
func checkpointContent(ready bool) *snapshotv1alpha1.PodSnapshotContent {
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{
			Name: "podsnapshotcontent-owner-uid", UID: "origin-uid",
			Finalizers: []string{maintenance.PodSnapshotContentArtifactCleanupFinalizer},
		},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "team-a", Name: "owner", UID: "owner-uid"},
			Source: &snapshotv1alpha1.PodSnapshotContentSource{
				PodRef:   snapshotv1alpha1.PodReference{Name: "worker-0", UID: "pod-uid", Containers: []string{"main"}},
				NodeName: "node-a",
			},
			Storage: &snapshotv1alpha1.CheckpointStorageBinding{
				StoreID: importStoreID, SnapshotStoreName: importStoreName, ReclaimPolicy: snapshotv1alpha1.ReclaimPolicyDelete,
			},
		},
		Status: snapshotv1alpha1.PodSnapshotContentStatus{
			Storage: &snapshotv1alpha1.CheckpointStorageStatus{Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{
				{ContainerName: "main", ArtifactHandle: importHandle},
			}},
		},
	}
	if ready {
		content.Status.Conditions = []metav1.Condition{{
			Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "CheckpointSucceeded",
		}}
	}
	return content
}

func importedName() string {
	return importedContentName(importStoreID, importOf("any").Spec.Source.Storage.Artifacts)
}

func TestSharedSnapshotImportCreatesContentAndBecomesReady(t *testing.T) {
	f := newSharedFixture(t, importStore(importStoreName, importStoreID), importOf("llama", withContainerSettings(30)))

	result := f.reconcile(t, "llama")

	assert.Zero(t, result)
	shared := f.shared(t, "llama")
	assert.True(t, controllerutil.ContainsFinalizer(shared, sharedSnapshotFinalizer))
	assert.Equal(t, importedName(), shared.Status.ContentName)
	assertSharedReady(t, f, "llama")

	content := f.content(t, importedName())
	require.NotNil(t, content)
	assert.True(t, content.IsImported())
	assert.Nil(t, content.Spec.PodSnapshotRef)
	assert.Equal(t, &snapshotv1alpha1.CheckpointStorageBinding{
		StoreID: importStoreID, SnapshotStoreName: importStoreName, ReclaimPolicy: snapshotv1alpha1.ReclaimPolicyRetain,
	}, content.Spec.Storage, "the policy is Retain, whatever the policy of the store is")
	assert.Equal(t, shared.Spec.Containers, content.Spec.Containers)
	assert.Equal(t, map[string]string{snapshotv1alpha1.SnapshotStoreLabel: importStoreName}, content.Labels,
		"imported content has no node label, so no agent takes a checkpoint for it")
	assert.Empty(t, content.Finalizers, "imported content has no artifact cleanup finalizer")
	assert.Equal(t, shared.Spec.Source.Storage.Artifacts, content.Status.Storage.Artifacts)
	assert.Equal(t, []snapshotv1alpha1.BoundSharedSnapshot{{Name: "llama", UID: "llama-uid"}}, content.Status.SharedSnapshots)
	assert.Empty(t, content.Status.BoundPodSnapshots)
	ready := readyCondition(content.Status.Conditions)
	assert.Equal(t, metav1.ConditionTrue, ready.Status)
	assert.Equal(t, ReasonArtifactFound, ready.Reason)
	assert.Equal(t, []string{importStoreName + " " + importHandle}, f.inStore.calls)

	// A second pass changes nothing and does not ask the store again.
	f.reconcile(t, "llama")
	assert.Len(t, f.inStore.calls, 1)
	assert.Equal(t, content.ResourceVersion, f.content(t, importedName()).ResourceVersion)
}

func TestSharedSnapshotImportUsesTheDefaultStore(t *testing.T) {
	f := newSharedFixture(t, importStore("default", "store-id-default"),
		importOf("llama", func(shared *snapshotv1alpha1.SharedSnapshot) { shared.Spec.Source.Storage.SnapshotStoreName = "" }))

	f.reconcile(t, "llama")

	assertSharedReady(t, f, "llama")
	content := f.content(t, f.shared(t, "llama").Status.ContentName)
	require.NotNil(t, content)
	assert.Equal(t, "default", content.Spec.Storage.SnapshotStoreName)
	assert.Equal(t, "store-id-default", content.Spec.Storage.StoreID)
}

func TestSharedSnapshotImportWaitsForItsStore(t *testing.T) {
	notReady := importStore(importStoreName, importStoreID)
	notReady.Status.Conditions[0].Status = metav1.ConditionFalse
	notReady.Status.Conditions[0].Reason = ReasonStoreUnreachable
	noID := importStore(importStoreName, "")
	terminating := importStore(importStoreName, importStoreID)
	terminating.DeletionTimestamp = ptr.To(metav1.Now())
	terminating.Finalizers = []string{SnapshotStoreProtectionFinalizer}
	// An import has no namespace, so a store that allows no namespace is usable.
	closed := importStore(importStoreName, importStoreID)
	closed.Spec.AllowedNamespaces = &snapshotv1alpha1.AllowedNamespaces{From: snapshotv1alpha1.NamespacesFromList}

	cases := map[string]struct {
		store      *snapshotv1alpha1.SnapshotStore
		bindingOff bool
		noDefault  bool
		reason     string
	}{
		"no store is named and there is no default store": {noDefault: true, reason: ReasonStoreNotFound},
		"the store does not exist":                        {reason: ReasonStoreNotFound},
		"the store is not Ready":                          {store: notReady, reason: ReasonStoreNotReady},
		"the store has no store ID":                       {store: noID, reason: ReasonStoreNotReady},
		"the store is being deleted":                      {store: terminating, reason: ReasonStoreTerminating},
		"contents are not bound to a store":               {store: importStore(importStoreName, importStoreID), bindingOff: true, reason: ReasonStoreNotReady},
		"the store allows no namespace":                   {store: closed},
		"the store is Ready and has no list":              {store: importStore(importStoreName, importStoreID)},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			objects := []client.Object{importOf("llama")}
			if tc.store != nil {
				objects = append(objects, tc.store)
			}
			f := newSharedFixture(t, objects...)
			f.r.BindingEnabled = !tc.bindingOff
			if tc.noDefault {
				f.r.DefaultStoreName = ""
				shared := f.shared(t, "llama")
				shared.Spec.Source.Storage.SnapshotStoreName = ""
				require.NoError(t, f.c.Update(t.Context(), shared))
			}

			result := f.reconcile(t, "llama")

			assert.Zero(t, result, "a change of the store starts the next attempt")
			if tc.reason == "" {
				assertSharedReady(t, f, "llama")
				return
			}
			assertSharedNotReady(t, f, "llama", tc.reason)
			assert.Empty(t, f.shared(t, "llama").Status.ContentName)
			assert.Empty(t, f.contents(t), "no content is created before the store can be used")
			assert.Empty(t, f.inStore.calls)
		})
	}
}

func TestSharedSnapshotImportRetriesUntilTheArtifactIsFound(t *testing.T) {
	f := newSharedFixture(t, importStore(importStoreName, importStoreID), importOf("llama"))
	f.inStore.found = nil

	first := f.reconcile(t, "llama")
	second := f.reconcile(t, "llama")

	assert.Equal(t, storeRetryBase, first.RequeueAfter)
	assert.Equal(t, 2*storeRetryBase, second.RequeueAfter, "the delay grows with each attempt that fails")
	cond := assertSharedNotReady(t, f, "llama", ReasonArtifactNotFound)
	assert.Contains(t, cond.Message, `holds no complete snapshot at the artifact handle of container "main"`)
	content := f.content(t, importedName())
	require.NotNil(t, content, "the content exists before its artifact is found")
	contentReady := readyCondition(content.Status.Conditions)
	assert.Equal(t, metav1.ConditionFalse, contentReady.Status)
	assert.Equal(t, ReasonArtifactNotFound, contentReady.Reason, "the content names the same reason")
	assert.Len(t, content.Status.SharedSnapshots, 1)

	f.inStore.found = map[string]bool{importHandle: true}
	third := f.reconcile(t, "llama")

	assert.Zero(t, third)
	assertSharedReady(t, f, "llama")
	assert.True(t, snapshotv1alpha1.IsPodSnapshotContentSucceeded(f.content(t, importedName())))

	// The count of failed attempts starts again after a success.
	f.r.mu.Lock()
	defer f.r.mu.Unlock()
	assert.Empty(t, f.r.failures)
}

func TestSharedSnapshotImportDoesNotWaitForAStoreThatDoesNotAnswer(t *testing.T) {
	f := newSharedFixture(t, importStore(importStoreName, importStoreID), importOf("llama"))
	f.inStore.noAnswer = true
	f.r.ArtifactCheckTimeout = 10 * time.Millisecond

	result := f.reconcile(t, "llama")

	assert.Equal(t, storeRetryBase, result.RequeueAfter)
	assertSharedNotReady(t, f, "llama", ReasonStoreUnreachable)
	assert.Len(t, f.inStore.calls, 1)
}

func TestSharedSnapshotImportReportsAStoreThatCannotBeChecked(t *testing.T) {
	cases := map[string]struct {
		err     error
		reason  string
		message string
		retry   time.Duration
	}{
		"the handle does not name an artifact": {
			err:     fmt.Errorf("%w: want artifacts/<uid>/containers/<container>", maintenance.ErrInvalidHandle),
			reason:  ReasonArtifactHandleInvalid,
			message: "want artifacts/<uid>/containers/<container>",
		},
		"the store cannot be reached": {
			err: errors.New("connection refused"), reason: ReasonStoreUnreachable, message: "the operator log has the error",
			retry: storeRetryBase,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := newSharedFixture(t, importStore(importStoreName, importStoreID), importOf("llama"))
			f.inStore.err = tc.err

			result := f.reconcile(t, "llama")

			assert.Equal(t, tc.retry, result.RequeueAfter)
			cond := assertSharedNotReady(t, f, "llama", tc.reason)
			assert.Contains(t, cond.Message, tc.message)
			contentReady := readyCondition(f.content(t, importedName()).Status.Conditions)
			assert.Equal(t, metav1.ConditionFalse, contentReady.Status)
			assert.Equal(t, tc.reason, contentReady.Reason)
		})
	}
}

// A store error can have other text with each attempt. A write of that text to
// the content would start the next attempt at once, ahead of the retry delay.
func TestSharedSnapshotImportDoesNotWriteTheContentAgainForANewStoreError(t *testing.T) {
	f := newSharedFixture(t, importStore(importStoreName, importStoreID), importOf("llama"))
	f.inStore.err = errors.New("service unavailable, request ID 1")
	f.reconcile(t, "llama")
	written := f.content(t, importedName()).ResourceVersion

	f.inStore.err = errors.New("service unavailable, request ID 2")
	f.reconcile(t, "llama")

	assertSharedNotReady(t, f, "llama", ReasonStoreUnreachable)
	assert.Equal(t, written, f.content(t, importedName()).ResourceVersion)
}

func TestSharedSnapshotImportsOfOneArtifactShareOneContent(t *testing.T) {
	f := newSharedFixture(t, importStore(importStoreName, importStoreID),
		importOf("first", withContainerSettings(30)), importOf("second", withContainerSettings(30)))

	f.reconcile(t, "first")
	f.reconcile(t, "second")

	assertSharedReady(t, f, "first")
	assertSharedReady(t, f, "second")
	assert.Equal(t, importedName(), f.shared(t, "second").Status.ContentName)
	require.Len(t, f.contents(t), 1)
	assert.Equal(t, []snapshotv1alpha1.BoundSharedSnapshot{
		{Name: "first", UID: "first-uid"}, {Name: "second", UID: "second-uid"},
	}, f.content(t, importedName()).Status.SharedSnapshots)
	assert.Len(t, f.inStore.calls, 1, "content that is Ready is not checked again")
}

func TestSharedSnapshotImportRefusesContentWithOtherContainerSettings(t *testing.T) {
	f := newSharedFixture(t, importStore(importStoreName, importStoreID),
		importOf("first", withContainerSettings(30)), importOf("second", withContainerSettings(60)), importOf("third"))
	f.reconcile(t, "first")

	for _, name := range []string{"second", "third"} {
		result := f.reconcile(t, name)

		assert.Zero(t, result)
		cond := assertSharedNotReady(t, f, name, ReasonContainerSettingsDiffer)
		assert.Contains(t, cond.Message, importedName())
		assert.Empty(t, f.shared(t, name).Status.ContentName, "content that cannot be used is not recorded")
	}
	require.Len(t, f.contents(t), 1)
	assert.Len(t, f.content(t, importedName()).Status.SharedSnapshots, 1)

	// When the content is gone, the SharedSnapshot gets content of its own.
	f.delete(t, "first")
	require.Nil(t, f.content(t, importedName()))
	f.reconcile(t, "second")

	assertSharedReady(t, f, "second")
	assert.Equal(t, int32(60), f.content(t, importedName()).Spec.Containers[0].Lifecycle.PostRestore.PeriodSeconds)
}

// Two imports with other settings can both record the derived name before the
// content exists. The one that loses the create finds content that it cannot
// use.
func TestSharedSnapshotImportRefusesRecordedContentWithOtherContainerSettings(t *testing.T) {
	second := importOf("second", withContainerSettings(60))
	second.Status.ContentName = importedName()
	f := newSharedFixture(t, importStore(importStoreName, importStoreID), importOf("first", withContainerSettings(30)), second)
	f.reconcile(t, "first")

	f.reconcile(t, "second")

	assertSharedNotReady(t, f, "second", ReasonContainerSettingsDiffer)
	assert.Len(t, f.content(t, importedName()).Status.SharedSnapshots, 1)

	// The content stays while the second SharedSnapshot names it, and goes
	// with it.
	f.delete(t, "first")
	require.NotNil(t, f.content(t, importedName()))
	f.delete(t, "second")
	assert.Nil(t, f.content(t, importedName()))
}

// settingsInContentOf returns the container settings that the operator writes
// to the content of a PodSnapshot with the given settings. A test of content
// that took a checkpoint uses it, so that the test follows that copy.
func settingsInContentOf(settings snapshotv1alpha1.ContainerSnapshotConfig) []snapshotv1alpha1.ContainerSnapshotConfig {
	snap := makeSnapshotForReconcile()
	snap.Spec.Source.PodRef.Containers = []string{settings.Name}
	snap.Spec.Containers = []snapshotv1alpha1.ContainerSnapshotConfig{settings}
	r := makeSnapshotReconciler(snapshotReconcilerScheme())
	return r.buildPodSnapshotContent(snap, "content-x", scheduledPod(), nil).Spec.Containers
}

// Content that took the checkpoint keeps the checkpoint readiness probe of its
// PodSnapshot. A SharedSnapshot cannot set a probe, and a restore does not use
// it, so the probe does not make the container settings differ.
func TestSharedSnapshotImportUsesContentThatHasACheckpointReadinessProbe(t *testing.T) {
	probe := &snapshotv1alpha1.CheckpointReadinessProbe{PeriodSeconds: 5}
	for name, tc := range map[string]struct {
		lifecycle *snapshotv1alpha1.SnapshotLifecycle
		shared    *snapshotv1alpha1.SharedSnapshot
	}{
		"a probe and no other setting": {
			shared: importOf("llama"),
		},
		"a probe and a lifecycle": {
			lifecycle: &snapshotv1alpha1.SnapshotLifecycle{
				PostRestore: &snapshotv1alpha1.PostRestoreAction{PeriodSeconds: 30},
			},
			shared: importOf("llama", withContainerSettings(30)),
		},
	} {
		t.Run(name, func(t *testing.T) {
			content := checkpointContent(true)
			content.Spec.Containers = settingsInContentOf(snapshotv1alpha1.ContainerSnapshotConfig{
				Name: "main", CheckpointReadinessProbe: probe, Lifecycle: tc.lifecycle,
			})
			require.NotNil(t, content.Spec.Containers[0].CheckpointReadinessProbe, "the content holds the probe")
			f := newSharedFixture(t, importStore(importStoreName, importStoreID), content, tc.shared)

			f.reconcile(t, "llama")

			assertSharedReady(t, f, "llama")
			assert.Equal(t, content.Name, f.shared(t, "llama").Status.ContentName)
			require.Len(t, f.contents(t), 1)
		})
	}
}

// The lifecycle of the content still decides: a SharedSnapshot with another
// lifecycle cannot use content that has a probe.
func TestSharedSnapshotImportComparesTheLifecycleOfContentThatHasAProbe(t *testing.T) {
	content := checkpointContent(true)
	content.Spec.Containers = []snapshotv1alpha1.ContainerSnapshotConfig{{
		Name:                     "main",
		CheckpointReadinessProbe: &snapshotv1alpha1.CheckpointReadinessProbe{PeriodSeconds: 5},
		Lifecycle: &snapshotv1alpha1.SnapshotLifecycle{
			PostRestore: &snapshotv1alpha1.PostRestoreAction{PeriodSeconds: 30},
		},
	}}
	f := newSharedFixture(t, importStore(importStoreName, importStoreID), content,
		importOf("other", withContainerSettings(60)), importOf("none"))

	for _, name := range []string{"other", "none"} {
		f.reconcile(t, name)

		assertSharedNotReady(t, f, name, ReasonContainerSettingsDiffer)
		assert.Empty(t, f.shared(t, name).Status.ContentName)
	}
}

func TestSharedSnapshotImportUsesTheContentThatTookTheCheckpoint(t *testing.T) {
	f := newSharedFixture(t, importStore(importStoreName, importStoreID), checkpointContent(false), importOf("llama"))

	result := f.reconcile(t, "llama")

	assert.Zero(t, result)
	shared := f.shared(t, "llama")
	assert.Equal(t, "podsnapshotcontent-owner-uid", shared.Status.ContentName)
	assertSharedNotReady(t, f, "llama", ReasonContentNotReady)
	require.Len(t, f.contents(t), 1, "no imported content is created for an artifact that has content")
	content := f.content(t, "podsnapshotcontent-owner-uid")
	assert.Equal(t, []snapshotv1alpha1.BoundSharedSnapshot{{Name: "llama", UID: "llama-uid"}}, content.Status.SharedSnapshots)
	assert.Empty(t, content.Status.Conditions, "the agent marks content that took a checkpoint, not the operator")
	assert.Empty(t, f.inStore.calls)

	// The agent marks the content Ready.
	base := content.DeepCopy()
	meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "CheckpointSucceeded",
	})
	require.NoError(t, f.c.Status().Patch(t.Context(), content, client.MergeFrom(base)))
	f.reconcile(t, "llama")

	assertSharedReady(t, f, "llama")
	assert.Empty(t, f.inStore.calls)
}

func TestSharedSnapshotImportReportsContentThatFailed(t *testing.T) {
	content := checkpointContent(false)
	content.Status.Conditions = []metav1.Condition{{
		Type: snapshotv1alpha1.PodSnapshotConditionFailed, Status: metav1.ConditionTrue, Reason: "CheckpointFailed",
	}}
	f := newSharedFixture(t, importStore(importStoreName, importStoreID), content, importOf("llama"))

	f.reconcile(t, "llama")

	cond := assertSharedNotReady(t, f, "llama", ReasonContentNotReady)
	assert.Contains(t, cond.Message, "failed")
}

func TestSharedSnapshotImportRefusesContentItCannotUse(t *testing.T) {
	member := checkpointContent(true)
	member.Spec.PodGroup = &snapshotv1alpha1.PodGroupSnapshotMembership{Name: "group", UID: "group-uid", MemberID: "worker"}

	t.Run("content of a pod group member", func(t *testing.T) {
		f := newSharedFixture(t, importStore(importStoreName, importStoreID), member, importOf("llama"))

		result := f.reconcile(t, "llama")

		assert.Zero(t, result)
		cond := assertSharedNotReady(t, f, "llama", ReasonContentNotUsable)
		assert.Contains(t, cond.Message, "pod group")
		assert.Empty(t, f.shared(t, "llama").Status.ContentName)
		assert.Empty(t, f.content(t, member.Name).Status.SharedSnapshots)
		require.Len(t, f.contents(t), 1)
	})

	// The cleanup of content that is being deleted can still delete the data,
	// so no imported content is created for the artifact before it is gone.
	// The import has other container settings than the content. They do not
	// matter: when the content is gone, the import gets its own content.
	t.Run("content of the artifact that is being deleted", func(t *testing.T) {
		leaving := checkpointContent(true)
		leaving.DeletionTimestamp = ptr.To(metav1.Now())
		f := newSharedFixture(t, importStore(importStoreName, importStoreID), leaving,
			importOf("llama", withContainerSettings(5)))

		result := f.reconcile(t, "llama")

		assert.Zero(t, result, "the delete of the content starts the next attempt")
		cond := assertSharedNotReady(t, f, "llama", ReasonContentNotReady)
		assert.Contains(t, cond.Message, "is being deleted")
		assert.Empty(t, f.shared(t, "llama").Status.ContentName)
		require.Len(t, f.contents(t), 1)
	})

	t.Run("recorded content that is gone and took a checkpoint", func(t *testing.T) {
		shared := importOf("llama")
		shared.Status.ContentName = "podsnapshotcontent-owner-uid"
		f := newSharedFixture(t, importStore(importStoreName, importStoreID), shared)

		result := f.reconcile(t, "llama")

		assert.Zero(t, result)
		cond := assertSharedNotReady(t, f, "llama", ReasonContentNotUsable)
		assert.Contains(t, cond.Message, "does not exist")
		assert.Empty(t, f.contents(t), "content with the name of a checkpoint is not created as an import")
	})

	t.Run("recorded content in another store", func(t *testing.T) {
		other := checkpointContent(true)
		other.Spec.Storage.StoreID = "store-id-other"
		shared := importOf("llama")
		shared.Status.ContentName = other.Name
		f := newSharedFixture(t, importStore(importStoreName, importStoreID), other, shared)

		f.reconcile(t, "llama")

		cond := assertSharedNotReady(t, f, "llama", ReasonContentNotUsable)
		assert.Contains(t, cond.Message, "is not in store")
		assert.Empty(t, f.content(t, other.Name).Status.SharedSnapshots)
	})

	t.Run("recorded content with other handles", func(t *testing.T) {
		other := checkpointContent(true)
		other.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/other-uid/containers/main"
		shared := importOf("llama")
		shared.Status.ContentName = other.Name
		f := newSharedFixture(t, importStore(importStoreName, importStoreID), other, shared)

		f.reconcile(t, "llama")

		cond := assertSharedNotReady(t, f, "llama", ReasonContentNotUsable)
		assert.Contains(t, cond.Message, "other artifact handles")
	})
}

// The store comes from the cache, which can be behind. The store is read again
// from the API server after the content is created, as for a checkpoint.
// Content of a store that is gone is deleted, so it does not escape the
// protection of the store.
func TestSharedSnapshotImportDeletesNewContentWhenTheStoreIsGone(t *testing.T) {
	f := newSharedFixture(t, importStore(importStoreName, importStoreID), importOf("llama"))
	f.r.APIReader = newSharedFixture(t).c

	_, err := f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "llama"}})

	require.ErrorIs(t, err, errStoreGone)
	assert.Empty(t, f.contents(t))
	assert.Equal(t, importedName(), f.shared(t, "llama").Status.ContentName)
}

// Settings that are absent equal an empty list.
func TestSharedSnapshotImportUsesContentWithAnEmptyListOfContainerSettings(t *testing.T) {
	existing := importedContent(importOf("first"), importedName(), importStore(importStoreName, importStoreID))
	existing.Spec.Containers = []snapshotv1alpha1.ContainerSnapshotConfig{}

	assert.Nil(t, contentUsability(importOf("llama"), existing, importStore(importStoreName, importStoreID)))
}

func TestSharedSnapshotImportCreatesContentAgainWhenItIsGone(t *testing.T) {
	f := newSharedFixture(t, importStore(importStoreName, importStoreID), importOf("llama"))
	f.reconcile(t, "llama")
	require.NoError(t, f.c.Delete(t.Context(), f.content(t, importedName())))

	f.reconcile(t, "llama")

	assertSharedReady(t, f, "llama")
	content := f.content(t, importedName())
	require.NotNil(t, content)
	assert.Len(t, content.Status.SharedSnapshots, 1)
}

// Two SharedSnapshots can import one artifact at the same time. The one that
// loses the create reads the content from the API server and uses it.
func TestSharedSnapshotImportAdoptsContentThatWasCreatedAtTheSameTime(t *testing.T) {
	missedOnce := false
	funcs := interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, isContent := obj.(*snapshotv1alpha1.PodSnapshotContent); isContent && !missedOnce {
			missedOnce = true
			return apierrors.NewNotFound(schema.GroupResource{Group: "nvidia.com", Resource: "podsnapshotcontents"}, key.Name)
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	existing := importedContent(importOf("first"), importedName(), importStore(importStoreName, importStoreID))
	f := newSharedFixtureWithInterceptor(t, funcs, importStore(importStoreName, importStoreID), existing, importOf("second"))

	f.reconcile(t, "second")

	require.True(t, missedOnce)
	assertSharedReady(t, f, "second")
	require.Len(t, f.contents(t), 1)
	content := f.content(t, importedName())
	assert.Equal(t, []snapshotv1alpha1.BoundSharedSnapshot{{Name: "second", UID: "second-uid"}}, content.Status.SharedSnapshots)
	assert.NotNil(t, content.Status.Storage, "the artifact handles are recorded on content that has none")
}

func TestSharedSnapshotImportWaitsForAPlaceInTheList(t *testing.T) {
	full := importedContent(importOf("first"), importedName(), importStore(importStoreName, importStoreID))
	for i := range maxBoundSharedSnapshots {
		full.Status.SharedSnapshots = append(full.Status.SharedSnapshots, snapshotv1alpha1.BoundSharedSnapshot{
			Name: fmt.Sprintf("shared-%d", i), UID: types.UID(fmt.Sprintf("uid-%d", i)),
		})
	}
	f := newSharedFixture(t, importStore(importStoreName, importStoreID), full, importOf("late"))

	result := f.reconcile(t, "late")

	assert.Zero(t, result, "a change of the content starts the next attempt")
	assertSharedNotReady(t, f, "late", ReasonSharedSnapshotLimitReached)
	assert.Equal(t, importedName(), f.shared(t, "late").Status.ContentName)
	assert.Len(t, f.content(t, importedName()).Status.SharedSnapshots, maxBoundSharedSnapshots)
}

func TestSharedSnapshotDeleteReleasesItsContent(t *testing.T) {
	t.Run("the last user takes imported content with it", func(t *testing.T) {
		f := newSharedFixture(t, importStore(importStoreName, importStoreID), importOf("llama"))
		f.reconcile(t, "llama")

		f.delete(t, "llama")

		f.assertGone(t, "llama")
		assert.Nil(t, f.content(t, importedName()))
	})

	t.Run("another SharedSnapshot keeps the content", func(t *testing.T) {
		f := newSharedFixture(t, importStore(importStoreName, importStoreID), importOf("first"), importOf("second"))
		f.reconcile(t, "first")
		f.reconcile(t, "second")

		f.delete(t, "first")

		f.assertGone(t, "first")
		content := f.content(t, importedName())
		require.NotNil(t, content)
		assert.Equal(t, []snapshotv1alpha1.BoundSharedSnapshot{{Name: "second", UID: "second-uid"}}, content.Status.SharedSnapshots)

		f.delete(t, "second")
		assert.Nil(t, f.content(t, importedName()))
	})

	t.Run("a PodSnapshot keeps the content", func(t *testing.T) {
		user := &snapshotv1alpha1.PodSnapshot{
			ObjectMeta: metav1.ObjectMeta{Namespace: "team-b", Name: "user", UID: "user-uid"},
			Spec: snapshotv1alpha1.PodSnapshotSpec{
				Source: snapshotv1alpha1.PodSnapshotSource{SharedSnapshotRef: &snapshotv1alpha1.SharedSnapshotReference{Name: "llama"}},
			},
			Status: snapshotv1alpha1.PodSnapshotStatus{BoundPodSnapshotContentName: ptr.To(importedName())},
		}
		f := newSharedFixture(t, importStore(importStoreName, importStoreID), importOf("llama"), user)
		f.reconcile(t, "llama")

		f.delete(t, "llama")

		f.assertGone(t, "llama")
		content := f.content(t, importedName())
		require.NotNil(t, content)
		assert.Empty(t, content.Status.SharedSnapshots)
	})

	t.Run("content that took a checkpoint goes with its last user", func(t *testing.T) {
		f := newSharedFixture(t, importStore(importStoreName, importStoreID), checkpointContent(true), importOf("llama"))
		f.reconcile(t, "llama")
		assertSharedReady(t, f, "llama")

		f.delete(t, "llama")

		f.assertGone(t, "llama")
		content := f.content(t, "podsnapshotcontent-owner-uid")
		require.NotNil(t, content, "the artifact cleanup finalizer holds the content")
		assert.False(t, content.DeletionTimestamp.IsZero(), "the content is deleted, and its cleanup follows its reclaim policy")
	})

	// The name is recorded before the content lists the SharedSnapshot. A
	// delete between the two writes still finds the content.
	t.Run("content that does not list it yet", func(t *testing.T) {
		shared := importOf("llama")
		shared.Status.ContentName = importedName()
		shared.Finalizers = []string{sharedSnapshotFinalizer}
		created := importedContent(shared, importedName(), importStore(importStoreName, importStoreID))
		f := newSharedFixture(t, importStore(importStoreName, importStoreID), shared, created)

		f.delete(t, "llama")

		f.assertGone(t, "llama")
		assert.Nil(t, f.content(t, importedName()))
	})

	t.Run("content that is gone", func(t *testing.T) {
		shared := importOf("llama")
		shared.Status.ContentName = importedName()
		shared.Finalizers = []string{sharedSnapshotFinalizer}
		f := newSharedFixture(t, shared)

		f.delete(t, "llama")

		f.assertGone(t, "llama")
	})

	t.Run("no content was recorded", func(t *testing.T) {
		f := newSharedFixture(t, importOf("llama"))
		f.reconcile(t, "llama")
		assertSharedNotReady(t, f, "llama", ReasonStoreNotFound)

		f.delete(t, "llama")

		f.assertGone(t, "llama")
	})
}

// A user that is added between the check and the delete changes the content,
// so the delete fails on its precondition and the SharedSnapshot is kept for
// the next pass.
func TestSharedSnapshotDeleteKeepsContentThatGetsAUserDuringTheDelete(t *testing.T) {
	var f *sharedFixture
	added := false
	funcs := interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
		if content, isContent := obj.(*snapshotv1alpha1.PodSnapshotContent); isContent && !added {
			added = true
			stored := f.content(t, content.Name)
			base := stored.DeepCopy()
			stored.Status.SharedSnapshots = []snapshotv1alpha1.BoundSharedSnapshot{{Name: "second", UID: "second-uid"}}
			require.NoError(t, c.Status().Patch(ctx, stored, client.MergeFrom(base)))
		}
		return c.Delete(ctx, obj, opts...)
	}}
	f = newSharedFixtureWithInterceptor(t, funcs, importStore(importStoreName, importStoreID), importOf("first"), importOf("second"))
	f.reconcile(t, "first")
	require.NoError(t, f.c.Delete(t.Context(), f.shared(t, "first")))

	_, err := f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "first"}})

	require.Error(t, err)
	assert.True(t, apierrors.IsConflict(err), "%v", err)
	assert.True(t, controllerutil.ContainsFinalizer(f.shared(t, "first"), sharedSnapshotFinalizer))
	require.NotNil(t, f.content(t, importedName()))

	// The next pass sees the new user and releases the SharedSnapshot.
	f.reconcile(t, "first")
	f.assertGone(t, "first")
	assert.NotNil(t, f.content(t, importedName()))
}

func TestAddBoundSharedSnapshotRefusesContentThatIsBeingDeleted(t *testing.T) {
	content := checkpointContent(true)
	content.DeletionTimestamp = ptr.To(metav1.Now())
	f := newSharedFixture(t, content)

	err := addBoundSharedSnapshot(t.Context(), f.c, importOf("llama"), content)

	require.ErrorContains(t, err, "is being deleted")
	assert.Empty(t, f.content(t, content.Name).Status.SharedSnapshots)
}

func TestImportedContentName(t *testing.T) {
	artifacts := func(container, handle string) []snapshotv1alpha1.PublishedContainerArtifact {
		return []snapshotv1alpha1.PublishedContainerArtifact{{ContainerName: container, ArtifactHandle: handle}}
	}
	name := importedContentName(importStoreID, artifacts("main", importHandle))

	assert.Equal(t, name, importedContentName(importStoreID, artifacts("main", importHandle)))
	assert.Regexp(t, `^podsnapshotcontent-import-[0-9a-f]{32}$`, name)
	assert.NotEqual(t, name, importedContentName("store-id-other", artifacts("main", importHandle)))
	assert.NotEqual(t, name, importedContentName(importStoreID, artifacts("main", "artifacts/other-uid/containers/main")))
	assert.NotEqual(t, name, importedContentName(importStoreID, artifacts("sidecar", importHandle)))
	// The parts are separated, so text cannot move from one part to the next.
	assert.NotEqual(t, importedContentName("ab", artifacts("c", "d")), importedContentName("a", artifacts("bc", "d")))
}

func TestSharedSnapshotWatchesMapToTheSharedSnapshotsOfTheObject(t *testing.T) {
	inDefault := importOf("in-default", func(shared *snapshotv1alpha1.SharedSnapshot) {
		shared.Spec.Source.Storage.SnapshotStoreName = ""
	})
	otherHandle := importOf("other-handle", func(shared *snapshotv1alpha1.SharedSnapshot) {
		shared.Spec.Source.Storage.Artifacts[0].ArtifactHandle = "artifacts/other-uid/containers/main"
	})
	fromPodSnapshot := importOf("from-podsnapshot", func(shared *snapshotv1alpha1.SharedSnapshot) {
		shared.Spec.Source = snapshotv1alpha1.SharedSnapshotSource{
			PodSnapshotRef: &snapshotv1alpha1.SharedPodSnapshotReference{Namespace: "team-a", Name: "owner"},
		}
	})
	f := newSharedFixture(t, importOf("llama"), inDefault, otherHandle, fromPodSnapshot)
	names := func(requests []reconcile.Request) []string {
		out := make([]string, 0, len(requests))
		for _, request := range requests {
			out = append(out, request.Name)
		}
		return out
	}

	assert.ElementsMatch(t, []string{"llama", "other-handle"},
		names(f.r.storeToSharedSnapshots(t.Context(), importStore(importStoreName, importStoreID))))
	assert.ElementsMatch(t, []string{"in-default"},
		names(f.r.storeToSharedSnapshots(t.Context(), importStore("default", "store-id-default"))))

	// Content maps to the SharedSnapshots that it lists and to the ones that
	// import its handle, in any store.
	content := checkpointContent(true)
	content.Status.SharedSnapshots = []snapshotv1alpha1.BoundSharedSnapshot{{Name: "listed", UID: "listed-uid"}}
	assert.ElementsMatch(t, []string{"listed", "llama", "in-default"},
		names(f.r.contentToSharedSnapshots(t.Context(), content)))
	assert.Empty(t, f.r.contentToSharedSnapshots(t.Context(), &snapshotv1alpha1.PodSnapshotContent{}))
}
