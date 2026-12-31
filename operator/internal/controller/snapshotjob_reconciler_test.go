// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/protocol"
	operatortypes "github.com/ai-dynamo/snapshot/operator/internal/types"
)

func snapshotJobReconcilerScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = snapshotv1alpha1.AddToScheme(s)
	_ = corev1.AddToScheme(s)
	_ = batchv1.AddToScheme(s)
	return s
}

func makeSnapshotJobReconciler(s *runtime.Scheme, objs ...client.Object) *SnapshotJobReconciler {
	return makeSnapshotJobReconcilerWithInterceptor(s, interceptor.Funcs{}, objs...)
}

// makeSnapshotJobReconcilerWithInterceptor builds a reconciler whose fake client routes calls
// through interceptor.Funcs, letting tests inject API errors on specific code paths.
func makeSnapshotJobReconcilerWithInterceptor(s *runtime.Scheme, funcs interceptor.Funcs, objs ...client.Object) *SnapshotJobReconciler {
	testClient := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).
		WithStatusSubresource(&snapshotv1alpha1.SnapshotJob{}).
		WithInterceptorFuncs(funcs).Build()
	return &SnapshotJobReconciler{
		Client:               testClient,
		NonCacheReadClient:   testClient,
		Recorder:             record.NewFakeRecorder(10),
		CuInterposeContainer: operatortypes.CuInterposeContainerConfiguration{Preparation: operatortypes.MultiGPUPreparationAgent},
	}
}

func reconcileRequest(sj *snapshotv1alpha1.SnapshotJob) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Namespace: sj.Namespace, Name: sj.Name}}
}

func getSourceJob(t *testing.T, cl client.Client, sj *snapshotv1alpha1.SnapshotJob) *batchv1.Job {
	t.Helper()
	job := &batchv1.Job{}
	err := cl.Get(context.Background(), client.ObjectKey{Namespace: sj.Namespace, Name: sj.Name}, job)
	require.NoError(t, err)
	return job
}

// sourcePodForJob builds a pod matching what the batch/v1 Job controller
// creates for job: batchv1.JobNameLabel plus a controller ownerRef, which
// findSourcePod requires (List by label, then confirm via IsControlledBy).
func sourcePodForJob(job *batchv1.Job) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      job.Name + "-abcde",
			Namespace: job.Namespace,
			Labels:    map[string]string{batchv1.JobNameLabel: job.Name},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1",
				Kind:       "Job",
				Name:       job.Name,
				UID:        job.UID,
				Controller: ptr.To(true),
			}},
		},
	}
}

func TestSnapshotJobReconcileFirstPass(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()
	funcs := interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if job, ok := obj.(*batchv1.Job); ok {
			job.UID = types.UID("source-job-uid")
		}
		return c.Create(ctx, obj, opts...)
	}}
	r := makeSnapshotJobReconcilerWithInterceptor(s, funcs, sj)

	_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err)

	job := getSourceJob(t, r.Client, sj)
	assert.True(t, metav1.IsControlledBy(job, sj), "source Job must carry a controller ownerRef to the SnapshotJob")

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	cond := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionRunning)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, snapshotv1alpha1.ReasonPodPending, cond.Reason)
	assert.Nil(t, updated.Status.StartedAt)
	assert.Equal(t, types.UID("source-job-uid"), updated.Status.SourceJobUID)
}

func TestSnapshotJobReconcileAppliesTheSourcePodSeccompProfile(t *testing.T) {
	for _, profile := range []string{podcontract.DefaultSeccompLocalhostProfile, "profiles/custom.json"} {
		t.Run(profile, func(t *testing.T) {
			sj := minimalSnapshotJob()
			r := makeSnapshotJobReconciler(snapshotJobReconcilerScheme(), sj)
			r.SourcePodSeccompProfile = profile

			_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
			require.NoError(t, err)

			sc := getSourceJob(t, r.Client, sj).Spec.Template.Spec.SecurityContext
			require.NotNil(t, sc)
			assert.Equal(t, &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeLocalhost, LocalhostProfile: ptr.To(profile)}, sc.SeccompProfile)
		})
	}

	t.Run("empty", func(t *testing.T) {
		sj := minimalSnapshotJob()
		r := makeSnapshotJobReconciler(snapshotJobReconcilerScheme(), sj)

		_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
		require.NoError(t, err)

		assert.Nil(t, getSourceJob(t, r.Client, sj).Spec.Template.Spec.SecurityContext)
	})
}

func TestSnapshotJobReconcileRecoversAfterSourceJobUIDStatusWriteFailure(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()

	jobCreates := 0
	statusPatches := 0
	funcs := interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if job, ok := obj.(*batchv1.Job); ok {
				jobCreates++
				job.UID = types.UID("source-job-uid")
			}
			return c.Create(ctx, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if subResourceName == "status" {
				statusPatches++
				if statusPatches == 1 {
					return errors.New("injected status write failure")
				}
			}
			return c.SubResource(subResourceName).Patch(ctx, obj, patch, opts...)
		},
	}
	r := makeSnapshotJobReconcilerWithInterceptor(s, funcs, sj)

	_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
	require.Error(t, err)

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	assert.Empty(t, updated.Status.SourceJobUID, "the injected failed status patch must not appear persisted")

	_, err = r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err)
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	assert.Equal(t, types.UID("source-job-uid"), updated.Status.SourceJobUID)
	assert.Equal(t, 1, jobCreates, "the existing matching Job must be adopted, not recreated after the failed status write")
}

func TestSnapshotJobReconcileInvalidSpecIsTerminal(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()
	sj.Spec.PodSnapshotTemplate.TargetContainers = []string{"does-not-exist"}
	r := makeSnapshotJobReconciler(s, sj)

	_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err, "terminal validation must not be returned as an error — that would retry forever")

	jobs := &batchv1.JobList{}
	require.NoError(t, r.List(context.Background(), jobs))
	assert.Nil(t, getBatchJobByName(jobs, sj.Name), "no Job should be created for an invalid spec")

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	assert.True(t, snapshotv1alpha1.IsSnapshotJobFailed(updated))
	cond := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionFailed)
	require.NotNil(t, cond)
	assert.Equal(t, snapshotv1alpha1.ReasonInvalidSpec, cond.Reason)
	assert.NotNil(t, updated.Status.CompletedAt,
		"completedAt must be set on this terminal transition — IsSnapshotJobTerminal short-circuits every later reconcile, so this is the only chance")

	running := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionRunning)
	require.NotNil(t, running, "Running must not be entirely absent alongside a terminal Failed=True — missing is not the same as known False")
	assert.Equal(t, metav1.ConditionFalse, running.Status)
	assert.Equal(t, snapshotv1alpha1.ReasonInvalidSpec, running.Reason)

	captured := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionCaptured)
	require.NotNil(t, captured, "Captured must not be entirely absent alongside a terminal Failed=True — missing is not the same as known False")
	assert.Equal(t, metav1.ConditionFalse, captured.Status)
	assert.Equal(t, snapshotv1alpha1.ReasonInvalidSpec, captured.Reason)

	completed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionCompleted)
	require.NotNil(t, completed, "Completed must not be entirely absent alongside a terminal Failed=True — missing is not the same as known False")
	assert.Equal(t, metav1.ConditionFalse, completed.Status)
	assert.Equal(t, snapshotv1alpha1.ReasonInvalidSpec, completed.Reason)
}

func TestSnapshotJobReconcileInvalidNonTargetContainersCreatesNoJob(t *testing.T) {
	for _, tc := range []struct {
		name       string
		containers []string
	}{
		{"duplicate", []string{"saver", "saver"}},
		{"capture target", []string{"worker"}},
		{"missing", []string{"missing"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := snapshotJobReconcilerScheme()
			sj := minimalSnapshotJob()
			sj.Spec.PodTemplate.Spec.Containers = append(sj.Spec.PodTemplate.Spec.Containers, corev1.Container{Name: "saver"})
			sj.Spec.NonTargetArtifacts = &snapshotv1alpha1.NonTargetArtifactPolicy{Containers: tc.containers}
			r := makeSnapshotJobReconciler(s, sj)

			_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
			require.NoError(t, err)

			jobs := &batchv1.JobList{}
			require.NoError(t, r.List(context.Background(), jobs))
			assert.Empty(t, jobs.Items, "invalid artifact writers must not create a source Job")

			updated := &snapshotv1alpha1.SnapshotJob{}
			require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
			condition := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionFailed)
			require.NotNil(t, condition)
			assert.Equal(t, metav1.ConditionTrue, condition.Status)
			assert.Equal(t, snapshotv1alpha1.ReasonInvalidSpec, condition.Reason)
		})
	}
}

// rejectSourceJobCreate makes every source Job create fail with rejection, the
// way the API server refuses a Job the fake client would accept.
func rejectSourceJobCreate(creates *int, rejection error) interceptor.Funcs {
	return interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if _, ok := obj.(*batchv1.Job); ok {
			*creates++
			return rejection
		}
		return c.Create(ctx, obj, opts...)
	}}
}

func TestSnapshotJobReconcileSourceJobRejectedAsInvalidIsTerminal(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()
	// What the API server answers for a pod template the SnapshotJob CRD admits
	// but core validation refuses: a volumeMount naming no volume.
	rejection := apierrors.NewInvalid(batchv1.SchemeGroupVersion.WithKind("Job").GroupKind(), sj.Name, field.ErrorList{
		field.NotFound(field.NewPath("spec", "template", "spec", "containers").Index(0).Child("volumeMounts").Index(0).Child("name"), "model-cache"),
	})
	jobCreates := 0
	r := makeSnapshotJobReconcilerWithInterceptor(s, rejectSourceJobCreate(&jobCreates, rejection), sj)

	_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err, "the spec is immutable, so a Job the API server calls invalid can never be created: retrying would loop forever")

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	failed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionFailed)
	require.NotNil(t, failed, "the rejection must be visible in status, not only in an event")
	assert.Equal(t, metav1.ConditionTrue, failed.Status)
	assert.Equal(t, snapshotv1alpha1.ReasonInvalidSpec, failed.Reason)
	assert.Contains(t, failed.Message, `volumeMounts[0].name: Not found: "model-cache"`,
		"the condition must carry the API server's field error so the caller knows what to fix")
	assert.NotNil(t, updated.Status.CompletedAt)
	assert.Empty(t, updated.Status.SourceJobUID, "no Job was created, so none may be recorded")

	_, err = r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err)
	assert.Equal(t, 1, jobCreates, "a terminal SnapshotJob must not try to create the Job again")
}

// A refusal that can clear without a new spec must stay retryable.
func TestSnapshotJobReconcileSourceJobCreateErrorRetries(t *testing.T) {
	jobName := minimalSnapshotJob().Name
	// A ValidatingAdmissionPolicy denial is a Forbidden error that the API
	// server relabels Invalid unless the policy sets another reason. Its cause
	// names no field.
	policyMessage := "ValidatingAdmissionPolicy 'require-ttl' with binding 'require-ttl' denied request: Jobs must set ttlSecondsAfterFinished"
	policyDenial := apierrors.NewForbidden(batchv1.Resource("jobs"), jobName, errors.New(policyMessage))
	policyDenial.ErrStatus.Reason = metav1.StatusReasonInvalid
	policyDenial.ErrStatus.Code = http.StatusUnprocessableEntity
	policyDenial.ErrStatus.Details.Causes = []metav1.StatusCause{{Message: policyMessage}}

	for _, tc := range []struct {
		name      string
		rejection error
	}{
		{"quota", apierrors.NewForbidden(batchv1.Resource("jobs"), jobName, errors.New("exceeded quota"))},
		{"admission policy", policyDenial},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := snapshotJobReconcilerScheme()
			sj := minimalSnapshotJob()
			jobCreates := 0
			r := makeSnapshotJobReconcilerWithInterceptor(s, rejectSourceJobCreate(&jobCreates, tc.rejection), sj)

			_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
			require.Error(t, err, "a create error that is not a validation rejection must be returned so controller-runtime requeues with backoff")
			assert.Equal(t, 1, jobCreates)

			updated := &snapshotv1alpha1.SnapshotJob{}
			require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
			assert.Empty(t, updated.Status.Conditions, "no status should be written on a retryable create error")
		})
	}
}

func TestSnapshotJobReconcilePropagatesJobGetError(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()

	funcs := interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*batchv1.Job); ok {
			return errors.New("transient API error")
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	r := makeSnapshotJobReconcilerWithInterceptor(s, funcs, sj)

	_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
	require.Error(t, err, "a non-NotFound Get error must be returned so controller-runtime requeues with backoff")

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	assert.Empty(t, updated.Status.Conditions, "no status should be written on a retryable Get error")
}

func TestSnapshotJobReconcileRecordedJobCacheMissUsesNonCacheReadClient(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()
	sj.UID = types.UID("sj-uid")
	sj.Status.SourceJobUID = types.UID("source-job-uid")

	job, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
	require.NoError(t, err)
	job.UID = sj.Status.SourceJobUID
	require.NoError(t, controllerutil.SetControllerReference(sj, job, s))

	// The cached client deliberately lacks the Job while the direct reader sees
	// the API-server object, reproducing informer lag after the UID status patch.
	r := makeSnapshotJobReconciler(s, sj)
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(s).WithObjects(job).Build()

	result, err := r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err)
	assert.Equal(t, sourcePodRequeueBackstop, result.RequeueAfter,
		"an authoritative Job hit must continue normal reconciliation while its Pod is pending")

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	assert.False(t, snapshotv1alpha1.IsSnapshotJobFailed(updated),
		"a stale cached NotFound must not become permanent JobDeleted")
	assert.Equal(t, job.UID, updated.Status.SourceJobUID)
	running := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionRunning)
	require.NotNil(t, running)
	assert.Equal(t, snapshotv1alpha1.ReasonPodPending, running.Reason)
}

func TestSnapshotJobReconcileRecordedJobAuthoritativeReadErrorRetries(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()
	sj.Status.SourceJobUID = types.UID("source-job-uid")

	r := makeSnapshotJobReconciler(s, sj) // cached Job lookup misses
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return errors.New("transient authoritative read failure")
		},
	}).Build()

	_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
	require.Error(t, err)

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	assert.Empty(t, updated.Status.Conditions,
		"an incomplete authoritative observation must be retried, not persisted as terminal")
}

func TestSnapshotJobReconcileRecordedJobDirectReadRejectsReplacement(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()
	sj.UID = types.UID("sj-uid")
	sj.Status.SourceJobUID = types.UID("original-job-uid")

	replacement, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
	require.NoError(t, err)
	replacement.UID = types.UID("replacement-job-uid")
	require.NoError(t, controllerutil.SetControllerReference(sj, replacement, s))

	r := makeSnapshotJobReconciler(s, sj) // cached Job lookup misses
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(s).WithObjects(replacement).Build()

	_, err = r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err)

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	failed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, snapshotv1alpha1.ReasonJobNameConflict, failed.Reason,
		"an authoritative same-name replacement must not be accepted after a cached miss")
}

// TestSnapshotJobReconcileAdoptsJobOnAlreadyExistsRace simulates the
// stale-informer-cache race: a prior reconcile's Create already landed the Job
// server-side, but this reconcile's own Get misses it (returns NotFound from a
// cache that hasn't caught up), so Create is attempted again and the server
// returns AlreadyExists. This must self-heal by adopting the existing Job, not
// surface as an error or recorded event.
func TestSnapshotJobReconcileAdoptsJobOnAlreadyExistsRace(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()
	sj.UID = types.UID("sj-uid")

	job, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
	require.NoError(t, err)
	require.NoError(t, controllerutil.SetControllerReference(sj, job, s))
	job.UID = types.UID("source-job-uid")

	getCalls := 0
	funcs := interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*batchv1.Job); ok {
			getCalls++
			if getCalls == 1 {
				return apierrors.NewNotFound(batchv1.Resource("jobs"), key.Name)
			}
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	r := makeSnapshotJobReconcilerWithInterceptor(s, funcs, sj, job)

	_, err = r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err, "the AlreadyExists race must self-heal, not surface as an error")

	jobs := &batchv1.JobList{}
	require.NoError(t, r.List(context.Background(), jobs))
	assert.Len(t, jobs.Items, 1, "the existing Job must be adopted, not recreated")

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	cond := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionRunning)
	require.NotNil(t, cond, "adopting the existing Job on the AlreadyExists path must still observe it for Running")
	assert.Equal(t, job.UID, updated.Status.SourceJobUID)
}

// TestSnapshotJobReconcileFailsForeignJobOnAlreadyExistsRace is the same
// race as above, but the Job that already exists is not ours.
func TestSnapshotJobReconcileFailsForeignJobOnAlreadyExistsRace(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()
	sj.UID = types.UID("sj-uid")

	foreignJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: sj.Name, Namespace: sj.Namespace},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers:    []corev1.Container{{Name: "other", Image: "test:latest"}},
				},
			},
		},
	}

	getCalls := 0
	funcs := interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*batchv1.Job); ok {
			getCalls++
			if getCalls == 1 {
				return apierrors.NewNotFound(batchv1.Resource("jobs"), key.Name)
			}
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	r := makeSnapshotJobReconcilerWithInterceptor(s, funcs, sj, foreignJob)

	_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err)

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	assert.True(t, snapshotv1alpha1.IsSnapshotJobFailed(updated),
		"a foreign Job hit via the AlreadyExists race must be classified the same as one found by the initial Get")
	cond := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionFailed)
	require.NotNil(t, cond)
	assert.Equal(t, snapshotv1alpha1.ReasonJobNameConflict, cond.Reason)
	captured := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionCaptured)
	require.NotNil(t, captured, "Captured must not be entirely absent alongside a terminal Failed=True")
	assert.Equal(t, metav1.ConditionFalse, captured.Status)
	completed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionCompleted)
	require.NotNil(t, completed, "Completed must not be entirely absent alongside a terminal Failed=True")
	assert.Equal(t, metav1.ConditionFalse, completed.Status)
	running := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionRunning)
	require.NotNil(t, running, "Running must not be entirely absent alongside a terminal Failed=True")
	assert.Equal(t, metav1.ConditionFalse, running.Status)

	got := &batchv1.Job{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, got))
	assert.Empty(t, got.OwnerReferences, "the foreign Job must be left untouched")
	assertJobNameConflictEventRecorded(t, r)
}

func TestSnapshotJobReconcileAdoptsOwnedJob(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()
	sj.UID = types.UID("sj-uid")

	job, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
	require.NoError(t, err)
	require.NoError(t, controllerutil.SetControllerReference(sj, job, s))
	job.UID = types.UID("source-job-uid")

	r := makeSnapshotJobReconciler(s, sj, job)

	_, err = r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err)

	jobs := &batchv1.JobList{}
	require.NoError(t, r.List(context.Background(), jobs))
	assert.Len(t, jobs.Items, 1, "an already-owned Job must not be recreated")

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	assert.Equal(t, job.UID, updated.Status.SourceJobUID)
}

func TestSnapshotJobReconcileRejectsOwnedJobWithoutImmutableUIDStamp(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()

	job, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
	require.NoError(t, err)
	require.NoError(t, controllerutil.SetControllerReference(sj, job, s))
	delete(job.Spec.Template.Labels, snapshotv1alpha1.SnapshotJobOwnerUIDLabel)
	r := makeSnapshotJobReconciler(s, sj, job)

	_, err = r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err)

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	failed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, snapshotv1alpha1.ReasonJobNameConflict, failed.Reason)

	jobs := &batchv1.JobList{}
	require.NoError(t, r.List(context.Background(), jobs))
	assert.Len(t, jobs.Items, 1, "the mismatched Job must be preserved for inspection")
}

func TestSnapshotJobReconcileRejectsSameNameJobWithDifferentUID(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()
	sj.Status.SourceJobUID = types.UID("original-job-uid")

	replacement, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
	require.NoError(t, err)
	require.NoError(t, controllerutil.SetControllerReference(sj, replacement, s))
	replacement.UID = types.UID("replacement-job-uid")
	r := makeSnapshotJobReconciler(s, sj, replacement)

	_, err = r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err)

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	failed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, snapshotv1alpha1.ReasonJobNameConflict, failed.Reason)
	assert.Equal(t, types.UID("original-job-uid"), updated.Status.SourceJobUID,
		"the replacement UID must never overwrite the persisted source Job identity")

	snaps := &snapshotv1alpha1.PodSnapshotList{}
	require.NoError(t, r.List(context.Background(), snaps))
	assert.Empty(t, snaps.Items, "a replacement Job must be rejected before capture resources are created")
}

func TestSnapshotJobReconcileObservesTerminalPodSnapshotFromAlreadyExistsRace(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()
	sj.UID = types.UID("sj-uid")
	job, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
	require.NoError(t, err)
	require.NoError(t, controllerutil.SetControllerReference(sj, job, s))
	pod := sourcePodForJob(job)
	snap, err := buildPodSnapshot(sj, pod)
	require.NoError(t, err)
	meta.SetStatusCondition(&snap.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "Captured",
	})

	listCalls := 0
	funcs := interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if snaps, ok := list.(*snapshotv1alpha1.PodSnapshotList); ok {
			listCalls++
			if listCalls == 1 {
				snaps.Items = nil // informer cache misses the already-created object
				return nil
			}
		}
		return c.List(ctx, list, opts...)
	}}
	r := makeSnapshotJobReconcilerWithInterceptor(s, funcs, sj, job, pod, snap)

	_, err = r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err)

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	captured := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionCaptured)
	require.NotNil(t, captured)
	assert.Equal(t, metav1.ConditionTrue, captured.Status)
	assert.Equal(t, snapshotv1alpha1.ReasonCaptureCompleted, captured.Reason)
}

func TestSnapshotJobReconcileRunningTransitionsOnJobReady(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()
	sj.UID = types.UID("sj-uid")

	job, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
	require.NoError(t, err)
	require.NoError(t, controllerutil.SetControllerReference(sj, job, s))
	job.Status.Ready = ptr.To(int32(1))

	// Running is only set in the observe phase, reached once a PodSnapshot
	// already exists for this SnapshotJob — pre-seed both the source pod (so
	// PodSnapshot creation, tested separately, isn't what's under test here)
	// and an already-owned PodSnapshot to land straight in observe().
	pod := sourcePodForJob(job)
	snap, err := buildPodSnapshot(sj, pod)
	require.NoError(t, err)

	r := makeSnapshotJobReconciler(s, sj, job, pod, snap)

	_, err = r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err)

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	cond := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionRunning)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, snapshotv1alpha1.ReasonPodReady, cond.Reason)
	require.NotNil(t, updated.Status.StartedAt)
	startedAt := *updated.Status.StartedAt

	// Reconciling again while still ready must not rewrite startedAt.
	_, err = r.Reconcile(context.Background(), reconcileRequest(updated))
	require.NoError(t, err)
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	assert.Equal(t, startedAt, *updated.Status.StartedAt)

	// The pod going unready again (e.g. a container restart) must flip Running
	// back to False, but must not touch the already-recorded startedAt.
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, job))
	job.Status.Ready = ptr.To(int32(0))
	require.NoError(t, r.Status().Update(context.Background(), job))

	_, err = r.Reconcile(context.Background(), reconcileRequest(updated))
	require.NoError(t, err)
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	cond = meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionRunning)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, snapshotv1alpha1.ReasonPodPending, cond.Reason)
	assert.Equal(t, startedAt, *updated.Status.StartedAt)
}

// TestSnapshotJobReconcileSetsStartedAtWhenRunningAlreadyPersisted covers a case
// condition updates alone cannot catch: Running=True/PodReady is already
// persisted (e.g. status was pre-loaded, or a prior write raced) while StartedAt
// is still nil. The timestamp must be derived independently and persisted.
func TestSnapshotJobReconcileSetsStartedAtWhenRunningAlreadyPersisted(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()
	sj.UID = types.UID("sj-uid")
	meta.SetStatusCondition(&sj.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.SnapshotJobConditionRunning, Status: metav1.ConditionTrue,
		Reason: snapshotv1alpha1.ReasonPodReady, Message: "source pod is ready",
	})
	require.Nil(t, sj.Status.StartedAt, "precondition: StartedAt must start nil")

	job, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
	require.NoError(t, err)
	require.NoError(t, controllerutil.SetControllerReference(sj, job, s))
	job.Status.Ready = ptr.To(int32(1))
	pod := sourcePodForJob(job)
	snap, err := buildPodSnapshot(sj, pod)
	require.NoError(t, err)

	r := makeSnapshotJobReconciler(s, sj, job, pod, snap)

	_, err = r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err)

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	require.NotNil(t, updated.Status.StartedAt,
		"StartedAt must be persisted even though Running=True/PodReady was already set and setCondition reports no change")
}

func TestSnapshotJobConditionTracksObservedGeneration(t *testing.T) {
	sj := minimalSnapshotJob()
	sj.Generation = 7
	reconciliationTime := metav1.NewTime(time.Date(2026, time.August, 23, 12, 34, 56, 0, time.UTC))

	setCondition(sj, snapshotv1alpha1.SnapshotJobConditionRunning, metav1.ConditionFalse, reconciliationTime,
		snapshotv1alpha1.ReasonPodPending, "waiting for the source pod")
	condition := meta.FindStatusCondition(sj.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionRunning)
	require.NotNil(t, condition)
	assert.Equal(t, int64(7), condition.ObservedGeneration)

	// A generation change must refresh the condition even when its state and
	// message are otherwise unchanged.
	sj.Generation = 8
	setCondition(sj, snapshotv1alpha1.SnapshotJobConditionRunning, metav1.ConditionFalse, reconciliationTime,
		snapshotv1alpha1.ReasonPodPending, "waiting for the source pod")
	condition = meta.FindStatusCondition(sj.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionRunning)
	require.NotNil(t, condition)
	assert.Equal(t, int64(8), condition.ObservedGeneration)
}

func TestDeriveSnapshotJobStatusUsesSingleReconciliationTime(t *testing.T) {
	reconciliationTime := metav1.NewTime(time.Date(2026, time.August, 23, 12, 34, 56, 0, time.UTC))

	tests := []struct {
		name              string
		observed          snapshotJobObservation
		conditionTypes    []string
		wantStartedAt     bool
		wantRunningStatus metav1.ConditionStatus
		wantRunningReason string
	}{
		{
			name: "successful completion",
			observed: snapshotJobObservation{
				job: &batchv1.Job{Status: batchv1.JobStatus{
					Ready: ptr.To(int32(1)),
					Conditions: []batchv1.JobCondition{{
						Type: batchv1.JobComplete, Status: corev1.ConditionTrue,
					}},
				}},
				podSnapshot: &snapshotv1alpha1.PodSnapshot{Status: snapshotv1alpha1.PodSnapshotStatus{
					Conditions: []metav1.Condition{{
						Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue,
					}},
				}},
				sourceJobFinished: true,
			},
			conditionTypes: []string{
				snapshotv1alpha1.SnapshotJobConditionRunning,
				snapshotv1alpha1.SnapshotJobConditionCaptured,
				snapshotv1alpha1.SnapshotJobConditionCompleted,
			},
			wantStartedAt:     true,
			wantRunningStatus: metav1.ConditionFalse,
			wantRunningReason: snapshotv1alpha1.ReasonJobCompleted,
		},
		{
			name: "terminal failure",
			observed: snapshotJobObservation{failure: &snapshotJobFailure{
				reason: snapshotv1alpha1.ReasonInvalidSpec,
				cause:  errors.New("invalid target container"),
			}},
			conditionTypes: []string{
				snapshotv1alpha1.SnapshotJobConditionRunning,
				snapshotv1alpha1.SnapshotJobConditionCaptured,
				snapshotv1alpha1.SnapshotJobConditionCompleted,
				snapshotv1alpha1.SnapshotJobConditionFailed,
			},
			wantRunningStatus: metav1.ConditionFalse,
			wantRunningReason: snapshotv1alpha1.ReasonInvalidSpec,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			status := deriveSnapshotJobStatus(minimalSnapshotJob(), test.observed, reconciliationTime)

			if test.wantStartedAt {
				require.NotNil(t, status.StartedAt)
				assert.Equal(t, reconciliationTime, *status.StartedAt)
			} else {
				assert.Nil(t, status.StartedAt)
			}
			require.NotNil(t, status.CompletedAt)
			assert.Equal(t, reconciliationTime, *status.CompletedAt)
			for _, conditionType := range test.conditionTypes {
				condition := meta.FindStatusCondition(status.Conditions, conditionType)
				require.NotNil(t, condition)
				assert.Equal(t, reconciliationTime, condition.LastTransitionTime)
			}
			running := meta.FindStatusCondition(status.Conditions, snapshotv1alpha1.SnapshotJobConditionRunning)
			require.NotNil(t, running)
			assert.Equal(t, test.wantRunningStatus, running.Status)
			assert.Equal(t, test.wantRunningReason, running.Reason)
		})
	}
}

func TestSnapshotJobReconcileFailsForeignJob(t *testing.T) {
	s := snapshotJobReconcilerScheme()
	sj := minimalSnapshotJob()
	sj.UID = types.UID("sj-uid")

	foreignJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: sj.Name, Namespace: sj.Namespace},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers:    []corev1.Container{{Name: "other", Image: "test:latest"}},
				},
			},
		},
	}
	r := makeSnapshotJobReconciler(s, sj, foreignJob)

	_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
	require.NoError(t, err)

	updated := &snapshotv1alpha1.SnapshotJob{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, updated))
	assert.True(t, snapshotv1alpha1.IsSnapshotJobFailed(updated))
	cond := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionFailed)
	require.NotNil(t, cond)
	assert.Equal(t, snapshotv1alpha1.ReasonJobNameConflict, cond.Reason)
	captured := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionCaptured)
	require.NotNil(t, captured, "Captured must not be entirely absent alongside a terminal Failed=True")
	assert.Equal(t, metav1.ConditionFalse, captured.Status)
	completed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionCompleted)
	require.NotNil(t, completed, "Completed must not be entirely absent alongside a terminal Failed=True")
	assert.Equal(t, metav1.ConditionFalse, completed.Status)
	running := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionRunning)
	require.NotNil(t, running, "Running must not be entirely absent alongside a terminal Failed=True")
	assert.Equal(t, metav1.ConditionFalse, running.Status)
	require.NotNil(t, updated.Status.CompletedAt)

	got := &batchv1.Job{}
	require.NoError(t, r.Get(context.Background(), reconcileRequest(sj).NamespacedName, got))
	assert.Empty(t, got.OwnerReferences, "the foreign Job must be left untouched, not adopted")
	assertJobNameConflictEventRecorded(t, r)
}

// assertJobNameConflictEventRecorded confirms a JobNameConflict event was
// emitted — the only operator-visible signal for a foreign Job name conflict
// until the completion gate (a later phase) adds a terminal status write.
func assertJobNameConflictEventRecorded(t *testing.T, r *SnapshotJobReconciler) {
	t.Helper()
	fr, ok := r.Recorder.(*record.FakeRecorder)
	require.True(t, ok)
	select {
	case e := <-fr.Events:
		assert.Contains(t, e, snapshotv1alpha1.ReasonJobNameConflict)
	default:
		t.Fatal("expected a JobNameConflict event to be recorded")
	}
}

func TestSnapshotJobReconcileSkipsTerminalAndDeleted(t *testing.T) {
	t.Run("terminal SnapshotJob is not reconciled", func(t *testing.T) {
		s := snapshotJobReconcilerScheme()
		sj := minimalSnapshotJob()
		meta.SetStatusCondition(&sj.Status.Conditions, metav1.Condition{
			Type: snapshotv1alpha1.SnapshotJobConditionFailed, Status: metav1.ConditionTrue, Reason: snapshotv1alpha1.ReasonJobFailed,
		})
		r := makeSnapshotJobReconciler(s, sj)

		_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
		require.NoError(t, err)

		jobs := &batchv1.JobList{}
		require.NoError(t, r.List(context.Background(), jobs))
		assert.Nil(t, getBatchJobByName(jobs, sj.Name), "a terminal SnapshotJob must not create a Job")
	})

	t.Run("SnapshotJob with a deletion timestamp is not reconciled", func(t *testing.T) {
		s := snapshotJobReconcilerScheme()
		sj := minimalSnapshotJob()
		now := metav1.Now()
		sj.DeletionTimestamp = &now
		sj.Finalizers = []string{"nvidia.com/placeholder"} // fake client rejects a bare delete-in-flight object without one
		r := makeSnapshotJobReconciler(s, sj)

		_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
		require.NoError(t, err)

		jobs := &batchv1.JobList{}
		require.NoError(t, r.List(context.Background(), jobs))
		assert.Nil(t, getBatchJobByName(jobs, sj.Name))
	})

	t.Run("SnapshotJob not found is a no-op", func(t *testing.T) {
		s := snapshotJobReconcilerScheme()
		r := makeSnapshotJobReconciler(s)

		_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "inference", Name: "gone"}})
		require.NoError(t, err)
	})
}

// TestSnapshotJobReconcileCuInterpose proves that in agent mode the operator leaves
// cuinterpose delivery to the agent. The source Job keeps the opt-in and the workload's own process.
// Its target carries what the agent's capture preflight needs to accept it.
func TestSnapshotJobReconcileCuInterpose(t *testing.T) {
	for _, tc := range []struct {
		name, value string
		command     []string
	}{
		{name: "disabled", value: "disabled", command: []string{"python3", "-m", "worker"}},
		{name: "enabled", value: "enabled", command: []string{"python3", "-m", "worker"}},
		{name: "enabled with image entrypoint", value: "enabled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sj := minimalSnapshotJob()
			sj.Spec.PodTemplate.Annotations = map[string]string{podcontract.CuInterposeAnnotation: tc.value}
			sj.Spec.PodTemplate.Spec.Containers[0].Command = tc.command
			r := makeSnapshotJobReconciler(snapshotJobReconcilerScheme(), sj)
			_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
			require.NoError(t, err)

			updated := &snapshotv1alpha1.SnapshotJob{}
			require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(sj), updated))
			assert.False(t, snapshotv1alpha1.IsSnapshotJobFailed(updated))
			job := getSourceJob(t, r.Client, sj)
			assert.Equal(t, tc.value, job.Spec.Template.Annotations[podcontract.CuInterposeAnnotation])
			assert.Empty(t, job.Spec.Template.Spec.InitContainers)
			container := requireContainer(t, job.Spec.Template.Spec.Containers, "worker")
			assert.Equal(t, tc.command, container.Command)
			require.NoError(t, podcontract.ValidateCuInterposeTarget(container))
		})
	}
}

// TestSnapshotJobReconcileCuInterposeInitContainer proves the initContainer fallback
// installs the libraries and starts the target under the launcher, so the source
// needs no NRI. The agent leaves a target shaped this way alone.
func TestSnapshotJobReconcileCuInterposeInitContainer(t *testing.T) {
	for _, value := range []string{"disabled", "enabled"} {
		t.Run(value, func(t *testing.T) {
			enabled := value == "enabled"
			sj := minimalSnapshotJob()
			sj.Spec.PodTemplate.Annotations = map[string]string{podcontract.CuInterposeAnnotation: value}
			worker := &sj.Spec.PodTemplate.Spec.Containers[0]
			worker.Command = []string{"python3", "-m", "worker"}
			r := makeSnapshotJobReconciler(snapshotJobReconcilerScheme(), sj)
			r.CuInterposeContainer = testCuInterposeInstaller()
			_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
			require.NoError(t, err)
			job := getSourceJob(t, r.Client, sj)
			container := requireContainer(t, job.Spec.Template.Spec.Containers, "worker")
			if !enabled {
				assert.Equal(t, worker.Command, container.Command)
				assert.Empty(t, job.Spec.Template.Spec.InitContainers)
				return
			}
			installer := requireContainer(t, job.Spec.Template.Spec.InitContainers, "snapshot-cuda-install")
			assert.Equal(t, r.CuInterposeContainer.Image, installer.Image)
			assert.Equal(t, append(podcontract.CuInterposeLauncherPrefix(), worker.Command...), container.Command)
			require.NoError(t, podcontract.ValidateCuInterposeTarget(container))
		})
	}
}

func testCuInterposeInstaller() operatortypes.CuInterposeContainerConfiguration {
	return operatortypes.CuInterposeContainerConfiguration{
		Preparation: operatortypes.MultiGPUPreparationInitContainer,
		Image:       "registry.example/agent:dev",
		PullPolicy:  corev1.PullNever,
	}
}

// TestSnapshotJobCuInterposeAdoptsShapedJob proves adoption accepts a source Job that
// carries the cuinterpose installer and launcher, without reshaping it. An earlier
// operator, or one switched from initContainer mode, shaped it. The agent leaves
// such a Job's target alone.
func TestSnapshotJobCuInterposeAdoptsShapedJob(t *testing.T) {
	ctx := context.Background()
	sj := minimalSnapshotJob()
	sj.Spec.PodTemplate.Annotations = map[string]string{podcontract.CuInterposeAnnotation: "enabled"}
	sj.Spec.PodTemplate.Spec.Containers[0].Command = []string{"worker"}
	r := makeSnapshotJobReconciler(snapshotJobReconcilerScheme(), sj)

	_, err := r.Reconcile(ctx, reconcileRequest(sj))
	require.NoError(t, err)
	job := getSourceJob(t, r.Client, sj)
	require.NoError(t, protocol.ShapeCuInterposeCapture(&job.Spec.Template, "worker", testCuInterposeInstaller()))
	require.NoError(t, podcontract.ValidateCuInterposeTarget(&job.Spec.Template.Spec.Containers[0]))
	job.UID = "source-job-uid"
	require.NoError(t, r.Update(ctx, job))

	// The fake API does not assign a UID on create. The next reconcile therefore tests
	// adoption before status records the existing Job's identity.
	updated := &snapshotv1alpha1.SnapshotJob{}
	for range 2 {
		_, err = r.Reconcile(ctx, reconcileRequest(sj))
		require.NoError(t, err)
		require.NoError(t, r.Get(ctx, client.ObjectKeyFromObject(sj), updated))
		assert.False(t, snapshotv1alpha1.IsSnapshotJobFailed(updated))
		assert.Equal(t, job.UID, updated.Status.SourceJobUID)
		assert.Equal(t, job.Spec, getSourceJob(t, r.Client, sj).Spec)
	}
}

func TestSnapshotJobCuInterposeInvalidSource(t *testing.T) {
	for _, tc := range []struct {
		name          string
		annotation    string
		command       []string
		mounts        []corev1.VolumeMount
		initContainer bool
		want          string
	}{
		{name: "missing command", annotation: "enabled", initContainer: true, want: "requires container.command"},
		{
			name: "agent mode, delivery path mounted without the launcher", annotation: "enabled", command: []string{"worker"},
			mounts: []corev1.VolumeMount{{Name: "libs", MountPath: podcontract.CuInterposeMountPath}}, want: "must start with",
		},
		{name: "empty command", annotation: "enabled", command: []string{""}, initContainer: true, want: "requires container.command"},
		{name: "invalid annotation", annotation: "invalid", command: []string{"worker"}, want: "expected enabled or disabled"},
		{name: "empty annotation", annotation: "", command: []string{"worker"}, want: "expected enabled or disabled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sj := minimalSnapshotJob()
			sj.Spec.PodTemplate.Annotations = map[string]string{podcontract.CuInterposeAnnotation: tc.annotation}
			sj.Spec.PodTemplate.Spec.Containers[0].Command = tc.command
			sj.Spec.PodTemplate.Spec.Containers[0].VolumeMounts = tc.mounts
			r := makeSnapshotJobReconciler(snapshotJobReconcilerScheme(), sj)
			if tc.initContainer {
				r.CuInterposeContainer = testCuInterposeInstaller()
			}
			_, err := r.Reconcile(context.Background(), reconcileRequest(sj))
			require.NoError(t, err)
			updated := &snapshotv1alpha1.SnapshotJob{}
			require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(sj), updated))
			condition := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.SnapshotJobConditionFailed)
			require.NotNil(t, condition)
			assert.Equal(t, metav1.ConditionTrue, condition.Status)
			assert.Equal(t, snapshotv1alpha1.ReasonInvalidSpec, condition.Reason)
			assert.Contains(t, condition.Message, tc.want)
			assert.True(t, apierrors.IsNotFound(r.Get(context.Background(), client.ObjectKeyFromObject(sj), &batchv1.Job{})))
		})
	}
}
