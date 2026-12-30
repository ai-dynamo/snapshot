//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package crdinstaller_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/api/v1alpha1/crds"
)

const podGroupNamespace = "default"

// statusCase writes a group's member statuses twice through /status: the first
// write, with before applied, must be accepted; the second, with after
// applied, is accepted when refusal is empty and refused with it otherwise.
type statusCase[M any] struct {
	name    string
	before  func(*[]M)
	after   func(*[]M)
	refusal string
}

func TestPodGroupSnapshotAdmission(t *testing.T) {
	cl := startPodGroupEnv(t)

	for _, tc := range []struct {
		name    string
		change  func(*snapshotv1.PodGroupSnapshotSpec)
		refusal string
	}{
		{"one-member-without-template", nil, ""},
		{"256-members-at-maximum-lengths", func(s *snapshotv1.PodGroupSnapshotSpec) {
			s.Members = longestSnapshotMembers()
		}, ""},
		{"template-with-both-settings", func(s *snapshotv1.PodGroupSnapshotSpec) {
			s.Members[0].PodSnapshotTemplate = &snapshotv1.PodGroupMemberTemplate{
				Containers: []snapshotv1.ContainerSnapshotConfig{
					config(fileProbe("/tmp/ready"), httpPostRestore("/resume", intstr.FromInt32(8000))),
				},
			}
		}, ""},
		{"group-metadata-with-labels-and-annotations", func(s *snapshotv1.PodGroupSnapshotSpec) {
			s.PodSnapshotMetadata = &snapshotv1.PodSnapshotTemplateMetadata{
				Labels:      map[string]string{"example.com/team": "inference"},
				Annotations: map[string]string{"example.com/role": "head"},
			}
		}, ""},
		{"template-names-another-container", func(s *snapshotv1.PodGroupSnapshotSpec) {
			s.Members[0].PodSnapshotTemplate = &snapshotv1.PodGroupMemberTemplate{
				Containers: []snapshotv1.ContainerSnapshotConfig{{Name: "sidecar"}},
			}
		}, "podSnapshotTemplate.containers must name containers in source.podRef.containers"},
		{"member-names-shared-snapshot", func(s *snapshotv1.PodGroupSnapshotSpec) {
			s.Members[0].Source = snapshotv1.PodSnapshotSource{
				SharedSnapshotRef: &snapshotv1.SharedSnapshotReference{Name: "shared"},
			}
		}, "a member requires source.podRef"},
		{"member-names-shared-snapshot-with-template", func(s *snapshotv1.PodGroupSnapshotSpec) {
			s.Members[0].Source = snapshotv1.PodSnapshotSource{
				SharedSnapshotRef: &snapshotv1.SharedSnapshotReference{Name: "shared"},
			}
			s.Members[0].PodSnapshotTemplate = &snapshotv1.PodGroupMemberTemplate{
				Containers: []snapshotv1.ContainerSnapshotConfig{{Name: "main"}},
			}
		}, "a member requires source.podRef"},
		{"template-sets-snapshotjob-label", func(s *snapshotv1.PodGroupSnapshotSpec) {
			s.PodSnapshotMetadata = metadataWithLabel(snapshotv1.SnapshotJobOwnerLabel)
		}, "labels must not set controller-owned label " + snapshotv1.SnapshotJobOwnerLabel},
		{"template-sets-snapshotjob-uid-label", func(s *snapshotv1.PodGroupSnapshotSpec) {
			s.PodSnapshotMetadata = metadataWithLabel(snapshotv1.SnapshotJobOwnerUIDLabel)
		}, "labels must not set controller-owned label " + snapshotv1.SnapshotJobOwnerUIDLabel},
		{"no-members", func(s *snapshotv1.PodGroupSnapshotSpec) { s.Members = nil }, "spec.members: Required value"},
		{"257-members", func(s *snapshotv1.PodGroupSnapshotSpec) {
			s.Members = snapshotMembers(257)
		}, "must have at most 256 items"},
		{"duplicate-ids", func(s *snapshotv1.PodGroupSnapshotSpec) {
			s.Members = snapshotMembers(2)
			s.Members[1].ID = s.Members[0].ID
		}, "member IDs must be unique"},
		{"id-not-a-dns-label", func(s *snapshotv1.PodGroupSnapshotSpec) {
			s.Members[0].ID = "Worker_0"
		}, "spec.members[0].id in body should match"},
		{"source-without-uid", func(s *snapshotv1.PodGroupSnapshotSpec) {
			s.Members[0].Source.PodRef.UID = ""
		}, ""},
		{"zero-deadline", func(s *snapshotv1.PodGroupSnapshotSpec) {
			s.DeadlineSeconds = 0
		}, "spec.deadlineSeconds in body should be greater than or equal to 1"},
		{"deadline-of-a-day", func(s *snapshotv1.PodGroupSnapshotSpec) { s.DeadlineSeconds = 86400 }, ""},
		{"deadline-over-a-day", func(s *snapshotv1.PodGroupSnapshotSpec) {
			s.DeadlineSeconds = 86401
		}, "spec.deadlineSeconds in body should be less than or equal to 86400"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := newPodGroupSnapshot(tc.name, 1)
			if tc.change != nil {
				tc.change(&snapshot.Spec)
			}
			requireAdmission(t, cl.Create(t.Context(), snapshot), tc.refusal)
		})
	}

	for _, tc := range []struct {
		name   string
		change func(*snapshotv1.PodGroupSnapshotStatus)
	}{
		{"change-bound-content-name", func(s *snapshotv1.PodGroupSnapshotStatus) { s.BoundGroupContentRef.Name = "other" }},
		{"change-bound-content-uid", func(s *snapshotv1.PodGroupSnapshotStatus) { s.BoundGroupContentRef.UID = "other-uid" }},
		{"remove-bound-content", func(s *snapshotv1.PodGroupSnapshotStatus) { s.BoundGroupContentRef = nil }},
		{"clear-bound-content-status", func(s *snapshotv1.PodGroupSnapshotStatus) { *s = snapshotv1.PodGroupSnapshotStatus{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := newPodGroupSnapshot(tc.name, 1)
			require.NoError(t, cl.Create(t.Context(), snapshot))
			snapshot.Status.BoundGroupContentRef = objectIdentity("group-content", 1)
			require.NoError(t, cl.Status().Update(t.Context(), snapshot))
			tc.change(&snapshot.Status)
			requireAdmission(t, cl.Status().Update(t.Context(), snapshot), "status.boundGroupContentRef is write-once")
		})
	}

	t.Run("empty-status-members", func(t *testing.T) {
		snapshot := newPodGroupSnapshot("empty-status-members", 1)
		require.NoError(t, cl.Create(t.Context(), snapshot))
		patch := client.RawPatch(types.MergePatchType, []byte(`{"status":{"members":[]}}`))
		requireAdmission(t, cl.Status().Patch(t.Context(), snapshot, patch),
			"status.members: Invalid value: 0: members in body should have at least 1 item")
	})

	t.Run("name-fits-a-label-value", func(t *testing.T) {
		require.NoError(t, cl.Create(t.Context(), newPodGroupSnapshot(pad("long-name", 63), 1)))
		requireAdmission(t, cl.Create(t.Context(), newPodGroupSnapshot(pad("longer-name", 64), 1)),
			"metadata.name must be no more than 63 characters")
	})

	t.Run("spec-is-immutable", func(t *testing.T) {
		snapshot := newPodGroupSnapshot("immutable", 2)
		require.NoError(t, cl.Create(t.Context(), snapshot))
		snapshot.Spec.DeadlineSeconds++
		requireAdmission(t, cl.Update(t.Context(), snapshot), "spec is immutable")
	})

	// A member's position is its rank, so reordering the members is a change
	// to the spec even though every member is still there.
	t.Run("members-cannot-be-reordered", func(t *testing.T) {
		snapshot := newPodGroupSnapshot("reorder", 2)
		require.NoError(t, cl.Create(t.Context(), snapshot))
		snapshot.Spec.Members[0], snapshot.Spec.Members[1] = snapshot.Spec.Members[1], snapshot.Spec.Members[0]
		requireAdmission(t, cl.Update(t.Context(), snapshot), "spec is immutable")
	})

	// The largest spec fixture exercises each status write within the CEL
	// cost budget. The failed fixture checks that all pins and full-length
	// messages fit with ordinary templates.
	for _, tc := range []struct {
		name    string
		members []snapshotv1.PodGroupSnapshotMember
		phase   snapshotv1.CheckpointPhase
	}{
		{"status-of-256-members-at-the-longest-spec", longestSnapshotMembers(), snapshotv1.CheckpointPhaseAdmitted},
		{"status-of-256-failed-members", snapshotMembers(256), snapshotv1.CheckpointPhaseFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := newPodGroupSnapshot(pad(tc.name, 63), 0)
			snapshot.Spec.Members = tc.members
			failed := tc.phase == snapshotv1.CheckpointPhaseFailed
			for i := range snapshot.Spec.Members {
				m := &snapshot.Spec.Members[i]
				m.Source.PodRef.UID = types.UID(fmt.Sprintf("00000000-0000-4000-8000-%012d", i+1))
				if failed {
					m.ID = pad(m.ID, 63)
					m.Source.PodRef.Name = pad(m.Source.PodRef.Name, 253)
					m.PodSnapshotTemplate = &snapshotv1.PodGroupMemberTemplate{
						Containers: []snapshotv1.ContainerSnapshotConfig{config(
							fileProbe("/ready"), httpPostRestore("/resume", intstr.FromInt32(8000)),
						)},
					}
				}
			}
			encoded, err := json.Marshal(snapshot)
			require.NoError(t, err)
			t.Logf("create: %d bytes", len(encoded))
			require.NoError(t, cl.Create(t.Context(), snapshot))
			for i, m := range snapshot.Spec.Members {
				snapshot.Status.Members = append(snapshot.Status.Members,
					snapshotv1.PodGroupSnapshotMemberStatus{ID: m.ID, Rank: int32(i)})
			}
			if !failed {
				encoded, err = json.Marshal(snapshot)
				require.NoError(t, err)
				t.Logf("pending status: %d bytes", len(encoded))
				require.NoError(t, cl.Status().Update(t.Context(), snapshot))
			}

			snapshot.Status.BoundGroupContentRef = &snapshotv1.ObjectIdentity{
				Name: "podgroupsnapshotcontent-" + string(snapshot.UID),
				UID:  "00000000-0000-4000-8002-000000000001",
			}
			for i, m := range snapshot.Spec.Members {
				snapshot.Status.Members[i].SourcePod = &snapshotv1.PodGroupMemberSourcePod{
					ObjectIdentity: snapshotv1.ObjectIdentity{Name: m.Source.PodRef.Name, UID: m.Source.PodRef.UID},
					NodeName:       pad("node", 253),
				}
			}
			encoded, err = json.Marshal(snapshot)
			require.NoError(t, err)
			t.Logf("binding status: %d bytes", len(encoded))
			require.NoError(t, cl.Status().Update(t.Context(), snapshot))

			for i := range snapshot.Status.Members {
				m := &snapshot.Status.Members[i]
				m.PodSnapshot = &snapshotv1.ObjectIdentity{
					Name: snapshot.Name + "." + m.ID,
					UID:  types.UID(fmt.Sprintf("00000000-0000-4000-8001-%012d", i+1)),
				}
				m.Phase = tc.phase
				if failed {
					m.Reason = "CheckpointFailed"
					m.Message = strings.Repeat("x", 1024)
				}
			}
			encoded, err = json.Marshal(snapshot)
			require.NoError(t, err)
			t.Logf("%s status: %d bytes", tc.phase, len(encoded))
			require.NoError(t, cl.Status().Update(t.Context(), snapshot))
		})
	}

	for _, tc := range []struct {
		name, nodeField, refusal string
	}{
		{"source-pod-without-node", "", "status.members[0].sourcePod.nodeName: Required value"},
		{"source-pod-with-empty-node", `,"nodeName":""`, `status.members[0].sourcePod.nodeName: Invalid value: "": members[0].sourcePod.nodeName in body should be at least 1 chars long`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := newPodGroupSnapshot(tc.name, 1)
			require.NoError(t, cl.Create(t.Context(), snapshot))
			body := `{"status":{"members":[{"id":"worker-0","rank":0,"sourcePod":{"name":"llm-worker-0","uid":"source-uid-0"` +
				tc.nodeField + `}}]}}`
			patch := client.RawPatch(types.MergePatchType, []byte(body))
			requireAdmission(t, cl.Status().Patch(t.Context(), snapshot, patch), tc.refusal)
		})
	}

	t.Run("phase-defaults-to-pending", func(t *testing.T) {
		snapshot := newPodGroupSnapshot("phase-default", 1)
		require.NoError(t, cl.Create(t.Context(), snapshot))
		snapshot.Status.Members = []snapshotv1.PodGroupSnapshotMemberStatus{{ID: "worker-0"}}
		require.NoError(t, cl.Status().Update(t.Context(), snapshot))
		stored := &snapshotv1.PodGroupSnapshot{}
		require.NoError(t, cl.Get(t.Context(), client.ObjectKeyFromObject(snapshot), stored))
		assert.Equal(t, snapshotv1.CheckpointPhasePending, stored.Status.Members[0].Phase)
	})

	type member = snapshotv1.PodGroupSnapshotMemberStatus
	setPhase := func(phase snapshotv1.CheckpointPhase) func(*[]member) {
		return func(ms *[]member) { (*ms)[0].Phase = phase }
	}
	const finalCheckpoint = "Checkpointed and Failed are final phases"
	cases := []statusCase[member]{
		{"undeclared-id", nil, func(ms *[]member) {
			*ms = append(*ms, member{ID: "worker-9"})
		}, "status.members rank must be the member's position in spec.members"},
		{"remove-an-entry", nil, func(ms *[]member) { *ms = (*ms)[:1] }, "status.members entries cannot be removed"},
		{"rank-not-its-position", nil, func(ms *[]member) {
			(*ms)[0].Rank = 1
		}, "status.members rank must be the member's position in spec.members"},
		{"rank-out-of-range", nil, func(ms *[]member) {
			(*ms)[1].Rank = 2
		}, "status.members rank must be the member's position in spec.members"},
		{"remove-every-entry", nil, func(ms *[]member) { *ms = nil }, "status.members entries cannot be removed"},
		{"pending-can-advance", nil, setPhase(snapshotv1.CheckpointPhaseAdmitted), ""},
		{"checkpointed-is-final", setPhase(snapshotv1.CheckpointPhaseCheckpointed), setPhase(snapshotv1.CheckpointPhaseFailed), finalCheckpoint},
		{"failed-is-final", setPhase(snapshotv1.CheckpointPhaseFailed), setPhase(snapshotv1.CheckpointPhasePending), finalCheckpoint},
		{"reason-not-camelcase", nil, func(ms *[]member) {
			(*ms)[0].Reason = "member failed"
		}, "members[0].reason in body should match"},
		{"message-at-the-limit", nil, func(ms *[]member) {
			(*ms)[0].Message = strings.Repeat("x", 1024)
		}, ""},
		{"message-too-long", nil, func(ms *[]member) {
			(*ms)[0].Message = strings.Repeat("x", 1025)
		}, "status.members[0].message: Too long"},
		{"node-name-too-long", nil, func(ms *[]member) {
			(*ms)[0].SourcePod = &snapshotv1.PodGroupMemberSourcePod{
				ObjectIdentity: *objectIdentity("source-pod", 1),
				NodeName:       strings.Repeat("x", 254),
			}
		}, "status.members[0].sourcePod.nodeName: Too long"},
		{"source-pod-uid-change", func(ms *[]member) {
			(*ms)[0].SourcePod = &snapshotv1.PodGroupMemberSourcePod{
				ObjectIdentity: *objectIdentity("source-pod", 1),
				NodeName:       "node-1",
			}
		}, func(ms *[]member) {
			(*ms)[0].SourcePod.UID = "another-uid"
		}, "sourcePod is write-once"},
		{"source-pod-node-change", func(ms *[]member) {
			(*ms)[0].SourcePod = &snapshotv1.PodGroupMemberSourcePod{
				ObjectIdentity: *objectIdentity("source-pod", 1),
				NodeName:       "node-1",
			}
		}, func(ms *[]member) {
			(*ms)[0].SourcePod.NodeName = "another-node"
		}, "sourcePod is write-once"},
	}
	cases = append(cases, writeOnceCases("sourcePod",
		func(m *member, v int) {
			m.SourcePod = &snapshotv1.PodGroupMemberSourcePod{
				ObjectIdentity: *objectIdentity("source-pod", v),
				NodeName:       fmt.Sprintf("node-%d", v),
			}
		},
		func(m *member) { m.SourcePod = nil })...)
	cases = append(cases, writeOnceCases("podSnapshot",
		func(m *member, v int) { m.PodSnapshot = objectIdentity("pod-snapshot", v) },
		func(m *member) { m.PodSnapshot = nil })...)
	cases = append(cases, writeOnceCases("startedAt",
		func(m *member, v int) { m.StartedAt = startedAt(v) },
		func(m *member) { m.StartedAt = nil })...)
	for _, tc := range cases {
		t.Run("status-"+tc.name, func(t *testing.T) {
			snapshot := newPodGroupSnapshot(strings.ToLower("status-"+tc.name), 2)
			require.NoError(t, cl.Create(t.Context(), snapshot))
			for i, m := range snapshot.Spec.Members {
				snapshot.Status.Members = append(snapshot.Status.Members, member{ID: m.ID, Rank: int32(i)})
			}
			if tc.before != nil {
				tc.before(&snapshot.Status.Members)
			}
			require.NoError(t, cl.Status().Update(t.Context(), snapshot))
			tc.after(&snapshot.Status.Members)
			requireAdmission(t, cl.Status().Update(t.Context(), snapshot), tc.refusal)
		})
	}
}

// TestSnapshotJobTemplateReservesOwnershipLabels checks the ownership labels
// that SnapshotJob templates cannot set.
func TestSnapshotJobTemplateReservesOwnershipLabels(t *testing.T) {
	cl := startPodGroupEnv(t)
	for _, tc := range []struct {
		name, label string
		refused     bool
	}{
		{"job", snapshotv1.SnapshotJobOwnerLabel, true},
		{"job-uid", snapshotv1.SnapshotJobOwnerUIDLabel, true},
		{"another", "example.com/team", false},
	} {
		t.Run("snapshotjob-"+tc.name, func(t *testing.T) {
			job := newSettingsJob("label-"+tc.name, snapshotv1.ContainerSnapshotConfig{Name: "main"})
			job.Namespace = podGroupNamespace
			job.Spec.PodSnapshotTemplate.Metadata = &snapshotv1.PodSnapshotTemplateMetadata{
				Labels: map[string]string{tc.label: "x"},
			}
			refusal := ""
			if tc.refused {
				refusal = "metadata.labels must not set controller-owned label " + tc.label
			}
			requireAdmission(t, cl.Create(t.Context(), job), refusal)
		})
	}
}

// TestSnapshotJobTemplateRejectsRestoreAnnotations checks that a SnapshotJob
// pod template cannot ask for a restore: a SnapshotJob checkpoints a workload.
func TestSnapshotJobTemplateRejectsRestoreAnnotations(t *testing.T) {
	cl := startPodGroupEnv(t)
	for _, tc := range []struct {
		name, annotation string
		refused          bool
	}{
		{"restore-from", podcontract.RestoreFromAnnotation, true},
		{"restore-container-map", podcontract.RestoreContainerMapAnnotation, true},
		{"another", "example.com/team", false},
	} {
		t.Run("snapshotjob-"+tc.name, func(t *testing.T) {
			job := newSettingsJob("annotation-"+tc.name, snapshotv1.ContainerSnapshotConfig{Name: "main"})
			job.Namespace = podGroupNamespace
			job.Spec.PodTemplate.Annotations = map[string]string{tc.annotation: "x"}
			refusal := ""
			if tc.refused {
				refusal = "metadata.annotations must not set restore annotation " + tc.annotation
			}
			requireAdmission(t, cl.Create(t.Context(), job), refusal)
		})
	}
}

// TestSnapshotJobStoredWithRestoreAnnotationsTakesStatus checks that the
// controller can still fail a SnapshotJob that was stored before the API server
// refused restore annotations. Kubernetes 1.32 checks an unchanged spec again on
// a status write.
func TestSnapshotJobStoredWithRestoreAnnotationsTakesStatus(t *testing.T) {
	cl := startPodGroupEnv(t)
	require.NoError(t, apiextensionsv1.AddToScheme(cl.Scheme()))
	newJob := func(name string) *snapshotv1.SnapshotJob {
		job := newSettingsJob(name, snapshotv1.ContainerSnapshotConfig{Name: "main"})
		job.Namespace = podGroupNamespace
		job.Spec.PodTemplate.Annotations = map[string]string{
			podcontract.RestoreFromAnnotation:         "x",
			podcontract.RestoreContainerMapAnnotation: "x",
		}
		return job
	}
	setRules := func(change func(rules apiextensionsv1.ValidationRules) apiextensionsv1.ValidationRules) {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		require.NoError(t, cl.Get(t.Context(), client.ObjectKey{Name: "snapshotjobs.nvidia.com"}, crd))
		spec := crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"]
		template := spec.Properties["podTemplate"]
		template.XValidations = change(template.XValidations)
		spec.Properties["podTemplate"] = template
		require.NoError(t, cl.Update(t.Context(), crd))
	}

	t.Log("Store a SnapshotJob while the CRD has no rules on the pod template")
	var current apiextensionsv1.ValidationRules
	setRules(func(rules apiextensionsv1.ValidationRules) apiextensionsv1.ValidationRules {
		current = rules
		return nil
	})
	job := newJob("stored")
	require.Eventually(t, func() bool { return cl.Create(t.Context(), job) == nil }, 30*time.Second, 100*time.Millisecond)

	t.Log("Bring the rules back, and wait until the API server applies them")
	setRules(func(apiextensionsv1.ValidationRules) apiextensionsv1.ValidationRules { return current })
	require.Eventually(t, func() bool {
		return apierrors.IsInvalid(cl.Create(t.Context(), newJob("probe"), client.DryRunAll))
	}, 30*time.Second, 100*time.Millisecond)

	before := job.DeepCopy()
	job.Status.Conditions = []metav1.Condition{{
		Type: "Failed", Status: metav1.ConditionTrue, Reason: "InvalidSpec", LastTransitionTime: metav1.Now(),
	}}
	require.NoError(t, cl.Status().Patch(t.Context(), job, client.MergeFrom(before)))
}

func TestPodGroupRestoreAdmission(t *testing.T) {
	cl := startPodGroupEnv(t)

	for _, tc := range []struct {
		name    string
		change  func(*snapshotv1.PodGroupRestoreSpec)
		refusal string
	}{
		{"valid-selector", nil, ""},
		{"expressions", func(s *snapshotv1.PodGroupRestoreSpec) {
			s.Selector.MatchExpressions = []metav1.LabelSelectorRequirement{
				{Key: "replica", Operator: metav1.LabelSelectorOpExists},
			}
		}, "selector must use matchLabels only"},
		{"no-labels", func(s *snapshotv1.PodGroupRestoreSpec) {
			s.Selector.MatchLabels = nil
		}, "selector must hold the group key"},
		{"snapshot-ref-without-uid", func(s *snapshotv1.PodGroupRestoreSpec) {
			s.SnapshotRef.UID = ""
		}, "spec.snapshotRef.uid in body should be at least 1 chars long"},
		{"zero-formation-timeout", func(s *snapshotv1.PodGroupRestoreSpec) {
			s.FormationTimeoutSeconds = 0
		}, "spec.formationTimeoutSeconds in body should be greater than or equal to 1"},
		{"formation-timeout-over-a-day", func(s *snapshotv1.PodGroupRestoreSpec) {
			s.FormationTimeoutSeconds = 86401
		}, "spec.formationTimeoutSeconds in body should be less than or equal to 86400"},
		{"zero-deadline", func(s *snapshotv1.PodGroupRestoreSpec) {
			s.DeadlineSeconds = 0
		}, "spec.deadlineSeconds in body should be greater than or equal to 1"},
		{"bounds-of-a-day", func(s *snapshotv1.PodGroupRestoreSpec) {
			s.FormationTimeoutSeconds = 86400
			s.DeadlineSeconds = 86400
		}, ""},
		{"deadline-over-a-day", func(s *snapshotv1.PodGroupRestoreSpec) {
			s.DeadlineSeconds = 86401
		}, "spec.deadlineSeconds in body should be less than or equal to 86400"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restore := newPodGroupRestore(tc.name)
			if tc.change != nil {
				tc.change(&restore.Spec)
			}
			requireAdmission(t, cl.Create(t.Context(), restore), tc.refusal)
		})
	}

	t.Run("spec-is-immutable", func(t *testing.T) {
		restore := newPodGroupRestore("immutable")
		require.NoError(t, cl.Create(t.Context(), restore))
		restore.Spec.Selector.MatchLabels["replica"] = "2"
		requireAdmission(t, cl.Update(t.Context(), restore), "spec is immutable")
	})

	// Membership transitions at the API limit must fit the runtime CEL budget.
	t.Run("status-of-256-members", func(t *testing.T) {
		restore := newPodGroupRestore("status-256-entries")
		require.NoError(t, cl.Create(t.Context(), restore))
		formRestore(restore, 256)
		for i := range restore.Status.Members {
			restore.Status.Members[i].ID = pad(restore.Status.Members[i].ID, 63)
		}
		require.NoError(t, cl.Status().Update(t.Context(), restore))
		for i := range restore.Status.Members {
			restore.Status.Members[i].Phase = snapshotv1.RestorePhaseAdmitted
			restore.Status.Members[i].Message = strings.Repeat("x", 1024)
		}
		require.NoError(t, cl.Status().Update(t.Context(), restore))
	})

	t.Run("phase-defaults-to-pending", func(t *testing.T) {
		restore := newPodGroupRestore("phase-default")
		require.NoError(t, cl.Create(t.Context(), restore))
		formRestore(restore, 1)
		require.NoError(t, cl.Status().Update(t.Context(), restore))
		stored := &snapshotv1.PodGroupRestore{}
		require.NoError(t, cl.Get(t.Context(), client.ObjectKeyFromObject(restore), stored))
		assert.Equal(t, snapshotv1.RestorePhasePending, stored.Status.Members[0].Phase)
	})

	type member = snapshotv1.PodGroupRestoreMemberStatus
	setPhase := func(phase snapshotv1.RestorePhase) func(*[]member) {
		return func(ms *[]member) { (*ms)[0].Phase = phase }
	}
	setIP := func(ip string) func(*[]member) {
		return func(ms *[]member) { (*ms)[0].TargetPodIP = ip }
	}
	const finalRestore = "Released and Failed are final phases"
	const notIPv4 = "members[0].targetPodIP in body must be of type ipv4"
	cases := []statusCase[member]{
		{"add-an-entry", nil, func(ms *[]member) { *ms = append(*ms, restoreMember(2)) }, "members are written once"},
		{"remove-an-entry", nil, func(ms *[]member) { *ms = (*ms)[:1] }, "members are written once"},
		{"remove-every-entry", nil, func(ms *[]member) { *ms = nil }, "status.members cannot be removed"},
		{"change-member-id", nil, func(ms *[]member) { (*ms)[0].ID = "other" }, "members are written once"},
		{"change-pod-uid", nil, func(ms *[]member) { (*ms)[0].Pod.UID = "other" }, "a member's binding is immutable"},
		{"change-pod-name", nil, func(ms *[]member) { (*ms)[0].Pod.Name = "other" }, "a member's binding is immutable"},
		{"change-mapping", nil, func(ms *[]member) { (*ms)[0].ContainerMappings[0].Destination = "other" }, "a member's binding is immutable"},
		{"missing-member-mapping", nil, func(ms *[]member) { (*ms)[0].ContainerMappings = nil }, "containerMappings: Required value"},
		{"pending-can-advance", nil, setPhase(snapshotv1.RestorePhaseAdmitted), ""},
		{"released-is-final", setPhase(snapshotv1.RestorePhaseReleased), setPhase(snapshotv1.RestorePhaseFailed), finalRestore},
		{"failed-is-final", setPhase(snapshotv1.RestorePhaseFailed), setPhase(snapshotv1.RestorePhaseRestoring), finalRestore},
		{"target-pod-ip-ipv6", nil, setIP("fd00::1"), notIPv4},
		{"target-pod-ip-not-an-ip", nil, setIP("node-a"), notIPv4},
		{"reason-not-camelcase", nil, func(ms *[]member) {
			(*ms)[0].Reason = "member failed"
		}, "members[0].reason in body should match"},
		{"message-at-the-limit", nil, func(ms *[]member) {
			(*ms)[0].Message = strings.Repeat("x", 1024)
		}, ""},
		{"message-too-long", nil, func(ms *[]member) {
			(*ms)[0].Message = strings.Repeat("x", 1025)
		}, "status.members[0].message: Too long"},
		{"two-containers", nil, func(ms *[]member) {
			(*ms)[0].Containers = []snapshotv1.PodGroupRestoreContainerStatus{
				{Name: "server", ContainerID: "containerd://1"},
				{Name: "helper", ContainerID: "containerd://2"},
			}
		}, "status.members[0].containers: Too many: 2: must have at most 1 item"},
	}
	cases = append(cases, writeOnceCases("nodeName",
		func(m *member, v int) { m.NodeName = fmt.Sprintf("node-%d", v) },
		func(m *member) { m.NodeName = "" })...)
	cases = append(cases, writeOnceCases("containers",
		func(m *member, v int) {
			m.Containers = []snapshotv1.PodGroupRestoreContainerStatus{
				{Name: "server", ContainerID: fmt.Sprintf("containerd://%d", v)},
			}
		},
		func(m *member) { m.Containers = nil })...)
	cases = append(cases, writeOnceCases("targetPodIP",
		func(m *member, v int) { m.TargetPodIP = fmt.Sprintf("10.0.0.%d", v) },
		func(m *member) { m.TargetPodIP = "" })...)
	cases = append(cases, writeOnceCases("startedAt",
		func(m *member, v int) { m.StartedAt = startedAt(v) },
		func(m *member) { m.StartedAt = nil })...)
	for _, tc := range cases {
		t.Run("status-"+tc.name, func(t *testing.T) {
			restore := newPodGroupRestore(strings.ToLower("status-" + tc.name))
			require.NoError(t, cl.Create(t.Context(), restore))
			formRestore(restore, 2)
			if tc.before != nil {
				tc.before(&restore.Status.Members)
			}
			require.NoError(t, cl.Status().Update(t.Context(), restore))
			tc.after(&restore.Status.Members)
			requireAdmission(t, cl.Status().Update(t.Context(), restore), tc.refusal)
		})
	}
	t.Run("formation-transitions", func(t *testing.T) {
		testRestoreFormationTransitions(t, cl)
	})
	t.Run("participant-transitions", func(t *testing.T) {
		testRestoreParticipantTransitions(t, cl)
	})

}

func testRestoreFormationTransitions(t *testing.T, cl client.Client) {
	for _, tc := range []struct {
		name    string
		patch   string
		refusal string
	}{
		{"clock-change", `"formationStartTime":"2026-10-16T18:02:10Z"`, "formationStartTime is write-once"},
		{"clock-removal", `"formationStartTime":null`, "status.formationStartTime cannot be removed"},
		{"formed-time-change", `"formedTime":"2026-10-16T18:02:10Z"`, "formedTime is write-once"},
		{"formed-time-removal", `"formedTime":null`, "status.formedTime and status.groupContentRef cannot be removed"},
		{"content-change", `"groupContentRef":{"name":"group-content-1","uid":"replacement"}`, "groupContentRef is write-once"},
		{"content-removal", `"groupContentRef":null`, "status.formedTime and status.groupContentRef cannot be removed"},
		{"members-removal", `"members":null`, "status.members cannot be removed"},
		{"missing-member-pod", `"members":[{"id":"worker-0","containerMappings":[{"source":"main","destination":"server"}]}]`, "pod: Required value"},
		{"empty-member-mapping", `"members":[{"id":"worker-0","pod":{"name":"pod-0","uid":"pod-uid-0"},"containerMappings":[]}]`, "have at least 1 item"},
		{"multiple-member-mappings", `"members":[{"id":"worker-0","pod":{"name":"pod-0","uid":"pod-uid-0"},"containerMappings":[{"source":"main","destination":"server"},{"source":"second","destination":"sidecar"}]}]`, "must have at most 1 item"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restore := newPodGroupRestore(tc.name)
			require.NoError(t, cl.Create(t.Context(), restore))
			restore.Status.FormationStartTime = startedAt(1)
			require.NoError(t, cl.Status().Update(t.Context(), restore))
			formRestore(restore, 1)
			require.NoError(t, cl.Status().Update(t.Context(), restore))
			body := `{"status":{` + tc.patch + `}}`
			requireAdmission(t, cl.Status().Patch(t.Context(), restore,
				client.RawPatch(types.MergePatchType, []byte(body))), tc.refusal)
		})
	}

	t.Run("empty-status-members", func(t *testing.T) {
		restore := newPodGroupRestore("empty-status-members")
		require.NoError(t, cl.Create(t.Context(), restore))
		patch := client.RawPatch(types.MergePatchType, []byte(
			`{"status":{"members":[],"formedTime":"2026-10-16T18:02:02Z",`+
				`"groupContentRef":{"name":"group-content","uid":"group-content-uid"}}}`))
		requireAdmission(t, cl.Status().Patch(t.Context(), restore, patch),
			"status.members: Invalid value: 0: members in body should have at least 1 item")
	})

	t.Run("status-clear", func(t *testing.T) {
		restore := newPodGroupRestore("status-clear")
		require.NoError(t, cl.Create(t.Context(), restore))
		formRestore(restore, 1)
		require.NoError(t, cl.Status().Update(t.Context(), restore))
		err := cl.Status().Patch(t.Context(), restore, client.RawPatch(types.MergePatchType, []byte(`{"status":null}`)))
		requireAdmission(t, err, "status.formationStartTime cannot be removed")
		requireAdmission(t, err, "status.formedTime and status.groupContentRef cannot be removed")
		requireAdmission(t, err, "status.members cannot be removed")
	})

	for _, tc := range []struct {
		name   string
		status snapshotv1.PodGroupRestoreStatus
	}{
		{"formed-time-alone", snapshotv1.PodGroupRestoreStatus{FormedTime: startedAt(2)}},
		{"members-alone", snapshotv1.PodGroupRestoreStatus{
			Members: []snapshotv1.PodGroupRestoreMemberStatus{restoreMember(0)},
		}},
		{"content-alone", snapshotv1.PodGroupRestoreStatus{GroupContentRef: objectIdentity("group-content", 1)}},
		{"members-and-formed-time", snapshotv1.PodGroupRestoreStatus{
			Members:    []snapshotv1.PodGroupRestoreMemberStatus{restoreMember(0)},
			FormedTime: startedAt(2),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restore := newPodGroupRestore(tc.name)
			require.NoError(t, cl.Create(t.Context(), restore))
			restore.Status = tc.status
			requireAdmission(t, cl.Status().Update(t.Context(), restore),
				"members, formedTime and groupContentRef are written together")
		})
	}
}

func testRestoreParticipantTransitions(t *testing.T, cl client.Client) {
	t.Run("record-before-mapping", func(t *testing.T) {
		restore := newPodGroupRestore("record-before-mapping")
		require.NoError(t, cl.Create(t.Context(), restore))
		restore.Status.Pods = []snapshotv1.PodGroupRestorePod{{Name: "pod-0", UID: "pod-uid-0", MemberID: "worker-0"}}
		require.NoError(t, cl.Status().Update(t.Context(), restore))
		restore.Status.Pods[0].ContainerMappings = restoreMember(0).ContainerMappings
		require.NoError(t, cl.Status().Update(t.Context(), restore))
		restore.Status.Pods[0].Claimed = true
		require.NoError(t, cl.Status().Update(t.Context(), restore))
		restore.Status.Pods = nil
		require.NoError(t, cl.Status().Update(t.Context(), restore))
	})
	for _, tc := range []struct {
		name      string
		count     int
		repeatUID bool
		refusal   string
	}{
		{"maximum-participants", 512, false, ""},
		{"too-many-participants", 513, false, "must have at most 512 items"},
		{"duplicate-participant-uid", 2, true, "Duplicate value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restore := newPodGroupRestore(tc.name)
			require.NoError(t, cl.Create(t.Context(), restore))
			for i := range tc.count {
				pod := snapshotv1.PodGroupRestorePod{
					Name: fmt.Sprintf("pod-%d", i), UID: types.UID(fmt.Sprintf("pod-uid-%d", i)), MemberID: "worker-0",
				}
				if tc.repeatUID {
					pod.UID = "pod-uid-0"
				}
				restore.Status.Pods = append(restore.Status.Pods, pod)
			}
			requireAdmission(t, cl.Status().Update(t.Context(), restore), tc.refusal)
		})
	}

	for _, tc := range []struct {
		name    string
		fields  string
		refusal string
	}{
		{"participant-name-change", `"name":"other","memberID":"worker-0"`, "a recorded Pod's identity is immutable"},
		{"participant-id-change", `"name":"pod-0","memberID":"other"`, "a recorded Pod's identity is immutable"},
		{"participant-mapping-removal", `"name":"pod-0","memberID":"worker-0"`, "a recorded mapping is immutable"},
		{"participant-mapping-change", `"name":"pod-0","memberID":"worker-0","containerMappings":[{"source":"main","destination":"other"}]`, "a recorded mapping is immutable"},
		{"participant-empty-map", `"name":"pod-0","memberID":"worker-0","containerMappings":[]`, "have at least 1 item"},
		{"participant-two-mappings", `"name":"pod-0","memberID":"worker-0","containerMappings":[{"source":"main","destination":"server"},{"source":"second","destination":"sidecar"}]`, "must have at most 1 item"},
		{"participant-too-many-mappings", `"name":"pod-0","memberID":"worker-0","containerMappings":[{"source":"main","destination":"server"},{"source":"main","destination":"sidecar"}]`, "must have at most 1 item"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restore := newPodGroupRestore(tc.name)
			require.NoError(t, cl.Create(t.Context(), restore))
			restore.Status.Pods = []snapshotv1.PodGroupRestorePod{{
				Name: "pod-0", UID: "pod-uid-0", MemberID: "worker-0", ContainerMappings: restoreMember(0).ContainerMappings,
			}}
			require.NoError(t, cl.Status().Update(t.Context(), restore))
			body := `{"status":{"pods":[{"uid":"pod-uid-0",` + tc.fields + `}]}}`
			requireAdmission(t, cl.Status().Patch(t.Context(), restore,
				client.RawPatch(types.MergePatchType, []byte(body))), tc.refusal)
		})
	}
}

// startPodGroupEnv installs every embedded CRD, as the crd-installer does. The
// install is itself the CEL cost check: the API server refuses a CRD whose
// rules could exceed the cost budget.
func startPodGroupEnv(t *testing.T) client.Client {
	t.Helper()
	var definitions []*apiextensionsv1.CustomResourceDefinition
	for _, manifest := range crds.All() {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		require.NoError(t, yaml.Unmarshal([]byte(manifest), crd))
		definitions = append(definitions, crd)
	}
	env := &envtest.Environment{CRDs: definitions}
	t.Cleanup(func() { assert.NoError(t, env.Stop()) })
	cfg, err := env.Start()
	require.NoError(t, err, "install the embedded CRDs")
	scheme := runtime.NewScheme()
	require.NoError(t, snapshotv1.AddToScheme(scheme))
	cl, err := client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)
	return cl
}

// writeOnceCases checks that set can give a member field a value once, and
// that neither changing nor clearing it afterwards is admitted.
func writeOnceCases[M any](field string, set func(m *M, value int), clear func(m *M)) []statusCase[M] {
	first := func(ms *[]M) { set(&(*ms)[0], 1) }
	refusal := field + " is write-once"
	return []statusCase[M]{
		{field + "-set", nil, first, ""},
		{field + "-change", first, func(ms *[]M) { set(&(*ms)[0], 2) }, refusal},
		{field + "-clear", first, func(ms *[]M) { clear(&(*ms)[0]) }, refusal},
	}
}

// requireAdmission requires err to admit the write when refusal is empty, and
// otherwise to refuse it as Invalid with a message containing refusal.
func requireAdmission(t *testing.T, err error, refusal string) {
	t.Helper()
	if refusal == "" {
		require.NoError(t, err)
		return
	}
	require.True(t, apierrors.IsInvalid(err), "want Invalid, got %v", err)
	assert.Contains(t, err.Error(), refusal)
}

func newPodGroupSnapshot(name string, members int) *snapshotv1.PodGroupSnapshot {
	return &snapshotv1.PodGroupSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: podGroupNamespace},
		Spec:       snapshotv1.PodGroupSnapshotSpec{DeadlineSeconds: 1800, Members: snapshotMembers(members)},
	}
}

func snapshotMembers(n int) []snapshotv1.PodGroupSnapshotMember {
	members := make([]snapshotv1.PodGroupSnapshotMember, n)
	for i := range members {
		members[i] = snapshotv1.PodGroupSnapshotMember{
			ID: fmt.Sprintf("worker-%d", i),
			Source: snapshotv1.PodSnapshotSource{PodRef: &snapshotv1.PodReference{
				Name:       fmt.Sprintf("llm-worker-%d", i),
				UID:        types.UID(fmt.Sprintf("source-uid-%d", i)),
				Containers: []string{"main"},
			}},
		}
	}
	return members
}

// longestSnapshotMembers is the most costly spec a PodGroupSnapshot admits:
// 256 members, with IDs and Pod names at their maximum lengths, and each with
// a template carrying both settings, the probe's file path at its maximum.
func longestSnapshotMembers() []snapshotv1.PodGroupSnapshotMember {
	members := snapshotMembers(256)
	for i := range members {
		members[i].ID = pad(members[i].ID, 63)
		members[i].Source.PodRef.Name = pad(members[i].Source.PodRef.Name, 253)
		members[i].PodSnapshotTemplate = &snapshotv1.PodGroupMemberTemplate{
			Containers: []snapshotv1.ContainerSnapshotConfig{config(
				fileProbe(pad("/ready", 4096)),
				httpPostRestore("/resume", intstr.FromString("abcdefghijklmno")),
			)},
		}
	}
	return members
}

func metadataWithLabel(label string) *snapshotv1.PodSnapshotTemplateMetadata {
	return &snapshotv1.PodSnapshotTemplateMetadata{Labels: map[string]string{label: "x"}}
}

func newPodGroupRestore(name string) *snapshotv1.PodGroupRestore {
	return &snapshotv1.PodGroupRestore{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: podGroupNamespace},
		Spec: snapshotv1.PodGroupRestoreSpec{
			SnapshotRef:             snapshotv1.ObjectIdentity{Name: "llm-tp8", UID: "snapshot-uid"},
			Selector:                metav1.LabelSelector{MatchLabels: map[string]string{"replica": "1"}},
			FormationTimeoutSeconds: 1800,
			DeadlineSeconds:         1500,
		},
	}
}

func restoreMember(i int) snapshotv1.PodGroupRestoreMemberStatus {
	return snapshotv1.PodGroupRestoreMemberStatus{
		ID:                fmt.Sprintf("worker-%d", i),
		Pod:               *objectIdentity("pod", i),
		ContainerMappings: []snapshotv1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "server"}},
	}
}

func formRestore(restore *snapshotv1.PodGroupRestore, members int) {
	restore.Status.FormationStartTime = startedAt(1)
	restore.Status.FormedTime = startedAt(2)
	restore.Status.GroupContentRef = objectIdentity("group-content", 1)
	restore.Status.Members = make([]snapshotv1.PodGroupRestoreMemberStatus, members)
	for i := range restore.Status.Members {
		restore.Status.Members[i] = restoreMember(i)
	}
}

func objectIdentity(name string, v int) *snapshotv1.ObjectIdentity {
	return &snapshotv1.ObjectIdentity{
		Name: fmt.Sprintf("%s-%d", name, v),
		UID:  types.UID(fmt.Sprintf("%s-uid-%d", name, v)),
	}
}

func startedAt(v int) *metav1.Time {
	t := metav1.NewTime(time.Date(2026, time.October, 16, 18, 2, v, 0, time.UTC))
	return &t
}

// pad lengthens s to n characters without leaving its DNS-label or path syntax.
func pad(s string, n int) string {
	return s + strings.Repeat("x", n-len(s))
}

func TestPodGroupSnapshotContentAdmission(t *testing.T) {
	cl := startPodGroupEnv(t)
	newContent := func(name string) *snapshotv1.PodGroupSnapshotContent {
		return &snapshotv1.PodGroupSnapshotContent{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: snapshotv1.PodGroupSnapshotContentSpec{
				Members: []snapshotv1.PodGroupSnapshotContentMember{{ID: "head"}, {ID: "worker"}},
			},
		}
	}
	for _, tc := range []struct {
		name    string
		members []snapshotv1.PodGroupSnapshotContentMember
		refusal string
	}{
		{"no-declared-members", []snapshotv1.PodGroupSnapshotContentMember{}, "have at least 1 item"},
		{"too-many-declared-members", make([]snapshotv1.PodGroupSnapshotContentMember, 257), "must have at most 256 items"},
		{"invalid-declared-id", []snapshotv1.PodGroupSnapshotContentMember{{ID: "Worker_0"}}, "spec.members[0].id in body should match"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := newContent(tc.name)
			content.Spec.Members = tc.members
			requireAdmission(t, cl.Create(t.Context(), content), tc.refusal)
		})
	}
	t.Run("duplicate-member", func(t *testing.T) {
		content := newContent("duplicate-member")
		content.Spec.Members[1].ID = "head"
		requireAdmission(t, cl.Create(t.Context(), content), "member IDs must be unique")
	})
	t.Run("member-order-is-immutable", func(t *testing.T) {
		content := newContent("member-order")
		require.NoError(t, cl.Create(t.Context(), content))
		content.Spec.Members[0], content.Spec.Members[1] = content.Spec.Members[1], content.Spec.Members[0]
		requireAdmission(t, cl.Update(t.Context(), content), "spec is immutable")
	})
	t.Run("empty-status-members", func(t *testing.T) {
		content := newContent("empty-status-members")
		require.NoError(t, cl.Create(t.Context(), content))
		patch := client.RawPatch(types.MergePatchType, []byte(`{"status":{"members":[]}}`))
		requireAdmission(t, cl.Status().Patch(t.Context(), content, patch),
			"status.members: Invalid value: 0: members in body should have at least 1 item")
	})
	// The membership rules compare both full lists on a later status write.
	t.Run("status-of-256-longest-members", func(t *testing.T) {
		content := newContent("status-256-entries")
		content.Spec.Members = make([]snapshotv1.PodGroupSnapshotContentMember, 256)
		content.Status.Members = make([]snapshotv1.PodGroupSnapshotContentMemberStatus, 256)
		for i := range content.Spec.Members {
			id := pad(fmt.Sprintf("worker-%d", i), 63)
			content.Spec.Members[i].ID = id
			content.Status.Members[i] = snapshotv1.PodGroupSnapshotContentMemberStatus{
				ID: id, Content: *objectIdentity("member-content", i),
			}
		}
		members := content.Status.Members
		content.Status.Members = nil
		require.NoError(t, cl.Create(t.Context(), content))
		content.Status.Members = members
		require.NoError(t, cl.Status().Update(t.Context(), content))
		content.Status.Conditions = []metav1.Condition{{
			Type: snapshotv1.PodGroupConditionReady, Status: metav1.ConditionTrue, Reason: "Ready",
			LastTransitionTime: *startedAt(1),
		}}
		require.NoError(t, cl.Status().Update(t.Context(), content))
	})
	type status = snapshotv1.PodGroupSnapshotContentStatus
	for _, tc := range []struct {
		name    string
		change  func(*status)
		refusal string
	}{
		{"bind-second", func(s *status) {
			s.Members = append(s.Members, snapshotv1.PodGroupSnapshotContentMemberStatus{
				ID: "worker", Content: *objectIdentity("worker-content", 1),
			})
		}, ""},
		{"rebind", func(s *status) { s.Members[0].Content.UID = "different" }, "a bound member is immutable"},
		{"undeclared-member", func(s *status) {
			s.Members = append(s.Members, snapshotv1.PodGroupSnapshotContentMemberStatus{
				ID: "other", Content: *objectIdentity("other-content", 1),
			})
		}, "status must refer to declared members"},
		{"remove-bound-member", func(s *status) { s.Members = s.Members[1:] }, "bound members cannot be removed"},
		{"clear-status", func(s *status) { *s = status{} }, "bound members cannot be removed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := newContent(tc.name)
			require.NoError(t, cl.Create(t.Context(), content))
			content.Status.Members = []snapshotv1.PodGroupSnapshotContentMemberStatus{
				{ID: "head", Content: *objectIdentity("head-content", 1)},
			}
			if tc.name == "remove-bound-member" {
				content.Status.Members = append(content.Status.Members, snapshotv1.PodGroupSnapshotContentMemberStatus{
					ID: "worker", Content: *objectIdentity("worker-content", 1),
				})
			}
			require.NoError(t, cl.Status().Update(t.Context(), content))
			tc.change(&content.Status)
			requireAdmission(t, cl.Status().Update(t.Context(), content), tc.refusal)
		})
	}
}
