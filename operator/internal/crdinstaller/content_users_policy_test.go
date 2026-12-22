//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package crdinstaller_test

import (
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	snapshotv1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/api/v1alpha1/crds"
)

const (
	contentUsersPolicyTemplate = "../../../charts/snapshot/templates/agent-content-users-policy.yaml"
	policyAgentUser            = "system:serviceaccount:snapshot-system:snapshot"
)

// renderContentUsersPolicy fills the chart template of the policy without
// Helm. It fails on a template action that it does not know, so a change to
// the template cannot pass unnoticed.
func renderContentUsersPolicy(t *testing.T) (*admissionregistrationv1.ValidatingAdmissionPolicy, *admissionregistrationv1.ValidatingAdmissionPolicyBinding) {
	t.Helper()
	raw, err := os.ReadFile(contentUsersPolicyTemplate)
	require.NoError(t, err)
	text := string(raw)
	// The guard on the service account name needs Helm. The chart test covers it.
	guard := regexp.MustCompile(`(?m)^\{\{- if eq \(include "snapshot\.serviceAccountName".*\n\{\{- fail .*\n\{\{- end \}\}\n`)
	require.Regexp(t, guard, text)
	text = guard.ReplaceAllString(text, "")
	for _, line := range []string{
		"{{- if .Values.rbac.create }}\n",
		"{{- end }}\n",
		"    {{- include \"snapshot.labels\" . | nindent 4 }}\n",
	} {
		require.Contains(t, text, line)
		text = strings.ReplaceAll(text, line, "")
	}
	text = strings.NewReplacer(
		`{{ include "snapshot.fullname" . }}`, "snapshot",
		`{{ .Release.Namespace }}`, "snapshot-system",
		`{{ include "snapshot.serviceAccountName" . }}`, "snapshot",
		"  labels:\n", "",
	).Replace(text)
	require.NotRegexp(t, regexp.MustCompile(`\{\{`), text, "the test does not know a template action of the policy")

	documents := strings.Split(text, "\n---\n")
	require.Len(t, documents, 2)
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{}
	require.NoError(t, yaml.UnmarshalStrict([]byte(documents[0]), policy))
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
	require.NoError(t, yaml.UnmarshalStrict([]byte(documents[1]), binding))
	return policy, binding
}

// The agent can write the checkpoint result to the status of a
// PodSnapshotContent, but it cannot change the two lists of users. Any other
// writer, such as the operator, can.
func TestAgentCannotChangeTheContentUserLists(t *testing.T) {
	var definitions []*apiextensionsv1.CustomResourceDefinition
	for _, manifest := range crds.All() {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		require.NoError(t, yaml.Unmarshal([]byte(manifest), crd))
		definitions = append(definitions, crd)
	}
	env := &envtest.Environment{CRDs: definitions}
	t.Cleanup(func() { assert.NoError(t, env.Stop()) })
	cfg, err := env.Start()
	require.NoError(t, err)
	scheme := runtime.NewScheme()
	require.NoError(t, snapshotv1.AddToScheme(scheme))
	require.NoError(t, admissionregistrationv1.AddToScheme(scheme))
	require.NoError(t, rbacv1.AddToScheme(scheme))
	admin, err := client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)
	ctx := t.Context()

	// The agent has the same access to the status as in the chart.
	role := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: "agent-contents"},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{"nvidia.com"}, Resources: []string{"podsnapshotcontents"}, Verbs: []string{"get", "patch"}},
			{APIGroups: []string{"nvidia.com"}, Resources: []string{"podsnapshotcontents/status"}, Verbs: []string{"update", "patch"}},
		},
	}
	require.NoError(t, admin.Create(ctx, role))
	require.NoError(t, admin.Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "agent-contents"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role.Name},
		Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: policyAgentUser}},
	}))
	agentCfg := rest.CopyConfig(cfg)
	agentCfg.Impersonate = rest.ImpersonationConfig{UserName: policyAgentUser}
	agent, err := client.New(agentCfg, client.Options{Scheme: scheme})
	require.NoError(t, err)

	policy, binding := renderContentUsersPolicy(t)
	require.NoError(t, admin.Create(ctx, policy))
	require.NoError(t, admin.Create(ctx, binding))

	owner := snapshotv1.BoundPodSnapshot{Namespace: "training", Name: "llama", UID: "uid-1"}
	forged := snapshotv1.BoundPodSnapshot{Namespace: "attacker", Name: "forged", UID: "uid-2"}
	newContent := func(name string, bound ...snapshotv1.BoundPodSnapshot) *snapshotv1.PodSnapshotContent {
		content := &snapshotv1.PodSnapshotContent{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: snapshotv1.PodSnapshotContentSpec{
				PodSnapshotRef: &snapshotv1.PodSnapshotReference{Namespace: "training", Name: "llama", UID: "uid-1"},
				Source: &snapshotv1.PodSnapshotContentSource{
					PodRef:   snapshotv1.PodReference{Name: "llama-0", UID: "pod-uid", Containers: []string{"main"}},
					NodeName: "node-a",
				},
			},
		}
		require.NoError(t, admin.Create(ctx, content))
		if len(bound) > 0 {
			// The operator is not the agent, so the policy does not apply to it.
			content.Status.BoundPodSnapshots = bound
			require.NoError(t, admin.Status().Update(ctx, content))
		}
		return content
	}

	// A new policy takes effect after a short time. Wait until the API server
	// refuses a write that the policy forbids. The write is a dry run: a write
	// that lands before the policy is active must not change the content, or
	// each later attempt would be a no-op that the policy admits.
	probe := newContent("probe")
	require.Eventually(t, func() bool {
		attempt := probe.DeepCopy()
		attempt.Status.BoundPodSnapshots = []snapshotv1.BoundPodSnapshot{forged}
		return apierrors.IsInvalid(agent.Status().Patch(ctx, attempt, client.MergeFrom(probe), client.DryRunAll))
	}, 30*time.Second, 200*time.Millisecond, "the policy never took effect")

	shared := snapshotv1.BoundSharedSnapshot{Name: "llama", UID: "shared-uid"}
	for _, tc := range []struct {
		name    string
		bound   []snapshotv1.BoundPodSnapshot
		change  func(*snapshotv1.PodSnapshotContentStatus)
		refusal string
	}{
		{"result-on-empty-lists", nil, func(s *snapshotv1.PodSnapshotContentStatus) { s.StartedContainerID = "container-1" }, ""},
		{"result-on-filled-list", []snapshotv1.BoundPodSnapshot{owner}, func(s *snapshotv1.PodSnapshotContentStatus) {
			s.StartedContainerID = "container-1"
		}, ""},
		{"add-to-empty-list", nil, func(s *snapshotv1.PodSnapshotContentStatus) {
			s.BoundPodSnapshots = []snapshotv1.BoundPodSnapshot{forged}
		}, "the agent cannot change status.boundPodSnapshots"},
		{"add-to-filled-list", []snapshotv1.BoundPodSnapshot{owner}, func(s *snapshotv1.PodSnapshotContentStatus) {
			s.BoundPodSnapshots = append(s.BoundPodSnapshots, forged)
		}, "the agent cannot change status.boundPodSnapshots"},
		{"replace-entry", []snapshotv1.BoundPodSnapshot{owner}, func(s *snapshotv1.PodSnapshotContentStatus) {
			s.BoundPodSnapshots = []snapshotv1.BoundPodSnapshot{forged}
		}, "the agent cannot change status.boundPodSnapshots"},
		{"remove-entry", []snapshotv1.BoundPodSnapshot{owner}, func(s *snapshotv1.PodSnapshotContentStatus) {
			s.BoundPodSnapshots = nil
		}, "the agent cannot change status.boundPodSnapshots"},
		{"add-shared-snapshot", nil, func(s *snapshotv1.PodSnapshotContentStatus) {
			s.SharedSnapshots = []snapshotv1.BoundSharedSnapshot{shared}
		}, "the agent cannot change status.sharedSnapshots"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := newContent(tc.name, tc.bound...)

			patched := content.DeepCopy()
			tc.change(&patched.Status)
			err := agent.Status().Patch(ctx, patched, client.MergeFrom(content))
			requirePolicyResult(t, err, tc.refusal)

			// The patch can change the resource version, so read the content again.
			updated := &snapshotv1.PodSnapshotContent{}
			require.NoError(t, admin.Get(ctx, client.ObjectKeyFromObject(content), updated))
			tc.change(&updated.Status)
			requirePolicyResult(t, agent.Status().Update(ctx, updated), tc.refusal)
		})
	}

	t.Run("another-writer-changes-the-lists", func(t *testing.T) {
		content := newContent("operator-write", owner)
		content.Status.BoundPodSnapshots = append(content.Status.BoundPodSnapshots, forged)
		content.Status.SharedSnapshots = []snapshotv1.BoundSharedSnapshot{shared}
		require.NoError(t, admin.Status().Update(ctx, content))
	})
}

func requirePolicyResult(t *testing.T, err error, refusal string) {
	t.Helper()
	if refusal == "" {
		require.NoError(t, err)
		return
	}
	require.True(t, apierrors.IsInvalid(err), "want a refusal by the policy, got %v", err)
	require.ErrorContains(t, err, refusal)
}
