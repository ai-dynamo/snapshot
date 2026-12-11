// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//go:build integration

package controller

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/api/v1alpha1/crds"
)

// TestMemberStartAgainstAnOlderCRD verifies the API server's field validation.
func TestMemberStartAgainstAnOlderCRD(t *testing.T) {
	t.Log("Install the current PodSnapshotContent CRD with startedContainerID removed")
	env := &envtest.Environment{CRDs: []*apiextensionsv1.CustomResourceDefinition{contentCRDWithoutStartedContainerID(t)}}
	config, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, env.Stop()) })
	apiClient, err := client.New(config, client.Options{Scheme: testScheme(t)})
	require.NoError(t, err)
	group := newCaptureGroup()
	for _, tc := range []struct {
		name   string
		strict bool
	}{
		{name: "plain patch prunes the ID"},
		{name: "strict member start rejects the patch", strict: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Create a work order for the member and try to record its source")
			index := 0
			if tc.strict {
				index = 1
			}
			content := group.contents[index].DeepCopy()
			content.UID = ""
			content.Finalizers = []string{snapshotv1alpha1.SnapshotSourceCleanupFinalizer}
			require.NoError(t, apiClient.Create(t.Context(), content))
			if tc.strict {
				worker := (&NodeController{client: apiClient}).newMemberCapture()
				start := memberCaptureStart{worker: worker, content: content, containerID: "containerd://source"}
				err = start.record(t.Context())
				require.True(t, apierrors.IsBadRequest(err) || apierrors.IsInvalid(err), "%v", err)
				assert.ErrorContains(t, err, "status.startedContainerID")
				t.Logf("strict patch rejected: %v", err)
			} else {
				_, err = recordStarted(t.Context(), apiClient, content, "containerd://source", "test start")
				require.NoError(t, err)
			}

			t.Log("Read the stored status to verify what landed")
			stored := &snapshotv1alpha1.PodSnapshotContent{}
			require.NoError(t, apiClient.Get(t.Context(), client.ObjectKeyFromObject(content), stored))
			assert.Empty(t, stored.Status.StartedContainerID)
			assert.Equal(t, !tc.strict, contentStarted(stored))
			t.Logf("stored Started=%v, startedContainerID=%q", contentStarted(stored), stored.Status.StartedContainerID)
		})
	}
}

// contentCRDWithoutStartedContainerID derives the schema so the other fields stay current.
func contentCRDWithoutStartedContainerID(t *testing.T) *apiextensionsv1.CustomResourceDefinition {
	t.Helper()

	const field = "startedContainerID"
	var crd apiextensionsv1.CustomResourceDefinition
	require.NoError(t, yaml.Unmarshal([]byte(crds.PodSnapshotContentCRD()), &crd))
	for _, version := range crd.Spec.Versions {
		if !version.Served {
			continue
		}
		require.NotNil(t, version.Schema)
		schema := version.Schema.OpenAPIV3Schema
		require.NotNil(t, schema)
		status := schema.Properties["status"]
		require.Contains(t, status.Properties, field)
		delete(status.Properties, field)
		schema.XValidations = slices.DeleteFunc(schema.XValidations, func(rule apiextensionsv1.ValidationRule) bool {
			return strings.Contains(rule.Rule, field) || strings.Contains(rule.MessageExpression, field)
		})
	}

	encoded, err := json.Marshal(&crd)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), field)
	return &crd
}
