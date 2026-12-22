//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package crdinstaller_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	snapshotv1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/api/v1alpha1/crds"
)

func TestContainerConfigAdmission(t *testing.T) {
	var defs []*apiextensionsv1.CustomResourceDefinition
	for _, def := range []string{crds.PodSnapshotCRD(), crds.PodSnapshotContentCRD(), crds.SnapshotJobCRD()} {
		var crd apiextensionsv1.CustomResourceDefinition
		require.NoError(t, yaml.Unmarshal([]byte(def), &crd))
		defs = append(defs, &crd)
	}
	env := &envtest.Environment{CRDs: defs}
	t.Cleanup(func() { assert.NoError(t, env.Stop()) })
	cfg, err := env.Start()
	require.NoError(t, err)
	scheme := runtime.NewScheme()
	require.NoError(t, snapshotv1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	cl, err := client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)
	ctx := t.Context()
	require.NoError(t, cl.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "workload"}}))

	// The settings types are shared, so their rules are covered once, on
	// PodSnapshot. The other kinds check their own list rules below.
	for i, tc := range []struct {
		name   string
		config snapshotv1.ContainerSnapshotConfig
		valid  bool
	}{
		{"name-only", snapshotv1.ContainerSnapshotConfig{Name: "main"}, true},
		{"file-probe", config(fileProbe("/tmp/ready"), nil), true},
		{"http-probe", config(httpProbe("/checkpoint/status", intstr.FromInt32(8000)), nil), true},
		{"file-post-restore", config(nil, filePostRestore("/tmp/released")), true},
		{"http-post-restore", config(nil, httpPostRestore("/checkpoint/resume", intstr.FromInt32(8000))), true},
		{"both", config(fileProbe("/tmp/ready"), filePostRestore("/tmp/released")), true},
		{"empty-lifecycle", snapshotv1.ContainerSnapshotConfig{Name: "main", Lifecycle: &snapshotv1.SnapshotLifecycle{}}, true},
		{"root-dir-file", config(fileProbe("/x"), nil), true},
		{"other-container", snapshotv1.ContainerSnapshotConfig{Name: "sidecar"}, false},
		{"probe-without-handler", config(&snapshotv1.CheckpointReadinessProbe{}, nil), false},
		{"probe-with-both-handlers", config(func() *snapshotv1.CheckpointReadinessProbe {
			p := fileProbe("/tmp/ready")
			p.HTTPGet = httpProbe("/ok", intstr.FromInt32(80)).HTTPGet
			return p
		}(), nil), false},
		{"post-restore-without-handler", config(nil, &snapshotv1.PostRestoreAction{}), false},
		{"post-restore-with-both-handlers", config(nil, func() *snapshotv1.PostRestoreAction {
			a := filePostRestore("/tmp/released")
			a.HTTPPost = httpPostRestore("/ok", intstr.FromInt32(80)).HTTPPost
			return a
		}()), false},
		{"same-file-path", config(fileProbe("/tmp/marker"), filePostRestore("/tmp/marker")), false},
		{"relative-file-path", config(fileProbe("tmp/ready"), nil), false},
		{"dot-file-path", config(fileProbe("/tmp/./ready"), nil), false},
		{"dot-dot-file-path", config(nil, filePostRestore("/tmp/../etc/released")), false},
		{"root-file-path", config(fileProbe("/"), nil), false},
		{"double-slash-file-path", config(fileProbe("/tmp//ready"), nil), false},
		{"trailing-slash-file-path", config(nil, filePostRestore("/tmp/released/")), false},
		{"same-file-spelled-differently", config(fileProbe("/tmp/marker"), filePostRestore("/tmp//marker")), false},
		{"long-file-path", config(fileProbe("/"+strings.Repeat("a", 4096)), nil), false},
		// Like Kubernetes' httpGet, the path is free-form and may be omitted.
		{"http-path-omitted", config(httpProbe("", intstr.FromInt32(8000)), nil), true},
		{"http-path-with-query", config(nil, httpPostRestore("/resume?now=1", intstr.FromInt32(8000))), true},
		{"named-port", config(httpProbe("/status", intstr.FromString("hooks")), nil), true},
		{"named-port-with-dash", config(nil, httpPostRestore("/resume", intstr.FromString("app-hooks"))), true},
		{"named-port-starting-with-digits", config(httpProbe("/status", intstr.FromString("01-2hooks")), nil), true},
		{"named-port-ending-with-digits", config(nil, httpPostRestore("/resume", intstr.FromString("hooks-0"))), true},
		{"port-zero", config(httpProbe("/status", intstr.FromInt32(0)), nil), false},
		{"port-too-high", config(nil, httpPostRestore("/resume", intstr.FromInt32(65536))), false},
		{"port-name-empty", config(httpProbe("/status", intstr.FromString("")), nil), false},
		{"port-name-uppercase", config(httpProbe("/status", intstr.FromString("Hooks")), nil), false},
		{"port-name-digits-only", config(httpProbe("/status", intstr.FromString("8000")), nil), false},
		{"port-name-double-dash", config(nil, httpPostRestore("/resume", intstr.FromString("app--hooks"))), false},
		{"port-name-leading-dash", config(httpProbe("/status", intstr.FromString("-hooks")), nil), false},
		{"port-name-trailing-dash", config(nil, httpPostRestore("/resume", intstr.FromString("hooks-"))), false},
		{"port-name-too-long", config(httpProbe("/status", intstr.FromString("abcdefghijklmnop")), nil), false},
		{"negative-period", config(func() *snapshotv1.CheckpointReadinessProbe {
			p := fileProbe("/tmp/ready")
			p.PeriodSeconds = -1
			return p
		}(), nil), false},
		{"negative-initial-delay", config(func() *snapshotv1.CheckpointReadinessProbe {
			p := fileProbe("/tmp/ready")
			p.InitialDelaySeconds = -1
			return p
		}(), nil), false},
	} {
		t.Run("podsnapshot-"+tc.name, func(t *testing.T) {
			snap := newSettingsSnapshot(fmt.Sprintf("settings-%d", i), tc.config)
			err := cl.Create(ctx, snap)
			if !tc.valid {
				require.True(t, apierrors.IsInvalid(err), "invalid settings accepted: %v", err)
				return
			}
			require.NoError(t, err)
		})
	}

	// These cases pin clean paths, the schema's port-name pattern and length
	// bound, and the numeric port range checked by CEL.
	const unclean = "path must be absolute and clean"
	const badPort = "port must be 1-65535 or a valid port name"
	const badPortName = "should match"
	const longPortName = "may not be more than 15 bytes"
	type pinnedCase struct {
		name    string
		config  snapshotv1.ContainerSnapshotConfig
		refusal string
	}
	var pinned []pinnedCase
	for _, path := range []string{"/.", "/..", "/a/./b", "/a/../b", "/a/.", "/a/.."} {
		pinned = append(pinned, pinnedCase{"path " + path, config(fileProbe(path), nil), unclean})
	}
	for _, path := range []string{"/.a", "/..a", "/a.", "/a..", "/..."} {
		pinned = append(pinned, pinnedCase{"path " + path, config(nil, filePostRestore(path)), ""})
	}
	for _, port := range []struct {
		value   intstr.IntOrString
		refusal string
	}{
		{intstr.FromString("app--hooks"), badPortName},
		{intstr.FromString("8000"), badPortName},
		{intstr.FromString("abcdefghijklmno"), ""},
		{intstr.FromString("abcdefghijklmnop"), longPortName},
		{intstr.FromInt32(1), ""},
		{intstr.FromInt32(65535), ""},
		{intstr.FromInt32(0), badPort},
		{intstr.FromInt32(65536), badPort},
	} {
		probe := config(httpProbe("/status", port.value), nil)
		postRestore := config(nil, httpPostRestore("/resume", port.value))
		pinned = append(pinned,
			pinnedCase{"httpGet port " + port.value.String(), probe, port.refusal},
			pinnedCase{"httpPost port " + port.value.String(), postRestore, port.refusal})
	}
	for i, tc := range pinned {
		t.Run("podsnapshot-bounded-"+tc.name, func(t *testing.T) {
			err := cl.Create(ctx, newSettingsSnapshot(fmt.Sprintf("bounded-%d", i), tc.config))
			if tc.refusal == "" {
				require.NoError(t, err)
				return
			}
			require.True(t, apierrors.IsInvalid(err), "invalid settings accepted: %v", err)
			assert.Contains(t, err.Error(), tc.refusal)
		})
	}

	t.Run("podsnapshot-defaults", func(t *testing.T) {
		snap := newSettingsSnapshot("defaults", config(fileProbe("/tmp/ready"), httpPostRestore("/resume", intstr.FromInt32(8000))))
		require.NoError(t, cl.Create(ctx, snap))
		stored := &snapshotv1.PodSnapshot{}
		require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(snap), stored))
		probe := stored.Spec.Containers[0].CheckpointReadinessProbe
		assert.Equal(t, int32(0), probe.InitialDelaySeconds)
		assert.Equal(t, int32(1), probe.PeriodSeconds)
		assert.Equal(t, int32(1), probe.TimeoutSeconds)
		assert.Equal(t, int32(1), probe.SuccessThreshold)
		postRestore := stored.Spec.Containers[0].Lifecycle.PostRestore
		assert.Equal(t, int32(1), postRestore.PeriodSeconds)
		assert.Equal(t, int32(1), postRestore.TimeoutSeconds)
	})

	t.Run("podsnapshot-partial-defaults", func(t *testing.T) {
		probe := httpProbe("/status", intstr.FromInt32(8000))
		probe.PeriodSeconds = 5
		probe.SuccessThreshold = 2
		postRestore := filePostRestore("/tmp/released")
		postRestore.TimeoutSeconds = 3
		snap := newSettingsSnapshot("partial-defaults", config(probe, postRestore))
		require.NoError(t, cl.Create(ctx, snap))
		stored := &snapshotv1.PodSnapshot{}
		require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(snap), stored))
		gotProbe := stored.Spec.Containers[0].CheckpointReadinessProbe
		assert.Equal(t, int32(5), gotProbe.PeriodSeconds, "a value the user set is kept")
		assert.Equal(t, int32(2), gotProbe.SuccessThreshold, "a value the user set is kept")
		assert.Equal(t, int32(0), gotProbe.InitialDelaySeconds)
		assert.Equal(t, int32(1), gotProbe.TimeoutSeconds)
		gotPostRestore := stored.Spec.Containers[0].Lifecycle.PostRestore
		assert.Equal(t, int32(3), gotPostRestore.TimeoutSeconds, "a value the user set is kept")
		assert.Equal(t, int32(1), gotPostRestore.PeriodSeconds)
	})

	t.Run("podsnapshot-two-entries", func(t *testing.T) {
		snap := newSettingsSnapshot("two-entries", snapshotv1.ContainerSnapshotConfig{Name: "main"})
		snap.Spec.Containers = append(snap.Spec.Containers, snapshotv1.ContainerSnapshotConfig{Name: "main"})
		err := cl.Create(ctx, snap)
		require.True(t, apierrors.IsInvalid(err), "two entries accepted: %v", err)
	})

	t.Run("podsnapshot-immutable", func(t *testing.T) {
		snap := newSettingsSnapshot("immutable", config(fileProbe("/tmp/ready"), nil))
		require.NoError(t, cl.Create(ctx, snap))
		snap.Spec.Containers[0].CheckpointReadinessProbe.File.Path = "/tmp/other"
		err := cl.Update(ctx, snap)
		require.True(t, apierrors.IsInvalid(err), "settings change accepted: %v", err)
	})

	for _, tc := range []struct {
		name   string
		config snapshotv1.ContainerSnapshotConfig
		valid  bool
	}{
		{"target-container", config(fileProbe("/tmp/ready"), filePostRestore("/tmp/released")), true},
		{"other-container", snapshotv1.ContainerSnapshotConfig{Name: "sidecar"}, false},
	} {
		t.Run("snapshotjob-"+tc.name, func(t *testing.T) {
			job := newSettingsJob("job-"+tc.name, tc.config)
			err := cl.Create(ctx, job)
			if !tc.valid {
				require.True(t, apierrors.IsInvalid(err), "invalid settings accepted: %v", err)
				return
			}
			require.NoError(t, err)
			stored := &snapshotv1.SnapshotJob{}
			require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(job), stored))
			assert.Equal(t, int32(1), stored.Spec.PodSnapshotTemplate.Containers[0].CheckpointReadinessProbe.PeriodSeconds)
		})
	}

	for _, tc := range []struct {
		name   string
		config snapshotv1.ContainerSnapshotConfig
		valid  bool
	}{
		{"source-container", config(fileProbe("/tmp/ready"), filePostRestore("/tmp/released")), true},
		{"other-container", snapshotv1.ContainerSnapshotConfig{Name: "sidecar"}, false},
	} {
		t.Run("content-"+tc.name, func(t *testing.T) {
			content := newStorageContent("content-"+tc.name, false, "")
			content.Spec.Containers = []snapshotv1.ContainerSnapshotConfig{tc.config}
			err := cl.Create(ctx, content)
			if !tc.valid {
				require.True(t, apierrors.IsInvalid(err), "invalid settings accepted: %v", err)
				return
			}
			require.NoError(t, err)
			changed := content.DeepCopy()
			changed.Spec.Containers = nil
			err = cl.Update(ctx, changed)
			require.True(t, apierrors.IsInvalid(err), "removing saved settings accepted: %v", err)
		})
	}
}

// TestContainerConfigCostAt256Members checks the schema's cost when the same
// container settings appear once per group member, without depending on group
// kinds. Kubernetes 1.32 must accept this as well as newer API servers.
func TestContainerConfigCostAt256Members(t *testing.T) {
	var source apiextensionsv1.CustomResourceDefinition
	require.NoError(t, yaml.Unmarshal([]byte(crds.PodSnapshotCRD()), &source))
	containers := source.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"].Properties["containers"]
	maxMembers := int64(256)
	schema := &apiextensionsv1.JSONSchemaProps{
		Type: "object",
		Properties: map[string]apiextensionsv1.JSONSchemaProps{
			"members": {
				Type: "array", MaxItems: &maxMembers,
				Items: &apiextensionsv1.JSONSchemaPropsOrArray{Schema: &apiextensionsv1.JSONSchemaProps{
					Type: "object", Properties: map[string]apiextensionsv1.JSONSchemaProps{"containers": containers},
				}},
			},
		},
	}
	costCRD := &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "containerconfigcosts.snapshot.test"},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: "snapshot.test", Scope: apiextensionsv1.NamespaceScoped,
			Names: apiextensionsv1.CustomResourceDefinitionNames{Plural: "containerconfigcosts", Kind: "ContainerConfigCost"},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name: "v1", Served: true, Storage: true,
				Schema: &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: schema},
			}},
		},
	}
	env := &envtest.Environment{CRDs: []*apiextensionsv1.CustomResourceDefinition{costCRD}}
	t.Cleanup(func() { assert.NoError(t, env.Stop()) })
	_, err := env.Start()
	require.NoError(t, err, "container settings repeated for 256 members must fit the CEL cost budget")
}

func config(probe *snapshotv1.CheckpointReadinessProbe, postRestore *snapshotv1.PostRestoreAction) snapshotv1.ContainerSnapshotConfig {
	c := snapshotv1.ContainerSnapshotConfig{Name: "main", CheckpointReadinessProbe: probe}
	if postRestore != nil {
		c.Lifecycle = &snapshotv1.SnapshotLifecycle{PostRestore: postRestore}
	}
	return c
}

func fileProbe(path string) *snapshotv1.CheckpointReadinessProbe {
	return &snapshotv1.CheckpointReadinessProbe{CheckpointReadinessProbeHandler: snapshotv1.CheckpointReadinessProbeHandler{
		File: &snapshotv1.ControlFileAction{Path: path},
	}}
}

func httpProbe(path string, port intstr.IntOrString) *snapshotv1.CheckpointReadinessProbe {
	return &snapshotv1.CheckpointReadinessProbe{CheckpointReadinessProbeHandler: snapshotv1.CheckpointReadinessProbeHandler{
		HTTPGet: &snapshotv1.HTTPGetAction{Path: path, Port: port},
	}}
}

func filePostRestore(path string) *snapshotv1.PostRestoreAction {
	return &snapshotv1.PostRestoreAction{PostRestoreHandler: snapshotv1.PostRestoreHandler{
		File: &snapshotv1.ControlFileAction{Path: path},
	}}
}

func httpPostRestore(path string, port intstr.IntOrString) *snapshotv1.PostRestoreAction {
	return &snapshotv1.PostRestoreAction{PostRestoreHandler: snapshotv1.PostRestoreHandler{
		HTTPPost: &snapshotv1.HTTPPostAction{Path: path, Port: port},
	}}
}

func newSettingsSnapshot(name string, settings snapshotv1.ContainerSnapshotConfig) *snapshotv1.PodSnapshot {
	return &snapshotv1.PodSnapshot{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workload", Name: name},
		Spec: snapshotv1.PodSnapshotSpec{
			Source:     snapshotv1.PodSnapshotSource{PodRef: &snapshotv1.PodReference{Name: "source", Containers: []string{"main"}}},
			Containers: []snapshotv1.ContainerSnapshotConfig{settings},
		},
	}
}

func newSettingsJob(name string, settings snapshotv1.ContainerSnapshotConfig) *snapshotv1.SnapshotJob {
	return &snapshotv1.SnapshotJob{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workload", Name: name},
		Spec: snapshotv1.SnapshotJobSpec{
			PodTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "main", Image: "workload:latest"}},
			}},
			PodSnapshotTemplate: snapshotv1.PodSnapshotTemplate{
				TargetContainers: []string{"main"},
				Containers:       []snapshotv1.ContainerSnapshotConfig{settings},
			},
		},
	}
}
