// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"net/http"
	"testing"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

type nodeCacheSetupManager struct {
	ctrl.Manager
	additions int
	err       error
}

func (m *nodeCacheSetupManager) Add(r manager.Runnable) error {
	m.additions++
	if m.err != nil {
		return m.err
	}
	return m.Manager.Add(r)
}

func TestNodeCacheFlagsAndRegistration(t *testing.T) {
	for _, tc := range []struct {
		name, value string
		invalid     bool
	}{{"off", "", false}, {"on", "2", false}, {"zero", "0", true}, {"negative", "-1", true}, {"text", "x", true}} {
		t.Run(tc.name, func(t *testing.T) {
			flags := flag.NewFlagSet("test", flag.ContinueOnError)
			cfg := bindNodeCacheFlags(flags)
			var args []string
			if tc.value != "" {
				args = []string{"--node-cache-max-store-fills=" + tc.value}
			}
			err := flags.Parse(args)
			if tc.invalid {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			if tc.value == "" {
				mgr := &nodeCacheSetupManager{}
				require.NoError(t, setupNodeCacheController(mgr, cfg))
				assert.Zero(t, mgr.additions)
				return
			}
			for _, fail := range []bool{false, true} {
				scheme := runtime.NewScheme()
				require.NoError(t, corev1.AddToScheme(scheme))
				require.NoError(t, snapshotv1alpha1.AddToScheme(scheme))
				mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{corev1.SchemeGroupVersion, snapshotv1alpha1.GroupVersion})
				mapper.Add(corev1.SchemeGroupVersion.WithKind("Node"), meta.RESTScopeRoot)
				for _, kind := range []string{"SnapshotCachePolicy", "SnapshotNodeCache", "PodSnapshot", "PodSnapshotContent"} {
					mapper.Add(snapshotv1alpha1.GroupVersion.WithKind(kind), meta.RESTScopeRoot)
				}
				// controller-runtime validates names across managers in this process.
				skipNameValidation := true
				real, err := ctrl.NewManager(&rest.Config{Host: "http://127.0.0.1:1"}, ctrl.Options{Controller: config.Controller{SkipNameValidation: &skipNameValidation}, Scheme: scheme, HealthProbeBindAddress: "0", Metrics: metricsserver.Options{BindAddress: "0"}, MapperProvider: func(*rest.Config, *http.Client) (meta.RESTMapper, error) { return mapper, nil }})
				require.NoError(t, err)
				mgr := &nodeCacheSetupManager{Manager: real}
				failure := errors.New("manager registration failed")
				if fail {
					mgr.err = failure
				}
				err = setupNodeCacheController(mgr, cfg)
				if fail {
					require.ErrorIs(t, err, failure)
				} else {
					require.NoError(t, err)
				}
				assert.Equal(t, 1, mgr.additions)
			}
		})
	}
}

func TestOperatorCacheOptionsTrimNodes(t *testing.T) {
	for obj, options := range operatorCacheOptions().ByObject {
		if _, ok := obj.(*corev1.Node); !ok {
			continue
		}
		require.NotNil(t, options.Transform)
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{"pool": "a"}, Annotations: map[string]string{"large": "value"}, ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "test"}}},
			Spec:       corev1.NodeSpec{ProviderID: "provider://n1"},
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}, {Type: corev1.NodeDiskPressure, Status: corev1.ConditionFalse}},
				Images:     []corev1.ContainerImage{{Names: []string{"image"}}},
			},
		}
		trimmed, err := options.Transform(node)
		require.NoError(t, err)
		assert.Equal(t, &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{"pool": "a"}},
			Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
		}, trimmed)
		return
	}
	t.Fatal("Node cache transform is not registered")
}
