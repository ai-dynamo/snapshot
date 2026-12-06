// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package snapshotstore

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

func TestBuildOriginWritesTheRecordThatTheOperatorReads(t *testing.T) {
	created := time.Date(2026, 12, 6, 10, 30, 0, 0, time.FixedZone("x", 3600))

	data, err := BuildOrigin("cluster-1", created, "team-a", "snapshot-1")

	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(data, &fields))
	assert.Equal(t, map[string]any{
		"version":   float64(1),
		"clusterID": "cluster-1",
		"time":      "2026-12-06T09:30:00Z",
		"namespace": "team-a",
		"name":      "snapshot-1",
	}, fields, "the operator reads these keys; do not rename them")
}

func clusterIDClientset(objects ...runtime.Object) *fake.Clientset {
	return fake.NewSimpleClientset(objects...)
}

func kubeSystem(uid string) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system", UID: types.UID(uid)}}
}

func TestClusterIDReaderReturnsTheUIDOfKubeSystemAndAsksOnce(t *testing.T) {
	clientset := clusterIDClientset(kubeSystem("uid-1"))
	reader := &ClusterIDReader{Clientset: clientset}

	first, err := reader.Get(context.Background())
	require.NoError(t, err)
	second, err := reader.Get(context.Background())
	require.NoError(t, err)

	assert.Equal(t, "uid-1", first)
	assert.Equal(t, "uid-1", second)
	assert.Len(t, clientset.Actions(), 1, "the ID never changes, so one read is enough")
}

func TestClusterIDReaderMakesTheStoreUnavailableWhenTheReadFails(t *testing.T) {
	clientset := clusterIDClientset()
	clientset.PrependReactor("get", "namespaces", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("forbidden")
	})

	_, err := (&ClusterIDReader{Clientset: clientset}).Get(context.Background())

	var unavailable *UnavailableError
	require.ErrorAs(t, err, &unavailable)
	assert.Contains(t, unavailable.Message, "kube-system")
}

func TestClusterIDReaderRefusesANamespaceWithNoUID(t *testing.T) {
	_, err := (&ClusterIDReader{Clientset: clusterIDClientset(kubeSystem(""))}).Get(context.Background())

	var unavailable *UnavailableError
	require.ErrorAs(t, err, &unavailable)
}

func TestClusterIDReaderWithoutAClientsetIsUnavailable(t *testing.T) {
	_, err := (&ClusterIDReader{}).Get(context.Background())

	var unavailable *UnavailableError
	require.ErrorAs(t, err, &unavailable)
}

func TestClusterIDReaderWaitingForAnotherReadGivesUpWhenItsContextEnds(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	clientset := clusterIDClientset(kubeSystem("uid-1"))
	clientset.PrependReactor("get", "namespaces", func(clienttesting.Action) (bool, runtime.Object, error) {
		close(started)
		<-release
		return false, nil, nil
	})
	reader := &ClusterIDReader{Clientset: clientset}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = reader.Get(context.Background())
	}()
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := reader.Get(ctx)

	var unavailable *UnavailableError
	require.ErrorAs(t, err, &unavailable, "the waiting caller returns when its own context ends")
	close(release)
	<-done
}
