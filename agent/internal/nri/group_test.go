// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nri

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/containerd/nri/pkg/api"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	ktypes "k8s.io/apimachinery/pkg/types"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

func TestCreateContainerResolvesAnUnclaimedGroupDestination(t *testing.T) {
	restorer := &fakeRestorer{destinations: []string{"engine"}}
	p, root := testPlugin(t, restorer)
	sandbox := restoreSandbox(map[string]string{
		podcontract.RestoreFromGroupAnnotation: "snapshot-a",
	})
	sandbox.Labels = map[string]string{"worker-index": "0"}

	adjust, updates, err := p.CreateContainer(t.Context(), sandbox, &api.Container{Id: "engine-id", Name: "engine"})
	require.NoError(t, err)
	assert.Nil(t, updates)
	require.NotNil(t, adjust)
	assert.Equal(t, []string{podcontract.RestoreProxyPath, "--container-id=engine-id", "--"}, adjust.GetArgs())
	assert.FileExists(t, filepath.Join(root, "pod-uid", "engine", podcontract.RestoreProxyBinaryName))
	require.Equal(t, 1, restorer.calls)
	assert.Equal(t, sandbox.GetLabels(), restorer.pod.Labels)
	assert.Equal(t, sandbox.GetAnnotations(), restorer.pod.Annotations)
	assert.Equal(t, sandbox.GetName(), restorer.pod.Name)
	assert.Equal(t, sandbox.GetNamespace(), restorer.pod.Namespace)
	assert.Equal(t, ktypes.UID(sandbox.GetUid()), restorer.pod.UID)

	adjust, _, err = p.CreateContainer(t.Context(), sandbox, &api.Container{Id: "sidecar-id", Name: "sidecar"})
	require.NoError(t, err)
	assert.Nil(t, adjust)
	assert.NoFileExists(t, filepath.Join(root, "pod-uid", "sidecar", podcontract.RestoreProxyBinaryName))

	require.NoError(t, p.PostStartContainer(t.Context(), sandbox, &api.Container{Id: "engine-id", Name: "engine"}))
	assert.Equal(t, []started{{
		pod: ktypes.NamespacedName{Namespace: "inference", Name: "restore-worker"}, uid: "pod-uid",
		container: "engine", containerID: "engine-id",
	}}, restorer.started)
}

func TestCreateContainerRefusesAnUnresolvedGroupDestination(t *testing.T) {
	restorer := &fakeRestorer{err: errors.New("member content is not bound")}
	p, root := testPlugin(t, restorer)
	sandbox := restoreSandbox(map[string]string{podcontract.RestoreFromGroupAnnotation: "snapshot-a"})

	adjust, _, err := p.CreateContainer(t.Context(), sandbox, &api.Container{Name: "engine"})
	require.ErrorContains(t, err, "member content is not bound")
	assert.Nil(t, adjust)
	_, statErr := os.Stat(filepath.Join(root, "pod-uid"))
	assert.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestCreateContainerRefusesAClaimWithoutItsGroupDeclaration(t *testing.T) {
	restorer := &fakeRestorer{destinations: []string{"engine"}}
	p, root := testPlugin(t, restorer)
	sandbox := restoreSandbox(map[string]string{
		podcontract.RestoreFromAnnotation:     "standalone",
		podcontract.RestoreGroupUIDAnnotation: "attempt",
	})

	adjust, _, err := p.CreateContainer(t.Context(), sandbox, &api.Container{Name: "engine"})
	require.ErrorContains(t, err, podcontract.RestoreFromGroupAnnotation)
	assert.Nil(t, adjust)
	assert.Zero(t, restorer.calls)
	assert.NoFileExists(t, filepath.Join(root, "pod-uid", "engine", podcontract.RestoreProxyBinaryName))
}

func TestCreateContainerKeepsTheStandalonePathWithoutAGroupDeclaration(t *testing.T) {
	restorer := &fakeRestorer{destinations: []string{"main"}}
	p, _ := testPlugin(t, restorer)
	annotations := map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"}

	adjust, _, err := p.CreateContainer(context.Background(), restoreSandbox(annotations), &api.Container{Name: "main"})
	require.NoError(t, err)
	require.NotNil(t, adjust)
	assert.Equal(t, 1, restorer.calls, "a standalone Pod resolves its destinations as before")
}

func TestCreateContainerSkipsGroupTargetsOfAnotherHostNamespace(t *testing.T) {
	restorer := &fakeRestorer{}
	p, _ := testPlugin(t, restorer)
	p.hostNamespace = "tenant"

	adjust, _, err := p.CreateContainer(context.Background(), restoreSandbox(map[string]string{podcontract.RestoreFromGroupAnnotation: "snapshot-a"}), &api.Container{Name: "engine"})
	require.NoError(t, err, "a Pod of another install is not this plugin's to refuse")
	assert.Nil(t, adjust)
	assert.Zero(t, restorer.calls)
}
