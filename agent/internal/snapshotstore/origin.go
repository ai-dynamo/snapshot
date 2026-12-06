// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package snapshotstore

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// originVersion is the version of the `.origin` record. The operator reads the
// same version.
const originVersion = 1

// clusterIDNamespace is the namespace whose UID is the cluster ID. The UID is
// fixed for the life of the cluster.
const clusterIDNamespace = "kube-system"

// originRecord is the content of `.origin`. It names the cluster that created
// the directory of a content, and the PodSnapshot that asked for it. The
// operator writes the same record at binding.
type originRecord struct {
	Version   int       `json:"version"`
	ClusterID string    `json:"clusterID"`
	Time      time.Time `json:"time"`
	Namespace string    `json:"namespace"`
	Name      string    `json:"name"`
}

// BuildOrigin returns the `.origin` record of the directory of a content: the
// cluster ID, the creation time of the content, and the PodSnapshot that it
// serves.
func BuildOrigin(clusterID string, createdAt time.Time, snapshotNamespace, snapshotName string) ([]byte, error) {
	return json.Marshal(originRecord{
		Version:   originVersion,
		ClusterID: clusterID,
		Time:      createdAt.UTC(),
		Namespace: snapshotNamespace,
		Name:      snapshotName,
	})
}

// ClusterIDReader reads the cluster ID. It asks the API server once and keeps
// the answer, because the ID never changes.
type ClusterIDReader struct {
	Clientset kubernetes.Interface

	mu sync.Mutex
	id string
}

// Get returns the cluster ID. A read that fails makes the store unavailable,
// because a directory without the record could be taken for a leftover of
// another release.
func (r *ClusterIDReader) Get(ctx context.Context) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.id != "" {
		return r.id, nil
	}
	if r.Clientset == nil {
		return "", unavailable("the agent cannot read the cluster ID")
	}
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	namespace, err := r.Clientset.CoreV1().Namespaces().Get(ctx, clusterIDNamespace, metav1.GetOptions{})
	if err != nil {
		return "", unavailable("the cluster ID cannot be read from the %s namespace: %v", clusterIDNamespace, err)
	}
	if namespace.UID == "" {
		return "", unavailable("the %s namespace has no UID", clusterIDNamespace)
	}
	r.id = string(namespace.UID)
	return r.id, nil
}
