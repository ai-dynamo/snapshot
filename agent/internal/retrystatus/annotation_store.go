// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package retrystatus keeps the restore retry status of a Pod's destination
// containers on the Pod, where a restarted agent reads it back.
package retrystatus

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sync"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
	corev1apply "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

// Annotation is written by the node agent on a restore Pod when a destination
// container's restore attempt starts and when it fails, once the restore has a
// nonzero retry limit. Its value is a JSON types.RestoreRetryStatus. A
// restarted agent reads it back to continue the restore's attempts.
const Annotation = "nvidia.com/restore-retry-status"

// PodRef names the Pod a retry status belongs to. The UID keeps a write from
// landing on a new Pod of the same name.
type PodRef struct {
	Namespace string
	Name      string
	UID       ktypes.UID
}

// AnnotationStore keeps the retry status of the Pods on the node in their
// Annotation, with server-side applies under one field manager.
type AnnotationStore struct {
	clientset    kubernetes.Interface
	fieldManager string
	// written holds, per Pod UID, the digest of the value the store last
	// wrote or found on the Pod.
	written sync.Map
}

// NewAnnotationStore returns a store that writes through clientset as
// fieldManager.
func NewAnnotationStore(clientset kubernetes.Interface, fieldManager string) *AnnotationStore {
	return &AnnotationStore{clientset: clientset, fieldManager: fieldManager}
}

// Load returns the entries of the Pod's Annotation written for this Pod. An
// entry written for another Pod, such as one copied with the Pod's
// annotations, is skipped. A value that cannot be parsed, or an entry with no
// container ID, is an error: no attempts can be counted from it.
func (s *AnnotationStore) Load(pod *corev1.Pod) (types.RestoreRetryStatus, error) {
	value, found := pod.Annotations[Annotation]
	if !found {
		return nil, nil
	}
	status, err := parse(value)
	if err != nil {
		return nil, err
	}
	// Counted as written, so a save that leaves no entries still removes it.
	s.written.Store(pod.UID, digest(value))
	own := types.RestoreRetryStatus{}
	for container, entry := range status {
		if entry.PodUID != pod.UID {
			continue
		}
		if entry.ContainerID == "" {
			return nil, fmt.Errorf("%s entry for container %q has no container ID", Annotation, container)
		}
		own[container] = entry
	}
	return own, nil
}

// Save writes status as the Pod's Annotation, and removes the annotation when
// status is empty. It skips a value the Pod already has from this store, and
// a Pod that is gone.
func (s *AnnotationStore) Save(ctx context.Context, pod PodRef, status types.RestoreRetryStatus) error {
	value := ""
	if len(status) > 0 {
		var err error
		if value, err = format(status); err != nil {
			return err
		}
	}
	sum := digest(value)
	written, wasWritten := s.written.Load(pod.UID)
	if (wasWritten && written.([sha256.Size]byte) == sum) || (!wasWritten && value == "") {
		return nil
	}
	configuration := corev1apply.Pod(pod.Name, pod.Namespace).WithUID(pod.UID)
	if value != "" {
		configuration.WithAnnotations(map[string]string{Annotation: value})
	}
	_, err := s.clientset.CoreV1().Pods(pod.Namespace).Apply(ctx, configuration, metav1.ApplyOptions{
		FieldManager: s.fieldManager,
		Force:        true,
	})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	s.written.Store(pod.UID, sum)
	return nil
}

// Forget drops what the store keeps of a Pod the agent is done with.
func (s *AnnotationStore) Forget(uid ktypes.UID) {
	s.written.Delete(uid)
}

// digest is what written keeps of a value: enough to tell whether a write
// would change it, without a second copy of every entry.
func digest(value string) [sha256.Size]byte {
	return sha256.Sum256([]byte(value))
}

// parse returns the retry status in an Annotation value, and checks each
// entry.
func parse(value string) (types.RestoreRetryStatus, error) {
	var status types.RestoreRetryStatus
	if err := json.Unmarshal([]byte(value), &status); err != nil {
		return nil, fmt.Errorf("parse %s: %w", Annotation, err)
	}
	for container, entry := range status {
		if entry.Attempt < 1 || entry.RetryLimit < 0 {
			return nil, fmt.Errorf(
				"%s entry for container %q has attempt %d and retry limit %d",
				Annotation, container, entry.Attempt, entry.RetryLimit,
			)
		}
	}
	return status, nil
}

// format renders the value of Annotation. Equal statuses render to equal
// strings.
func format(status types.RestoreRetryStatus) (string, error) {
	data, err := json.Marshal(status)
	if err != nil {
		return "", fmt.Errorf("format %s: %w", Annotation, err)
	}
	return string(data), nil
}
