// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package coldstartstatus keeps, on the restore Pod, which destination
// containers the agent held for a cold start. A restarted agent reads it back
// to finish what the restart cut off. The text of the Restored condition is for
// people, so nothing reads it back.
package coldstartstatus

import (
	"context"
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

// Annotation is written by the node agent on a restore Pod before it publishes
// that a destination container cold starts. Its value is a JSON
// types.ColdStartStatus. Only the agent reads it.
const Annotation = "nvidia.com/restore-cold-start-status"

// AnnotationStore keeps the cold start status of the Pods on the node in their
// Annotation, with server-side applies under its own field manager. It must not
// share the field manager of another annotation: an apply that leaves out an
// annotation its manager applied before removes that annotation.
type AnnotationStore struct {
	clientset    kubernetes.Interface
	fieldManager string

	mu sync.Mutex
	// statuses holds, per Pod UID, the status the store wrote or read last.
	statuses map[ktypes.UID]types.ColdStartStatus
	// written holds, per Pod UID, the value the store wrote last.
	written map[ktypes.UID]string
}

// NewAnnotationStore returns a store that writes through clientset as
// fieldManager.
func NewAnnotationStore(clientset kubernetes.Interface, fieldManager string) *AnnotationStore {
	return &AnnotationStore{
		clientset:    clientset,
		fieldManager: fieldManager,
		statuses:     map[ktypes.UID]types.ColdStartStatus{},
		written:      map[ktypes.UID]string{},
	}
}

// Parse returns the entries of the Pod's Annotation that were written for this
// Pod. An entry written for another Pod, such as one copied with the Pod's
// annotations, is skipped. A value that cannot be parsed, or an entry with no
// container ID, is an error.
func Parse(pod *corev1.Pod) (types.ColdStartStatus, error) {
	value, found := pod.Annotations[Annotation]
	if !found {
		return nil, nil
	}
	var status types.ColdStartStatus
	if err := json.Unmarshal([]byte(value), &status); err != nil {
		return nil, fmt.Errorf("parse %s: %w", Annotation, err)
	}
	own := types.ColdStartStatus{}
	for destination, entry := range status {
		if entry.PodUID != pod.UID {
			continue
		}
		if entry.ContainerID == "" {
			return nil, fmt.Errorf("%s entry for container %q has no container ID", Annotation, destination)
		}
		own[destination] = entry
	}
	return own, nil
}

// Load returns the entries the Pod has. The store keeps them, so a later Record
// or Mark adds to them.
func (s *AnnotationStore) Load(pod *corev1.Pod) (types.ColdStartStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	status, err := s.statusLocked(pod)
	if err != nil {
		return nil, err
	}
	return clone(status), nil
}

// Record adds an entry for each destination that has none, and writes the
// annotation when that changed it. An entry that exists keeps its state.
func (s *AnnotationStore) Record(ctx context.Context, pod *corev1.Pod, entries types.ColdStartStatus) error {
	return s.update(ctx, pod, func(status types.ColdStartStatus) {
		for destination, entry := range entries {
			if _, found := status[destination]; !found {
				status[destination] = entry
			}
		}
	})
}

// Mark sets the state of the destinations that have an entry.
func (s *AnnotationStore) Mark(ctx context.Context, pod *corev1.Pod, state types.ColdStartState, destinations ...string) error {
	return s.update(ctx, pod, func(status types.ColdStartStatus) {
		for _, destination := range destinations {
			if entry, found := status[destination]; found {
				entry.State = state
				status[destination] = entry
			}
		}
	})
}

// Forget drops what the store keeps of a Pod the agent is done with.
func (s *AnnotationStore) Forget(uid ktypes.UID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.statuses, uid)
	delete(s.written, uid)
}

func (s *AnnotationStore) update(ctx context.Context, pod *corev1.Pod, change func(types.ColdStartStatus)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, err := s.statusLocked(pod)
	if err != nil {
		return err
	}
	status := clone(current)
	change(status)
	if len(status) == 0 {
		return nil
	}
	data, err := json.Marshal(status)
	if err != nil {
		return fmt.Errorf("format %s: %w", Annotation, err)
	}
	value := string(data)
	if written, wasWritten := s.written[pod.UID]; wasWritten && written == value {
		s.statuses[pod.UID] = status
		return nil
	}
	configuration := corev1apply.Pod(pod.Name, pod.Namespace).
		WithUID(pod.UID).
		WithAnnotations(map[string]string{Annotation: value})
	_, err = s.clientset.CoreV1().Pods(pod.Namespace).Apply(ctx, configuration, metav1.ApplyOptions{
		FieldManager: s.fieldManager,
		Force:        true,
	})
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	s.statuses[pod.UID] = status
	s.written[pod.UID] = value
	return nil
}

// statusLocked returns the status the store holds for the Pod, from the Pod's
// Annotation if the store holds none. The caller holds mu.
func (s *AnnotationStore) statusLocked(pod *corev1.Pod) (types.ColdStartStatus, error) {
	if status, found := s.statuses[pod.UID]; found {
		return status, nil
	}
	status, err := Parse(pod)
	if err != nil {
		return nil, err
	}
	if status == nil {
		status = types.ColdStartStatus{}
	}
	s.statuses[pod.UID] = status
	return status, nil
}

func clone(status types.ColdStartStatus) types.ColdStartStatus {
	copied := make(types.ColdStartStatus, len(status))
	for destination, entry := range status {
		copied[destination] = entry
	}
	return copied
}
