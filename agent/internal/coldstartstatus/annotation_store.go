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
	"maps"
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

	// mu guards pods. It is never held across an API call.
	mu   sync.Mutex
	pods map[ktypes.UID]*podState
}

// podState is what the store keeps of one Pod. Its mutex serializes the reads
// and writes of that Pod, including the API call of a write, so a slow write
// for one Pod does not block the other Pods of the node.
type podState struct {
	mu sync.Mutex
	// status is the status the store wrote or read last. It is nil until the
	// store reads or writes the Pod.
	status types.ColdStartStatus
	// written is the value the store wrote last.
	written string
	// wasWritten is true once the store has written the Pod.
	wasWritten bool
}

// NewAnnotationStore returns a store that writes through clientset as
// fieldManager.
func NewAnnotationStore(clientset kubernetes.Interface, fieldManager string) *AnnotationStore {
	return &AnnotationStore{
		clientset:    clientset,
		fieldManager: fieldManager,
		pods:         map[ktypes.UID]*podState{},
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
	state := s.stateOf(pod.UID)
	state.mu.Lock()
	defer state.mu.Unlock()
	status, err := state.statusLocked(pod)
	if err != nil {
		return nil, err
	}
	return maps.Clone(status), nil
}

// Record adds an entry for each destination, and writes the annotation when
// that changed it. An entry for the same container keeps its state. An entry
// for another container is replaced: kubelet started the destination again,
// and the new container is the one held now.
func (s *AnnotationStore) Record(ctx context.Context, pod *corev1.Pod, entries types.ColdStartStatus) error {
	return s.update(ctx, pod, func(status types.ColdStartStatus) {
		for destination, entry := range entries {
			if current, found := status[destination]; !found || current.ContainerID != entry.ContainerID {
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
	delete(s.pods, uid)
}

// stateOf returns what the store keeps of the Pod, and makes it when there is
// none.
func (s *AnnotationStore) stateOf(uid ktypes.UID) *podState {
	s.mu.Lock()
	defer s.mu.Unlock()
	state, found := s.pods[uid]
	if !found {
		state = &podState{}
		s.pods[uid] = state
	}
	return state
}

func (s *AnnotationStore) update(ctx context.Context, pod *corev1.Pod, change func(types.ColdStartStatus)) error {
	state := s.stateOf(pod.UID)
	state.mu.Lock()
	defer state.mu.Unlock()
	current, err := state.statusLocked(pod)
	if err != nil {
		return err
	}
	status := maps.Clone(current)
	change(status)
	if len(status) == 0 {
		return nil
	}
	data, err := json.Marshal(status)
	if err != nil {
		return fmt.Errorf("format %s: %w", Annotation, err)
	}
	value := string(data)
	if state.wasWritten && state.written == value {
		state.status = status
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
	state.status = status
	state.written = value
	state.wasWritten = true
	return nil
}

// statusLocked returns the status the store holds for the Pod, from the Pod's
// Annotation if the store holds none. The caller holds state.mu.
func (state *podState) statusLocked(pod *corev1.Pod) (types.ColdStartStatus, error) {
	if state.status != nil {
		return state.status, nil
	}
	status, err := Parse(pod)
	if err != nil {
		return nil, err
	}
	if status == nil {
		status = types.ColdStartStatus{}
	}
	state.status = status
	return status, nil
}
