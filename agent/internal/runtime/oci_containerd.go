// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"errors"
	"fmt"
	"time"

	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	internalapi "k8s.io/cri-api/pkg/apis"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

// k8sNamespace is containerd's conventional namespace for kubelet-managed
// containers.
const k8sNamespace = "k8s.io"

type ContainerdRuntime struct {
	client *containerd.Client
	cri    internalapi.RuntimeService
}

func NewContainerdRuntime(socket string) (*ContainerdRuntime, error) {
	client, err := containerd.New(socket)
	if err != nil {
		return nil, fmt.Errorf("failed to dial containerd at %s: %w", socket, err)
	}
	cri, err := newRemoteRuntimeService(socket)
	if err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("failed to dial containerd CRI at %s: %w", socket, err)
	}
	return &ContainerdRuntime{client: client, cri: cri}, nil
}

func (r *ContainerdRuntime) Close() error {
	return errors.Join(r.cri.Close(context.Background()), r.client.Close())
}

func (r *ContainerdRuntime) ResolveContainerImageID(ctx context.Context, containerID string) (string, error) {
	return resolveContainerImageID(ctx, r.cri, containerID)
}

func (r *ContainerdRuntime) ResolveContainerPodUID(ctx context.Context, containerID string) (string, error) {
	return resolveContainerPodUID(ctx, r.cri, containerID)
}

func (r *ContainerdRuntime) ResolvePodSandboxIPs(ctx context.Context, podUID string) (string, []string, error) {
	return resolvePodSandboxIPs(ctx, r.cri, podUID)
}

func (r *ContainerdRuntime) ResolveContainerSandboxID(ctx context.Context, containerID string) (string, error) {
	return resolveContainerSandboxID(ctx, r.cri, containerID)
}

func (r *ContainerdRuntime) ContainerRunning(ctx context.Context, containerID string) (bool, error) {
	return containerRunning(ctx, r.cri, containerID)
}

func (r *ContainerdRuntime) ContainerState(ctx context.Context, containerID string) (runtimeapi.ContainerState, error) {
	id, err := containerIDForRuntime(containerID, "containerd://")
	if err != nil {
		return runtimeapi.ContainerState_CONTAINER_UNKNOWN, err
	}
	return readContainerState(ctx, r.cri, id)
}

func (r *ContainerdRuntime) TerminateContainer(ctx context.Context, containerID string) error {
	id, err := containerIDForRuntime(containerID, "containerd://")
	if err != nil {
		return fmt.Errorf("invalid containerd container ID %q: %w", containerID, err)
	}
	if err := stopContainerIfPresent(ctx, r.cri, id); err != nil {
		return fmt.Errorf("failed to terminate container %s: %w", containerID, err)
	}
	return nil
}

func (r *ContainerdRuntime) ExecSync(ctx context.Context, containerID string, cmd []string, timeout time.Duration) ([]byte, []byte, error) {
	id, err := containerIDForRuntime(containerID, "containerd://")
	if err != nil {
		return nil, nil, fmt.Errorf("invalid containerd container ID %q: %w", containerID, err)
	}
	return r.cri.ExecSync(ctx, id, cmd, timeout)
}

func (r *ContainerdRuntime) ResolveContainer(ctx context.Context, containerID string) (int, *specs.Spec, error) {
	ctx = namespaces.WithNamespace(ctx, k8sNamespace)

	container, err := r.client.LoadContainer(ctx, containerID)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to load container %s: %w", containerID, containerLookupError(err))
	}

	task, err := container.Task(ctx, nil)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to get task for container %s: %w", containerID, containerLookupError(err))
	}

	spec, err := container.Spec(ctx)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to get spec for container %s: %w", containerID, containerLookupError(err))
	}

	return int(task.Pid()), spec, nil
}

func (r *ContainerdRuntime) ResolveContainerByPod(ctx context.Context, podName, podNamespace, containerName string) (int, *specs.Spec, error) {
	container, err := r.findRunningContainerByPod(ctx, podName, podNamespace, containerName)
	if err != nil {
		return 0, nil, err
	}
	ctx = namespaces.WithNamespace(ctx, k8sNamespace)

	task, err := container.Task(ctx, nil)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to get task for container %s (pod %s/%s): %w", container.ID(), podNamespace, podName, err)
	}
	spec, err := container.Spec(ctx)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to get spec for container %s (pod %s/%s): %w", container.ID(), podNamespace, podName, err)
	}
	return int(task.Pid()), spec, nil
}

func (r *ContainerdRuntime) ResolveContainerIDByPod(ctx context.Context, podName, podNamespace, containerName string) (string, error) {
	container, err := r.findRunningContainerByPod(ctx, podName, podNamespace, containerName)
	if err != nil {
		return "", err
	}
	return container.ID(), nil
}

func (r *ContainerdRuntime) findRunningContainerByPod(ctx context.Context, podName, podNamespace, containerName string) (containerd.Container, error) {
	ctx = namespaces.WithNamespace(ctx, k8sNamespace)

	filter := fmt.Sprintf("labels.\"io.kubernetes.pod.name\"==%s,labels.\"io.kubernetes.pod.namespace\"==%s,labels.\"io.kubernetes.container.name\"==%s",
		podName, podNamespace, containerName)

	containers, err := r.client.Containers(ctx, filter)
	if err != nil {
		return nil, fmt.Errorf("failed to list containers for pod %s/%s: %w", podNamespace, podName, err)
	}
	if len(containers) == 0 {
		return nil, fmt.Errorf("no container found for pod %s/%s container %s", podNamespace, podName, containerName)
	}

	// During container restarts, both the old and new container may be listed;
	// pick the first whose task is running (skipping Created tasks still in
	// runc init and Stopped tasks waiting for removal).
	for _, c := range containers {
		task, err := c.Task(ctx, nil)
		if err != nil {
			continue
		}
		status, err := task.Status(ctx)
		if err == nil && status.Status == containerd.Running {
			return c, nil
		}
	}
	return nil, fmt.Errorf("no running container found for pod %s/%s container %s (%d candidates)", podNamespace, podName, containerName, len(containers))
}
