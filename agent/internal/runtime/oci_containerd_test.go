// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"testing"

	tasksapi "github.com/containerd/containerd/api/services/tasks/v1"
	tasktypes "github.com/containerd/containerd/api/types/task"
	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/containers"
	"github.com/containerd/errdefs"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func TestContainerdResolveContainerIDByPodRequiresRunningTask(t *testing.T) {
	t.Run("skips Created and Stopped tasks and picks Running task", func(t *testing.T) {
		rt := newFakeContainerdRuntime(t,
			[]containers.Container{
				{ID: "ctr-stopped"},
				{ID: "ctr-created"},
				{ID: "ctr-running"},
			},
			map[string]*tasktypes.Process{
				"ctr-stopped": {ContainerID: "ctr-stopped", ID: "ctr-stopped", Pid: 100, Status: tasktypes.Status_STOPPED},
				"ctr-created": {ContainerID: "ctr-created", ID: "ctr-created", Pid: 101, Status: tasktypes.Status_CREATED},
				"ctr-running": {ContainerID: "ctr-running", ID: "ctr-running", Pid: 102, Status: tasktypes.Status_RUNNING},
			},
		)

		id, err := rt.ResolveContainerIDByPod(t.Context(), "restore-pod", "default", "main")
		require.NoError(t, err)
		require.Equal(t, "ctr-running", id)
	})

	t.Run("errors when the only task is Created (runc init)", func(t *testing.T) {
		rt := newFakeContainerdRuntime(t,
			[]containers.Container{{ID: "ctr-created"}},
			map[string]*tasktypes.Process{
				"ctr-created": {ContainerID: "ctr-created", ID: "ctr-created", Pid: 101, Status: tasktypes.Status_CREATED},
			},
		)

		_, err := rt.ResolveContainerIDByPod(t.Context(), "restore-pod", "default", "main")
		require.Error(t, err)
		require.Contains(t, err.Error(), "no running container found")
	})

	t.Run("errors when no container has a task yet", func(t *testing.T) {
		rt := newFakeContainerdRuntime(t,
			[]containers.Container{{ID: "ctr-no-task"}},
			nil,
		)

		_, err := rt.ResolveContainerIDByPod(t.Context(), "restore-pod", "default", "main")
		require.Error(t, err)
		require.Contains(t, err.Error(), "no running container found")
	})
}

func newFakeContainerdRuntime(t *testing.T, listed []containers.Container, tasks map[string]*tasktypes.Process) *ContainerdRuntime {
	t.Helper()
	client, err := containerd.New("", containerd.WithServices(
		containerd.WithContainerStore(&listedContainerStore{containers: listed}),
		containerd.WithTaskClient(&fakeTasksClient{tasks: tasks}),
	))
	require.NoError(t, err)
	return &ContainerdRuntime{client: client}
}

type listedContainerStore struct {
	containers.Store
	containers []containers.Container
}

func (s *listedContainerStore) List(_ context.Context, _ ...string) ([]containers.Container, error) {
	return s.containers, nil
}

type fakeTasksClient struct {
	tasksapi.TasksClient
	tasks map[string]*tasktypes.Process
}

func (c *fakeTasksClient) Get(_ context.Context, in *tasksapi.GetRequest, _ ...grpc.CallOption) (*tasksapi.GetResponse, error) {
	proc, ok := c.tasks[in.GetContainerID()]
	if !ok {
		return nil, errdefs.ErrNotFound
	}
	return &tasksapi.GetResponse{Process: proc}, nil
}
