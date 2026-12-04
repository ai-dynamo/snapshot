// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// kubeletPodUIDLabel is set by kubelet on every container it creates. It
// names the Pod's UID on the node, which in a vCluster differs from the UID
// of the Pod the vCluster's API shows.
const kubeletPodUIDLabel = "io.kubernetes.pod.uid"

const containerPodUIDTimeout = 10 * time.Second

func resolveContainerPodUID(ctx context.Context, svc containerStatusService, containerID string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, containerPodUIDTimeout)
	defer cancel()

	response, err := svc.ContainerStatus(ctx, containerID, false)
	if err != nil {
		return "", fmt.Errorf("failed to get container status for %s: %w", containerID, err)
	}
	uid := response.GetStatus().GetLabels()[kubeletPodUIDLabel]
	if uid == "" {
		return "", fmt.Errorf("container %s has no %s label", containerID, kubeletPodUIDLabel)
	}
	return uid, nil
}

// ResolveContainerPodUIDWithRetry retries a transient runtime error. NotFound
// is returned immediately so the caller can apply its own missing-record rule.
func ResolveContainerPodUIDWithRetry(ctx context.Context, rt Runtime, id string) (string, error) {
	var uid string
	var missing error
	err := RetryContainerOperation(ctx, func(ctx context.Context) error {
		var err error
		uid, err = rt.ResolveContainerPodUID(ctx, id)
		if status.Code(err) == codes.NotFound {
			missing = err
			return nil
		}
		return err
	})
	if err != nil {
		return "", fmt.Errorf("resolve the node Pod UID for container %q: %w", id, err)
	}
	return uid, missing
}
