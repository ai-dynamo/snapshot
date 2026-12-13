// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package lifecyclehooks runs the file and HTTP actions a container's settings
// ask for at points in its checkpoint and restore lifecycle: the checkpoint
// readiness probe and the post-restore action. It performs the actions and
// single probe checks; when to run them, how often, and how to count the
// results is the caller's.
package lifecyclehooks

import (
	"fmt"
	"path"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// CheckWritePath refuses a file action that would create one of the files
// Snapshot itself writes in the container's snapshot-control volume or in its
// restore sentinel directory. Any other path is the application's to choose: the
// action runs as the container's user, so it can only write where that user
// could.
//
// Reads need no check, so a probe may watch ready-for-snapshot.
func CheckWritePath(pod *corev1.Pod, container, filePath string) error {
	c := findContainer(pod, container)
	if c == nil {
		return fmt.Errorf("container %q is not in Pod %s/%s", container, pod.Namespace, pod.Name)
	}
	if !podcontract.IsReservedControlFile(path.Base(filePath)) {
		return nil
	}
	if path.Dir(filePath) == podcontract.RestoreSentinelDirPath {
		return fmt.Errorf("path %s is a file Snapshot writes itself; use another name", filePath)
	}
	for _, m := range c.VolumeMounts {
		if m.Name == podcontract.SnapshotControlVolumeName && path.Dir(filePath) == path.Clean(m.MountPath) {
			return fmt.Errorf("path %s is a file Snapshot writes itself; use another name", filePath)
		}
	}
	return nil
}

// VolumeMountPath returns the mount path of the container's volume that holds
// filePath: the path is the mount path or lies under it. A link from the root
// filesystem into a volume is not followed.
func VolumeMountPath(pod *corev1.Pod, container, filePath string) (string, bool) {
	c := findContainer(pod, container)
	if c == nil {
		return "", false
	}
	filePath = path.Clean(filePath)
	for _, m := range c.VolumeMounts {
		mountPath := path.Clean(m.MountPath)
		if filePath == mountPath || strings.HasPrefix(filePath, strings.TrimSuffix(mountPath, "/")+"/") {
			return mountPath, true
		}
	}
	return "", false
}

func findContainer(pod *corev1.Pod, name string) *corev1.Container {
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == name {
			return &pod.Spec.Containers[i]
		}
	}
	return nil
}
