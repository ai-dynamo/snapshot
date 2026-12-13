// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package lifecyclehooks

import (
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

func TestCheckWritePath(t *testing.T) {
	pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{
		Name: "main",
		VolumeMounts: []corev1.VolumeMount{
			{Name: podcontract.SnapshotControlVolumeName, MountPath: podcontract.SnapshotControlMountPath, SubPath: "main"},
			{Name: "data", MountPath: "/data"},
		},
	}}}}
	for _, tc := range []struct {
		name string
		path string
		ok   bool
	}{
		{"container filesystem", "/tmp/released", true},
		{"any volume", "/data/released", true},
		{"own file in the control volume", podcontract.SnapshotControlMountPath + "/released", true},
		{"Snapshot's file in the control volume", podcontract.SnapshotControlMountPath + "/" + podcontract.RestoreCompleteFile, false},
		{"the cold-start request in the control volume", podcontract.SnapshotControlMountPath + "/" + podcontract.ColdStartFile, false},
		{"Snapshot's file in the sentinel directory", podcontract.RestoreSentinelDirPath + "/" + podcontract.RestoreCompleteFile, false},
		{"the cold-start request in the sentinel directory", podcontract.RestoreSentinelDirPath + "/" + podcontract.ColdStartFile, false},
		{"own file in the sentinel directory", podcontract.RestoreSentinelDirPath + "/released", true},
		{"Snapshot's file name elsewhere", "/data/" + podcontract.RestoreCompleteFile, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := CheckWritePath(pod, "main", tc.path); (err == nil) != tc.ok {
				t.Fatalf("CheckWritePath(%s) = %v, want ok=%v", tc.path, err, tc.ok)
			}
		})
	}
	if err := CheckWritePath(pod, "other", "/tmp/released"); err == nil {
		t.Fatal("CheckWritePath accepted a container that is not in the Pod")
	}
}

func TestVolumeMountPath(t *testing.T) {
	pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{
		Name: "main",
		VolumeMounts: []corev1.VolumeMount{
			{Name: "data", MountPath: "/data/"},
			{Name: "released", MountPath: "/run/released", SubPath: "released"},
		},
	}}}}
	for _, tc := range []struct {
		name, container, path, want string
	}{
		{name: "container filesystem", container: "main", path: "/tmp/released"},
		{name: "under a mount path", container: "main", path: "/data/app/released", want: "/data"},
		{name: "a mount path", container: "main", path: "/run/released", want: "/run/released"},
		{name: "a name that only starts like a mount path", container: "main", path: "/database/released"},
		{name: "an unclean path", container: "main", path: "/tmp/../data/released", want: "/data"},
		{name: "a container that is not in the Pod", container: "other", path: "/data/released"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, found := VolumeMountPath(pod, tc.container, tc.path)
			if got != tc.want || found != (tc.want != "") {
				t.Fatalf("VolumeMountPath(%s) = %q, %v, want %q", tc.path, got, found, tc.want)
			}
		})
	}
	root := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{
		Name: "main", VolumeMounts: []corev1.VolumeMount{{Name: "root", MountPath: "/"}},
	}}}}
	if got, found := VolumeMountPath(root, "main", "/tmp/released"); got != "/" || !found {
		t.Fatalf("VolumeMountPath under a volume at / = %q, %v", got, found)
	}
}
