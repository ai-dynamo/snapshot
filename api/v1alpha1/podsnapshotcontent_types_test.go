// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestContentAdmitsPodSnapshot(t *testing.T) {
	snap := &PodSnapshot{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "snap", UID: "uid-1"}}
	owner := &PodSnapshotReference{Namespace: "team-a", Name: "snap", UID: "uid-1"}
	entry := BoundPodSnapshot{Namespace: "team-a", Name: "snap", UID: "uid-1"}
	other := BoundPodSnapshot{Namespace: "team-b", Name: "consumer", UID: "uid-2"}

	for _, tc := range []struct {
		name  string
		ref   *PodSnapshotReference
		bound []BoundPodSnapshot
		snap  *PodSnapshot
		want  bool
	}{
		{name: "listed", ref: owner, bound: []BoundPodSnapshot{other, entry}, snap: snap, want: true},
		{name: "listed on content with no snapshotRef", bound: []BoundPodSnapshot{entry}, snap: snap, want: true},
		{name: "empty list, the checkpoint owner", ref: owner, snap: snap, want: true},
		{name: "empty list, another PodSnapshot", ref: &PodSnapshotReference{Namespace: "team-a", Name: "snap", UID: "uid-9"}, snap: snap},
		{name: "empty list, no snapshotRef", snap: snap},
		// The list decides once it has an entry, also against the checkpoint owner.
		{name: "list names only another PodSnapshot", ref: owner, bound: []BoundPodSnapshot{other}, snap: snap},
		{name: "same name, replaced UID", bound: []BoundPodSnapshot{{Namespace: "team-a", Name: "snap", UID: "uid-0"}}, snap: snap},
		{name: "same UID, other namespace", bound: []BoundPodSnapshot{{Namespace: "team-b", Name: "snap", UID: "uid-1"}}, snap: snap},
		{name: "same UID, other name", bound: []BoundPodSnapshot{{Namespace: "team-a", Name: "snap-2", UID: "uid-1"}}, snap: snap},
		{
			name:  "a PodSnapshot with no UID is never admitted",
			ref:   &PodSnapshotReference{Namespace: "team-a", Name: "snap"},
			bound: []BoundPodSnapshot{{Namespace: "team-a", Name: "snap"}},
			snap:  &PodSnapshot{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "snap"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := &PodSnapshotContent{
				Spec:   PodSnapshotContentSpec{PodSnapshotRef: tc.ref},
				Status: PodSnapshotContentStatus{BoundPodSnapshots: tc.bound},
			}
			if got := content.AdmitsPodSnapshot(tc.snap); got != tc.want {
				t.Errorf("AdmitsPodSnapshot() = %v, want %v", got, tc.want)
			}
		})
	}
}
