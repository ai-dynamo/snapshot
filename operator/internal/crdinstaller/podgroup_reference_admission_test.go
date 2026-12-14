//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package crdinstaller_test

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPodGroupReferenceNamesAdmission(t *testing.T) {
	cl := startPodGroupEnv(t)
	for _, field := range []string{"snapshot", "target"} {
		for _, tc := range []struct {
			name  string
			value string
			valid bool
		}{
			{"slash", "bad/name", false},
			{"percent", "bad%name", false},
			{"dot", ".", false},
			{"double-dot", "..", false},
			{"uppercase", "Bad", false},
			{"dotted", "group.example", true},
		} {
			t.Run(field+"-"+tc.name, func(t *testing.T) {
				restore := newPodGroupRestore("reference-" + field + "-" + tc.name)
				if field == "snapshot" {
					restore.Spec.SnapshotRef.Name = tc.value
					refusal := ""
					if !tc.valid {
						refusal = "spec.snapshotRef.name"
					}
					requireAdmission(t, cl.Create(t.Context(), restore), refusal)
					return
				}
				require.NoError(t, cl.Create(t.Context(), restore))
				formRestore(restore, 1)
				restore.Status.Members[0].Pod.Name = tc.value
				refusal := ""
				if !tc.valid {
					refusal = "status.members[0].pod.name"
				}
				requireAdmission(t, cl.Status().Update(t.Context(), restore), refusal)
			})
		}
	}
}
