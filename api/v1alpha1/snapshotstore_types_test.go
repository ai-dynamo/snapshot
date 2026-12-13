// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import "testing"

func TestAllowedNamespacesAdmits(t *testing.T) {
	for _, tc := range []struct {
		name    string
		allowed *AllowedNamespaces
		want    bool
	}{
		{"absent", nil, true},
		{"all", &AllowedNamespaces{From: NamespacesFromAll}, true},
		{"listed", &AllowedNamespaces{From: NamespacesFromList, Names: []string{"team-b", "team-a"}}, true},
		{"not listed", &AllowedNamespaces{From: NamespacesFromList, Names: []string{"team-b"}}, false},
		{"empty list", &AllowedNamespaces{From: NamespacesFromList}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.allowed.Admits("team-a"); got != tc.want {
				t.Fatalf("Admits() = %v, want %v", got, tc.want)
			}
		})
	}
}
