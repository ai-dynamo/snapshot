// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/go-logr/logr/testr"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
)

// Only an AppArmor profile or "none" needs securityfs, and only where it is
// missing.
func TestMountSecurityFSForCRIUMountsOnlyWhenNeeded(t *testing.T) {
	visible := t.TempDir()
	if err := os.Mkdir(filepath.Join(visible, "apparmor"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		path, profile string
	}{
		"no profile":               {path: t.TempDir(), profile: ""},
		"SELinux":                  {path: t.TempDir(), profile: "selinux:system_u:system_r:container_t:s0"},
		"none, AppArmor visible":   {path: visible, profile: criu.LSMProfileNone},
		"AppArmor already visible": {path: visible, profile: "apparmor:cri-containerd.apparmor.d"},
	} {
		t.Run(name, func(t *testing.T) {
			unmount, err := mountSecurityFSForCRIU(tc.path, tc.profile, testr.New(t))
			if err != nil {
				t.Fatalf("mountSecurityFSForCRIU: %v", err)
			}
			if err := unmount(); err != nil {
				t.Fatalf("unmount: %v", err)
			}
		})
	}
}

// Only an SELinux profile needs SELinux made visible to CRIU.
func TestExposeSELinuxForCRIUSkipsOtherProfiles(t *testing.T) {
	for _, profile := range []string{"", criu.LSMProfileNone, "apparmor:cri-containerd.apparmor.d"} {
		hide, err := exposeSELinuxForCRIU(profile, testr.New(t))
		if err != nil {
			t.Fatalf("exposeSELinuxForCRIU(%q): %v", profile, err)
		}
		if err := hide(); err != nil {
			t.Fatalf("hide(%q): %v", profile, err)
		}
	}
}

func TestIsSELinuxLabel(t *testing.T) {
	for label, want := range map[string]bool{
		"system_u:system_r:container_t:s0:c2,c28": true,
		"system_u:system_r:spc_t:s0":              true,
		"unconfined":                              false,
		"cri-containerd.apparmor.d (enforce)":     false,
		"kernel":                                  false,
		"":                                        false,
	} {
		if got := isSELinuxLabel(label); got != want {
			t.Errorf("isSELinuxLabel(%q) = %t, want %t", label, got, want)
		}
	}
}
