// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"errors"
	"testing"
)

func TestParseCgroupRootRejectsV1(t *testing.T) {
	for _, data := range []string{
		"9:devices:/kubepods/restore/main\n6:memory:/kubepods/restore/main\n",
		"3:net_cls,net_prio:/network-qos\n1:name=systemd:/kubepods/restore/main\n",
	} {
		root, err := parseCgroupRoot(data)
		if root != "" || !errors.Is(err, ErrCgroupV1Unsupported) {
			t.Fatalf("parseCgroupRoot(%q) = %q, %v; want unsupported cgroup v1", data, root, err)
		}
	}
}

func TestParseCgroupRootPreservesV2(t *testing.T) {
	for _, tc := range []struct {
		data string
		want string
	}{
		{data: "0::/kubepods/restore/main\n", want: "/kubepods/restore/main"},
		{data: "0::/\n", want: "/"},
		{data: "0::\n", want: "/"},
		{data: "\n 0::/kubepods/restore/main \n", want: "/kubepods/restore/main"},
		{data: "0::kubepods/restore/main\n", want: "/kubepods/restore/main"},
		{data: "1:name=systemd:/init.scope\n0::/kubepods/restore/main\n", want: "/kubepods/restore/main"},
	} {
		root, err := parseCgroupRoot(tc.data)
		if err != nil || root != tc.want {
			t.Fatalf("parseCgroupRoot(%q) = %q, %v; want %q", tc.data, root, err, tc.want)
		}
	}
}

func TestParseCgroupRootDoesNotMisclassifyMissingEntries(t *testing.T) {
	for _, data := range []string{"", "invalid\n", "not-a-number:devices:/restore\n"} {
		_, err := parseCgroupRoot(data)
		if err == nil || errors.Is(err, ErrCgroupV1Unsupported) {
			t.Fatalf("parseCgroupRoot(%q) = %v; want a lookup error", data, err)
		}
	}
}
