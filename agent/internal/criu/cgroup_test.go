// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"testing"

	"github.com/checkpoint-restore/go-criu/v8/crit/images/cgroup"
	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestDumpControllers(t *testing.T) {
	dir := t.TempDir()
	want := []string{"cpuset,cpu,cpuacct", "memory"}
	require.Error(t, VerifyDumpControllers(dir, want))
	set := &cgroup.CgSetEntry{Id: proto.Uint32(1)}
	for _, name := range []string{"memory", "cpuset,cpu,cpuacct"} {
		set.Ctls = append(set.Ctls, &cgroup.CgMemberEntry{Name: proto.String(name), Path: proto.String("/pod/task")})
	}
	entry := &cgroup.CgroupEntry{Sets: []*cgroup.CgSetEntry{set}}
	writeTestImage(t, dir, "cgroup.img", "PSTREE", &cgroup.CgroupEntry{}, entry)
	require.ErrorContains(t, VerifyDumpControllers(dir, want), "unexpected cgroup.img image type")
	writeTestImage(t, dir, "cgroup.img", "CGROUP", &cgroup.CgroupEntry{}, entry)
	require.NoError(t, VerifyDumpControllers(dir, want))
	require.ErrorContains(t, VerifyDumpControllers(dir, []string{"memory"}), "requested")
	require.ErrorContains(t, VerifyDumpControllers(dir, append(want, "pids")), "requested")

	other := proto.Clone(set).(*cgroup.CgSetEntry)
	other.Id = proto.Uint32(2)
	other.Ctls[0].Path = proto.String("/pod/task/child")
	entry.Sets = append(entry.Sets, other)
	writeTestImage(t, dir, "cgroup.img", "CGROUP", &cgroup.CgroupEntry{}, entry)
	require.NoError(t, VerifyDumpControllers(dir, want))
	// The union still matches, but the second membership is incomplete.
	other.Ctls = other.Ctls[:1]
	writeTestImage(t, dir, "cgroup.img", "CGROUP", &cgroup.CgroupEntry{}, entry)
	require.ErrorContains(t, VerifyDumpControllers(dir, want), "requested")
}

func TestVerifyRestoreControllers(t *testing.T) {
	dir := t.TempDir()
	roots := []*criurpc.CgroupRoot{
		{Ctrl: proto.String(""), Path: proto.String("/target")},
		{Ctrl: proto.String("cpu,cpuacct"), Path: proto.String("/target")},
	}
	member := func(name string) *cgroup.CgMemberEntry {
		return &cgroup.CgMemberEntry{Name: proto.String(name), Path: proto.String("/source")}
	}
	entry := &cgroup.CgroupEntry{
		Sets:        []*cgroup.CgSetEntry{{Id: proto.Uint32(1), Ctls: []*cgroup.CgMemberEntry{member("cpuacct,cpu"), member("")}}},
		Controllers: []*cgroup.CgControllerEntry{{Cnames: []string{"cpu", "cpuacct"}}, {Cnames: []string{""}}},
	}
	verify := func() error {
		writeTestImage(t, dir, "cgroup.img", "CGROUP", &cgroup.CgroupEntry{}, entry)
		return VerifyRestoreControllers(dir, roots)
	}
	require.Error(t, VerifyRestoreControllers(dir, roots))
	require.NoError(t, verify())
	entry.Controllers = append(entry.Controllers, &cgroup.CgControllerEntry{Cnames: []string{"devices"}})
	require.ErrorContains(t, verify(), "devices")
	entry.Controllers = entry.Controllers[:2]
	entry.Sets = append(entry.Sets, &cgroup.CgSetEntry{Id: proto.Uint32(2), Ctls: []*cgroup.CgMemberEntry{member("memory")}})
	require.ErrorContains(t, verify(), "memory")
	entry.Sets[1].Ctls[0] = member("cpu")
	require.ErrorContains(t, verify(), "cpu")
	entry.Sets = entry.Sets[:1]
	roots = roots[1:]
	require.ErrorContains(t, verify(), "destination lacks")
}
