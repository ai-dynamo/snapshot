// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/moby/sys/mountinfo"
	"github.com/prometheus/procfs"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestResolveCgroupRootsFromProc(t *testing.T) {
	for _, tc := range []struct {
		name, data, want string
	}{
		{"v2", "0::/kubepods/target\n", `[{"ctrl":"","path":"/kubepods/target"}]`},
		{"root", "0::/\n", `[{"ctrl":"","path":"/"}]`},
		{"relative path", "0::kubepods/target\n", `[{"ctrl":"","path":"/kubepods/target"}]`},
		{"v1 preserves shared and named hierarchies", "4:cpu,cpuacct:/pod\n3:net_cls,net_prio:/qos\n1:name=systemd:/pod\n",
			`[{"ctrl":"cpu,cpuacct","path":"/pod"},{"ctrl":"net_cls,net_prio","path":"/qos"},{"ctrl":"name=systemd","path":"/pod"}]`},
		{"hybrid", "9:devices:/pod\n0::/unified\n",
			`[{"ctrl":"devices","path":"/pod"},{"ctrl":"","path":"/unified"}]`},
		{"outside namespace", "5:devices:/../../other\n", ""},
		{"empty file", "", ""},
		{"empty unified root", "0::\n", `[{"ctrl":"","path":"/"}]`},
		{"empty v1 path", "5:devices:\n", ""},
		{"malformed ID", "not-a-number:devices:/restore\n", ""},
		{"malformed line", "invalid\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.Mkdir(filepath.Join(dir, "123"), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "123/cgroup"), []byte(tc.data), 0o644))
			roots, err := ResolveCgroupRootsFromProc(dir, 123)
			if tc.want == "" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)

			// Agent passes these entries to nsrestore as JSON. An absent ctrl
			// selects the global root in CRIU, while an explicit "" selects v2.
			data, err := json.Marshal(roots)
			require.NoError(t, err)
			require.JSONEq(t, tc.want, string(data))
			var decoded []*criurpc.CgroupRoot
			require.NoError(t, json.Unmarshal(data, &decoded))
			require.Equal(t, roots, decoded)
		})
	}
}

func TestResolveFreezeCgroup(t *testing.T) {
	host := t.TempDir()
	other := t.TempDir()
	v1 := procfs.Cgroup{Controllers: []string{"freezer"}, Path: "/pod/main"}
	v2 := procfs.Cgroup{Path: "/unified/main"}
	for _, file := range []string{
		filepath.Join(host, "cgroup.freeze"),
		filepath.Join(host, "unified/main/cgroup.freeze"),
		filepath.Join(host, "subtree/main/cgroup.freeze"),
		filepath.Join(host, "freezer/pod/main/freezer.state"),
		filepath.Join(host, "custom/main/freezer.state"),
		filepath.Join(other, "pod/main/freezer.state"),
	} {
		require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o755))
		require.NoError(t, os.WriteFile(file, nil, 0o644))
	}

	external := &mountinfo.Info{FSType: "cgroup", Root: "/", Mountpoint: other, VFSOptions: "rw,freezer"}
	// A directory exists but cannot be opened read-write, even as root.
	require.NoError(t, os.MkdirAll(filepath.Join(host, "unusable/cgroup.freeze"), 0o755))
	mounts := []*mountinfo.Info{
		{FSType: "cgroup2", Root: "/delegated", Mountpoint: filepath.Join(host, "subtree")},
		external,
		{FSType: "cgroup", Root: "/pod", Mountpoint: filepath.Join(host, "custom"), VFSOptions: "rw,freezer"},
	}
	for _, tc := range []struct {
		name   string
		groups []procfs.Cgroup
		mounts []*mountinfo.Info
		want   string
	}{
		{"v2 default mount", []procfs.Cgroup{v2}, nil, filepath.Join(host, "unified/main")},
		{"v2 subtree mount", []procfs.Cgroup{{Path: "/delegated/main"}}, mounts, filepath.Join(host, "subtree/main")},
		{"v1 external mount", []procfs.Cgroup{v1}, []*mountinfo.Info{external}, filepath.Join(other, "pod/main")},
		{"v1 prefers host subtree mount", []procfs.Cgroup{v1}, mounts, filepath.Join(host, "custom/main")},
		{"v1 default mount", []procfs.Cgroup{v1}, nil, filepath.Join(host, "freezer/pod/main")},
		{"hybrid prefers usable v2", []procfs.Cgroup{v1, v2}, mounts, filepath.Join(host, "unified/main")},
		{"hybrid falls back to v1", []procfs.Cgroup{{Path: "/missing"}, v1}, mounts, filepath.Join(host, "custom/main")},
		{"hybrid skips unusable v2", []procfs.Cgroup{{Path: "/unusable"}, v1}, mounts, filepath.Join(host, "custom/main")},
		{"skip the hierarchy root", []procfs.Cgroup{{Path: "/"}}, nil, ""},
		{"skip parent paths", []procfs.Cgroup{{Path: "/../unified/main"}}, nil, ""},
		{"missing control file", []procfs.Cgroup{{Path: "/missing"}}, mounts, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, resolveFreezeCgroup(tc.groups, tc.mounts, host))
		})
	}

	t.Run("read-only bind mount", func(t *testing.T) {
		if os.Getenv("SNAPSHOT_PRIVILEGED_TESTS") != "1" {
			t.Skip("set SNAPSHOT_PRIVILEGED_TESTS=1 in a privileged Linux environment")
		}
		ro := t.TempDir()
		require.NoError(t, unix.Mount(host, ro, "", unix.MS_BIND, ""))
		t.Cleanup(func() { require.NoError(t, unix.Unmount(ro, 0)) })
		require.NoError(t, unix.Mount("", ro, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY, ""))

		mounts := []*mountinfo.Info{
			{FSType: "cgroup2", Root: "/", Mountpoint: ro, Options: "ro"},
			{FSType: "cgroup2", Root: "/", Mountpoint: host, Options: "rw"},
		}
		groups := []procfs.Cgroup{v2}
		want := filepath.Join(host, "unified/main")
		require.Equal(t, want, resolveFreezeCgroup(groups, mounts, ro), "read-only host mount")
		require.Equal(t, want, resolveFreezeCgroup(groups, mounts, other), "read-only external mount")
		require.Empty(t, resolveFreezeCgroup(groups, nil, ro), "read-only default path")
	})
}

func TestResolveDumpControllers(t *testing.T) {
	const cpu = "4:cpuset,cpu,cpuacct:/pod/task\n"
	const qos = "6:net_cls,net_prio:/shared\n"
	selected := []string{"cpu", "cpuacct", "cpuset", "memory"}
	for _, tc := range []struct {
		name, groups   string
		selected, want []string
		failure        string
	}{
		{"default", cpu, nil, nil, ""},
		{"co-mounted", qos + "3:memory:/pod/task\n" + cpu, selected, []string{"memory", "cpuset,cpu,cpuacct"}, ""},
		{"split", "4:cpu,cpuacct:/pod/task\n3:cpuset:/pod/task\n" + qos, selected, []string{"cpu,cpuacct", "cpuset"}, ""},
		{"named", "1:name=systemd:/pod/task\n" + qos, []string{"name=systemd"}, []string{"name=systemd"}, ""},
		{"partial", cpu, []string{"cpu"}, nil, "co-mounted"},
		{"no match", qos, selected, nil, "matched no hierarchy"},
		{"v2", "0::/pod/task\n", selected, nil, ""},
		{"hybrid", cpu + "0::/pod/task\n", selected, nil, "hybrid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.Mkdir(filepath.Join(dir, "123"), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "123/cgroup"), []byte(tc.groups), 0o600))
			got, err := ResolveDumpControllers(dir, 123, tc.selected, criurpc.CriuCgMode_SOFT)
			if tc.failure != "" {
				require.ErrorContains(t, err, tc.failure)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
