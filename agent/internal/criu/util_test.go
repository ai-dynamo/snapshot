// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

func TestGPUMountAliases(t *testing.T) {
	for _, tc := range []struct {
		name      string
		deviceMap string
		targets   map[string]string
		want      map[string]string
		wantErr   bool
	}{
		{"overlapping paths", "A=C,B=D", map[string]string{"C": "/dev/nvidia1", "D": "/dev/nvidia2"}, map[string]string{"/dev/nvidia0": "/dev/nvidia1", "/dev/nvidia1": "/dev/nvidia2"}, false},
		{"swap", "A=C,B=D", map[string]string{"C": "/dev/nvidia1", "D": "/dev/nvidia0"}, map[string]string{"/dev/nvidia0": "/dev/nvidia1", "/dev/nvidia1": "/dev/nvidia0"}, false},
		{"identity UUID with changed path", "", map[string]string{"A": "/dev/nvidia2", "B": "/dev/nvidia1"}, map[string]string{"/dev/nvidia0": "/dev/nvidia2"}, false},
		{"missing target", "A=C,B=D", map[string]string{"C": "/dev/nvidia2"}, nil, true},
		{"unknown source", "X=C", map[string]string{"C": "/dev/nvidia2"}, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &types.CheckpointManifest{
				CUDA:     types.CUDAManifest{SourceGPUUUIDs: []string{"A", "B"}, DevicePaths: map[string]string{"A": "/dev/nvidia0", "B": "/dev/nvidia1"}},
				CRIUDump: types.CRIUDumpManifest{ExtMnt: map[string]string{"/dev/nvidia0": "/dev/nvidia0", "/dev/nvidia1": "/dev/nvidia1"}},
			}
			got, err := GPUMountAliases(m, tc.deviceMap, tc.targets)
			if (err != nil) != tc.wantErr {
				t.Fatalf("error = %v", err)
			}
			if !tc.wantErr && !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("aliases = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestGPUMountAliasesLeavesOldCheckpointsUnchanged(t *testing.T) {
	m := &types.CheckpointManifest{
		CRIUDump: types.CRIUDumpManifest{ExtMnt: map[string]string{"/dev/nvidia7": "/dev/nvidia7"}},
	}
	got, err := GPUMountAliases(m, "", nil)
	if err != nil || len(got) != 0 {
		t.Fatalf("old checkpoint aliases = %v, %v", got, err)
	}
}

func TestGPUDeviceMountsWithoutAliases(t *testing.T) {
	m, err := PrepareGPUDeviceMounts(nil, logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	if err := m.RestoreNativePaths(-1); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(true); err != nil {
		t.Fatal(err)
	}
}

func TestGPUDeviceMountsRejectInvalidPaths(t *testing.T) {
	for _, aliases := range []map[string]string{
		{"/dev/nvidia0": "/dev/null"},
		{"/tmp/nvidia0": "/dev/nvidia1"},
	} {
		if m, err := PrepareGPUDeviceMounts(aliases, logr.Discard()); err == nil {
			_ = m.Close(false)
			t.Fatal("accepted an invalid GPU path")
		}
	}
}

func TestCheckpointCgroupModeRoundTrip(t *testing.T) {
	state := &types.CheckpointContainerSnapshot{
		PID: 1, RootFS: "/", Mounts: []types.MountInfo{{MountPoint: "/"}},
	}
	for _, tc := range []struct {
		mode string
		want criurpc.CriuCgMode
	}{
		{"", criurpc.CriuCgMode_SOFT},
		{" Soft ", criurpc.CriuCgMode_SOFT},
		{" NONE ", criurpc.CriuCgMode_CG_NONE},
		{"ignore", criurpc.CriuCgMode_IGNORE},
		{"full", criurpc.CriuCgMode_FULL},
		{"strict", criurpc.CriuCgMode_STRICT},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			dir := t.TempDir()
			settings := types.CRIUSettings{ManageCgroupsMode: tc.mode}
			dump, err := BuildDumpOptions(state, &settings, dir, logr.Discard())
			require.NoError(t, err)
			require.Equal(t, tc.want, dump.GetManageCgroupsMode())
			require.NoError(t, types.WriteManifest(dir, &types.CheckpointManifest{
				Artifact: types.ArtifactManifest{ContentUID: "test", ContainerName: "main"},
				CRIUDump: types.NewCRIUDumpManifest(dump, settings),
			}))
			saved, err := types.ReadManifest(dir)
			require.NoError(t, err)

			v1 := &criurpc.CgroupRoot{Ctrl: proto.String("cpu,cpuacct"), Path: proto.String("/pod")}
			v2 := &criurpc.CgroupRoot{Ctrl: proto.String(""), Path: proto.String("/unified")}
			for _, roots := range [][]*criurpc.CgroupRoot{{v1}, {v2}, {v1, v2}} {
				restore, err := BuildRestoreOpts(saved, roots, "", "", logr.Discard())
				if roots[0] == v1 && (tc.want == criurpc.CriuCgMode_FULL || tc.want == criurpc.CriuCgMode_STRICT) {
					require.ErrorContains(t, err, "soft or none")
					continue
				}
				require.NoError(t, err)
				require.Equal(t, tc.want, restore.GetManageCgroupsMode())
				if tc.want == criurpc.CriuCgMode_IGNORE {
					require.Empty(t, restore.CgRoot)
				} else {
					require.Equal(t, roots, restore.CgRoot)
				}
			}
		})
	}
}

func TestReadLogTail(t *testing.T) {
	t.Run("returns whole small log", func(t *testing.T) {
		path := t.TempDir() + "/dump.log"
		if err := os.WriteFile(path, []byte("short log"), 0644); err != nil {
			t.Fatalf("write log: %v", err)
		}

		if got := readLogTail(path); got != "short log" {
			t.Fatalf("readLogTail() = %q, want %q", got, "short log")
		}
	})

	t.Run("truncates large log", func(t *testing.T) {
		path := t.TempDir() + "/dump.log"
		content := "prefix-" + strings.Repeat("x", dumpLogTailMaxSize+1)
		if err := os.WriteFile(path, []byte(content), 0644); err != nil {
			t.Fatalf("write log: %v", err)
		}

		got := readLogTail(path)
		if !strings.HasPrefix(got, "...<truncated>...\n") {
			t.Fatalf("readLogTail() missing truncation marker: %q", got[:min(len(got), 32)])
		}
		if !strings.HasSuffix(got, strings.Repeat("x", dumpLogTailMaxSize)) {
			t.Fatal("readLogTail() did not keep the log tail")
		}
	})
}

func TestApplyCommonSettings(t *testing.T) {
	t.Run("valid mode sets all fields", func(t *testing.T) {
		opts := &criurpc.CriuOpts{}
		settings := &types.CRIUSettings{
			LogLevel:          4,
			ShellJob:          true,
			TcpEstablished:    true,
			FileLocks:         true,
			ExtUnixSk:         true,
			LinkRemap:         true,
			ManageCgroupsMode: "soft",
		}

		if err := applyCommonSettings(opts, settings); err != nil {
			t.Fatalf("applyCommonSettings: %v", err)
		}

		if opts.GetLogLevel() != 4 {
			t.Errorf("LogLevel = %d", opts.GetLogLevel())
		}
		if !opts.GetShellJob() {
			t.Error("ShellJob should be true")
		}
		if !opts.GetTcpEstablished() {
			t.Error("TcpEstablished should be true")
		}
		if opts.GetTcpClose() {
			t.Error("TcpClose should be false")
		}
		if !opts.GetFileLocks() {
			t.Error("FileLocks should be true")
		}
		if !opts.GetExtUnixSk() {
			t.Error("ExtUnixSk should be true")
		}
		if !opts.GetLinkRemap() {
			t.Error("LinkRemap should be true")
		}
		if !opts.GetManageCgroups() {
			t.Error("ManageCgroups should be true")
		}
		if opts.GetManageCgroupsMode() != criurpc.CriuCgMode_SOFT {
			t.Errorf("ManageCgroupsMode = %v, want SOFT", opts.GetManageCgroupsMode())
		}
	})

	t.Run("imageIoMode direct sets IMAGE_IO_DIRECT", func(t *testing.T) {
		opts := &criurpc.CriuOpts{}
		settings := &types.CRIUSettings{ImageIoMode: "direct"}
		if err := applyCommonSettings(opts, settings); err != nil {
			t.Fatalf("applyCommonSettings: %v", err)
		}
		if opts.GetImageIoMode() != criurpc.CriuImageIoMode_IMAGE_IO_DIRECT {
			t.Errorf("ImageIoMode = %v, want IMAGE_IO_DIRECT", opts.GetImageIoMode())
		}
	})

	t.Run("imageIoMode empty defaults to IMAGE_IO_DIRECT", func(t *testing.T) {
		opts := &criurpc.CriuOpts{}
		settings := &types.CRIUSettings{}
		if err := applyCommonSettings(opts, settings); err != nil {
			t.Fatalf("applyCommonSettings: %v", err)
		}
		if opts.GetImageIoMode() != criurpc.CriuImageIoMode_IMAGE_IO_DIRECT {
			t.Errorf("ImageIoMode = %v, want IMAGE_IO_DIRECT", opts.GetImageIoMode())
		}
	})

	t.Run("imageIoMode writeback sets IMAGE_IO_WRITEBACK", func(t *testing.T) {
		opts := &criurpc.CriuOpts{}
		settings := &types.CRIUSettings{ImageIoMode: "writeback"}
		if err := applyCommonSettings(opts, settings); err != nil {
			t.Fatalf("applyCommonSettings: %v", err)
		}
		if opts.GetImageIoMode() != criurpc.CriuImageIoMode_IMAGE_IO_WRITEBACK {
			t.Errorf("ImageIoMode = %v, want IMAGE_IO_WRITEBACK", opts.GetImageIoMode())
		}
	})

	t.Run("invalid imageIoMode returns error", func(t *testing.T) {
		opts := &criurpc.CriuOpts{}
		settings := &types.CRIUSettings{ImageIoMode: "bogus"}
		if err := applyCommonSettings(opts, settings); err == nil {
			t.Error("expected error for invalid ImageIoMode")
		}
	})

	t.Run("conflicting tcp settings return error", func(t *testing.T) {
		opts := &criurpc.CriuOpts{}
		settings := &types.CRIUSettings{
			TcpClose:       true,
			TcpEstablished: true,
		}
		if err := applyCommonSettings(opts, settings); err == nil {
			t.Error("expected error for conflicting tcp settings")
		}
	})
}

func TestOverrideLibDir(t *testing.T) {
	t.Run("replaces existing libdir line", func(t *testing.T) {
		conf := "log-level 4\nlibdir /usr/local/lib/snapshot/criu-plugins\nshell-job\n"
		got := overrideLibDir(conf, "/tmp/snapshot-binaries/criu-plugins")
		if strings.Contains(got, "/usr/local/lib/snapshot/criu-plugins") {
			t.Error("old libdir should have been replaced")
		}
		if !strings.Contains(got, "libdir /tmp/snapshot-binaries/criu-plugins") {
			t.Errorf("new libdir not found in output: %q", got)
		}
	})

	t.Run("appends libdir when absent", func(t *testing.T) {
		conf := "log-level 4\nshell-job\n"
		got := overrideLibDir(conf, "/tmp/snapshot-binaries/criu-plugins")
		if !strings.Contains(got, "libdir /tmp/snapshot-binaries/criu-plugins") {
			t.Errorf("libdir not appended: %q", got)
		}
	})

	t.Run("handles empty config", func(t *testing.T) {
		got := overrideLibDir("", "/tmp/snapshot-binaries/criu-plugins")
		if !strings.Contains(got, "libdir /tmp/snapshot-binaries/criu-plugins") {
			t.Errorf("libdir not appended to empty config: %q", got)
		}
	})
}

func TestBuildRestoreExtMounts(t *testing.T) {
	t.Run("normal manifest with ExtMnt", func(t *testing.T) {
		m := &types.CheckpointManifest{
			CRIUDump: types.CRIUDumpManifest{
				ExtMnt: map[string]string{
					"/etc/hostname": "/etc/hostname",
					"/proc/acpi":    "/dev/null",
				},
			},
		}
		mounts, err := buildRestoreExtMounts(m)
		if err != nil {
			t.Fatalf("buildRestoreExtMounts: %v", err)
		}

		// Should contain value→value self-mappings plus "/" → "."
		mountMap := make(map[string]string, len(mounts))
		for _, em := range mounts {
			mountMap[em.GetKey()] = em.GetVal()
		}

		if mountMap["/"] != "." {
			t.Errorf("root mapping: got %q, want %q", mountMap["/"], ".")
		}
		if mountMap["/etc/hostname"] != "/etc/hostname" {
			t.Errorf("/etc/hostname mapping: got %q", mountMap["/etc/hostname"])
		}
		if mountMap["/dev/null"] != "/dev/null" {
			t.Errorf("/dev/null mapping: got %q", mountMap["/dev/null"])
		}
	})

	t.Run("values of / or empty are skipped", func(t *testing.T) {
		m := &types.CheckpointManifest{
			CRIUDump: types.CRIUDumpManifest{
				ExtMnt: map[string]string{
					"/root_mount": "/",
					"/empty_val":  "",
					"/good":       "/good",
				},
			},
		}
		mounts, err := buildRestoreExtMounts(m)
		if err != nil {
			t.Fatalf("buildRestoreExtMounts: %v", err)
		}

		mountMap := make(map[string]string, len(mounts))
		for _, em := range mounts {
			mountMap[em.GetKey()] = em.GetVal()
		}

		// "/" and "" values should be skipped from the value→value mapping
		// but "/" → "." root mapping always exists
		if mountMap["/"] != "." {
			t.Errorf("root mapping missing")
		}
		if _, ok := mountMap[""]; ok {
			t.Error("empty string should not be a key in restore map")
		}
		if mountMap["/good"] != "/good" {
			t.Errorf("/good mapping missing")
		}
	})

	t.Run("empty ExtMnt returns error", func(t *testing.T) {
		m := &types.CheckpointManifest{
			CRIUDump: types.CRIUDumpManifest{},
		}
		_, err := buildRestoreExtMounts(m)
		if err == nil {
			t.Error("expected error for empty ExtMnt")
		}
	})
}

func TestRestorePreservesManifestImageIoMode(t *testing.T) {
	for _, tc := range []struct {
		mode string
		want criurpc.CriuImageIoMode
	}{
		{"", criurpc.CriuImageIoMode_IMAGE_IO_DIRECT},
		{"direct", criurpc.CriuImageIoMode_IMAGE_IO_DIRECT},
		{"writeback", criurpc.CriuImageIoMode_IMAGE_IO_WRITEBACK},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			manifest := &types.CheckpointManifest{CRIUDump: types.CRIUDumpManifest{
				CRIU:   types.CRIUSettings{ImageIoMode: tc.mode},
				ExtMnt: map[string]string{"root": "/"},
			}}
			opts, err := BuildRestoreOpts(manifest, nil, "", "", logr.Discard())
			if err != nil {
				t.Fatal(err)
			}
			if opts.GetImageIoMode() != tc.want {
				t.Fatalf("restore I/O mode = %v, want %v", opts.GetImageIoMode(), tc.want)
			}
		})
	}
}

func TestBuildRestoreOptsLSMProfile(t *testing.T) {
	for _, profile := range []string{"", "apparmor:cri-containerd.apparmor.d"} {
		t.Run(profile, func(t *testing.T) {
			manifest := &types.CheckpointManifest{CRIUDump: types.CRIUDumpManifest{
				ExtMnt: map[string]string{"root": "/"},
			}}
			opts, err := BuildRestoreOpts(manifest, nil, profile, "", logr.Discard())
			if err != nil {
				t.Fatal(err)
			}
			if got := opts.GetLsmProfile(); got != profile {
				t.Fatalf("lsm_profile = %q, want %q", got, profile)
			}
			if profile == "" && opts.LsmProfile != nil {
				t.Fatal("lsm_profile is set without a profile")
			}
		})
	}
}

func TestBuildRestoreOptsLSMMountContext(t *testing.T) {
	for _, label := range []string{"", "system_u:object_r:container_file_t:s0:c254,c373"} {
		t.Run(label, func(t *testing.T) {
			manifest := &types.CheckpointManifest{CRIUDump: types.CRIUDumpManifest{
				ExtMnt: map[string]string{"root": "/"},
			}}
			opts, err := BuildRestoreOpts(manifest, nil, "", label, logr.Discard())
			if err != nil {
				t.Fatal(err)
			}
			if got := opts.GetLsmMountContext(); got != label {
				t.Fatalf("lsm_mount_context = %q, want %q", got, label)
			}
			if label == "" && opts.LsmMountContext != nil {
				t.Fatal("lsm_mount_context is set without a mount label")
			}
		})
	}
}

func TestInvalidCgroupMode(t *testing.T) {
	settings := types.CRIUSettings{ManageCgroupsMode: "invalid"}
	_, err := BuildDumpOptions(&types.CheckpointContainerSnapshot{}, &settings, t.TempDir(), logr.Discard())
	require.ErrorContains(t, err, "manageCgroupsMode")

	manifest := &types.CheckpointManifest{CRIUDump: types.CRIUDumpManifest{
		CRIU: settings, ExtMnt: map[string]string{"/": "/"},
	}}
	_, err = BuildRestoreOpts(manifest, nil, "", "", logr.Discard())
	require.ErrorContains(t, err, "manageCgroupsMode")
}

func TestBuildRestoreOptsCgroupRoots(t *testing.T) {
	manifest := &types.CheckpointManifest{CRIUDump: types.CRIUDumpManifest{
		ExtMnt: map[string]string{"/": "/"},
	}}
	for _, invalid := range []*criurpc.CgroupRoot{
		nil,
		{Path: proto.String("/pod")},
		{Ctrl: proto.String("devices"), Path: proto.String("")},
	} {
		_, err := BuildRestoreOpts(manifest, []*criurpc.CgroupRoot{invalid}, "", "", logr.Discard())
		require.Error(t, err)
	}
}

// The hook runs before CRIU creates any process or mount; its error aborts
// the restore.
func TestRestoreNotifyPreRestoreRunsTheHook(t *testing.T) {
	calls := 0
	n := &restoreNotify{log: logr.Discard(), preRestore: func() error { calls++; return nil }}
	if err := n.PreRestore(); err != nil {
		t.Fatal(err)
	}
	if err := n.PostRestore(42); err != nil {
		t.Fatal(err)
	}
	if n.restoredPID != 42 || calls != 1 {
		t.Fatalf("restoredPID = %d, hook calls = %d", n.restoredPID, calls)
	}

	failing := &restoreNotify{log: logr.Discard(), preRestore: func() error { return errors.New("unmount failed") }}
	if err := failing.PreRestore(); err == nil {
		t.Fatal("expected the hook's error")
	}

	if err := (&restoreNotify{log: logr.Discard()}).PreRestore(); err != nil {
		t.Fatalf("no hook: %v", err)
	}
}

// The restore config comes from the manifest's settings, with the bundle's
// libdir. A criu.conf in the checkpoint is not read, so it cannot override the
// options passed via RPC.
func TestWriteRestoreCRIUConf(t *testing.T) {
	scratch := t.TempDir()
	settings := &types.CRIUSettings{
		LibDir:       "/usr/local/lib/snapshot/criu-plugins",
		AllowUprobes: true,
		SkipInFlight: true,
	}
	path, err := writeRestoreCRIUConf(settings, scratch, "/tmp/snapshot-binaries")
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := "libdir /tmp/snapshot-binaries/criu-plugins\nallow-uprobes\nskip-in-flight\n"
	if string(got) != want {
		t.Fatalf("restore config = %q, want %q", got, want)
	}

	if _, err := writeRestoreCRIUConf(settings, "", "/tmp/snapshot-binaries"); err == nil {
		t.Fatal("expected an error without a scratch directory")
	}
}
