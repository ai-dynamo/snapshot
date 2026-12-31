// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package logging

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLastCRIUError(t *testing.T) {
	tests := []struct {
		name string
		log  string
		want string
	}{
		{
			name: "reports the fatal error, not an earlier one",
			log: `(00.010231) 1: Error (criu/mount.c:2051): binfmt_misc: Operation not permitted
(00.054120) 1: Warn  (criu/mount-v2.c:301): mnt-v2: Unable to set group
(00.082397) 1: Error (criu/mount-v2.c:634): mnt-v2: Can't stat mountpoint /tmp/.criu.mntns.x/mnt-0000011107/cache/vllm: No such file or directory
(00.083100) Error (criu/cr-restore.c:1273): 1 exited, status=1
(00.083487) Error (criu/cr-restore.c:2390): Restoring FAILED.
`,
			want: "mnt-v2: Can't stat mountpoint /tmp/.criu.mntns.x/mnt-0000011107/cache/vllm: No such file or directory",
		},
		{
			name: "ignores teardown errors logged after the summary",
			log: `(00.004280) Error (criu/tun.c:85): tun: Unable to create tun: No such file or directory
(00.035584)      1: Error (criu/mount-v2.c:634): mnt-v2: Can't stat mountpoint /tmp/.criu.mntns.31gkOS/mnt-0000001303/cache/volume-9: No such file or directory
(00.035998) Error (criu/cr-restore.c:2419): Restoring FAILED.
(00.036618) Error (criu/cgroup.c:2247): cg: cgroupd: recv req error: No such file or directory
`,
			want: "mnt-v2: Can't stat mountpoint /tmp/.criu.mntns.31gkOS/mnt-0000001303/cache/volume-9: No such file or directory",
		},
		{
			name: "skips the tmpfs removal CRIU ignores after a mount failed",
			log: `(00.006094) Error (criu/tun.c:85): tun: Unable to create tun: No such file or directory
(00.055971)      1: Error (criu/mount.c:2394): mnt: Can't bind-mount at /tmp/.criu.mntns.2M074G/13-0000000000/cache/volume-9: No such file or directory
(00.055975)      1: Error (criu/mount.c:2682): mnt: Unable to statfs /tmp/.criu.mntns.2M074G/13-0000000000/cache/volume-9: No such file or directory
(00.055977)      1: mnt: Start with 0:(null)
(00.056024)      1: Error (criu/mount.c:2274): mnt: Unable to remove /tmp/cr-tmpfs.TzILzr: Device or resource busy
(00.056687) Error (criu/cr-restore.c:2419): Restoring FAILED.
(00.057517) Error (criu/cgroup.c:2247): cg: cgroupd: recv req error: No such file or directory
`,
			want: "mnt: Unable to statfs /tmp/.criu.mntns.2M074G/13-0000000000/cache/volume-9: No such file or directory",
		},
		{
			name: "reports a failed tmpfs unmount, which fails the restore",
			log: `(00.006094) Error (criu/tun.c:85): tun: Unable to create tun: No such file or directory
(00.056010)      1: Error (criu/mount.c:2269): mnt: Unable to umount /tmp/cr-tmpfs.TzILzr: Device or resource busy
(00.056687) Error (criu/cr-restore.c:2419): Restoring FAILED.
`,
			want: "mnt: Unable to umount /tmp/cr-tmpfs.TzILzr: Device or resource busy",
		},
		{
			name: "reports a teardown error when nothing before the summary failed",
			log: `(00.035998) Error (criu/cr-restore.c:2419): Restoring FAILED.
(00.036618) Error (criu/cgroup.c:2247): cg: cgroupd: recv req error: No such file or directory
`,
			want: "cg: cgroupd: recv req error: No such file or directory",
		},
		{
			name: "falls back to a task exit when nothing else failed",
			log: `(00.083100) Error (criu/cr-restore.c:1277): 7 killed by signal 9: Killed
(00.083487) Error (criu/cr-restore.c:2390): Restoring FAILED.
`,
			want: "7 killed by signal 9: Killed",
		},
		{
			name: "does not report the TUN support check, only a task exit",
			log: `(00.004280) Error (criu/tun.c:85): tun: Unable to create tun: No such file or directory
(00.083100) Error (criu/cr-restore.c:1273): 1 exited, status=1
(00.083487) Error (criu/cr-restore.c:2390): Restoring FAILED.
`,
			want: "1 exited, status=1",
		},
		{
			name: "the TUN support check alone is not a cause",
			log:  "(00.004280) 1: Error (criu/tun.c:85): tun: Unable to create tun: No such file or directory\n",
		},
		{
			name: "reports a TUN error that stops a restore",
			log: `(00.004280) Error (criu/tun.c:85): tun: Unable to create tun: No such file or directory
(00.035584)      1: Error (criu/tun.c:300): tun: Can't attach to tun0: Device or resource busy
(00.035998) Error (criu/cr-restore.c:2419): Restoring FAILED.
`,
			want: "tun: Can't attach to tun0: Device or resource busy",
		},
		{
			name: "summary alone is not a cause",
			log:  "(00.083487) Error (criu/cr-restore.c:2390): Restoring FAILED.\n",
		},
		{
			name: "no errors",
			log:  "(00.000001) Restore finished successfully. Tasks resumed.\n",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := lastCRIUError(tc.log); got != tc.want {
				t.Errorf("lastCRIUError() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestLastRestoreErrorPrefersWorkDir(t *testing.T) {
	workDir := t.TempDir()
	checkpointDir := t.TempDir()
	writeRestoreLog(t, workDir, "(00.1) 1: Error (criu/files.c:10): work dir error\n")
	writeRestoreLog(t, checkpointDir, "(00.1) 1: Error (criu/files.c:10): checkpoint dir error\n")

	if got := LastRestoreError(checkpointDir, workDir, "restore.log"); got != "work dir error" {
		t.Errorf("LastRestoreError() = %q, want work dir error", got)
	}
	if got := LastRestoreError(checkpointDir, "", "restore.log"); got != "checkpoint dir error" {
		t.Errorf("LastRestoreError() without work dir = %q, want checkpoint dir error", got)
	}
	if got := LastRestoreError(checkpointDir, workDir, "restore-1.log"); got != "" {
		t.Errorf("LastRestoreError() = %q from another attempt's log, want empty", got)
	}
	if got := LastRestoreError(t.TempDir(), "", "restore.log"); got != "" {
		t.Errorf("LastRestoreError() without restore.log = %q, want empty", got)
	}
}

func writeRestoreLog(t *testing.T, dir, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "restore.log"), []byte(content), 0o600); err != nil {
		t.Fatalf("write restore.log: %v", err)
	}
}
