// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/ai-dynamo/snapshot/agent/internal/logging"
)

func TestRestoreError(t *testing.T) {
	const tunLine = "(00.004280) Error (criu/tun.c:85): tun: Unable to create tun: No such file or directory\n"
	const tunRPC = "operation failed (msg:Error (criu/tun.c:85): tun: Unable to create tun: No such file or directory\n err:0)"
	const mountError = "mnt-v2: Can't stat mountpoint /tmp/.criu.mntns.x/mnt-0000001303/dev/nvidia0: No such file or directory"

	tests := []struct {
		name string
		log  string
		rpc  error
		want string
	}{
		{
			name: "names the cause, clears the TUN check and keeps the RPC message",
			log: tunLine +
				"(00.035584)      1: Error (criu/mount-v2.c:634): " + mountError + "\n" +
				"(00.035998) Error (criu/cr-restore.c:2419): Restoring FAILED.\n" +
				"(00.036618) Error (criu/cgroup.c:2247): cg: cgroupd: recv req error: No such file or directory\n",
			rpc: errors.New(tunRPC),
			want: "CRIU restore failed: " + mountError +
				"; the earlier /dev/net/tun support check did not stop the restore" +
				"; CRIU RPC call returned: operation failed (msg:Error (criu/tun.c:85): tun: Unable to create tun: No such file or directory err:0)",
		},
		{
			name: "does not report the TUN check as the cause when the log has nothing else",
			log:  tunLine,
			rpc:  errors.New(tunRPC),
			want: "CRIU restore failed: " + tunRPC + "; the earlier /dev/net/tun support check did not stop the restore",
		},
		{
			name: "does not repeat an RPC message that names the cause",
			log:  "(00.035584)      1: Error (criu/mount-v2.c:634): " + mountError + "\n",
			rpc:  errors.New("operation failed (msg:Error (criu/mount-v2.c:634): " + mountError + "\n err:0)"),
			want: "CRIU restore failed: " + mountError,
		},
		{
			name: "keeps the returned error when there is no restore log",
			rpc:  os.ErrDeadlineExceeded,
			want: "CRIU restore failed: " + os.ErrDeadlineExceeded.Error(),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.log != "" {
				if err := os.WriteFile(filepath.Join(dir, RestoreLogFilename), []byte(tc.log), 0o600); err != nil {
					t.Fatalf("write restore.log: %v", err)
				}
			}

			got := restoreError(tc.rpc, logging.LastRestoreError(dir, "", RestoreLogFilename))

			if got.Error() != tc.want {
				t.Errorf("restoreError() = %q, want %q", got, tc.want)
			}
			if tc.log == "" && !errors.Is(got, tc.rpc) {
				t.Errorf("restoreError() = %q, does not wrap %q", got, tc.rpc)
			}
		})
	}
}
