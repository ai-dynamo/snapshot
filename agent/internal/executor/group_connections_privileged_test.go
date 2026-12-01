// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/link"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

// A member's restore fails when its nsrestore is killed before every member
// has restored its sockets. The hold is then on the cgroup with links in the
// agent alone, and the restore's cleanup lifts it.
func TestKeptConnectionsLeaveNoHoldOnceNSRestoreIsKilled(t *testing.T) {
	if os.Getenv("SNAPSHOT_PRIVILEGED_TESTS") != "1" {
		t.Skip("set SNAPSHOT_PRIVILEGED_TESTS=1 in a privileged Linux environment")
	}
	membership, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		t.Fatal(err)
	}
	own, unified := strings.CutPrefix(strings.TrimSpace(string(membership)), "0::")
	if !unified {
		t.Fatalf("the test process is in the cgroups %q, want one cgroup v2", membership)
	}
	cgroup, err := os.MkdirTemp(filepath.Join("/sys/fs/cgroup", own), "executor-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Remove(cgroup); err != nil {
			t.Errorf("remove the test cgroup: %v", err)
		}
	})
	cgroupRoot := strings.TrimPrefix(cgroup, "/sys/fs/cgroup")

	k := newTestKept(t, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	k.connections = []criu.TCPConnection{keptConnection("100.66.1.10:40000", "100.66.2.20:6001")}
	if err := k.install(&types.CheckpointManifest{}, cgroupRoot); err != nil {
		t.Fatal(err)
	}
	k.start(context.Background())

	// In nsrestore's place, a process that inherits the links and waits.
	nsrestore := exec.Command("sleep", "60")
	k.inherit(nsrestore)
	if err := nsrestore.Start(); err != nil {
		t.Fatal(err)
	}
	if n := holdPrograms(t, cgroup); n != 2 {
		t.Fatalf("the cgroup has %d programs while nsrestore runs, want the hold's 2", n)
	}

	if err := nsrestore.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := k.wait(nsrestore.Wait()); err == nil {
		t.Fatal("wait = nil, want the failure of the nsrestore that was killed")
	}
	k.close()
	if n := holdPrograms(t, cgroup); n != 0 {
		t.Fatalf("the cgroup has %d programs once the restore has failed, want none", n)
	}
}

// holdPrograms returns how many programs are attached to cgroup itself for
// packets on their way in or out.
func holdPrograms(t *testing.T, cgroup string) int {
	t.Helper()
	directory, err := os.Open(cgroup)
	if err != nil {
		t.Fatal(err)
	}
	defer directory.Close()
	programs := 0
	for _, attach := range []ebpf.AttachType{ebpf.AttachCGroupInetIngress, ebpf.AttachCGroupInetEgress} {
		result, err := link.QueryPrograms(link.QueryOptions{Target: int(directory.Fd()), Attach: attach})
		if err != nil {
			t.Fatal(err)
		}
		programs += len(result.Programs)
	}
	return programs
}
