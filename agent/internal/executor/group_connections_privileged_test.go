// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/link"
	"github.com/go-logr/logr"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

// testCgroup makes a cgroup below the test's own, and returns its directory
// and its path from the root of the cgroup tree, as a restore knows the
// placeholder's.
func testCgroup(t *testing.T) (cgroup, cgroupRoot string) {
	t.Helper()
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
	cgroup, err = os.MkdirTemp(filepath.Join("/sys/fs/cgroup", own), "executor-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Remove(cgroup); err != nil {
			t.Errorf("remove the test cgroup: %v", err)
		}
	})
	return cgroup, strings.TrimPrefix(cgroup, "/sys/fs/cgroup")
}

// A member's restore fails when its nsrestore is killed before every member
// has restored its sockets. The hold is then on the cgroup with links in the
// agent alone, and the restore's cleanup lifts it.
func TestKeptConnectionsLeaveNoHoldOnceNSRestoreIsKilled(t *testing.T) {
	cgroup, cgroupRoot := testCgroup(t)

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

// The restore of a member that kept its connections is admitted, and holds
// them, whatever network namespace its Pod is in: the admission checks a hold
// on the restore container's cgroup and the members' IPs, and nothing of the
// Pod's network. Here the members come back on each other's IPs, as the Pods
// of hostNetwork members that swap nodes do, and every socket of the test is
// in one network namespace, as on the host network.
func TestKeptConnectionsOfMembersOnSwappedNodesAreAdmittedAndHeld(t *testing.T) {
	cgroup, cgroupRoot := testCgroup(t)
	member, peer := joinMembers(t)
	ctx := groupTestContext(t)
	admitted := make(chan error, 1)
	go func() {
		admitted <- peer.Admit(ctx, group.Admission{PodIP: netip.MustParseAddr("10.0.0.1"), CaptureID: "capture-1"})
	}()
	if err := member.Admit(ctx, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2"), CaptureID: "capture-1"}); err != nil {
		t.Fatal(err)
	}
	if err := <-admitted; err != nil {
		t.Fatal(err)
	}
	// The peer's image has the other end of the member's connection.
	publishConnections(ctx, peer, criu.MemberSockets{Candidates: []criu.TCPTuple{tcpTuple("10.0.0.2:6001", "10.0.0.1:40000")}})
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.1", nil),
		types.OverlayManifest{}, types.HostManifest{})
	manifest.PodGroup = capturedAs("member-0", "member-0", "member-1")
	manifest.CRIUDump.CRIU.TcpEstablished = true
	staging := t.TempDir()
	writeConnectionsImage(t, staging,
		[2]netip.AddrPort{netip.MustParseAddrPort("10.0.0.1:40000"), netip.MustParseAddrPort("10.0.0.2:6001")})

	if err := checkKeptConnections(member, manifest, "10.0.0.2", cgroupRoot); err != nil {
		t.Fatalf("the restore's admission = %v, want it to admit the member", err)
	}
	if n := holdPrograms(t, cgroup); n != 0 {
		t.Fatalf("the cgroup has %d programs after the admission, want none", n)
	}
	snap := &types.RestoreContainerSnapshot{CgroupRoot: cgroupRoot}
	k, err := keepConnections(ctx, logr.Discard(), member, manifest, "10.0.0.2", snap, staging)
	if err != nil {
		t.Fatal(err)
	}
	if want := []criu.TCPConnection{keptConnection("10.0.0.2:40000", "10.0.0.1:6001")}; !slices.Equal(k.connections, want) {
		t.Errorf("the member holds %v, want %v", k.connections, want)
	}
	if n := holdPrograms(t, cgroup); n != 2 {
		t.Errorf("the cgroup has %d programs while the member keeps its connections, want the hold's 2", n)
	}
	// As the restore does once nsrestore has exited, which this test has not
	// started.
	_ = k.wait(errors.New("nsrestore did not run"))
	k.close()
	if n := holdPrograms(t, cgroup); n != 0 {
		t.Errorf("the cgroup has %d programs once the restore has ended, want none", n)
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
