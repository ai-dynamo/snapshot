// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/cgrouphold"
	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

// startKept serves a group member's peer sync socket with no connections to
// hold, as keepConnections does for a member that keeps none, so the test
// exercises only the handshake with nsrestore.
func startKept(t *testing.T, ctx context.Context, socketsRestored func(context.Context) error) *keptConnections {
	t.Helper()
	k := newTestKept(t, socketsRestored)
	k.start(ctx)
	return k
}

func newTestKept(t *testing.T, socketsRestored func(context.Context) error) *keptConnections {
	t.Helper()
	agent, nsrestore, err := peerSyncSocket()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := keepPlanFile(criu.KeepPlan{})
	if err != nil {
		t.Fatal(err)
	}
	k := &keptConnections{
		log:             logr.Discard(),
		attempt:         "attempt",
		plan:            plan,
		socketsRestored: socketsRestored,
		agent:           agent,
		nsrestore:       nsrestore,
		served:          make(chan error, 1),
	}
	t.Cleanup(k.close)
	return k
}

// nsrestoreSide runs nsrestore's post-restore hook on k's socket.
func nsrestoreSide(k *keptConnections) <-chan error {
	done := make(chan error, 1)
	go func() { done <- awaitPeers(k.nsrestore)() }()
	return done
}

func await(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("timed out")
		return nil
	}
}

func TestKeptConnectionsLetTheRestoreContinueOnceEveryMemberRestored(t *testing.T) {
	calls := 0
	waiting, release := make(chan struct{}), make(chan struct{})
	k := startKept(t, context.Background(), func(context.Context) error {
		calls++
		close(waiting)
		<-release
		return nil
	})
	done := nsrestoreSide(k)

	// nsrestore has reported its restored sockets, and the other members have
	// not restored theirs.
	select {
	case <-waiting:
	case <-time.After(10 * time.Second):
		t.Fatal("the barrier never ran")
	}
	select {
	case err := <-done:
		t.Fatalf("nsrestore's post-restore hook = %v while the barrier waited, want it to wait too", err)
	case <-time.After(peerDelay):
	}
	close(release)
	if err := await(t, done); err != nil {
		t.Fatalf("nsrestore's post-restore hook = %v, want the agent to let it continue", err)
	}
	if err := k.wait(nil); err != nil {
		t.Fatalf("wait = %v", err)
	}
	if calls != 1 {
		t.Fatalf("the barrier ran %d times, want once", calls)
	}
	if k.waited < peerDelay {
		t.Fatalf("waited = %v, want the time the barrier took", k.waited)
	}
}

func TestKeptConnectionsAbortTheRestoreWhenTheBarrierFails(t *testing.T) {
	k := startKept(t, context.Background(), func(context.Context) error {
		return errors.New("session failed")
	})

	// nsrestore gets no answer and fails on its own, since the agent waits for
	// it only once it has exited.
	if err := await(t, nsrestoreSide(k)); err == nil {
		t.Fatal("nsrestore's post-restore hook succeeded, want it to abort the restore")
	}
	nsrestoreErr := failStep(StepRestoreCRIU, errors.New("post-restore hook failed"))
	err := k.wait(nsrestoreErr)
	if StepOf(err) != StepKeepPeerConnections || !strings.Contains(err.Error(), "session failed") ||
		!errors.Is(err, nsrestoreErr) {
		t.Fatalf("wait = %v, want the barrier's error first, then nsrestore's", err)
	}
}

func TestKeptConnectionsKeepTheStepOfAnNSRestoreThatFailedFirst(t *testing.T) {
	k := startKept(t, context.Background(), func(context.Context) error {
		t.Error("the barrier ran, want serve to stop before nsrestore reports")
		return nil
	})

	// nsrestore failed before CRIU restored the sockets, so it never reported.
	nsrestoreErr := failStep(StepRestoreCRIU, errors.New("criu failed"))
	err := k.wait(nsrestoreErr)
	if StepOf(err) != StepRestoreCRIU || !strings.Contains(err.Error(), "did not report its restored sockets") {
		t.Fatalf("wait = %v, want nsrestore's step first, then the unanswered peer sync", err)
	}
}

func TestKeptConnectionsStopWaitingOnceNSRestoreExits(t *testing.T) {
	waiting := make(chan struct{})
	k := startKept(t, context.Background(), func(ctx context.Context) error {
		close(waiting)
		<-ctx.Done()
		return ctx.Err()
	})
	// nsrestore reports its restored sockets, then exits before the other
	// members restore theirs.
	if _, err := k.nsrestore.Write([]byte{0}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-waiting:
	case <-time.After(10 * time.Second):
		t.Fatal("the barrier never ran")
	}

	nsrestoreErr := failStep(StepRestoreCRIU, errors.New("nsrestore was killed"))
	done := make(chan error, 1)
	go func() { done <- k.wait(nsrestoreErr) }()
	if err := await(t, done); StepOf(err) != StepRestoreCRIU {
		t.Fatalf("wait = %v, want nsrestore's failure first", err)
	}
}

func TestKeptConnectionsStopWhenTheirContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	k := startKept(t, ctx, func(context.Context) error {
		t.Error("the barrier ran, want serve to stop before nsrestore reports")
		return nil
	})

	cancel()
	if err := await(t, k.served); err == nil {
		t.Fatal("serve = nil, want an error once its context ended")
	}
}

func TestCancelledRestoreDoesNotLiftAfterAReleasedBarrier(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	k := newTestKept(t, func(context.Context) error {
		cancel()
		return nil // A stored barrier release can arrive after cancellation.
	})
	hold := &fakeHold{}
	k.hold = hold
	k.start(ctx)
	peer := nsrestoreSide(k)
	if err := await(t, k.served); !errors.Is(err, context.Canceled) {
		t.Fatalf("serve = %v, want cancellation", err)
	}
	if err := await(t, peer); err == nil || hold.lifts != 0 {
		t.Fatalf("cancelled barrier: helper error %v, lifted %d times", err, hold.lifts)
	}
}

func TestFailedRealHoldInstallationCanBeCleanedUp(t *testing.T) {
	for _, tc := range []struct {
		name       string
		localCount int
	}{{"cross member", 0}, {"same image", 2}} {
		t.Run(tc.name, func(t *testing.T) {
			k := newTestKept(t, nil)
			k.connections = []criu.TCPConnection{keptConnection("10.0.0.1:31000", "10.0.0.2:6000")}
			k.localCount = tc.localCount
			manifest := &types.CheckpointManifest{}
			manifest.CRIUDump.CRIU.ManageCgroupsMode = "soft"
			if err := k.install(manifest, "snapshot-missing-cgroup-for-test"); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("install = %v, want missing cgroup", err)
			}
			k.close()
			for _, f := range []*os.File{k.agent, k.nsrestore, k.plan} {
				if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) {
					t.Fatalf("stat %s after cleanup = %v", f.Name(), err)
				}
			}
		})
	}
}

// fakeHold stands in for a cgrouphold.Hold, which only a privileged process can
// install.
type fakeHold struct {
	closed bool
	added  []cgrouphold.Connection
	addErr error
	files  []*os.File
	// liftErrs fails the lifts, in order.
	liftErrs []error
	lifts    int
	// onLift is called by each lift, unless it is nil.
	onLift func()
}

func (h *fakeHold) Add(c []cgrouphold.Connection) error {
	h.added = append(h.added, c...)
	return h.addErr
}

func (h *fakeHold) Close() { h.closed = true }

func (h *fakeHold) Files() []*os.File { return h.files }

func (h *fakeHold) Dropped() (ingress, egress uint64, err error) { return 3, 5, nil }

func (h *fakeHold) Lift() error {
	h.lifts++
	if h.onLift != nil {
		h.onLift()
	}
	if h.lifts <= len(h.liftErrs) {
		return h.liftErrs[h.lifts-1]
	}
	return nil
}

// stubInstallHold replaces the install of a hold with one that returns hold
// and records what it was asked to hold, and where.
func stubInstallHold(t *testing.T, hold connectionHold) (cgroupPath *string, held *[]criu.TCPConnection) {
	t.Helper()
	original := installHoldFunc
	t.Cleanup(func() { installHoldFunc = original })
	cgroupPath, held = new(string), new([]criu.TCPConnection)
	installHoldFunc = func(path string, connections []criu.TCPConnection) (connectionHold, error) {
		*cgroupPath, *held = path, connections
		return hold, nil
	}
	return cgroupPath, held
}

func keptConnection(local, remote string) criu.TCPConnection {
	return criu.TCPConnection{Local: netip.MustParseAddrPort(local), Remote: netip.MustParseAddrPort(remote)}
}

func TestLocalRegistrationUsesRemappedAddressesBeforeRestore(t *testing.T) {
	for _, fail := range []bool{false, true} {
		hold := &fakeHold{}
		if fail {
			hold.addErr = errors.New("BPF update failed")
		}
		k := newTestKept(t, func(context.Context) error { return nil })
		k.hold = hold
		k.ipMap = criu.IPMap{netip.MustParseAddr("10.0.0.1"): netip.MustParseAddr("10.0.1.4")}
		k.localCount = 1
		k.start(t.Context())
		conn := keptConnection("10.0.0.1:32001", "10.0.0.1:6000")
		err := registerLocalEndpoints(k.nsrestore)([]criu.TCPConnection{conn})
		if fail {
			if err == nil || !errors.Is(k.wait(err), hold.addErr) {
				t.Fatal("failed BPF update let nsrestore continue")
			}
		} else {
			if err != nil {
				t.Fatal(err)
			}
			if err := awaitPeers(k.nsrestore)(); err != nil {
				t.Fatal(err)
			}
			if err := k.wait(nil); err != nil {
				t.Fatal(err)
			}
			want := packetTuples([]criu.TCPConnection{keptConnection("10.0.1.4:32001", "10.0.1.4:6000")})
			if !slices.Equal(hold.added, want) {
				t.Fatalf("armed %v, want %v", hold.added, want)
			}
		}
	}
}

func TestKeepPlanKeepsTheCandidatesWhoseOtherEndAMemberHas(t *testing.T) {
	a := tcpTuple("10.0.0.1:40000", "10.0.0.2:6001")
	sidecar := tcpTuple("10.0.0.1:40001", "10.0.0.2:6001")
	members := []criu.MemberSockets{{Candidates: []criu.TCPTuple{a, sidecar}}, {Candidates: []criu.TCPTuple{a.Reverse()}}}
	for rank, want := range []criu.TCPTuple{a, a.Reverse()} {
		if got := keepPlan(rank, members).Connections; !slices.Equal(got, []criu.TCPTuple{want}) {
			t.Fatalf("rank %d got %v, want %v", rank, got, want)
		}
	}
	members = append(members, members[1])
	for rank := range members {
		if got := keepPlan(rank, members).Connections; len(got) > 0 {
			t.Errorf("ambiguous owner at rank %d: %v", rank, got)
		}
	}
}

// nsrestore reads the plan that the agent wrote, from the file's start.
func TestKeepPlanFileHoldsThePlanForNSRestore(t *testing.T) {
	plan := criu.KeepPlan{
		Connections: []criu.TCPTuple{tcpTuple("10.0.0.1:40000", "10.0.0.2:6001")}, LocalCount: 2,
	}
	file, err := keepPlanFile(plan)
	if err != nil {
		t.Fatal(err)
	}
	// As a reader before nsrestore could leave it.
	if _, err := file.Seek(0, 2); err != nil {
		t.Fatal(err)
	}
	got, err := ReadKeepPlan(file)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got.Connections, plan.Connections) || got.LocalCount != plan.LocalCount {
		t.Errorf("read %+v, want %+v", got, plan)
	}

	other, err := os.CreateTemp(t.TempDir(), "plan")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.WriteString(`{"connections":["10.0.0.1:40000>10.0.0.2:6001"],"peers":1}`); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadKeepPlan(other); err == nil {
		t.Error("read a plan with a field this nsrestore does not know")
	}
}

func TestKeptConnectionsHoldEveryConnectionOnThePlaceholdersCgroup(t *testing.T) {
	const cgroupRoot = "/kubepods.slice/kubepods-pod0f2c.slice/cri-containerd-5256.scope"
	manifest := &types.CheckpointManifest{}
	connections := []criu.TCPConnection{
		keptConnection("100.66.1.10:40000", "100.66.2.20:6001"),
		keptConnection("100.66.1.10:6000", "100.66.2.20:50000"),
	}

	t.Run("a member that keeps connections", func(t *testing.T) {
		cgroupPath, held := stubInstallHold(t, &fakeHold{})
		k := newTestKept(t, nil)
		k.connections = connections
		if err := k.install(manifest, cgroupRoot); err != nil {
			t.Fatal(err)
		}
		if want := "/sys/fs/cgroup" + cgroupRoot; *cgroupPath != want {
			t.Errorf("the hold is on %q, want the placeholder's cgroup %q", *cgroupPath, want)
		}
		if !slices.Equal(*held, connections) {
			t.Errorf("the hold has %v, want every kept connection %v", *held, connections)
		}
		if k.cgroup != *cgroupPath {
			t.Errorf("keepalive is turned back on in the cgroup %q, want the hold's %q", k.cgroup, *cgroupPath)
		}
	})
	for name, tc := range map[string]struct {
		cgroupRoot, mode, want string
	}{
		"a placeholder whose cgroup is not known": {want: "check that the node uses cgroup v2"},
		"a capture that leaves the restored processes in the agent's cgroup": {
			cgroupRoot: cgroupRoot, mode: "ignore", want: `manageCgroupsMode "ignore"`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			stubInstallHold(t, &fakeHold{})
			k := newTestKept(t, nil)
			k.connections = connections
			manifest := &types.CheckpointManifest{}
			manifest.CRIUDump.CRIU.ManageCgroupsMode = tc.mode
			if err := k.install(manifest, tc.cgroupRoot); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("install = %v, want a refusal about %q", err, tc.want)
			}
			if k.hold != nil {
				t.Error("the refused member has a hold")
			}
		})
	}
}

// The restore of a pod group member whose Pod uses GPUs through cuInterpose
// hands nsrestore the peer sync socket, the links of the hold, the relay's
// session socket and PageBroker's files, after the files that enter the
// restore Pod's namespaces. Each flag names the number that nsrestore has for
// its own file, and no two flags name the same number.
func TestNSRestoreInheritsEachDescriptorAtItsOwnNumber(t *testing.T) {
	file := func(name string) *os.File {
		f, err := os.Create(filepath.Join(t.TempDir(), name))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		return f
	}
	k := newTestKept(t, nil)
	k.hold = &fakeHold{files: []*os.File{file("hold-egress"), file("hold-ingress")}}
	relay := &group.Relay{File: file("relay-session"), Args: []string{"--rank", "0"}}
	execution := &pagebroker.CustomStorageExecution{
		Socket: file("execution"), BrokerProcess: file("broker"), SocketDirectory: file("socket-directory"),
		SocketName: "broker.sock", GPUContext: &pagebroker.GpuContext{}, TransactionID: "restore",
	}
	hostProc := file("host-proc")

	cmd := exec.Command("nsrestore")
	// As CommandInNamespaces leaves it: the mount namespace, the binary and
	// the root.
	cmd.ExtraFiles = []*os.File{file("mount-namespace"), file("nsrestore-binary"), file("root")}
	k.inherit(cmd)
	inheritRelay(cmd, relay)
	closeFiles, err := addCustomStorageFiles(context.Background(), cmd, execution, hostProc)
	if err != nil {
		t.Fatal(err)
	}
	defer closeFiles()

	// Each flag's file, in the order of the flags.
	want := []struct {
		flag string
		file *os.File
	}{
		{"--peer-sync-fd", k.nsrestore},
		{"--keep-plan-fd", k.plan},
		{"--hold-fd", k.hold.Files()[0]},
		{"--hold-fd", k.hold.Files()[1]},
		{"--relay-session-fd", relay.File},
		{"--pagebroker-socket-directory-fd", execution.SocketDirectory},
		{"--host-proc-fd", hostProc},
		{"--pagebroker-execution-fd", execution.Socket},
		// The cancellation pipe is made by addCustomStorageFiles.
		{"--cancel-fd", nil},
		{"--pagebroker-process-fd", execution.BrokerProcess},
	}
	numbers := make(map[int]string)
	next := 0
	for i := 1; i < len(cmd.Args)-1; i++ {
		if !strings.HasSuffix(cmd.Args[i], "-fd") {
			continue
		}
		if next == len(want) {
			t.Fatalf("nsrestore gets the descriptor flag %s, which the test does not know", cmd.Args[i])
		}
		expected := want[next]
		next++
		if cmd.Args[i] != expected.flag {
			t.Fatalf("descriptor flag %d is %s, want %s", next, cmd.Args[i], expected.flag)
		}
		number, err := strconv.Atoi(cmd.Args[i+1])
		if err != nil {
			t.Fatalf("%s %q is not a number", expected.flag, cmd.Args[i+1])
		}
		if other, taken := numbers[number]; taken {
			t.Errorf("%s and %s both name descriptor %d", other, expected.flag, number)
		}
		numbers[number] = expected.flag
		index := number - firstExtraFileDescriptor
		if index < 3 || index >= len(cmd.ExtraFiles) {
			t.Fatalf("%s names descriptor %d, which is none of the %d files that nsrestore inherits after the namespace files",
				expected.flag, number, len(cmd.ExtraFiles)-3)
		}
		if expected.file != nil && cmd.ExtraFiles[index] != expected.file {
			t.Errorf("%s names descriptor %d, which is %s, want %s",
				expected.flag, number, cmd.ExtraFiles[index].Name(), expected.file.Name())
		}
	}
	if next != len(want) {
		t.Errorf("nsrestore gets %d descriptor flags, want %d", next, len(want))
	}
	if len(numbers) != len(cmd.ExtraFiles)-3 {
		t.Errorf("the flags name %d descriptors, and nsrestore inherits %d files after the namespace files", len(numbers), len(cmd.ExtraFiles)-3)
	}
}

func TestKeptConnectionsLiftTheHoldUntilALiftSucceeds(t *testing.T) {
	for _, tc := range []struct {
		name string
		// barrierErr fails the wait for the other members, and liftErrs the
		// lifts, in order.
		barrierErr error
		liftErrs   []error
		// wantErr is the failure that the restore reports, if it fails.
		wantErr string
		// wantServeLifts is how often the hold was lifted by the time nsrestore
		// has its answer or its refusal, and wantLifts once the restore has
		// cleaned up as well.
		wantServeLifts, wantLifts int
		wantClosed                bool
	}{
		{name: "every member restored its sockets", wantServeLifts: 1, wantLifts: 1},
		{
			name:       "the restore failed before every member restored its sockets",
			barrierErr: errors.New("session failed"),
			wantErr:    "session failed",
			wantLifts:  1,
		},
		{
			name:           "the first lift failed",
			liftErrs:       []error{errors.New("detach failed")},
			wantErr:        "detach failed",
			wantServeLifts: 1,
			wantLifts:      2,
		},
		{
			name:     "detach fails again during cleanup",
			liftErrs: []error{errors.New("detach failed"), errors.New("detach failed")},
			wantErr:  "detach failed", wantServeLifts: 1, wantLifts: 2, wantClosed: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hold := &fakeHold{liftErrs: tc.liftErrs}
			lifted := make(chan int, 1)
			k := newTestKept(t, func(context.Context) error {
				// The hold is in place until every member restored its sockets.
				lifted <- hold.lifts
				return tc.barrierErr
			})
			k.connections = []criu.TCPConnection{keptConnection("100.66.1.10:40000", "100.66.2.20:6001")}
			k.hold = hold
			k.start(context.Background())
			continued := await(t, nsrestoreSide(k))
			err := k.wait(nil)
			if got := <-lifted; got != 0 {
				t.Fatalf("the hold was lifted %d times before the barrier, want it in place", got)
			}
			if tc.wantErr == "" {
				if continued != nil || err != nil {
					t.Fatalf("nsrestore's post-restore hook = %v and wait = %v, want the restore to continue", continued, err)
				}
			} else {
				// nsrestore gets no answer, so CRIU aborts before any task runs.
				if continued == nil {
					t.Error("nsrestore's post-restore hook succeeded, want it to abort the restore")
				}
				if StepOf(err) != StepKeepPeerConnections || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("wait = %v, want %q while keeping the connections", err, tc.wantErr)
				}
			}
			if hold.lifts != tc.wantServeLifts {
				t.Errorf("the hold was lifted %d times before the restore's cleanup, want %d", hold.lifts, tc.wantServeLifts)
			}

			// As the restore does once nsrestore has exited. This lifts a hold
			// that is still in place.
			k.close()
			if hold.closed != tc.wantClosed {
				t.Fatalf("closed=%v, want %v", hold.closed, tc.wantClosed)
			}
			if hold.lifts != tc.wantLifts {
				t.Fatalf("the hold was lifted %d times, want %d", hold.lifts, tc.wantLifts)
			}
		})
	}
}

// Once every member has restored its sockets, the agent turns keepalive back
// on for the connections that had it, in the processes of the cgroup that the
// hold is on. A process outside that cgroup is not looked at, though it is in
// the same network namespace and has the connection's socket.
func TestKeptConnectionsTurnKeepaliveBackOnInTheHoldsCgroup(t *testing.T) {
	for _, tc := range []struct {
		name string
		// pids are the processes of the hold's cgroup.
		pids          []int
		wantErr       string
		wantKeepalive int
	}{
		{name: "the process with the connection is in the cgroup", pids: []int{os.Getpid()}, wantKeepalive: 1},
		{
			name:    "the process with the connection is outside the cgroup",
			wantErr: "turn keepalive back on: found 0 of the 1 connections that had SO_KEEPALIVE",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			client, err := net.Dial("tcp4", listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			// As CRIU restores a kept connection: without keepalive.
			if err := client.(*net.TCPConn).SetKeepAlive(false); err != nil {
				t.Fatal(err)
			}
			had := keptConnection(client.LocalAddr().String(), client.RemoteAddr().String())
			had.KeepAlive = true
			cgroup := t.TempDir()
			var procs strings.Builder
			for _, pid := range tc.pids {
				procs.WriteString(strconv.Itoa(pid) + "\n")
			}
			if err := os.WriteFile(filepath.Join(cgroup, "cgroup.procs"), []byte(procs.String()), 0o600); err != nil {
				t.Fatal(err)
			}

			k := newTestKept(t, func(context.Context) error { return nil })
			k.connections, k.hold, k.cgroup = []criu.TCPConnection{had}, &fakeHold{}, cgroup
			k.start(context.Background())
			continued := await(t, nsrestoreSide(k))
			err = k.wait(nil)
			if errors.Is(err, unix.EPERM) {
				t.Skipf("pidfd_getfd is not permitted here: %v", err)
			}
			if tc.wantErr == "" {
				if continued != nil || err != nil {
					t.Fatalf("nsrestore's post-restore hook = %v and wait = %v, want the restore to continue", continued, err)
				}
			} else {
				if continued == nil {
					t.Error("nsrestore's post-restore hook succeeded, want it to abort the restore")
				}
				if StepOf(err) != StepKeepPeerConnections || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("wait = %v, want %q while keeping the connections", err, tc.wantErr)
				}
			}
			raw, err := client.(*net.TCPConn).SyscallConn()
			if err != nil {
				t.Fatal(err)
			}
			keepalive := -1
			if err := raw.Control(func(fd uintptr) {
				keepalive, _ = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_KEEPALIVE)
			}); err != nil {
				t.Fatal(err)
			}
			if keepalive != tc.wantKeepalive {
				t.Errorf("SO_KEEPALIVE of the connection is %d, want %d", keepalive, tc.wantKeepalive)
			}
		})
	}
}
