// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

// testSourceCgroup stands in for the cgroup of a test's source container.
const testSourceCgroup = "/sys/fs/cgroup/test-source"

// sourceHoldStubbed is set while a test has replaced the hold on a source's
// traffic.
var sourceHoldStubbed bool

// sourceHoldStub is what a test gave the capture in place of the hold on its
// source's traffic.
type sourceHoldStub struct {
	// steps gets "freeze" when the capture freezes the source, unless it is
	// nil, and freezeErr fails that freeze.
	steps     chan<- string
	freezeErr error
	hold      *fakeHold
	// keepalive is the keepalive of the source's sockets.
	keepalive *fakeKeepalive
	// sourceEnds lets the source end, once, when closed.
	sourceEnds chan struct{}
	// lifted is closed by the lift.
	lifted chan struct{}
}

// fakeKeepalive stands in for the keepalive of a source's sockets, which only
// a privileged process can change. The source has one socket with keepalive
// on. Turning it off records "keepalive off" on steps, unless it is nil,
// turning it back on in the source's sockets "keepalive on", and in the
// dump's images "fix images".
type fakeKeepalive struct {
	steps chan<- string
	// suspendErr fails turning keepalive off, and fixErr turning it back on
	// in the images.
	suspendErr, fixErr error
}

func (k *fakeKeepalive) record(step string) {
	if k.steps != nil {
		k.steps <- step
	}
}

func (k *fakeKeepalive) Sockets() map[uint32]criu.TCPConnection {
	return map[uint32]criu.TCPConnection{4242: {
		Local: netip.MustParseAddrPort("10.0.0.1:40000"), Remote: netip.MustParseAddrPort("10.0.0.2:7000"), KeepAlive: true,
	}}
}

func (k *fakeKeepalive) Resume() (int, error) {
	k.record("keepalive on")
	return 1, nil
}

// stubSourceHold replaces the hold on a source's traffic, and the freeze of a
// pod group member's source, until the test ends: the checks pass, the freeze
// records "freeze" and the install "hold" on steps, unless it is nil, and the
// source ends only once the test closes sourceEnds. The lift records "lift".
// The keepalive of the source's sockets is the stub's fakeKeepalive, which
// records on steps too.
func stubSourceHold(t *testing.T, steps chan<- string) *sourceHoldStub {
	t.Helper()
	originalCheck, originalHold, originalEnded := checkSourceHoldFunc, holdSourceFunc, sourceEndedFunc
	originalSuspend, originalTurnOn := suspendKeepaliveFunc, turnKeepaliveOnFunc
	originalCheckFreeze, originalFreeze := checkSourceFreezeFunc, freezeSourceFunc
	sourceHoldStubbed = true
	t.Cleanup(func() {
		checkSourceHoldFunc, holdSourceFunc, sourceEndedFunc = originalCheck, originalHold, originalEnded
		suspendKeepaliveFunc, turnKeepaliveOnFunc = originalSuspend, originalTurnOn
		checkSourceFreezeFunc, freezeSourceFunc = originalCheckFreeze, originalFreeze
		sourceHoldStubbed = false
	})
	stub := &sourceHoldStub{
		steps:     steps,
		keepalive: &fakeKeepalive{steps: steps}, sourceEnds: make(chan struct{}), lifted: make(chan struct{}),
	}
	checkSourceFreezeFunc = func(cgroupPath string) error {
		assert.Equal(t, testSourceCgroup, cgroupPath, "the cgroup the capture checks for its freeze")
		return nil
	}
	freezeSourceFunc = func(_ context.Context, cgroupPath string, timeout time.Duration) error {
		assert.Equal(t, testSourceCgroup, cgroupPath, "the cgroup the capture freezes")
		assert.Equal(t, sourceFreezeTimeout, timeout, "the time the freeze has")
		if stub.steps != nil {
			stub.steps <- "freeze"
		}
		return stub.freezeErr
	}
	suspendKeepaliveFunc = func(cgroupPath string) (suspendedKeepalive, error) {
		assert.Equal(t, testSourceCgroup, cgroupPath, "the cgroup whose sockets lose their keepalive")
		stub.keepalive.record("keepalive off")
		return stub.keepalive, stub.keepalive.suspendErr
	}
	turnKeepaliveOnFunc = func(_ string, sockets map[uint32]criu.TCPConnection) (int, error) {
		assert.Equal(t, stub.keepalive.Sockets(), sockets, "the sockets that get their keepalive back in the images")
		stub.keepalive.record("fix images")
		return len(sockets), stub.keepalive.fixErr
	}
	var lifted sync.Once
	stub.hold = &fakeHold{onLift: func() {
		if steps != nil {
			steps <- "lift"
		}
		lifted.Do(func() { close(stub.lifted) })
	}}
	checkSourceHoldFunc = func(cgroupPath string) error {
		assert.Equal(t, testSourceCgroup, cgroupPath, "the cgroup the capture checks")
		return nil
	}
	holdSourceFunc = func(cgroupPath string) (connectionHold, error) {
		assert.Equal(t, testSourceCgroup, cgroupPath, "the cgroup the capture holds")
		if steps != nil {
			steps <- "hold"
		}
		return stub.hold, nil
	}
	sourceEndedFunc = func(cgroupPath string) {
		assert.Equal(t, testSourceCgroup, cgroupPath, "the cgroup whose end the hold waits for")
		<-stub.sourceEnds
	}
	return stub
}

// assertHeldUntilTheSourceEnds checks that the hold is still in place, lets
// the source end, and waits for the lift.
func (s *sourceHoldStub) assertHeldUntilTheSourceEnds(t *testing.T) {
	t.Helper()
	select {
	case <-s.lifted:
		t.Fatal("the hold was lifted while the source had not ended")
	case <-time.After(peerDelay):
	}
	close(s.sourceEnds)
	s.awaitLift(t)
}

func (s *sourceHoldStub) awaitLift(t *testing.T) {
	t.Helper()
	select {
	case <-s.lifted:
	case <-time.After(5 * time.Second):
		t.Fatal("the hold was not lifted")
	}
}

// stubDump replaces the CRIU dump with one that records "dump" on steps and
// the network lock its options carry, and returns err.
func stubDump(t *testing.T, steps chan<- string, err error) *criurpc.CriuNetworkLockMethod {
	t.Helper()
	original := dumpCheckpointFunc
	t.Cleanup(func() { dumpCheckpointFunc = original })
	lock := new(criurpc.CriuNetworkLockMethod)
	dumpCheckpointFunc = func(_ context.Context, criuOpts *criurpc.CriuOpts, _ *types.CRIUSettings, _ *types.CheckpointManifest,
		_ *types.CheckpointContainerSnapshot, _ string, _ *checkpointPhaseTimings, _ logr.Logger,
	) error {
		*lock = criuOpts.GetNetworkLock()
		steps <- "dump"
		return err
	}
	return lock
}

// A member of a pod group freezes its source once every member has arrived at
// net-freeze, holds its traffic, turns the keepalive of its sockets off, and
// dumps only once every member holds. The hold then stays until the member's
// source has ended, whether the dump succeeded or failed. A dump that
// succeeded gets the keepalive back in its images. The sockets of a member
// whose capture failed do not get it back: the agent terminates that member.
func TestGroupCheckpointHoldsItsTrafficUntilItsSourceEnds(t *testing.T) {
	for _, tc := range []struct {
		name string
		// peerFails makes the peer fail instead of arriving at net-held.
		peerFails bool
		dumpErr   error
		wantSteps []string
		wantStep  Step
	}{
		{
			name:      "the dump succeeds",
			wantSteps: []string{"record", "freeze", "hold", "keepalive off", "the peer arrives at net-held", "dump", "fix images"},
		},
		{
			name:      "the dump fails",
			dumpErr:   failStep(StepDumpCRIU, errors.New("the dump failed")),
			wantSteps: []string{"record", "freeze", "hold", "keepalive off", "the peer arrives at net-held", "dump"},
			wantStep:  StepDumpCRIU,
		},
		{
			name:      "the peer fails instead of holding its traffic",
			peerFails: true,
			wantSteps: []string{"record", "freeze", "hold", "keepalive off", "the peer fails"},
			wantStep:  StepGroupBarrier,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			member, peer := joinMembers(t)
			steps := make(chan string, 8)
			letGo := make(chan struct{})
			peerEnded := runLatePeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")},
				tc.peerFails, letGo, steps, group.NetHeld, group.NetFreeze, group.NetHeld)
			socket := serveCheckpointStaging(t, t.TempDir())
			held := make(chan struct{})
			stub := stubSourceHold(t, nil)
			// Not the lift, which comes after the steps are read.
			stub.steps, stub.keepalive.steps = steps, steps
			install, suspend := holdSourceFunc, suspendKeepaliveFunc
			holdSourceFunc = func(cgroupPath string) (connectionHold, error) {
				steps <- "hold"
				return install(cgroupPath)
			}
			suspendKeepaliveFunc = func(cgroupPath string) (suspendedKeepalive, error) {
				defer close(held)
				return suspend(cgroupPath)
			}
			lock := stubDump(t, steps, tc.dumpErr)
			cfg := &types.AgentConfig{
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
			}
			req := CheckpointRequest{
				ContentUID: "content-uid", ContainerName: "main", PodIP: "10.0.0.1", Group: member,
				RecordMemberStarted: func(context.Context) error {
					steps <- "record"
					return nil
				},
			}
			var err error
			returned := make(chan struct{})
			go func() {
				defer close(returned)
				// The lift logs after the test may have ended.
				_, err = checkpoint(groupTestContext(t), nil, logr.Discard(), req, cfg, inspectNothing(t))
			}()

			holdPeer(t, held, returned, letGo)
			<-returned

			assert.Equal(t, tc.wantStep, StepOf(err), "%v", err)
			switch {
			case tc.peerFails:
				require.ErrorIs(t, err, &session.AbortError{Reason: session.ReasonMemberFailed})
			case tc.dumpErr != nil:
				require.ErrorIs(t, (<-peerEnded).err, &session.AbortError{Reason: session.ReasonMemberFailed})
				assert.Equal(t, criurpc.CriuNetworkLockMethod_SKIP, *lock, "the dump's network lock")
			default:
				require.NoError(t, err)
				// As the member's caller does once its part succeeded.
				require.NoError(t, member.Leave(groupTestContext(t)))
				require.NoError(t, (<-peerEnded).err)
				assert.Equal(t, criurpc.CriuNetworkLockMethod_SKIP, *lock, "the dump's network lock")
			}
			assert.Equal(t, tc.wantSteps, received(steps))
			stub.assertHeldUntilTheSourceEnds(t)
			assert.Equal(t, 1, stub.hold.lifts)
		})
	}
}

// A session reports the release of net-held, as of any barrier, even to a
// capture whose context has ended since. A member whose capture ended as
// net-held released is frozen and holds its traffic by then, and stops before
// its first dump. The hold stays until the source has ended.
func TestGroupCheckpointThatEndsAsNetHeldReleasesNeverDumps(t *testing.T) {
	ctx, endCapture := context.WithCancel(groupTestContext(t))
	defer endCapture()
	member, peer := joinMembersOver(t, time.Now().Add(time.Hour), func(s coordinator.Session) coordinator.Session {
		return endsAtBarrier{Session: s, barrier: group.NetHeld, end: endCapture}
	})
	peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze, group.NetHeld)
	socket := serveCheckpointStaging(t, t.TempDir())
	steps := make(chan string, 8)
	stub := stubSourceHold(t, nil)
	// Not the lift, which comes after the steps are read.
	stub.steps, stub.keepalive.steps = steps, steps
	install := holdSourceFunc
	holdSourceFunc = func(cgroupPath string) (connectionHold, error) {
		steps <- "hold"
		return install(cgroupPath)
	}
	stubDump(t, steps, nil)
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
	}
	req := CheckpointRequest{ContentUID: "content-uid", ContainerName: "main", PodIP: "10.0.0.1", Group: member}
	// The lift logs after the test may have ended.
	_, err := checkpoint(ctx, nil, logr.Discard(), req, cfg, inspectNothing(t))

	assert.Equal(t, StepGroupBarrier, StepOf(err), "%v", err)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, (<-peerEnded).err, &session.AbortError{Reason: session.ReasonMemberFailed})
	assert.Equal(t, []string{"freeze", "hold", "keepalive off"}, received(steps))
	stub.assertHeldUntilTheSourceEnds(t)
	assert.Equal(t, 1, stub.hold.lifts)
}

// A member whose source cannot be frozen fails before anything holds its
// traffic, and never dumps. The failed freeze has left the source running.
func TestGroupCheckpointFailsWhenItCannotFreezeItsSource(t *testing.T) {
	member, peer := joinMembers(t)
	peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze, group.NetHeld)
	socket := serveCheckpointStaging(t, t.TempDir())
	steps := make(chan string, 8)
	stub := stubSourceHold(t, steps)
	stub.freezeErr = errors.New("freeze the cgroup: the kernel did not freeze every task within 10s")
	stubDump(t, steps, nil)
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
	}
	req := CheckpointRequest{ContentUID: "content-uid", ContainerName: "main", PodIP: "10.0.0.1", Group: member}
	_, err := checkpoint(groupTestContext(t), nil, testr.New(t), req, cfg, inspectNothing(t))

	assert.Equal(t, StepFreezeSource, StepOf(err), "%v", err)
	require.ErrorContains(t, err, "the kernel did not freeze every task")
	require.ErrorIs(t, (<-peerEnded).err, &session.AbortError{Reason: session.ReasonMemberFailed})
	assert.Equal(t, []string{"freeze"}, received(steps))
}

// A member whose source's cgroup cannot be frozen is refused before the
// attempt commits.
func TestGroupCheckpointRefusesASourceItCannotFreeze(t *testing.T) {
	member, peer := joinMembers(t)
	peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze)
	socket := serveCheckpointStaging(t, t.TempDir())
	stubSourceHold(t, nil)
	checkSourceFreezeFunc = func(string) error { return errors.New("the cgroup cannot be frozen: no cgroup.freeze") }
	stubCapture(t, func(*types.CheckpointManifest) (*checkpointPhaseTimings, error) {
		t.Error("the capture went on past its admission")
		return nil, errors.New("stop")
	})
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
	}
	req := CheckpointRequest{ContentUID: "content-uid", ContainerName: "main", PodIP: "10.0.0.1", Group: member}
	_, err := checkpoint(groupTestContext(t), nil, testr.New(t), req, cfg, inspectNothing(t))

	assert.Equal(t, StepAdmitGroup, StepOf(err), "%v", err)
	require.ErrorContains(t, err, "the cgroup cannot be frozen")
	outcome := <-peerEnded
	assert.False(t, outcome.committed, "whether the peer passed the admitted barrier")
	require.ErrorIs(t, outcome.err, &session.AbortError{Reason: session.ReasonRefused})
}

// A member whose source's cgroup cannot hold its traffic is refused before
// the attempt commits.
func TestGroupCheckpointRefusesASourceWhoseTrafficItCannotHold(t *testing.T) {
	for name, tc := range map[string]struct {
		cgroupPath string
		wantErr    string
	}{
		"the cgroup is not known": {
			wantErr: "the cgroup of the source Pod's container is not known",
		},
		"the cgroup cannot hold": {
			cgroupPath: testSourceCgroup,
			wantErr:    "check that the cgroup can hold connections",
		},
	} {
		t.Run(name, func(t *testing.T) {
			member, peer := joinMembers(t)
			peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze)
			socket := serveCheckpointStaging(t, t.TempDir())
			stubSourceHold(t, nil)
			checkSourceHoldFunc = func(string) error { return errors.New("check that the cgroup can hold connections: no BPF") }
			stubCapture(t, func(*types.CheckpointManifest) (*checkpointPhaseTimings, error) {
				t.Error("the capture went on past its admission")
				return nil, errors.New("stop")
			})
			cfg := &types.AgentConfig{
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
			}
			req := CheckpointRequest{ContentUID: "content-uid", ContainerName: "main", PodIP: "10.0.0.1", Group: member}
			inspect := inspectNothing(t)
			_, err := checkpoint(groupTestContext(t), nil, testr.New(t), req, cfg,
				func(ctx context.Context, rt snapshotruntime.Runtime, log logr.Logger, req CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
					state, duration, err := inspect(ctx, rt, log, req)
					state.HostCgroupPath = tc.cgroupPath
					return state, duration, err
				})

			assert.Equal(t, StepAdmitGroup, StepOf(err), "%v", err)
			require.ErrorContains(t, err, tc.wantErr)
			outcome := <-peerEnded
			assert.False(t, outcome.committed, "whether the peer passed the admitted barrier")
			require.ErrorIs(t, outcome.err, &session.AbortError{Reason: session.ReasonRefused})
		})
	}
}

// A Pod captured on its own holds its traffic, and skips CRIU's network lock,
// only when CRIU would lock with rules in the node's firewall. Its sockets are
// without keepalive while it is held: a dump that succeeded gets the
// keepalive back in its images, and a source that a failed dump resumed gets
// it back in its sockets, before the hold is lifted. The agent never freezes
// it: CRIU does, for each dump. A Pod on the Pod network gets none of this: the
// agent leaves its traffic and its keepalive alone, and CRIU locks its
// network.
func TestCheckpointHoldsTheTrafficOfAHostNetworkPodThatKeepsItsConnections(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		hostNetwork, tcpEstablished bool
		dumpErr                     error
		// retries is how often the capture may repeat a failed dump.
		retries   int
		wantSteps []string
		wantLock  criurpc.CriuNetworkLockMethod
		// wantHeldUntilTheSourceEnds is whether the hold waits for the source
		// to end. Otherwise it is lifted by the time the capture returns.
		wantHeldUntilTheSourceEnds bool
	}{
		{
			name:        "a hostNetwork Pod that keeps its connections",
			hostNetwork: true, tcpEstablished: true,
			wantSteps:                  []string{"hold", "keepalive off", "dump", "fix images", "lift"},
			wantLock:                   criurpc.CriuNetworkLockMethod_SKIP,
			wantHeldUntilTheSourceEnds: true,
		},
		{
			name:        "a hostNetwork Pod that keeps its connections, whose dump fails and resumes it",
			hostNetwork: true, tcpEstablished: true,
			dumpErr:   failStep(StepDumpCRIU, errors.New("the dump failed")),
			wantSteps: []string{"hold", "keepalive off", "dump", "keepalive on", "lift"},
			wantLock:  criurpc.CriuNetworkLockMethod_SKIP,
		},
		{
			name:        "a hostNetwork Pod that keeps its connections, whose dump is repeated",
			hostNetwork: true, tcpEstablished: true,
			dumpErr: failStep(StepDumpCRIU, errors.New("the dump failed")),
			retries: 1,
			wantSteps: []string{
				"hold", "keepalive off", "dump", "keepalive on", "lift",
				"hold", "keepalive off", "dump", "keepalive on", "lift",
			},
			wantLock: criurpc.CriuNetworkLockMethod_SKIP,
		},
		{
			name:           "a Pod on the Pod network",
			tcpEstablished: true,
			wantSteps:      []string{"dump"},
			wantLock:       criurpc.CriuNetworkLockMethod_IPTABLES,
		},
		{
			name:        "a hostNetwork Pod that keeps no connection",
			hostNetwork: true,
			wantSteps:   []string{"dump"},
			wantLock:    criurpc.CriuNetworkLockMethod_IPTABLES,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			socket := serveCheckpointStaging(t, t.TempDir())
			steps := make(chan string, 16)
			stub := stubSourceHold(t, steps)
			lock := stubDump(t, steps, tc.dumpErr)
			cfg := &types.AgentConfig{
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
				CRIU:       types.CRIUSettings{TcpEstablished: tc.tcpEstablished},
			}
			req := CheckpointRequest{
				ContentUID: "content-uid", ContainerName: "main", PodIP: "10.0.0.1", HostNetwork: tc.hostNetwork,
				DumpRetriesRemaining: tc.retries,
			}
			// A capture that may repeat records the process tree, and repeats
			// while the tree is still dumpable.
			originalSnapshot, originalDumpable, originalDelay := snapshotTreeFunc, dumpableFunc, dumpRetryInitialDelay
			t.Cleanup(func() {
				snapshotTreeFunc, dumpableFunc, dumpRetryInitialDelay = originalSnapshot, originalDumpable, originalDelay
			})
			snapshotTreeFunc = func(string, []int) (snapshotruntime.TreeSnapshot, error) {
				return snapshotruntime.TreeSnapshot{1: 1}, nil
			}
			dumpableFunc = func(string, snapshotruntime.TreeSnapshot) (bool, string) { return true, "" }
			dumpRetryInitialDelay = time.Millisecond
			// The lift logs after the test may have ended.
			_, err := checkpoint(context.Background(), nil, logr.Discard(), req, cfg, inspectNothing(t))

			if tc.dumpErr == nil {
				require.NoError(t, err)
			} else {
				assert.Equal(t, StepDumpCRIU, StepOf(err), "%v", err)
			}
			assert.Equal(t, tc.wantLock, *lock, "the dump's network lock")
			if tc.wantHeldUntilTheSourceEnds {
				stub.assertHeldUntilTheSourceEnds(t)
			}
			assert.Equal(t, tc.wantSteps, received(steps))
		})
	}
}

// A Pod captured on its own whose traffic cannot be held is refused before
// the capture touches it.
func TestCheckpointRefusesAHostNetworkPodWhoseTrafficItCannotHold(t *testing.T) {
	socket := serveCheckpointStaging(t, t.TempDir())
	stubSourceHold(t, nil)
	checkSourceHoldFunc = func(string) error { return errors.New("check that the cgroup can hold connections: no BPF") }
	stubCapture(t, func(*types.CheckpointManifest) (*checkpointPhaseTimings, error) {
		t.Error("the capture went on past the refusal")
		return nil, errors.New("stop")
	})
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
		CRIU:       types.CRIUSettings{TcpEstablished: true},
	}
	req := CheckpointRequest{ContentUID: "content-uid", ContainerName: "main", PodIP: "10.0.0.1", HostNetwork: true}
	_, err := checkpoint(context.Background(), nil, testr.New(t), req, cfg, inspectNothing(t))

	assert.Equal(t, StepHoldSourceTraffic, StepOf(err), "%v", err)
	_, suspended := SuspendedSourceOf(err)
	assert.False(t, suspended, "whether the refusal reports a suspended source")
}

// A capture that cannot turn the keepalive of its source's sockets off fails
// before the dump, and one that cannot turn it back on in the images fails
// after it. A Pod captured on its own, which lives on when the dump has not
// run, gets back in its sockets what was turned off.
func TestCheckpointFailsWhenItCannotChangeItsSourcesKeepalive(t *testing.T) {
	for _, tc := range []struct {
		name               string
		group              bool
		suspendErr, fixErr error
		wantSteps          []string
		wantStep           Step
		wantErr            string
		// wantHeldUntilTheSourceEnds is whether the hold waits for the source
		// to end. Otherwise it is lifted by the time the capture returns.
		wantHeldUntilTheSourceEnds bool
	}{
		{
			name:       "a hostNetwork Pod whose keepalive cannot be turned off",
			suspendErr: errors.New("copy fd 7 of 1234: operation not permitted"),
			wantSteps:  []string{"hold", "keepalive off", "keepalive on", "lift"},
			wantStep:   StepHoldSourceTraffic,
			wantErr:    "turn keepalive off on the source container's TCP sockets: copy fd 7 of 1234: operation not permitted",
		},
		{
			name:                       "a hostNetwork Pod whose images cannot be rewritten",
			fixErr:                     errors.New("failed to replace files.img"),
			wantSteps:                  []string{"hold", "keepalive off", "dump", "fix images", "lift"},
			wantErr:                    "turn keepalive back on in the checkpoint's images: failed to replace files.img",
			wantHeldUntilTheSourceEnds: true,
		},
		{
			name:                       "a pod group member whose keepalive cannot be turned off",
			group:                      true,
			suspendErr:                 errors.New("copy fd 7 of 1234: operation not permitted"),
			wantSteps:                  []string{"freeze", "hold", "keepalive off", "lift"},
			wantStep:                   StepHoldSourceTraffic,
			wantErr:                    "turn keepalive off on the source container's TCP sockets: copy fd 7 of 1234: operation not permitted",
			wantHeldUntilTheSourceEnds: true,
		},
		{
			name:                       "a pod group member whose images cannot be rewritten",
			group:                      true,
			fixErr:                     errors.New("failed to replace files.img"),
			wantSteps:                  []string{"freeze", "hold", "keepalive off", "dump", "fix images", "lift"},
			wantErr:                    "turn keepalive back on in the checkpoint's images: failed to replace files.img",
			wantHeldUntilTheSourceEnds: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			socket := serveCheckpointStaging(t, t.TempDir())
			steps := make(chan string, 8)
			stub := stubSourceHold(t, steps)
			stub.keepalive.suspendErr, stub.keepalive.fixErr = tc.suspendErr, tc.fixErr
			stubDump(t, steps, nil)
			cfg := &types.AgentConfig{
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
				CRIU:       types.CRIUSettings{TcpEstablished: !tc.group},
			}
			req := CheckpointRequest{ContentUID: "content-uid", ContainerName: "main", PodIP: "10.0.0.1", HostNetwork: !tc.group}
			var peerEnded <-chan peerOutcome
			if tc.group {
				var peer *group.Member
				req.Group, peer = joinMembers(t)
				peerEnded = runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze, group.NetHeld)
			}
			// The lift logs after the test may have ended.
			_, err := checkpoint(groupTestContext(t), nil, logr.Discard(), req, cfg, inspectNothing(t))

			require.ErrorContains(t, err, tc.wantErr)
			assert.Equal(t, tc.wantStep, StepOf(err))
			if tc.group {
				require.ErrorIs(t, (<-peerEnded).err, &session.AbortError{Reason: session.ReasonMemberFailed})
			}
			if tc.wantHeldUntilTheSourceEnds {
				// The lift is the last step, and comes once the source ended.
				select {
				case <-stub.lifted:
					t.Fatal("the hold was lifted while the source had not ended")
				case <-time.After(peerDelay):
				}
				close(stub.sourceEnds)
			}
			stub.awaitLift(t)
			assert.Equal(t, tc.wantSteps, received(steps))
		})
	}
}

func TestAwaitSourceEnd(t *testing.T) {
	cgroup := t.TempDir()
	events := filepath.Join(cgroup, "cgroup.events")
	require.NoError(t, os.WriteFile(events, []byte("populated 1\nfrozen 0\n"), 0o600))
	ended := make(chan struct{})
	go func() {
		awaitSourceEnd(cgroup)
		close(ended)
	}()
	select {
	case <-ended:
		t.Fatal("the source ended while its cgroup had a process")
	case <-time.After(3 * sourceEndPollInterval):
	}
	require.NoError(t, os.WriteFile(events, []byte("populated 0\nfrozen 0\n"), 0o600))
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("the source did not end once its cgroup had no process")
	}

	// A cgroup that is gone has no process either.
	awaitSourceEnd(filepath.Join(cgroup, "removed"))
}
