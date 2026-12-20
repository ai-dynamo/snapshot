// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/tcphold"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/coordinatortest"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

// testSourceCgroup stands in for the cgroup of a test's source container.
const testSourceCgroup = "/sys/fs/cgroup/test-source"

type sourceHoldStub struct {
	steps         chan<- string
	freezeErr     error
	attachErr     error
	suspendErr    error
	unmatchedOnly bool
	fixErr        error
	// sourceEnds closes once, through endSource, when the source ends.
	sourceEnds chan struct{}
	endOnce    sync.Once
	lifted     chan struct{}
	installed  atomic.Bool
	hold       *fakeHold
}

// endSource lets the source end. Calling it again has no effect.
func (s *sourceHoldStub) endSource() { s.endOnce.Do(func() { close(s.sourceEnds) }) }

func stubSourceHold(t *testing.T, steps chan<- string) *sourceHoldStub {
	t.Helper()
	originalCheck, originalHold, originalEnded := checkSourceHoldFunc, installSourceHoldFunc, sourceEndedFunc
	originalSuspend, originalValidate := suspendSelectedFunc, validateDumpedConnectionsFunc
	originalCheckFreeze, originalFreeze, originalInventory := checkSourceFreezeFunc, freezeSourceFunc, inventorySourceFunc
	stub := &sourceHoldStub{steps: steps, sourceEnds: make(chan struct{}), lifted: make(chan struct{})}
	t.Cleanup(func() {
		// A capture that installed the hold releases it once the source ends.
		// End the source and wait for that release, so it does not outlive the
		// test.
		stub.endSource()
		if stub.installed.Load() {
			stub.awaitLift(t)
		}
		checkSourceHoldFunc, installSourceHoldFunc, sourceEndedFunc = originalCheck, originalHold, originalEnded
		suspendSelectedFunc, validateDumpedConnectionsFunc = originalSuspend, originalValidate
		checkSourceFreezeFunc, freezeSourceFunc, inventorySourceFunc = originalCheckFreeze, originalFreeze, originalInventory
	})
	record := func(step string) {
		if stub.steps != nil {
			stub.steps <- step
		}
	}
	checkSourceFreezeFunc = func(string) error { return nil }
	checkSourceHoldFunc = func(string) error { return nil }
	freezeSourceFunc = func(_ context.Context, path string, timeout time.Duration) error {
		assert.Equal(t, testSourceCgroup, path)
		assert.Equal(t, sourceFreezeTimeout, timeout)
		record("freeze")
		return stub.freezeErr
	}
	a, b := netip.MustParseAddrPort("127.0.0.1:40000"), netip.MustParseAddrPort("127.0.0.1:7000")
	local := []tcphold.OwnedSocket{
		{TCPConnection: criu.TCPConnection{Local: a, Remote: b, KeepAlive: true}, Inode: 42},
		{TCPConnection: criu.TCPConnection{Local: b, Remote: a}, Inode: 43},
	}
	inventorySourceFunc = func(context.Context, string, int) ([]tcphold.OwnedSocket, error) {
		record("inventory")
		sidecar := tcphold.OwnedSocket{Inode: 44, TCPConnection: criu.TCPConnection{
			Local: netip.MustParseAddrPort("10.0.0.1:40001"), Remote: netip.MustParseAddrPort("10.0.0.2:7000"), KeepAlive: true,
		}}
		if stub.unmatchedOnly {
			return []tcphold.OwnedSocket{sidecar}, nil
		}
		return append(slices.Clone(local), sidecar), nil
	}
	stub.hold = &fakeHold{onLift: func() { close(stub.lifted) }}
	installSourceHoldFunc = func(path string, held []tcphold.OwnedSocket) (sourceHold, error) {
		assert.Equal(t, testSourceCgroup, path)
		assert.ElementsMatch(t, local, held)
		record("hold")
		if stub.attachErr != nil {
			return nil, stub.attachErr
		}
		stub.installed.Store(true)
		return closeLifts{stub.hold}, nil
	}
	suspendSelectedFunc = func(ctx context.Context, path string, rootPID int, selected []tcphold.OwnedSocket) error {
		assert.Equal(t, testSourceCgroup, path)
		assert.ElementsMatch(t, local, selected)
		record("keepalive off")
		return stub.suspendErr
	}
	validateDumpedConnectionsFunc = func(_ string, frozen criu.FrozenConnections) error {
		if stub.unmatchedOnly {
			assert.Empty(t, frozen.Selected)
			assert.Contains(t, frozen.Candidates, uint32(44))
		} else {
			assert.Equal(t, map[uint32]criu.TCPConnection{42: local[0].TCPConnection, 43: local[1].TCPConnection}, frozen.Selected)
		}
		record("fix images")
		return stub.fixErr
	}
	sourceEndedFunc = func(logr.Logger, string) { <-stub.sourceEnds }
	return stub
}

// closeLifts reports a close as a lift, as closing a source hold lifts it.
type closeLifts struct{ *fakeHold }

func (h closeLifts) Close() { _ = h.Lift() }

// assertHeldUntilTheSourceEnds checks that the hold is still in place, lets
// the source end, and waits for the lift.
func (s *sourceHoldStub) assertHeldUntilTheSourceEnds(t *testing.T) {
	t.Helper()
	select {
	case <-s.lifted:
		t.Fatal("the hold was lifted while the source had not ended")
	case <-time.After(peerDelay):
	}
	s.endSource()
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
		name   string
		fixErr error
		// peerFails makes the peer fail instead of arriving at net-held.
		peerFails bool
		dumpErr   error
		wantSteps []string
		wantStep  Step
	}{
		{
			name:      "the dump succeeds",
			wantSteps: []string{"record", "freeze", "inventory", "hold", "keepalive off", "the peer arrives at net-held", "dump", "fix images"},
		},
		{
			name:      "the dump fails",
			dumpErr:   failStep(StepDumpCRIU, errors.New("the dump failed")),
			wantSteps: []string{"record", "freeze", "inventory", "hold", "keepalive off", "the peer arrives at net-held", "dump"},
			wantStep:  StepDumpCRIU,
		},
		{
			name:      "the image lost a selected socket",
			fixErr:    errors.New("missing selected socket"),
			wantSteps: []string{"record", "freeze", "inventory", "hold", "keepalive off", "the peer arrives at net-held", "dump", "fix images"},
			wantStep:  StepDumpCRIU,
		},
		{
			name:      "the peer fails instead of holding its traffic",
			peerFails: true,
			wantSteps: []string{"record", "freeze", "inventory", "hold", "keepalive off", "the peer fails"},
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
			stub := stubSourceHold(t, steps)
			stub.fixErr = tc.fixErr
			suspend := suspendSelectedFunc
			suspendSelectedFunc = func(ctx context.Context, path string, rootPID int, selected []tcphold.OwnedSocket) error {
				defer close(held)
				return suspend(ctx, path, rootPID, selected)
			}
			lock := stubDump(t, steps, tc.dumpErr)
			cfg := &types.AgentConfig{
				CRIU:       types.CRIUSettings{TcpEstablished: true},
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
			}
			req := CheckpointRequest{
				ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member,
				RecordStarted: func(context.Context) error {
					steps <- "record"
					return nil
				},
			}
			var err error
			returned := make(chan struct{})
			go func() {
				defer close(returned)
				// The lift logs after the test may have ended.
				_, err = checkpoint(groupTestContext(t), checkpointImageRuntime{}, logr.Discard(), req, cfg, inspectNothing(t))
			}()

			holdPeer(t, held, returned, letGo)
			<-returned

			assert.Equal(t, tc.wantStep, StepOf(err), "%v", err)
			switch {
			case tc.peerFails:
				require.ErrorIs(t, err, &session.AbortError{Reason: session.ReasonMemberFailed})
			case tc.dumpErr != nil || tc.fixErr != nil:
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
	member, peer := joinMembersOver(t, coordinatortest.Start(t), time.Now().Add(time.Hour), func(s coordinator.Session) coordinator.Session {
		return changeDuringGroupWait(s, group.NetHeld, endCapture)
	})
	peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze, group.NetHeld)
	socket := serveCheckpointStaging(t, t.TempDir())
	steps := make(chan string, 8)
	stub := stubSourceHold(t, steps)
	stubDump(t, steps, nil)
	cfg := &types.AgentConfig{
		CRIU:       types.CRIUSettings{TcpEstablished: true},
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
	}
	req := CheckpointRequest{ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member}
	// The lift logs after the test may have ended.
	_, err := checkpoint(ctx, checkpointImageRuntime{}, logr.Discard(), req, cfg, inspectNothing(t))

	assert.Equal(t, StepGroupBarrier, StepOf(err), "%v", err)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, (<-peerEnded).err, &session.AbortError{Reason: session.ReasonMemberFailed})
	assert.Equal(t, []string{"freeze", "inventory", "hold", "keepalive off"}, received(steps))
	stub.assertHeldUntilTheSourceEnds(t)
	assert.Equal(t, 1, stub.hold.lifts)
}

// A member that keeps no TCP connection holds nothing, so its dump keeps
// CRIU's network lock.
func TestGroupCheckpointThatHoldsNothingKeepsCRIUsNetworkLock(t *testing.T) {
	for _, tc := range []struct {
		name string
		keep bool
		want []string
	}{
		{"TCP preservation disabled", false, []string{"dump"}},
		{"only an unmatched peer socket", true, []string{"freeze", "inventory", "dump", "fix images"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			member, peer := joinMembers(t)
			peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze, group.NetHeld)
			socket := serveCheckpointStaging(t, t.TempDir())
			steps := make(chan string, 8)
			stubSourceHold(t, steps).unmatchedOnly = true
			lock := stubDump(t, steps, nil)
			cfg := &types.AgentConfig{
				CRIU:       types.CRIUSettings{TcpEstablished: tc.keep, ManageCgroupsMode: "ignore"},
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
			}
			req := CheckpointRequest{ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member}
			_, err := checkpoint(groupTestContext(t), checkpointImageRuntime{}, testr.New(t), req, cfg, inspectNothing(t))

			require.NoError(t, err)
			require.NoError(t, member.Leave(groupTestContext(t)))
			require.NoError(t, (<-peerEnded).err)
			assert.Equal(t, tc.want, received(steps))
			assert.NotEqual(t, criurpc.CriuNetworkLockMethod_SKIP, *lock, "the dump's network lock")
		})
	}
}

func TestGroupCheckpointFailsBeforeAnyDumpWhenNetworkPreparationFails(t *testing.T) {
	for _, tc := range []struct {
		name, mode, wantError string
		attachErr, suspendErr error
		wantSteps             []string
	}{
		{
			name: "restore cannot protect the selected connections", mode: "ignore", wantError: "manageCgroupsMode",
			wantSteps: []string{"freeze", "inventory"},
		},
		{
			name: "attach fails after preflight", attachErr: errors.New("attach failed"), wantError: "attach failed",
			wantSteps: []string{"freeze", "inventory", "hold"},
		},
		{
			name: "keepalive fails after attach", suspendErr: errors.New("keepalive failed"), wantError: "keepalive failed",
			wantSteps: []string{"freeze", "inventory", "hold", "keepalive off"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			member, peer := joinMembersOver(t, coordinatortest.Start(t), time.Now().Add(time.Hour), func(s coordinator.Session) coordinator.Session {
				return changeDuringGroupWait(s, group.NetHeld, func() { t.Error("failed member reached net-held") })
			})
			peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze, group.NetHeld)
			steps := make(chan string, 8)
			stub := stubSourceHold(t, steps)
			stub.attachErr, stub.suspendErr = tc.attachErr, tc.suspendErr
			stubDump(t, steps, nil)
			cfg := &types.AgentConfig{
				CRIU:       types.CRIUSettings{TcpEstablished: true, ManageCgroupsMode: tc.mode},
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: serveCheckpointStaging(t, t.TempDir())},
			}
			req := CheckpointRequest{ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member}
			// The lift logs after the test may have ended.
			_, err := checkpoint(groupTestContext(t), checkpointImageRuntime{}, logr.Discard(), req, cfg, inspectNothing(t))
			require.ErrorContains(t, err, tc.wantError)
			assert.Equal(t, StepHoldSourceTraffic, StepOf(err))
			require.ErrorIs(t, (<-peerEnded).err, &session.AbortError{Reason: session.ReasonMemberFailed})
			assert.Equal(t, tc.wantSteps, received(steps))
			if tc.suspendErr != nil {
				stub.assertHeldUntilTheSourceEnds(t)
				assert.Equal(t, 1, stub.hold.lifts)
			} else {
				assert.False(t, stub.installed.Load())
			}
		})
	}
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
		CRIU:       types.CRIUSettings{TcpEstablished: true},
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
	}
	req := CheckpointRequest{ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member}
	_, err := checkpoint(groupTestContext(t), checkpointImageRuntime{}, testr.New(t), req, cfg, inspectNothing(t))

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
		CRIU:       types.CRIUSettings{TcpEstablished: true},
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
	}
	req := CheckpointRequest{ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member}
	_, err := checkpoint(groupTestContext(t), checkpointImageRuntime{}, testr.New(t), req, cfg, inspectNothing(t))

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
				CRIU:       types.CRIUSettings{TcpEstablished: true},
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
			}
			req := CheckpointRequest{ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member}
			inspect := inspectNothing(t)
			_, err := checkpoint(groupTestContext(t), checkpointImageRuntime{}, testr.New(t), req, cfg,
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

func TestSourceSelectionAcrossTwoFrozenMemberInventories(t *testing.T) {
	left, right := joinMembers(t)
	ctx := groupTestContext(t)
	socket := func(inode uint32, local, remote string) tcphold.OwnedSocket {
		return tcphold.OwnedSocket{Inode: inode, TCPConnection: criu.TCPConnection{
			Local: netip.MustParseAddrPort(local), Remote: netip.MustParseAddrPort(remote),
		}}
	}
	crossLeft := socket(1, "10.0.0.1:3000", "10.0.0.2:4000")
	crossRight := socket(2, "10.0.0.2:4000", "10.0.0.1:3000")
	// These two sockets in different Pod namespaces have reversed loopback
	// tuples. Their actual peers live outside the captured containers.
	loopLeft := socket(3, "127.0.0.1:5000", "127.0.0.1:6000")
	loopRight := socket(4, "127.0.0.1:6000", "127.0.0.1:5000")
	internalClient := socket(7, "127.0.0.1:5001", "127.0.0.1:6001")
	internalServer := socket(8, "127.0.0.1:6001", "127.0.0.1:5001")
	leftSockets := []tcphold.OwnedSocket{crossLeft, loopLeft, internalClient, internalServer,
		socket(5, "10.0.0.1:3001", "10.0.0.2:4000"), // same peer IP, different socket
		socket(6, "10.0.0.1:3002", "10.0.0.9:9000"), // external service
	}
	originalFreeze, originalInventory := freezeSourceFunc, inventorySourceFunc
	t.Cleanup(func() { freezeSourceFunc, inventorySourceFunc = originalFreeze, originalInventory })
	freezeSourceFunc = func(context.Context, string, time.Duration) error { return nil }
	inventorySourceFunc = func(_ context.Context, cgroup string, _ int) ([]tcphold.OwnedSocket, error) {
		if cgroup == "left" {
			return leftSockets, nil
		}
		return []tcphold.OwnedSocket{crossRight, loopRight}, nil
	}

	var rightSelected sourceConnections
	done := make(chan error, 1)
	go func() {
		err := right.Admit(ctx, group.Admission{PodIP: crossRight.Local.Addr()})
		if err == nil {
			rightSelected, err = selectSourceConnections(ctx, right, true, "right", 22)
		}
		done <- err
	}()
	require.NoError(t, left.Admit(ctx, group.Admission{PodIP: crossLeft.Local.Addr()}))
	leftSelected, err := selectSourceConnections(ctx, left, true, "left", 11)
	require.NoError(t, err)
	require.NoError(t, <-done)
	assert.ElementsMatch(t, []tcphold.OwnedSocket{crossLeft, internalClient, internalServer}, leftSelected.sockets)
	assert.Equal(t, []tcphold.OwnedSocket{crossRight}, rightSelected.sockets)
}

func TestAwaitSourceEnd(t *testing.T) {
	cgroup := t.TempDir()
	events := filepath.Join(cgroup, "cgroup.events")
	require.NoError(t, os.WriteFile(events, []byte("populated 1\nfrozen 0\n"), 0o600))
	var reports atomic.Int32
	reported := make(chan struct{}, 1)
	log := funcr.New(func(string, string) {
		reports.Add(1)
		select {
		case reported <- struct{}{}:
		default:
		}
	}, funcr.Options{})
	ended := make(chan struct{})
	go func() {
		awaitSourceEnd(log, cgroup)
		close(ended)
	}()
	select {
	case <-ended:
		t.Fatal("the source ended while its cgroup had a process")
	case <-time.After(3 * sourceEndPollInterval):
	}
	require.NoError(t, os.Remove(events))
	// Wait for the first report rather than assume the poller ran in time.
	select {
	case <-reported:
	case <-ended:
		t.Fatal("the hold ended while the source cgroup still existed and its state was unknown")
	case <-time.After(5 * time.Second):
		t.Fatal("the unreadable cgroup was not reported")
	}
	select {
	case <-ended:
		t.Fatal("the hold ended while the source cgroup still existed and its state was unknown")
	case <-time.After(3 * sourceEndPollInterval):
	}
	assert.Equal(t, int32(1), reports.Load(), "reports of the unreadable cgroup within one interval")
	require.NoError(t, os.WriteFile(events, []byte("populated 0\nfrozen 0\n"), 0o600))
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("the source did not end once its cgroup had no process")
	}

	// A cgroup that is gone has no process either.
	awaitSourceEnd(logr.Discard(), filepath.Join(cgroup, "removed"))
}

func TestReleaseAfterSourceEndReportsWhatTheHoldDropped(t *testing.T) {
	original := sourceEndedFunc
	t.Cleanup(func() { sourceEndedFunc = original })
	sourceEnds := make(chan struct{})
	sourceEndedFunc = func(logr.Logger, string) { <-sourceEnds }
	reports := make(chan string, 1)
	log := funcr.New(func(prefix, args string) { reports <- args }, funcr.Options{})
	lifted := make(chan struct{})
	installed := time.Now().Add(-time.Hour)
	releaseAfterSourceEnd(log, testSourceCgroup, closeLifts{&fakeHold{onLift: func() { close(lifted) }}}, installed)

	select {
	case <-lifted:
		t.Fatal("the hold was lifted while the source had not ended")
	case <-time.After(peerDelay):
	}
	close(sourceEnds)
	select {
	case report := <-reports:
		assert.Contains(t, report, `"msg"="Lifted the hold on the source container's connections"`)
		assert.Contains(t, report, `"dropped_ingress"=3 "dropped_egress"=5`)
		// The hold counts from its install, not from when its release was set up.
		assert.Contains(t, report, `"held"="1h0m`)
	case <-time.After(5 * time.Second):
		t.Fatal("the lift was not reported")
	}
	<-lifted
}
