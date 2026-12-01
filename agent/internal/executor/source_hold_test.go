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

	"github.com/ai-dynamo/snapshot/agent/internal/group"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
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
	hold *fakeHold
	// sourceEnds lets the source end, once, when closed.
	sourceEnds chan struct{}
	// lifted is closed by the lift.
	lifted chan struct{}
}

// stubSourceHold replaces the hold on a source's traffic until the test ends:
// the check passes, the install records "hold" on steps, unless it is nil, and
// the source ends only once the test closes sourceEnds. The lift records
// "lift".
func stubSourceHold(t *testing.T, steps chan<- string) *sourceHoldStub {
	t.Helper()
	originalCheck, originalHold, originalEnded := checkSourceHoldFunc, holdSourceFunc, sourceEndedFunc
	sourceHoldStubbed = true
	t.Cleanup(func() {
		checkSourceHoldFunc, holdSourceFunc, sourceEndedFunc = originalCheck, originalHold, originalEnded
		sourceHoldStubbed = false
	})
	stub := &sourceHoldStub{sourceEnds: make(chan struct{}), lifted: make(chan struct{})}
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

// A member of a pod group holds its traffic once every member has arrived at
// net-freeze, and dumps only once every member holds. The hold then stays
// until the member's source has ended, whether the dump succeeded or failed.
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
			wantSteps: []string{"record", "hold", "the peer arrives at net-held", "dump"},
		},
		{
			name:      "the dump fails",
			dumpErr:   failStep(StepDumpCRIU, errors.New("the dump failed")),
			wantSteps: []string{"record", "hold", "the peer arrives at net-held", "dump"},
			wantStep:  StepDumpCRIU,
		},
		{
			name:      "the peer fails instead of holding its traffic",
			peerFails: true,
			wantSteps: []string{"record", "hold", "the peer fails"},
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
			install := holdSourceFunc
			holdSourceFunc = func(cgroupPath string) (connectionHold, error) {
				steps <- "hold"
				defer close(held)
				return install(cgroupPath)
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
// only when CRIU would lock with rules in the node's firewall.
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
			wantSteps:                  []string{"hold", "dump", "lift"},
			wantLock:                   criurpc.CriuNetworkLockMethod_SKIP,
			wantHeldUntilTheSourceEnds: true,
		},
		{
			name:        "a hostNetwork Pod that keeps its connections, whose dump fails and resumes it",
			hostNetwork: true, tcpEstablished: true,
			dumpErr:   failStep(StepDumpCRIU, errors.New("the dump failed")),
			wantSteps: []string{"hold", "dump", "lift"},
			wantLock:  criurpc.CriuNetworkLockMethod_SKIP,
		},
		{
			name:        "a hostNetwork Pod that keeps its connections, whose dump is repeated",
			hostNetwork: true, tcpEstablished: true,
			dumpErr:   failStep(StepDumpCRIU, errors.New("the dump failed")),
			retries:   1,
			wantSteps: []string{"hold", "dump", "lift", "hold", "dump", "lift"},
			wantLock:  criurpc.CriuNetworkLockMethod_SKIP,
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
			steps := make(chan string, 8)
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
