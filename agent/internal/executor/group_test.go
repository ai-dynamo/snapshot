// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/checkpoint-restore/go-criu/v8/crit"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/fdinfo"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/fown"
	sk_inet "github.com/checkpoint-restore/go-criu/v8/crit/images/sk-inet"
	sk_opts "github.com/checkpoint-restore/go-criu/v8/crit/images/sk-opts"
	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/go-logr/logr/testr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"
	k8stypes "k8s.io/apimachinery/pkg/types"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	"github.com/ai-dynamo/snapshot/agent/internal/cuda"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/group/relaytest"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/coordinatortest"
	"github.com/ai-dynamo/snapshot/coordinator/server"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

func TestGroupRestoreRefusesAnotherMembersArtifact(t *testing.T) {
	otherVersion := capturedAs("worker", "leader", "worker")
	otherVersion.Version = types.PodGroupManifestVersion + 1
	sharedWithItself := capturedAs("worker", "leader", "worker")
	sharedWithItself.FabricPeers = []int{1}
	multicastWithoutMemory := capturedAs("worker", "leader", "worker")
	multicastWithoutMemory.MulticastPeers = []int{0}
	for _, tc := range []struct {
		name     string
		captured *types.PodGroupManifest
		want     string
	}{
		{name: "the member's own artifact", captured: capturedAs("worker", "leader", "worker")},
		{name: "an artifact captured on its own", want: "not captured as a member of a pod group"},
		{
			name:     "another member's artifact at the same rank",
			captured: capturedAs("saved-worker", "leader", "saved-worker"),
			want:     "the artifact is member saved-worker at rank 1 of its capture, not member worker at rank 1",
		},
		{
			name:     "another member's artifact",
			captured: capturedAs("leader", "leader", "worker"),
			want:     "the artifact is member leader at rank 0 of its capture, not member worker at rank 1",
		},
		{
			name:     "the member's artifact at another rank",
			captured: capturedAs("worker", "worker", "leader"),
			want:     "the artifact is member worker at rank 0 of its capture, not member worker at rank 1",
		},
		{
			name:     "an artifact this agent cannot read",
			captured: otherVersion,
			want:     "the artifact's pod group section has version 2, and this agent restores version 1",
		},
		{
			name:     "an artifact of a capture with more members",
			captured: capturedAs("worker", "leader", "worker", "spare"),
			want:     "the capture had 3 members, the restore has 2",
		},
		{
			name:     "an artifact that shared GPU memory with its own member",
			captured: sharedWithItself,
			want:     "the artifact lists rank 1 as a member it shared GPU memory with, which is not another member's rank",
		},
		{
			name:     "an artifact that shared a multicast object with a member it shared no GPU memory with",
			captured: multicastWithoutMemory,
			want: "the artifact lists rank 0 as a member it shared a multicast object with, " +
				"which is not among the members it shared GPU memory with",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkGroupArtifact(tc.captured, "worker", 1, 2)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestGroupCheckpointRecordsEveryMember(t *testing.T) {
	member, peer := joinMembers(t)
	peerEnded := runPeer(t, peer, group.Admission{
		PodIP: netip.MustParseAddr("10.0.0.2"), PodUID: "pod-1", Containers: []string{"worker"},
	}, group.NetFreeze)
	socket := serveCheckpointStaging(t, t.TempDir())
	var recorded *types.PodGroupManifest
	stubCapture(t, func(data *types.CheckpointManifest) (*checkpointPhaseTimings, error) {
		recorded = data.PodGroup
		return nil, failStep(StepDumpCRIU, errors.New("stop after the manifest is recorded"))
	})
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
	}
	req := CheckpointRequest{
		ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodUID: "pod-0", PodIP: "10.0.0.1", Group: member,
	}
	_, err := checkpoint(groupTestContext(t), checkpointImageRuntime{}, testr.New(t), req, cfg, inspectNothing(t))

	require.Equal(t, StepDumpCRIU, StepOf(err), "%v", err)
	<-peerEnded
	require.Equal(t, &types.PodGroupManifest{
		Version:    types.PodGroupManifestVersion,
		CaptureUID: "attempt-1",
		MemberID:   "member-0",
		Members: []types.PodGroupManifestMember{
			{ID: "member-0", PodUID: "pod-0", Containers: []string{"main"}, PodIP: netip.MustParseAddr("10.0.0.1")},
			{ID: "member-1", PodUID: "pod-1", Containers: []string{"worker"}, PodIP: netip.MustParseAddr("10.0.0.2")},
		},
	}, recorded)
}

func TestGroupCheckpointFailsTheAttemptAsRefusedUntilItCommits(t *testing.T) {
	for _, tc := range []struct {
		name  string
		podIP string
		// hostNetwork is the source Pod's setting, and tcpEstablished the
		// agent's.
		hostNetwork, tcpEstablished bool
		// noStaging leaves PageBroker's staging directory missing, so writing
		// the manifest, the last step before admission, fails.
		noStaging     bool
		wantStep      Step
		captureFails  bool
		wantCommitted bool
		wantReason    string
	}{
		{
			name:       "a step before admission fails",
			podIP:      "10.0.0.1",
			noStaging:  true,
			wantStep:   StepConfigureCheckpoint,
			wantReason: session.ReasonRefused,
		},
		{
			name:       "the Pod's IP is not IPv4",
			podIP:      "fd00::1",
			wantStep:   StepAdmitGroup,
			wantReason: session.ReasonRefused,
		},
		{
			name:          "the GPU checkpoint fails",
			podIP:         "10.0.0.1",
			wantStep:      StepCheckpointGPU,
			captureFails:  true,
			wantCommitted: true,
			wantReason:    session.ReasonMemberFailed,
		},
		{
			name:           "the Pod uses hostNetwork, and the capture keeps its TCP connections",
			podIP:          "10.0.0.1",
			hostNetwork:    true,
			tcpEstablished: true,
			wantStep:       StepAdmitGroup,
			wantReason:     session.ReasonRefused,
		},
		{
			name:           "the capture keeps its TCP connections, and the dump fails",
			podIP:          "10.0.0.1",
			tcpEstablished: true,
			wantStep:       StepDumpCRIU,
			captureFails:   true,
			wantCommitted:  true,
			wantReason:     session.ReasonMemberFailed,
		},
		{
			name:          "the Pod uses hostNetwork, the capture keeps no TCP connection, and the dump fails",
			podIP:         "10.0.0.1",
			hostNetwork:   true,
			wantStep:      StepDumpCRIU,
			captureFails:  true,
			wantCommitted: true,
			wantReason:    session.ReasonMemberFailed,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.tcpEstablished {
				stubSourceHold(t, nil)
			}
			member, peer := joinMembers(t)
			peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze)
			staging := t.TempDir()
			if tc.noStaging {
				staging = filepath.Join(staging, "missing")
			}
			socket := serveCheckpointStaging(t, staging)

			captureErr := errors.New("capture failed")
			stubCapture(t, func(*types.CheckpointManifest) (*checkpointPhaseTimings, error) {
				require.True(t, tc.captureFails, "capture started before admission succeeded")
				return nil, failStep(tc.wantStep, captureErr)
			})
			cfg := &types.AgentConfig{
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
				CRIU:       types.CRIUSettings{TcpEstablished: tc.tcpEstablished},
			}
			req := CheckpointRequest{
				ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: tc.podIP, HostNetwork: tc.hostNetwork,
				Group: member,
			}
			_, err := checkpoint(groupTestContext(t), checkpointImageRuntime{}, testr.New(t), req, cfg, inspectNothing(t))

			assert.Equal(t, tc.wantStep, StepOf(err), "%v", err)
			if tc.captureFails {
				require.ErrorIs(t, err, captureErr)
			}
			_, recoverable := SuspendedSourceOf(err)
			assert.False(t, recoverable)
			outcome := <-peerEnded
			assert.Equal(t, tc.wantCommitted, outcome.committed, "whether the peer passed the admitted barrier")
			require.ErrorIs(t, outcome.err, &session.AbortError{Reason: tc.wantReason})
		})
	}
}

func TestGroupCheckpointThatCuInterposeRefusesNeverCommits(t *testing.T) {
	member, peer := joinMembers(t)
	peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze)
	socket := serveCheckpointStaging(t, t.TempDir())
	// The relays' leader finds the group's topology invalid, and the member's
	// coordinator exits with an error.
	var inspected cuda.CuInterposeTarget
	stubCuInterpose(t, func(target cuda.CuInterposeTarget) error {
		inspected = target
		return errors.New("cuinterpose coordinator: exit status 1: the group's topology is invalid")
	})
	captured := false
	stubCapture(t, func(*types.CheckpointManifest) (*checkpointPhaseTimings, error) {
		captured = true
		return nil, errors.New("the capture started")
	})
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
	}
	recorded := false
	req := CheckpointRequest{
		ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member,
		RecordStarted: func(context.Context) error {
			recorded = true
			return nil
		},
	}
	_, err := checkpoint(groupTestContext(t), cudaSourceRuntime(), testr.New(t), req, cfg, inspectCUDA(t))

	assert.Equal(t, StepAdmitGroup, StepOf(err), "%v", err)
	assert.ErrorContains(t, err, "the group's topology is invalid")
	require.NotNil(t, inspected.Relay, "the coordinator inspects as the member's relay")
	assert.Equal(t, []string{"--rank", "0", "--relay-ranks", "0"}, inspected.Relay.Args[:4])
	assert.False(t, recorded, "the member was recorded as started")
	assert.False(t, captured, "the capture started")
	outcome := <-peerEnded
	assert.False(t, outcome.committed, "the peer passed the admitted barrier")
	require.ErrorIs(t, outcome.err, &session.AbortError{Reason: session.ReasonRefused})
}

func TestGroupCheckpointRechecksSourceAcrossRelayWork(t *testing.T) {
	for _, tc := range []struct {
		changeAt  string
		wantStep  Step
		wantAbort string
	}{
		{"admission", StepAdmitGroup, session.ReasonRefused},
		{"inspect", StepAdmitGroup, session.ReasonRefused},
		{"prepare", StepInspectSource, session.ReasonMemberFailed},
	} {
		t.Run(tc.changeAt, func(t *testing.T) {
			rt := cudaSourceRuntime()
			member, peer := joinMembersOver(t, coordinatortest.Start(t), time.Now().Add(time.Minute), func(s coordinator.Session) coordinator.Session {
				if tc.changeAt == "admission" {
					return changeDuringGroupWait(s, "admission", func() { rt.pid++ })
				}
				return s
			})
			peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2"), RunsRelay: true}, group.NetFreeze)
			inspected, prepared := false, false
			stubCuInterpose(t, func(target cuda.CuInterposeTarget) error {
				inspected = true
				if tc.changeAt == "inspect" {
					rt.pid++
				}
				return insertThroughRelay(target.Relay, "inspect.fabric-peers", fabricPeersOfTwo(false))
			})
			stubGPUCheckpoint(t, func(cuda.CuInterposeTarget) error {
				prepared = true
				if tc.changeAt == "prepare" {
					rt.pid++
				}
				return nil
			}, func() { t.Error("GPU checkpoint started after the source was replaced") })
			cfg := &types.AgentConfig{
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: serveCheckpointStaging(t, t.TempDir())},
			}
			req := CheckpointRequest{ContentUID: "content", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member}
			_, err := checkpoint(groupTestContext(t), rt, testr.New(t), req, cfg, inspectCUDA(t))
			require.ErrorIs(t, err, ErrPinnedContainerChanged)
			assert.Equal(t, tc.wantStep, StepOf(err))
			assert.Equal(t, tc.changeAt != "admission", inspected)
			assert.Equal(t, tc.changeAt == "prepare", prepared)
			require.ErrorIs(t, (<-peerEnded).err, &session.AbortError{Reason: tc.wantAbort})
		})
	}
}

func TestGroupCheckpointRecordsTheMembersItSharesGPUMemoryWith(t *testing.T) {
	for _, tc := range []struct {
		name string
		// record is what the relays' leader records at inspect, or nothing
		// if it is nil.
		record        []byte
		wantStep      Step
		wantErr       string
		wantPeers     []int
		wantMulticast []int
		wantReason    string
	}{
		{
			name:          "the leader records memory and a multicast object",
			record:        fabricPeersOfTwo(true),
			wantStep:      StepDumpCRIU,
			wantPeers:     []int{1},
			wantMulticast: []int{1},
			wantReason:    session.ReasonMemberFailed,
		},
		{
			name:          "the leader records memory alone",
			record:        fabricPeersOfTwo(false),
			wantStep:      StepDumpCRIU,
			wantPeers:     []int{1},
			wantMulticast: []int{},
			wantReason:    session.ReasonMemberFailed,
		},
		{
			name:       "the leader records nothing",
			wantStep:   StepAdmitGroup,
			wantErr:    "the leader of the cuInterpose relays recorded no inspect.fabric-peers",
			wantReason: session.ReasonRefused,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			member, peer := joinMembers(t)
			peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2"), RunsRelay: true},
				group.NetFreeze)
			socket := serveCheckpointStaging(t, t.TempDir())
			// The member's coordinator inspects as the relays' leader.
			stubCuInterpose(t, func(target cuda.CuInterposeTarget) error {
				if tc.record == nil {
					return nil
				}
				return insertThroughRelay(target.Relay, "inspect.fabric-peers", tc.record)
			})
			var recorded *types.PodGroupManifest
			stubCapture(t, func(data *types.CheckpointManifest) (*checkpointPhaseTimings, error) {
				recorded = data.PodGroup
				return nil, failStep(StepDumpCRIU, errors.New("stop after the manifest is recorded"))
			})
			cfg := &types.AgentConfig{
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
			}
			req := CheckpointRequest{ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member}
			_, err := checkpoint(groupTestContext(t), cudaSourceRuntime(), testr.New(t), req, cfg, inspectCUDA(t))

			assert.Equal(t, tc.wantStep, StepOf(err), "%v", err)
			if tc.wantErr != "" {
				assert.ErrorContains(t, err, tc.wantErr)
				assert.Nil(t, recorded, "the capture started")
			} else {
				require.NotNil(t, recorded, "the capture started")
				assert.Equal(t, tc.wantPeers, recorded.FabricPeers)
				assert.Equal(t, tc.wantMulticast, recorded.MulticastPeers)
			}
			require.ErrorIs(t, (<-peerEnded).err, &session.AbortError{Reason: tc.wantReason})
		})
	}
}

// A cuInterpose preparation that fails once BeginCheckpoint has run has removed
// shared GPU mappings, in the Pod where it failed and in every Pod whose
// preparation succeeded. No member dumps after that. The caller ends each
// started member by its recorded container ID.
func TestGroupCheckpointWhoseCuInterposePreparationFailsDumpsAndResumesNoMember(t *testing.T) {
	for _, tc := range []struct {
		name string
		// ownFails is whether the preparation that fails is the member's own.
		// Otherwise the member's succeeds, and its peer's fails.
		ownFails bool
		wantStep Step
		wantErr  string
	}{
		{
			name:     "the member's own preparation fails",
			ownFails: true,
			wantStep: StepCheckpointGPU,
			wantErr:  "prepare cuinterpose: cuinterpose coordinator: exit status 1: BeginCheckpoint succeeded, then rank 1 failed",
		},
		{
			name:     "a peer's preparation fails after the member's own succeeded",
			wantStep: StepGroupBarrier,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The member is the follower of the two relays, at rank 1.
			peer, member := joinMembers(t)
			own := group.Admission{PodIP: netip.MustParseAddr("10.0.0.1"), RunsRelay: true}
			steps := make(chan string, 4)
			letGo := make(chan struct{})
			var peerEnded <-chan peerOutcome
			if tc.ownFails {
				// The peer's preparation succeeded, and it waits at net-freeze.
				peerEnded = runPeer(t, peer, own, group.NetFreeze)
			} else {
				// The peer fails the attempt, as its failed preparation would.
				peerEnded = runLatePeer(t, peer, own, true, letGo, steps, group.NetFreeze, group.NetFreeze)
			}
			socket := serveCheckpointStaging(t, t.TempDir())
			stubCuInterpose(t, func(target cuda.CuInterposeTarget) error {
				return insertThroughRelay(target.Relay, "inspect.fabric-peers", fabricPeersOfTwo(false))
			})
			var prepared cuda.CuInterposeTarget
			checkpointed := make(chan struct{})
			stubGPUCheckpoint(t, func(target cuda.CuInterposeTarget) error {
				prepared = target
				if tc.ownFails {
					return errors.New("cuinterpose coordinator: exit status 1: BeginCheckpoint succeeded, then rank 1 failed")
				}
				return nil
			}, func() { close(checkpointed) })
			originalDump := dumpCheckpointFunc
			t.Cleanup(func() { dumpCheckpointFunc = originalDump })
			dumpCheckpointFunc = func(context.Context, *criurpc.CriuOpts, *types.CRIUSettings, *types.CheckpointManifest,
				*types.CheckpointContainerSnapshot, string, *checkpointPhaseTimings, logr.Logger,
			) error {
				steps <- "dump"
				return nil
			}
			cfg := &types.AgentConfig{
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
			}
			req := CheckpointRequest{ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.2", Group: member}
			var err error
			returned := make(chan struct{})
			go func() {
				defer close(returned)
				_, err = checkpoint(groupTestContext(t), cudaSourceRuntime(), testr.New(t), req, cfg, inspectCUDA(t))
			}()
			if !tc.ownFails {
				// The peer fails only once the member's GPU checkpoint is done,
				// so the member is at net-freeze, or on its way there.
				holdPeer(t, checkpointed, returned, letGo)
			}
			<-returned

			assert.Equal(t, tc.wantStep, StepOf(err), "%v", err)
			if tc.ownFails {
				assert.ErrorContains(t, err, tc.wantErr)
			} else {
				require.ErrorIs(t, err, &session.AbortError{Reason: session.ReasonMemberFailed})
			}
			require.NotNil(t, prepared.Relay, "the coordinator prepares as the member's relay")
			assert.Equal(t, []string{"--rank", "1", "--relay-ranks", "0,1"}, prepared.Relay.Args[:4])
			_, needsRecovery := SuspendedSourceOf(err)
			require.False(t, needsRecovery, "group cleanup uses the recorded container ID")
			outcome := <-peerEnded
			assert.True(t, outcome.committed, "whether the peer passed the admitted barrier")
			if tc.ownFails {
				require.ErrorIs(t, outcome.err, &session.AbortError{Reason: session.ReasonMemberFailed},
					"the peer passed net-freeze, the last barrier before its dump")
				assert.Empty(t, received(steps), "a member started its CRIU dump")
			} else {
				assert.Equal(t, []string{"the peer fails"}, received(steps), "a member started its CRIU dump")
			}
		})
	}
}

func TestGroupRestoreFailsTheAttemptAsRefusedUntilItCommits(t *testing.T) {
	for _, tc := range []struct {
		name          string
		captured      *types.PodGroupManifest
		targetPodIP   string
		wantMapError  string
		wantStep      Step
		wantMounted   bool
		wantCommitted bool
		wantReason    string
	}{
		{
			name:        "the artifact is another member's",
			captured:    capturedAs("member-1", "member-0", "member-1"),
			targetPodIP: "10.0.0.1",
			wantStep:    StepAdmitGroup,
			wantReason:  session.ReasonRefused,
		},
		{
			name:        "the artifact lists another number of members",
			captured:    capturedAs("member-0", "member-0", "member-1", "member-2"),
			targetPodIP: "10.0.0.1",
			wantStep:    StepAdmitGroup,
			wantReason:  session.ReasonRefused,
		},
		{
			name:        "the restore Pod's IP is not IPv4",
			captured:    capturedAs("member-0", "member-0", "member-1"),
			targetPodIP: "fd00::1",
			wantStep:    StepAdmitGroup,
			wantReason:  session.ReasonRefused,
		},
		{
			name:         "the restore moves both members to one IP",
			wantMapError: "both move to",
			captured:     capturedAs("member-0", "member-0", "member-1"),
			targetPodIP:  "10.0.0.2",
			wantStep:     StepAdmitGroup,
			wantReason:   session.ReasonRefused,
		},
		{
			name:         "a member's Pod IP at capture is not IPv4",
			wantMapError: "maps IPv4 addresses only",
			captured: func() *types.PodGroupManifest {
				captured := capturedAs("member-0", "member-0", "member-1")
				captured.Members[1].PodIP = netip.MustParseAddr("fd00::2")
				return captured
			}(),
			targetPodIP: "10.0.0.1",
			wantStep:    StepAdmitGroup,
			wantReason:  session.ReasonRefused,
		},
		{
			name:          "the first step after the commit fails",
			captured:      capturedAs("member-0", "member-0", "member-1"),
			targetPodIP:   "10.0.0.1",
			wantStep:      StepMountBundle,
			wantMounted:   true,
			wantCommitted: true,
			wantReason:    session.ReasonMemberFailed,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			member, peer := joinMembers(t)
			peerEnded := runPeer(t, peer,
				group.Admission{PodIP: netip.MustParseAddr("10.0.0.2"), CaptureID: "capture-1"}, group.Release)
			base := writeGroupArtifact(t, tc.captured)
			if tc.wantMapError != "" {
				directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
				require.NoError(t, err)
				manifest, err := types.ReadManifest(directory)
				require.NoError(t, err)
				manifest.CRIUDump.CRIU.TcpEstablished = true
				require.NoError(t, types.WriteManifest(directory, manifest))
			}

			mounted := false
			mounter := stoppingMounter{stop: func() error {
				mounted = true
				return errors.New("the bundle mount failed")
			}}
			req := RestoreRequest{
				BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
				TargetPodIP: tc.targetPodIP, WithoutProxy: true, SkipCompatCheck: true, Group: member,
				GroupDestination: testGroupRestoreDestination{},
			}
			_, err := Restore(groupTestContext(t), &restoreFakeRuntime{}, testr.New(t), req, mounter)

			if tc.wantMapError != "" {
				require.ErrorContains(t, err, tc.wantMapError)
			}
			assert.Equal(t, tc.wantStep, StepOf(err), "%v", err)
			assert.Equal(t, tc.wantMounted, mounted)
			outcome := <-peerEnded
			assert.Equal(t, tc.wantCommitted, outcome.committed, "whether the peer passed the admitted barrier")
			require.ErrorIs(t, outcome.err, &session.AbortError{Reason: tc.wantReason})
		})
	}
}

func TestGroupRestoreRefusesMembersThatSharedGPUMemoryOutsideOneNVLinkClique(t *testing.T) {
	for _, tc := range []struct {
		name string
		// fabricPeers and multicastPeers are what the member's artifact
		// records, ownGPU what its node's nvidia-smi reports, and peerFabric
		// what the peer publishes.
		fabricPeers    []int
		multicastPeers []int
		ownGPU         types.GPUFabric
		peerFabric     *group.FabricAdmission
		wantStep       Step
		wantErr        string
		// wantUnchecked is whether the member logs that it could not check
		// the multicast cliques.
		wantUnchecked bool
		wantCommitted bool
		wantReason    string
	}{
		{
			name:          "the members shared no GPU memory",
			wantStep:      StepMountBundle,
			wantCommitted: true,
			wantReason:    session.ReasonMemberFailed,
		},
		{
			name:        "the peer's GPU is in the member's clique",
			fabricPeers: []int{1},
			ownGPU:      inClique("GPU-a", "cluster-a", "1"),
			peerFabric: &group.FabricAdmission{
				Peers: []int{0}, GPUs: []types.GPUFabric{inClique("GPU-b", "cluster-a", "1")},
			},
			wantStep:      StepMountBundle,
			wantCommitted: true,
			wantReason:    session.ReasonMemberFailed,
		},
		{
			name:        "the peer's GPU is in another clique",
			fabricPeers: []int{1},
			ownGPU:      inClique("GPU-a", "cluster-a", "1"),
			peerFabric: &group.FabricAdmission{
				Peers: []int{0}, GPUs: []types.GPUFabric{inClique("GPU-b", "cluster-a", "2")},
			},
			wantStep:   StepAdmitGroup,
			wantErr:    "rank 1's GPU GPU-b is in NVLink clique 2, but rank 0's GPU GPU-a is in clique 1",
			wantReason: session.ReasonRefused,
		},
		{
			name:        "the members shared a multicast object, and their GPUs have a multicast clique in common",
			fabricPeers: []int{1}, multicastPeers: []int{1},
			ownGPU: inCliques("GPU-a", 1, 4),
			peerFabric: &group.FabricAdmission{
				Peers: []int{0}, Multicast: []int{0}, GPUs: []types.GPUFabric{inCliques("GPU-b", 1, 4)},
			},
			wantStep:      StepMountBundle,
			wantCommitted: true,
			wantReason:    session.ReasonMemberFailed,
		},
		{
			name:        "the members shared a multicast object, and their GPUs have no multicast clique in common",
			fabricPeers: []int{1}, multicastPeers: []int{1},
			ownGPU: inCliques("GPU-a", 1, 4),
			peerFabric: &group.FabricAdmission{
				Peers: []int{0}, Multicast: []int{0}, GPUs: []types.GPUFabric{inCliques("GPU-b", 1)},
			},
			wantStep: StepAdmitGroup,
			wantErr: "must be restored onto GPUs in one NVLink clique: ranks [0 1] shared a multicast object, and their " +
				"GPUs have no multicast clique in common: rank 0's GPU GPU-a is in multicast cliques [4], " +
				"rank 1's GPU GPU-b is in none",
			wantReason: session.ReasonRefused,
		},
		{
			name:        "the members shared a multicast object, and the peer's node does not report cliques by type",
			fabricPeers: []int{1}, multicastPeers: []int{1},
			ownGPU: inCliques("GPU-a", 1, 4),
			peerFabric: &group.FabricAdmission{
				Peers: []int{0}, Multicast: []int{0}, GPUs: []types.GPUFabric{inClique("GPU-b", "cluster-a", "1")},
			},
			wantStep:      StepMountBundle,
			wantUnchecked: true,
			wantCommitted: true,
			wantReason:    session.ReasonMemberFailed,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			member, peer := joinMembers(t)
			peerEnded := runPeer(t, peer, group.Admission{
				PodIP: netip.MustParseAddr("10.0.0.2"), CaptureID: "capture-1", Fabric: tc.peerFabric,
			}, group.Release)
			captured := capturedAs("member-0", "member-0", "member-1")
			captured.FabricPeers, captured.MulticastPeers = tc.fabricPeers, tc.multicastPeers
			base := writeGroupGPUArtifact(t, captured,
				types.CUDAManifest{PIDs: []int{1}, SourceGPUUUIDs: []string{"GPU-source"}})
			runtime := restoreContainerWithGPU(t, "GPU-a")
			original := readGPUFabricFunc
			t.Cleanup(func() { readGPUFabricFunc = original })
			readGPUFabricFunc = func(_ context.Context, gpus []string) ([]types.GPUFabric, error) {
				if tc.fabricPeers == nil {
					t.Error("a member that shared no GPU memory read its GPUs' NVLink fabric")
				}
				assert.Equal(t, []string{"GPU-a"}, gpus, "the GPUs whose NVLink fabric the member read")
				return []types.GPUFabric{tc.ownGPU}, nil
			}
			unchecked := 0
			log := funcr.New(func(_, line string) {
				t.Log(line)
				if strings.Contains(line, "by their legacy NVLink clique alone") {
					unchecked++
					assert.Contains(t, line, "nvidia-smi reported no cliques by type for rank 1's GPU GPU-b")
				}
			}, funcr.Options{})

			mounted := false
			mounter := stoppingMounter{stop: func() error {
				mounted = true
				return errors.New("the bundle mount failed")
			}}
			req := RestoreRequest{
				BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
				TargetPodIP: "10.0.0.1", WithoutProxy: true, SkipCompatCheck: true, Group: member,
				GroupDestination: testGroupRestoreDestination{},
			}
			_, err := Restore(groupTestContext(t), runtime, log, req, mounter)

			assert.Equal(t, tc.wantStep, StepOf(err), "%v", err)
			if tc.wantErr != "" {
				assert.ErrorContains(t, err, tc.wantErr)
			}
			if tc.wantUnchecked {
				assert.Equal(t, 1, unchecked, "how often the member logged what it could not check")
			} else {
				assert.Zero(t, unchecked, "how often the member logged what it could not check")
			}
			assert.Equal(t, tc.wantCommitted, mounted, "whether the restore went past its admission")
			outcome := <-peerEnded
			assert.Equal(t, tc.wantCommitted, outcome.committed, "whether the peer passed the admitted barrier")
			require.ErrorIs(t, outcome.err, &session.AbortError{Reason: tc.wantReason})
		})
	}
}

func TestGroupCheckpointRecordsThatTheMemberStartedBeforeItsFirstIrreversibleStep(t *testing.T) {
	for _, tc := range []struct {
		name      string
		recordErr error
		wantSteps []string
		wantStep  Step
	}{
		{
			name:      "the record is written",
			wantSteps: []string{"record", "dump"},
			wantStep:  StepDumpCRIU,
		},
		{
			name:      "the record cannot be written",
			recordErr: errors.New("the API server refused the write"),
			wantSteps: []string{"record"},
			wantStep:  StepRecordStart,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			member, peer := joinMembers(t)
			peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze)
			socket := serveCheckpointStaging(t, t.TempDir())

			var steps []string
			stubCapture(t, func(*types.CheckpointManifest) (*checkpointPhaseTimings, error) {
				steps = append(steps, "dump")
				return nil, failStep(StepDumpCRIU, errors.New("stop at the first irreversible step"))
			})
			cfg := &types.AgentConfig{
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
			}
			req := CheckpointRequest{
				ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member,
				RecordStarted: func(context.Context) error {
					steps = append(steps, "record")
					return tc.recordErr
				},
			}
			_, err := checkpoint(groupTestContext(t), checkpointImageRuntime{}, testr.New(t), req, cfg, inspectNothing(t))

			assert.Equal(t, tc.wantStep, StepOf(err), "%v", err)
			assert.Equal(t, tc.wantSteps, steps)
			outcome := <-peerEnded
			assert.True(t, outcome.committed, "whether the peer passed the admitted barrier")
			require.ErrorIs(t, outcome.err, &session.AbortError{Reason: session.ReasonMemberFailed})
		})
	}
}

func TestGroupRestoreRecordsThatTheMemberStartedBeforeItsFirstIrreversibleStep(t *testing.T) {
	for _, tc := range []struct {
		name      string
		recordErr error
		writeErr  error
		wantSteps []string
		wantStep  Step
	}{
		{
			name:      "the record is written",
			wantSteps: []string{"record", "write environment", "mount the bundle"},
			wantStep:  StepMountBundle,
		},
		{
			name:      "the record cannot be written",
			recordErr: errors.New("the API server refused the write"),
			wantSteps: []string{"record"},
			wantStep:  StepRecordGroupStart,
		},
		{
			name:      "the environment cannot be written",
			writeErr:  errors.New("control volume is read-only"),
			wantSteps: []string{"record", "write environment"},
			wantStep:  StepWriteRefreshEnv,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			member, peer := joinMembers(t)
			peerEnded := runPeer(t, peer,
				group.Admission{PodIP: netip.MustParseAddr("10.0.0.2"), CaptureID: "capture-1"}, group.Release)
			base := writeGroupArtifact(t, capturedAs("member-0", "member-0", "member-1"))

			var steps []string
			originalExec := execNSRestoreFunc
			t.Cleanup(func() { execNSRestoreFunc = originalExec })
			execNSRestoreFunc = func(context.Context, logr.Logger, RestoreRequest, *types.RestoreContainerSnapshot,
				nsmount.MountPoint, string, *pagebroker.CustomStorageExecution, *keptConnections,
			) (*RestoreInNamespaceResult, error) {
				steps = append(steps, "run nsrestore")
				return nil, errors.New("unexpected nsrestore")
			}
			mounter := stoppingMounter{stop: func() error {
				steps = append(steps, "mount the bundle")
				return errors.New("stop at the first irreversible step")
			}}
			req := RestoreRequest{
				BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
				TargetPodIP: "10.0.0.1", WithoutProxy: true, SkipCompatCheck: true, Group: member,
				GroupDestination: testGroupRestoreDestination{writeEnvironment: func(context.Context, *specs.Process) error {
					steps = append(steps, "write environment")
					return tc.writeErr
				}},
				RecordMemberStarted: func(context.Context) error {
					steps = append(steps, "record")
					return tc.recordErr
				},
			}
			_, err := Restore(groupTestContext(t), &restoreFakeRuntime{}, testr.New(t), req, mounter)

			assert.Equal(t, tc.wantStep, StepOf(err), "%v", err)
			if tc.writeErr != nil {
				require.ErrorIs(t, err, tc.writeErr)
			}
			assert.Equal(t, tc.wantSteps, steps)
			outcome := <-peerEnded
			assert.True(t, outcome.committed, "whether the peer passed the admitted barrier")
			require.ErrorIs(t, outcome.err, &session.AbortError{Reason: session.ReasonMemberFailed})
		})
	}
}

func TestGroupCheckpointDumpsOnlyOnceEveryMemberArrivesAtNetFreeze(t *testing.T) {
	for _, tc := range []struct {
		name      string
		peerFails bool
		replaced  bool
		wantSteps []string
		wantStep  Step
	}{
		{
			name:      "the peer arrives late",
			wantSteps: []string{"record", "the peer arrives at net-freeze", "dump"},
		},
		{
			name:      "the peer fails instead of arriving",
			peerFails: true,
			wantSteps: []string{"record", "the peer fails"},
			wantStep:  StepGroupBarrier,
		},
		{
			name:      "the peer fails while the source is replaced",
			peerFails: true,
			replaced:  true,
			wantSteps: []string{"record", "the peer fails"},
			wantStep:  StepGroupBarrier,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := &changingCaptureRuntime{pid: 1, state: runtimeapi.ContainerState_CONTAINER_RUNNING}
			member, peer := joinMembersOver(t, coordinatortest.Start(t), time.Now().Add(time.Minute), func(s coordinator.Session) coordinator.Session {
				if tc.replaced {
					return changeDuringGroupWait(s, group.NetFreeze, func() { rt.pid++ })
				}
				return s
			})
			steps := make(chan string, 8)
			letGo := make(chan struct{})
			peerEnded := runLatePeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")},
				tc.peerFails, letGo, steps, group.NetFreeze, group.NetFreeze, group.NetHeld)
			requests := make(chan string, 4)
			socket := recordCheckpointStaging(t, t.TempDir(), requests)
			// Only the dump is replaced. The GPU checkpoint before net-freeze
			// runs, with no CUDA process to checkpoint.
			originalDump := dumpCheckpointFunc
			t.Cleanup(func() { dumpCheckpointFunc = originalDump })
			dumpCheckpointFunc = func(context.Context, *criurpc.CriuOpts, *types.CRIUSettings, *types.CheckpointManifest,
				*types.CheckpointContainerSnapshot, string, *checkpointPhaseTimings, logr.Logger,
			) error {
				steps <- "dump"
				return nil
			}
			cfg := &types.AgentConfig{
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
			}
			started := make(chan struct{})
			req := CheckpointRequest{
				ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member,
				RecordStarted: func(context.Context) error {
					steps <- "record"
					close(started)
					return nil
				},
			}
			var err error
			returned := make(chan struct{})
			go func() {
				defer close(returned)
				_, err = checkpoint(groupTestContext(t), rt, testr.New(t), req, cfg, inspectNothing(t))
			}()

			holdPeer(t, started, returned, letGo)
			<-returned

			assert.Equal(t, tc.wantStep, StepOf(err), "%v", err)
			if tc.peerFails {
				require.ErrorIs(t, err, &session.AbortError{Reason: session.ReasonMemberFailed})
				_, recoverable := SuspendedSourceOf(err)
				assert.False(t, recoverable)
				assert.Equal(t, []string{"prepare", "abort"}, received(requests))
			} else {
				require.NoError(t, err)
				// As the member's caller does once its part succeeded.
				require.NoError(t, member.Leave(groupTestContext(t)))
			}
			assert.Equal(t, tc.wantSteps, received(steps))
			require.NoError(t, (<-peerEnded).err)
		})
	}
}

// TestGroupCheckpointDoesNotRepeatAFailedDump checks that a member of a pod
// group fails the attempt when its dump fails, whatever its retry budget.
func TestGroupCheckpointDoesNotRepeatAFailedDump(t *testing.T) {
	member, peer := joinMembers(t)
	steps := make(chan string, 8)
	letGo := make(chan struct{})
	peerEnded := runLatePeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")},
		false, letGo, steps, group.NetFreeze, group.NetFreeze, group.NetHeld)
	socket := serveCheckpointStaging(t, t.TempDir())
	originalDump := dumpCheckpointFunc
	t.Cleanup(func() { dumpCheckpointFunc = originalDump })
	dumpCheckpointFunc = func(context.Context, *criurpc.CriuOpts, *types.CRIUSettings, *types.CheckpointManifest,
		*types.CheckpointContainerSnapshot, string, *checkpointPhaseTimings, logr.Logger,
	) error {
		steps <- "dump"
		return errors.New("the dump failed")
	}
	// A capture that may repeat records the process tree first.
	originalSnapshot := snapshotTreeFunc
	t.Cleanup(func() { snapshotTreeFunc = originalSnapshot })
	snapshotTreeFunc = func(string, []int) (snapshotruntime.TreeSnapshot, error) {
		steps <- "record the tree"
		return snapshotruntime.TreeSnapshot{1: 1}, nil
	}
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
	}
	started := make(chan struct{})
	req := CheckpointRequest{
		ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member,
		DumpRetriesRemaining: 3,
		DumpWorthRepeating:   func(error) (bool, string) { return true, "" },
		RecordStarted: func(context.Context) error {
			steps <- "record"
			close(started)
			return nil
		},
	}
	var err error
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		_, err = checkpoint(groupTestContext(t), checkpointImageRuntime{}, testr.New(t), req, cfg, inspectNothing(t))
	}()

	holdPeer(t, started, returned, letGo)
	<-returned

	require.ErrorContains(t, err, "the dump failed")
	require.ErrorIs(t, (<-peerEnded).err, &session.AbortError{Reason: session.ReasonMemberFailed})
	assert.Equal(t, []string{"record", "the peer arrives at net-freeze", "dump"}, received(steps))
}

// CRIU finishes a dump that outlasts the attempt's deadline, and the capture
// then fails at its commit. The attempt has ended, and never runs again, so
// the dump is released rather than kept for a commit that cannot come.
func TestGroupCheckpointThatDumpsPastTheDeadlineReleasesTheDump(t *testing.T) {
	requests := make(chan string, 8)
	socket := recordCheckpointStaging(t, t.TempDir(), requests)
	srv := coordinatortest.Start(t)
	deadline := time.Now().Add(2 * time.Second)
	member, peer := joinMembersOver(t, srv, deadline, nil)
	peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze, group.NetHeld)
	// The capture's context ends at the attempt's deadline, as its caller's does.
	ctx, cancel := context.WithDeadline(groupTestContext(t), deadline)
	defer cancel()
	originalDump := dumpCheckpointFunc
	t.Cleanup(func() { dumpCheckpointFunc = originalDump })
	dumpCheckpointFunc = func(context.Context, *criurpc.CriuOpts, *types.CRIUSettings, *types.CheckpointManifest,
		*types.CheckpointContainerSnapshot, string, *checkpointPhaseTimings, logr.Logger,
	) error {
		// CRIU takes no context, so the dump goes on past the deadline.
		<-ctx.Done()
		return nil
	}
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
	}
	req := CheckpointRequest{ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member}
	_, err := checkpoint(ctx, checkpointImageRuntime{}, testr.New(t), req, cfg, inspectNothing(t))

	assert.Equal(t, StepCommitCheckpoint, StepOf(err), "%v", err)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, []string{"prepare", "abort"}, received(requests))
	require.ErrorIs(t, (<-peerEnded).err, &session.AbortError{Reason: session.ReasonDeadlineExceeded})
}

// A session reports a barrier's release that it has recorded even to a capture
// whose context has ended since. CRIU takes no context, so a member whose
// capture ended as net-freeze released never dumps. It holds its traffic and
// stops at net-held, where a context that has ended records no arrival.
func TestGroupCheckpointThatEndsAsNetFreezeReleasesNeverDumps(t *testing.T) {
	ctx, endCapture := context.WithCancel(groupTestContext(t))
	defer endCapture()
	member, peer := joinMembersOver(t, coordinatortest.Start(t), time.Now().Add(time.Hour), func(s coordinator.Session) coordinator.Session {
		return afterBarrier{Session: s, barrier: group.NetFreeze, after: endCapture}
	})
	peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze)
	requests := make(chan string, 8)
	socket := recordCheckpointStaging(t, t.TempDir(), requests)
	originalDump := dumpCheckpointFunc
	t.Cleanup(func() { dumpCheckpointFunc = originalDump })
	dumped := false
	dumpCheckpointFunc = func(context.Context, *criurpc.CriuOpts, *types.CRIUSettings, *types.CheckpointManifest,
		*types.CheckpointContainerSnapshot, string, *checkpointPhaseTimings, logr.Logger,
	) error {
		dumped = true
		return nil
	}
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
	}
	req := CheckpointRequest{ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member}
	_, err := checkpoint(ctx, checkpointImageRuntime{}, testr.New(t), req, cfg, inspectNothing(t))

	assert.False(t, dumped, "whether the member started its dump")
	assert.Equal(t, StepGroupBarrier, StepOf(err), "%v", err)
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, []string{"prepare", "abort"}, received(requests))
	// The peer passed net-freeze, which had released, and learns of the
	// member's failure as it leaves.
	outcome := <-peerEnded
	assert.True(t, outcome.committed, "whether the peer passed the admitted barrier")
	require.ErrorIs(t, outcome.err, &session.AbortError{Reason: session.ReasonMemberFailed})
}

// The other members learn of a member's failure before its PageBroker abort,
// which can take pageBrokerAbortTimeout.
func TestGroupCheckpointFailsTheAttemptBeforeItReleasesTheDump(t *testing.T) {
	member, peer := joinMembers(t)
	peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze)
	// PageBroker answers a request only once the test has read it.
	requests := make(chan string)
	socket := recordCheckpointStaging(t, t.TempDir(), requests)
	stubCapture(t, func(*types.CheckpointManifest) (*checkpointPhaseTimings, error) {
		return nil, failStep(StepDumpCRIU, errors.New("the dump failed"))
	})
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
	}
	req := CheckpointRequest{ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member}
	returned := make(chan error, 1)
	go func() {
		_, err := checkpoint(groupTestContext(t), checkpointImageRuntime{}, testr.New(t), req, cfg, inspectNothing(t))
		returned <- err
	}()

	expectGroupStep(t, requests, returned, "prepare")
	assertPeerStoppedByTheFailure(t, peerEnded)
	expectGroupStep(t, requests, returned, "abort")
	err := <-returned
	assert.Equal(t, StepDumpCRIU, StepOf(err), "%v", err)
}

// The other members learn of a member's failure before its cleanup, which
// unmounts from the placeholder and then aborts its PageBroker restore.
func TestGroupRestoreFailsTheAttemptBeforeItsCleanup(t *testing.T) {
	member, peer := joinMembers(t)
	peerEnded := runPeer(t, peer,
		group.Admission{PodIP: netip.MustParseAddr("10.0.0.2"), CaptureID: "capture-1"}, group.Release)
	base := writeGroupArtifact(t, capturedAs("member-0", "member-0", "member-1"))
	// PageBroker answers a request, and the mounter unmounts, only once the
	// test has read the step.
	steps := make(chan string)
	socket := recordCheckpointStaging(t, t.TempDir(), steps)
	req := RestoreRequest{
		BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		TargetPodIP: "10.0.0.1", WithoutProxy: true, SkipCompatCheck: true, Group: member,
		GroupDestination:            testGroupRestoreDestination{},
		PageBrokerControlSocketPath: socket, PageBrokerRestoreMode: "staged",
	}
	returned := make(chan error, 1)
	go func() {
		_, err := Restore(groupTestContext(t), &restoreFakeRuntime{}, testr.New(t), req,
			&stagingFailsMounter{cleanupMounter{events: steps}})
		returned <- err
	}()

	expectGroupStep(t, steps, returned, "staged restore")
	assertPeerStoppedByTheFailure(t, peerEnded)
	expectGroupStep(t, steps, returned, "unmount bundle")
	expectGroupStep(t, steps, returned, "abort")
	err := <-returned
	assert.Equal(t, StepMountRestoreSource, StepOf(err), "%v", err)
}

func TestGroupRestoreCompletesOnlyOnceEveryMemberArrivesAtRelease(t *testing.T) {
	for _, tc := range []struct {
		name      string
		peerFails bool
		wantSteps []string
		wantStep  Step
		want      RestoreResult
	}{
		{
			name:      "the peer arrives late",
			wantSteps: []string{"unmount staging", "validate", "the peer arrives at release", "validate", "unmount bundle"},
			want:      RestoreResult{RestoredPID: 4242},
		},
		{
			name:      "the peer fails instead of arriving",
			peerFails: true,
			// A failed restore unmounts the bundle too, in its cleanup.
			wantSteps: []string{"unmount staging", "validate", "the peer fails", "unmount bundle"},
			wantStep:  StepGroupBarrier,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			member, peer := joinMembers(t)
			steps := make(chan string, 8)
			letGo := make(chan struct{})
			peerEnded := runLatePeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2"), CaptureID: "capture-1"},
				tc.peerFails, letGo, steps, group.Release, group.SocketsRestored, group.Release)
			base := writeGroupArtifact(t, capturedAs("member-0", "member-0", "member-1"))
			// The staged copy opens no file, so the member keeps no connection.
			staging := t.TempDir()
			socket := serveCheckpointStaging(t, staging)
			// nsrestore, which runs CRIU in the placeholder, is replaced by its
			// post-restore hook alone, on the peer sync socket. The check of the
			// process it restored is replaced too.
			originalExec, originalValidate := execNSRestoreFunc, validateRestoredProcessFunc
			t.Cleanup(func() { execNSRestoreFunc, validateRestoredProcessFunc = originalExec, originalValidate })
			execNSRestoreFunc = func(_ context.Context, _ logr.Logger, _ RestoreRequest, _ *types.RestoreContainerSnapshot,
				_ nsmount.MountPoint, _ string, _ *pagebroker.CustomStorageExecution, kept *keptConnections,
			) (*RestoreInNamespaceResult, error) {
				if err := awaitPeers(kept.nsrestore)(); err != nil {
					return nil, err
				}
				return &RestoreInNamespaceResult{RestoredPID: 4242}, nil
			}
			validated := make(chan struct{})
			firstValidation := sync.OnceFunc(func() { close(validated) })
			validateRestoredProcessFunc = func(string, int, logr.Logger) error {
				steps <- "validate"
				firstValidation()
				return nil
			}
			req := RestoreRequest{
				BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
				TargetPodIP: "10.0.0.1", WithoutProxy: true, SkipCompatCheck: true, Group: member,
				GroupDestination:            testGroupRestoreDestination{},
				PageBrokerControlSocketPath: socket, PageBrokerRestoreMode: "staged",
			}
			var restored RestoreResult
			var err error
			returned := make(chan struct{})
			go func() {
				defer close(returned)
				restored, err = Restore(groupTestContext(t), &restoreFakeRuntime{}, testr.New(t), req,
					&cleanupMounter{events: steps})
			}()

			holdPeer(t, validated, returned, letGo)
			<-returned

			assert.Equal(t, tc.wantStep, StepOf(err), "%v", err)
			if tc.peerFails {
				require.ErrorIs(t, err, &session.AbortError{Reason: session.ReasonMemberFailed})
			} else {
				require.NoError(t, err)
				// As the member's caller does once its part succeeded.
				require.NoError(t, member.Leave(groupTestContext(t)))
			}
			assert.Equal(t, tc.want, restored)
			assert.Equal(t, tc.wantSteps, received(steps))
			require.NoError(t, (<-peerEnded).err)
		})
	}
}

// nsrestore reports a cuInterpose coordinator that failed after the native CUDA
// restore, while the application still waits for restore-complete. The restore
// fails with the coordinator's error and returns no restored process, so its
// caller has nothing to signal restore-complete for, and the attempt fails
// before any member arrives at release.
func TestGroupRestoreFailsTheAttemptWhenNSRestoreReportsACoordinatorFailure(t *testing.T) {
	member, peer := joinMembers(t)
	steps := make(chan string, 8)
	// The peer restores its sockets, and is then held before release until
	// the member's restore has returned.
	letGo := make(chan struct{})
	peerEnded := runLatePeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2"), CaptureID: "capture-1"},
		false, letGo, steps, group.Release, group.SocketsRestored, group.Release)
	base := writeGroupArtifact(t, capturedAs("member-0", "member-0", "member-1"))
	// The staged copy opens no file, so the member keeps no connection.
	staging := t.TempDir()
	socket := serveCheckpointStaging(t, staging)
	// What nsrestore writes to its stdout when the in-namespace restore fails.
	reported := failStep(StepRestoreCUDA, errors.New("restore cuinterpose: cuinterpose coordinator: "+
		"exit status 3: rank 0 could not import the memory of rank 1"))
	stdout, err := json.Marshal(RestoreInNamespaceResult{Error: reported.Error(), Step: string(StepOf(reported))})
	require.NoError(t, err)
	originalExec, originalValidate := execNSRestoreFunc, validateRestoredProcessFunc
	t.Cleanup(func() { execNSRestoreFunc, validateRestoredProcessFunc = originalExec, originalValidate })
	execNSRestoreFunc = func(_ context.Context, _ logr.Logger, _ RestoreRequest, _ *types.RestoreContainerSnapshot,
		_ nsmount.MountPoint, _ string, _ *pagebroker.CustomStorageExecution, kept *keptConnections,
	) (*RestoreInNamespaceResult, error) {
		// CRIU's post-restore hook reports the restored sockets before the
		// CUDA restore starts.
		if err := awaitPeers(kept.nsrestore)(); err != nil {
			return nil, err
		}
		return nil, nsrestoreOutputOf(t, string(stdout), "").failure(exitStatusError(t, "exit 1"), nil)
	}
	validateRestoredProcessFunc = func(string, int, logr.Logger) error {
		t.Error("the restore went on past nsrestore")
		return nil
	}
	req := RestoreRequest{
		BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		TargetPodIP: "10.0.0.1", WithoutProxy: true, SkipCompatCheck: true, Group: member,
		GroupDestination:            testGroupRestoreDestination{},
		PageBrokerControlSocketPath: socket, PageBrokerRestoreMode: "staged",
	}
	restored, err := Restore(groupTestContext(t), &restoreFakeRuntime{}, testr.New(t), req, &cleanupMounter{events: steps})
	close(letGo)

	assert.Equal(t, StepRestoreCUDA, StepOf(err), "%v", err)
	require.EqualError(t, err, reported.Error())
	assert.Equal(t, RestoreResult{}, restored, "the restore returned a process to signal restore-complete for")
	outcome := <-peerEnded
	assert.True(t, outcome.committed, "whether the peer passed the admitted barrier")
	require.ErrorIs(t, outcome.err, &session.AbortError{Reason: session.ReasonMemberFailed}, "the peer passed release")
	assert.Equal(t, []string{"unmount staging", "unmount bundle", "the peer arrives at release"}, received(steps))
}

func TestRestoreRefusesAPodGroupMembersArtifactOnItsOwn(t *testing.T) {
	base := writeGroupArtifact(t, capturedAs("member-0", "member-0", "member-1"))
	mounter := stoppingMounter{stop: func() error {
		t.Error("a refused restore mounted into its placeholder")
		return errors.New("refused")
	}}
	req := RestoreRequest{
		BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		TargetPodIP: "10.0.0.1", WithoutProxy: true, SkipCompatCheck: true,
	}
	_, err := Restore(groupTestContext(t), &restoreFakeRuntime{}, testr.New(t), req, mounter)

	assert.Equal(t, StepValidateManifest, StepOf(err), "%v", err)
	require.ErrorContains(t, err,
		"the checkpoint is member member-0 of pod group capture capture-1, and restores only with its group")
}

func TestGroupCheckpointThatPanicsFailsTheAttempt(t *testing.T) {
	member, peer := joinMembers(t)
	peerEnded := runPeer(t, peer, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2")}, group.NetFreeze)
	socket := serveCheckpointStaging(t, t.TempDir())
	stubCapture(t, func(*types.CheckpointManifest) (*checkpointPhaseTimings, error) {
		panic("the dump panicked")
	})
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: socket},
	}
	req := CheckpointRequest{ContentUID: "content-uid", ContainerID: "source", ContainerName: "main", PodIP: "10.0.0.1", Group: member}

	require.PanicsWithValue(t, "the dump panicked", func() {
		_, _ = checkpoint(groupTestContext(t), checkpointImageRuntime{}, testr.New(t), req, cfg, inspectNothing(t))
	})
	require.ErrorIs(t, (<-peerEnded).err, &session.AbortError{Reason: session.ReasonMemberFailed})
}

func TestGroupRestoreThatPanicsFailsTheAttempt(t *testing.T) {
	member, peer := joinMembers(t)
	peerEnded := runPeer(t, peer,
		group.Admission{PodIP: netip.MustParseAddr("10.0.0.2"), CaptureID: "capture-1"}, group.Release)
	base := writeGroupArtifact(t, capturedAs("member-0", "member-0", "member-1"))
	mounter := stoppingMounter{stop: func() error { panic("the bundle mount panicked") }}
	req := RestoreRequest{
		BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		TargetPodIP: "10.0.0.1", WithoutProxy: true, SkipCompatCheck: true, Group: member,
		GroupDestination: testGroupRestoreDestination{},
	}

	require.PanicsWithValue(t, "the bundle mount panicked", func() {
		_, _ = Restore(groupTestContext(t), &restoreFakeRuntime{}, testr.New(t), req, mounter)
	})
	require.ErrorIs(t, (<-peerEnded).err, &session.AbortError{Reason: session.ReasonMemberFailed})
}

// joinMembers starts a coordinator with the session of one attempt of two
// members, member-0 and member-1, and joins both.
func joinMembers(t *testing.T) (*group.Member, *group.Member) {
	t.Helper()
	return joinMembersOver(t, coordinatortest.Start(t), time.Now().Add(time.Hour), nil)
}

// joinMembersOver creates a session on srv and joins both test members. When
// wrap is set, it wraps member-0's session.
func joinMembersOver(t *testing.T, srv *coordinatortest.Coordinator, deadline time.Time, wrap func(coordinator.Session) coordinator.Session,
) (*group.Member, *group.Member) {
	t.Helper()
	spec := server.Spec{UID: k8stypes.UID("attempt-1"), Deadline: deadline,
		Members: []session.Member{{ID: "member-0", Rank: 0}, {ID: "member-1", Rank: 1}}}
	require.NoError(t, srv.Ensure(groupTestContext(t), spec))
	members := make([]*group.Member, 2)
	for rank := range members {
		id := fmt.Sprintf("member-%d", rank)
		s, err := coordinator.Connect(groupTestContext(t), srv.Config(spec.UID, id))
		require.NoError(t, err)
		if rank == 0 && wrap != nil {
			s = wrap(s)
		}
		m := group.NewMember(s, string(spec.UID), id)
		// Closes the connection, if the test has not.
		t.Cleanup(func() { _ = m.Fail(context.Background()) })
		members[rank] = m
	}
	return members[0], members[1]
}

// afterBarrier runs the hook once the wait succeeds or fails, before the
// executor can act on its result.
type afterBarrier struct {
	coordinator.Session
	barrier string
	after   func()
}

func (s afterBarrier) Barrier(ctx context.Context, name string) error {
	err := s.Session.Barrier(ctx, name)
	if name == s.barrier {
		s.after()
	}
	return err
}

// publishConnections publishes a peer's inventory without waiting for the test member.
func publishConnections(ctx context.Context, peer *group.Member, sockets criu.MemberSockets) {
	value, err := json.Marshal(sockets)
	if err != nil {
		panic(err)
	}
	go func() { _, _ = peer.ExchangeConnections(ctx, value) }()
}

// peerOutcome is how a peer's part ended: whether it passed the admitted
// barrier, and the error it stopped with.
type peerOutcome struct {
	committed bool
	err       error
}

// runPeer runs a peer's admission with own, then waits at the admitted barrier
// and at each of next. It publishes an empty socket inventory, as a member
// without established TCP connections would. A peer
// that passes them leaves the attempt then, and its outcome is how Leave
// returned, which waits for the member to leave too. A peer stopped by the
// attempt's end closes its connection.
func runPeer(t *testing.T, peer *group.Member, own group.Admission, next ...string) <-chan peerOutcome {
	t.Helper()
	ctx := groupTestContext(t)
	ended := make(chan peerOutcome, 1)
	go func() {
		outcome := peerOutcome{err: peer.Admit(ctx, own)}
		if outcome.err == nil {
			outcome.err = peer.Barrier(ctx, group.Admitted)
		}
		if outcome.err == nil {
			outcome.committed = true
			publishConnections(ctx, peer, criu.MemberSockets{})
		}
		for _, barrier := range next {
			if outcome.err == nil {
				outcome.err = peer.Barrier(ctx, barrier)
			}
		}
		if outcome.err == nil {
			outcome.err = peer.Leave(ctx)
		} else {
			// The attempt has ended, so this only closes the connection.
			_ = peer.Fail(ctx)
		}
		ended <- outcome
	}()
	return ended
}

// peerDelay is how long holdPeer holds a late peer back, which gives a member
// that does not wait for it the time to go on without it.
const peerDelay = 50 * time.Millisecond

// runLatePeer runs a peer as runPeer does, on through every barrier of next
// before held, and holds it before held until letGo is closed. The peer then
// arrives at held, and at the barriers of next after it, or, if fails is set,
// fails the attempt instead, as a peer whose own step before held failed
// would. It records which on steps, before it does it. A peer that passes
// every barrier leaves the attempt, as runPeer's does.
func runLatePeer(t *testing.T, peer *group.Member, own group.Admission, fails bool,
	letGo <-chan struct{}, steps chan<- string, held string, next ...string,
) <-chan peerOutcome {
	t.Helper()
	ctx := groupTestContext(t)
	at := slices.Index(next, held)
	passed, after := next[:at], next[at+1:]
	ended := make(chan peerOutcome, 1)
	go func() {
		outcome := peerOutcome{err: peer.Admit(ctx, own)}
		if outcome.err == nil {
			outcome.err = peer.Barrier(ctx, group.Admitted)
		}
		if outcome.err == nil {
			outcome.committed = true
			publishConnections(ctx, peer, criu.MemberSockets{})
		}
		for _, barrier := range passed {
			if outcome.err == nil {
				outcome.err = peer.Barrier(ctx, barrier)
			}
		}
		if outcome.err == nil {
			select {
			case <-letGo:
				if fails {
					steps <- "the peer fails"
				} else {
					steps <- "the peer arrives at " + held
					outcome.err = peer.Barrier(ctx, held)
					for _, barrier := range after {
						if outcome.err == nil {
							outcome.err = peer.Barrier(ctx, barrier)
						}
					}
				}
			case <-ctx.Done():
				outcome.err = ctx.Err()
			}
		}
		if outcome.err == nil && !fails {
			outcome.err = peer.Leave(ctx)
		} else {
			// The peer's own failure, which ends the attempt as
			// session.ReasonMemberFailed, unless the attempt has ended already
			// and this only closes the connection.
			_ = peer.Fail(ctx)
		}
		ended <- outcome
	}()
	return ended
}

// holdPeer waits until the member has reached its last step before a barrier,
// then holds the late peer back for peerDelay before it closes letGo. It fails
// the test if the member returns before then.
func holdPeer(t *testing.T, reached, returned <-chan struct{}, letGo chan<- struct{}) {
	t.Helper()
	select {
	case <-reached:
	case <-returned:
		t.Fatal("the member returned before it reached the barrier")
	}
	select {
	case <-time.After(peerDelay):
	case <-returned:
		t.Fatal("the member returned while its peer was held back")
	}
	close(letGo)
}

// assertPeerStoppedByTheFailure checks that the peer's part ends, stopped by
// the member's failure, while the member's next cleanup step waits for the
// test. It does not stop the test, which then lets that step go.
func assertPeerStoppedByTheFailure(t *testing.T, peerEnded <-chan peerOutcome) {
	t.Helper()
	select {
	case outcome := <-peerEnded:
		assert.ErrorIs(t, outcome.err, &session.AbortError{Reason: session.ReasonMemberFailed})
	// Well inside the deadlines of the test's PageBroker.
	case <-time.After(2 * time.Second):
		t.Error("the member's failure did not reach the peer before its cleanup")
	}
}

func expectGroupStep(t *testing.T, steps <-chan string, returned <-chan error, want string) {
	t.Helper()
	select {
	case got := <-steps:
		assert.Equal(t, want, got)
	case err := <-returned:
		t.Fatalf("operation returned before %q: %v", want, err)
	case <-time.After(pageBrokerTestTimeout):
		t.Fatalf("timed out waiting for %q", want)
	}
}

// received closes steps, once nothing sends on it any more, and returns what
// it holds.
func received(steps chan string) []string {
	close(steps)
	var all []string
	for step := range steps {
		all = append(all, step)
	}
	return all
}

// serveCheckpointStaging answers the PageBroker requests of a capture or a
// staged restore until the test ends: its preparation with staging, its
// commit, and its abort.
func serveCheckpointStaging(t *testing.T, staging string) string {
	t.Helper()
	return recordCheckpointStaging(t, staging, nil)
}

// recordCheckpointStaging is serveCheckpointStaging, which also sends on
// requests, unless it is nil, what each request asks for, before it answers
// it: prepare, staged restore, commit or abort. Any other request fails the
// test.
func recordCheckpointStaging(t *testing.T, staging string, requests chan<- string) string {
	t.Helper()
	listener := listenPageBroker(t)
	served := make(chan error, 1)
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				served <- nil
				return
			}
			request, err := readPageBrokerTestRequest(connection)
			if err == nil {
				response := &pagebroker.Response{}
				var asked string
				switch {
				case request.GetPrepareStagedCheckpoint() != nil:
					asked = "prepare"
					response.Result = &pagebroker.Response_StagedCheckpointDirectory{
						StagedCheckpointDirectory: &pagebroker.StagedCheckpointDirectory{ImageDirectory: &staging},
					}
				case request.GetStagedRestore() != nil:
					asked = "staged restore"
					response.Result = &pagebroker.Response_StagedRestoreDirectory{
						StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: &staging},
					}
				case request.GetCommit() != nil:
					asked = "commit"
					response.Result = &pagebroker.Response_CommitComplete{CommitComplete: &pagebroker.CommitComplete{}}
				case request.GetAbort() != nil:
					asked = "abort"
					response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
				default:
					// Answered with no result, which the client refuses.
					asked = fmt.Sprintf("unexpected %T", request.GetCommand())
					t.Errorf("PageBroker received a request that no step of the test sends: %T", request.GetCommand())
				}
				if requests != nil {
					select {
					case requests <- asked:
					case <-t.Context().Done():
						_ = connection.Close()
						served <- nil
						return
					}
				}
				err = replyPageBrokerTest(connection, request, response)
			}
			_ = connection.Close()
			if err != nil {
				served <- err
				return
			}
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		waitPageBrokerTest(t, served)
	})
	return listener.Addr().String()
}

// inspectNothing inspects a source without CUDA processes, and without
// anything else a capture's later steps would read.
func inspectNothing(t *testing.T) func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
	return func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
		return &types.CheckpointContainerSnapshot{PID: 1, RootFS: t.TempDir(), HostCgroupPath: testSourceCgroup}, 0, nil
	}
}

// The test process supplies a real PID for source and CUDA tree checks. All
// operations that would checkpoint its GPU or dump it are stubbed.
func cudaSourceRuntime() *changingCaptureRuntime {
	return &changingCaptureRuntime{pid: os.Getpid(), state: runtimeapi.ContainerState_CONTAINER_RUNNING}
}

// inspectCUDA inspects a source with one CUDA process, and without anything
// else a capture's later steps would read.
func inspectCUDA(t *testing.T) func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
	return func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
		return &types.CheckpointContainerSnapshot{PID: os.Getpid(), RootFS: t.TempDir(), HostCgroupPath: testSourceCgroup, CUDAHostPIDs: []int{os.Getpid()}, CUDANSPIDs: []int{1}}, 0, nil
	}
}

// stubCuInterpose has every CUDA process of the source load cuInterpose's
// core, so its coordinator runs, and replaces that coordinator's inspection,
// in the group's admission, with inspect.
func stubCuInterpose(t *testing.T, inspect func(cuda.CuInterposeTarget) error) {
	t.Helper()
	originalLibraries, originalCoordinator := inspectCuInterposeFunc, inspectWithRelayFunc
	t.Cleanup(func() { inspectCuInterposeFunc, inspectWithRelayFunc = originalLibraries, originalCoordinator })
	inspectCuInterposeFunc = func(_ context.Context, state *types.CheckpointContainerSnapshot, _, _ bool) (*types.CuInterposeManifest, error) {
		manifest := testCuInterposeIdentity()
		manifest.PIDs = state.CUDANSPIDs
		return manifest, nil
	}
	inspectWithRelayFunc = func(_ context.Context, target cuda.CuInterposeTarget) error { return inspect(target) }
}

// stubGPUCheckpoint replaces the two steps of a capture's GPU checkpoint that
// run against the source: the cuInterpose coordinator's preparation, with
// prepare, and the CUDA checkpoint of the source's processes, which succeeds
// and then calls checkpointed.
func stubGPUCheckpoint(t *testing.T, prepare func(cuda.CuInterposeTarget) error, checkpointed func()) {
	t.Helper()
	originalPrepare, originalCheckpoint := prepareCuInterposeFunc, checkpointProcessTreeFunc
	t.Cleanup(func() { prepareCuInterposeFunc, checkpointProcessTreeFunc = originalPrepare, originalCheckpoint })
	prepareCuInterposeFunc = func(_ context.Context, target cuda.CuInterposeTarget, _ string) error { return prepare(target) }
	checkpointProcessTreeFunc = func(context.Context, []int, string, string, logr.Logger) (cuda.CheckpointPhaseTimings, error) {
		checkpointed()
		return cuda.CheckpointPhaseTimings{}, nil
	}
}

// fabricPeersOfTwo is rmp_serde's encoding of what the relays' leader records
// for two ranks that share memory: {0: {peers: [1], multicast: []},
// 1: {peers: [0], multicast: []}}, or, with multicast set,
// {0: {peers: [1], multicast: [1]}, 1: {peers: [0], multicast: [0]}}.
func fabricPeersOfTwo(multicast bool) []byte {
	if multicast {
		return []byte("\x82\x00\x82\xa5peers\x91\x01\xa9multicast\x91\x01" +
			"\x01\x82\xa5peers\x91\x00\xa9multicast\x91\x00")
	}
	return []byte("\x82\x00\x82\xa5peers\x91\x01\xa9multicast\x90" +
		"\x01\x82\xa5peers\x91\x00\xa9multicast\x90")
}

// insertThroughRelay inserts value under key in the session's cuinterpose
// namespace, through relay's session socket, as the relay's coordinator would.
func insertThroughRelay(relay *cuda.CuInterposeRelay, key string, value []byte) error {
	request := map[string]any{"op": "insert", "id": 1, "key": key, "value": value}
	if err := relaytest.WriteFrame(relay.Session, request); err != nil {
		return err
	}
	answer, err := relaytest.ReadFrame(relay.Session)
	if err != nil {
		return err
	}
	if answer["ok"] != true {
		return fmt.Errorf("insert %s: %v", key, answer["code"])
	}
	return nil
}

// stubCapture replaces the GPU checkpoint and the dump, the first steps after
// a capture's admission, with capture, which receives the manifest.
func stubCapture(t *testing.T, capture func(*types.CheckpointManifest) (*checkpointPhaseTimings, error)) {
	t.Helper()
	original := captureCheckpointFunc
	t.Cleanup(func() { captureCheckpointFunc = original })
	captureCheckpointFunc = func(_ context.Context, _ *criurpc.CriuOpts, _ *types.CRIUSettings, data *types.CheckpointManifest,
		_ *types.CheckpointContainerSnapshot, _, _ string, _ logr.Logger, _ *pagebroker.CustomStorageExecution,
		_ CheckpointRequest, _ func() error,
	) (*checkpointPhaseTimings, error) {
		return capture(data)
	}
}

// writeGroupArtifact writes the artifact of content "content" and container
// "main" under a new base path, which it returns, as a member of the group
// capture captured, with the Pod IP that captured lists for that member.
func writeGroupArtifact(t *testing.T, captured *types.PodGroupManifest) string {
	t.Helper()
	return writeGroupGPUArtifact(t, captured, types.CUDAManifest{})
}

// writeGroupGPUArtifact is writeGroupArtifact for a member whose container
// was captured with gpus.
func writeGroupGPUArtifact(t *testing.T, captured *types.PodGroupManifest, gpus types.CUDAManifest) string {
	t.Helper()
	base := t.TempDir()
	directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(directory, 0o700))
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	manifest.PodGroup = captured
	manifest.CUDA = gpus
	manifest.K8s.PodIP = captured.Members[captured.Rank()].PodIP.String()
	require.NoError(t, types.WriteManifest(directory, manifest))
	return base
}

// restoreContainerWithGPU returns a runtime whose restore container has one
// GPU, gpu: the container's own nvidia-smi listing names it, and the host's
// driver procfs gives its place in bus order.
func restoreContainerWithGPU(t *testing.T, gpu string) *restoreFakeRuntime {
	t.Helper()
	tools := t.TempDir()
	listing := "#!/bin/sh\necho 'GPU 0: Test GPU (UUID: " + gpu + ")'\n"
	require.NoError(t, os.WriteFile(filepath.Join(tools, "nsenter"), []byte(listing), 0o700))
	t.Setenv("PATH", tools+string(os.PathListSeparator)+os.Getenv("PATH"))
	hostProc := t.TempDir()
	card := filepath.Join(hostProc, "driver", "nvidia", "gpus", "0000:10:00.0")
	require.NoError(t, os.MkdirAll(card, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(card, "information"), []byte("GPU UUID: \t "+gpu+"\n"), 0o600))
	original := hostProcPath
	t.Cleanup(func() { hostProcPath = original })
	hostProcPath = hostProc
	// Container visibility alone, so discovery needs no Kubernetes or kubelet.
	return &restoreFakeRuntime{env: []string{"NVIDIA_VISIBLE_DEVICES=none"}}
}

// stoppingMounter stops a restore at its first mount, the first step after
// admission on a node without PageBroker's GPU path, with what stop returns.
type stoppingMounter struct{ stop func() error }

func (m stoppingMounter) MountBundle(context.Context, int) (nsmount.MountPoint, error) {
	return nil, m.stop()
}

func (stoppingMounter) MountCuInterpose(context.Context, nsmount.MountPoint) (nsmount.MountPoint, error) {
	return nil, errors.New("not reached")
}

func (stoppingMounter) MountArtifact(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	return nil, errors.New("not reached")
}

func (stoppingMounter) MountPageBroker(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	return nil, errors.New("not reached")
}

// stagingFailsMounter mounts the bundle as cleanupMounter does, then fails to
// mount the staging that PageBroker prepared.
type stagingFailsMounter struct{ cleanupMounter }

func (*stagingFailsMounter) MountPageBroker(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	return nil, errors.New("the staging mount failed")
}

func groupTestContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// capturedAs returns the pod group section of member's artifact of the capture
// "capture-1", whose members have ids, by rank.
func capturedAs(member string, ids ...string) *types.PodGroupManifest {
	captured := &types.PodGroupManifest{Version: types.PodGroupManifestVersion, CaptureUID: "capture-1", MemberID: member}
	for rank, id := range ids {
		captured.Members = append(captured.Members, types.PodGroupManifestMember{
			ID: id, PodUID: "pod-" + id, Containers: []string{"main"}, PodIP: netip.AddrFrom4([4]byte{10, 0, 0, byte(rank + 1)}),
		})
	}
	return captured
}

func TestGroupRestoreRefusesAHostNetworkPodBeforeItHoldsConnections(t *testing.T) {
	for _, tc := range []struct {
		name string
		// keptConnections marks the artifact as that of a capture that kept its
		// established TCP connections.
		keptConnections bool
		wantStep        Step
		wantErr         string
		wantMounted     bool
		wantCommitted   bool
		wantReason      string
	}{
		{
			name:            "the capture kept its TCP connections",
			keptConnections: true,
			wantStep:        StepAdmitGroup,
			wantErr: "the restore Pod sets hostNetwork, and a pod group does not keep the TCP connections " +
				"of a hostNetwork Pod: run it on the Pod network, without hostNetwork",
			wantReason: session.ReasonRefused,
		},
		{
			name:          "the capture kept no TCP connection",
			wantStep:      StepMountBundle,
			wantMounted:   true,
			wantCommitted: true,
			wantReason:    session.ReasonMemberFailed,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			member, peer := joinMembers(t)
			peerEnded := runPeer(t, peer,
				group.Admission{PodIP: netip.MustParseAddr("10.0.0.2"), CaptureID: "capture-1"}, group.Release)
			base := writeGroupArtifact(t, capturedAs("member-0", "member-0", "member-1"))
			directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
			require.NoError(t, err)
			manifest, err := types.ReadManifest(directory)
			require.NoError(t, err)
			manifest.CRIUDump.CRIU.TcpEstablished = tc.keptConnections
			require.NoError(t, types.WriteManifest(directory, manifest))

			// The hold is installed only after the restore source is mounted,
			// which comes after the bundle.
			mounted := false
			mounter := stoppingMounter{stop: func() error {
				mounted = true
				return errors.New("the bundle mount failed")
			}}
			req := RestoreRequest{
				BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
				TargetPodIP: "10.0.0.1", HostNetwork: true, WithoutProxy: true, SkipCompatCheck: true, Group: member,
				GroupDestination: testGroupRestoreDestination{},
			}
			_, err = Restore(groupTestContext(t), &restoreFakeRuntime{}, testr.New(t), req, mounter)

			assert.Equal(t, tc.wantStep, StepOf(err), "%v", err)
			if tc.wantErr != "" {
				assert.ErrorContains(t, err, tc.wantErr)
			}
			assert.Equal(t, tc.wantMounted, mounted)
			outcome := <-peerEnded
			assert.Equal(t, tc.wantCommitted, outcome.committed, "whether the peer passed the admitted barrier")
			require.ErrorIs(t, outcome.err, &session.AbortError{Reason: tc.wantReason})
		})
	}
}

// Reciprocal image sockets survive address remapping; a bystander at the peer IP does not.
func TestGroupRestoreHoldsTheConnectionsOfMembersOnSwappedNodes(t *testing.T) {
	member, peer := joinMembers(t)
	ctx := groupTestContext(t)
	admitted := make(chan error, 1)
	go func() {
		admitted <- peer.Admit(ctx, group.Admission{PodIP: netip.MustParseAddr("10.0.0.1"), CaptureID: "capture-1"})
	}()
	require.NoError(t, member.Admit(ctx, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2"), CaptureID: "capture-1"}))
	require.NoError(t, <-admitted)
	publishConnections(ctx, peer, criu.MemberSockets{
		Candidates: []criu.TCPTuple{tcpTuple("10.0.0.2:6001", "10.0.0.1:40000")},
	})
	// The member was captured at 10.0.0.1, and the peer at 10.0.0.2.
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.1", nil),
		types.OverlayManifest{}, types.HostManifest{})
	manifest.PodGroup = capturedAs("member-0", "member-0", "member-1")
	manifest.CRIUDump.CRIU.TcpEstablished = true
	staging := t.TempDir()
	writeConnectionsImage(t, staging,
		[2]netip.AddrPort{netip.MustParseAddrPort("10.0.0.1:40000"), netip.MustParseAddrPort("10.0.0.2:6001")},
		[2]netip.AddrPort{netip.MustParseAddrPort("10.244.1.1:40001"), netip.MustParseAddrPort("10.0.0.2:6001")},
		[2]netip.AddrPort{netip.MustParseAddrPort("10.0.0.1:40002"), netip.MustParseAddrPort("10.0.0.2:10250")})
	cgroupPath, held := stubInstallHold(t, &fakeHold{})
	snap := &types.RestoreContainerSnapshot{CgroupRoots: []*criurpc.CgroupRoot{{Ctrl: proto.String(""), Path: proto.String("/kubepods.slice/cri-containerd-5256.scope")}}}

	k, err := keepConnections(ctx, testr.New(t), member, manifest, "10.0.0.2", snap, staging)
	require.NoError(t, err)
	defer k.close()
	// As the restore does once nsrestore has exited, which this test has not
	// started.
	defer func() { _ = k.wait(errors.New("nsrestore did not run")) }()

	assert.Equal(t, "/sys/fs/cgroup"+snap.UnifiedCgroupRoot(), *cgroupPath, "the cgroup of the hold")
	assert.Equal(t, []criu.TCPConnection{keptConnection("10.0.0.2:40000", "10.0.0.1:6001")}, *held,
		"the connections the agent holds")
	cmd := &exec.Cmd{}
	k.inherit(cmd)
	assert.Equal(t, []string{"--peer-ips", "10.0.0.2=10.0.0.1", "--peer-sync-fd", "3", "--keep-plan-fd", "4"}, cmd.Args,
		"what the agent passes nsrestore")
	// The peer has another IP now, so the member leaves it no port.
	assert.Equal(t, criu.KeepPlan{Connections: []criu.TCPTuple{tcpTuple("10.0.0.1:40000", "10.0.0.2:6001")}}, passedPlan(t, k),
		"the plan the agent passes nsrestore")
}

// tcpTuple returns the connection from local to remote.
func tcpTuple(local, remote string) criu.TCPTuple {
	return criu.TCPTuple{Local: netip.MustParseAddrPort(local), Remote: netip.MustParseAddrPort(remote)}
}

// passedPlan reads the plan that k passes nsrestore, as nsrestore does, and
// leaves it for nsrestore to read.
func passedPlan(t *testing.T, k *keptConnections) criu.KeepPlan {
	t.Helper()
	fd, err := unix.Dup(int(k.plan.Fd()))
	require.NoError(t, err)
	plan, err := ReadKeepPlan(os.NewFile(uintptr(fd), "keep-plan"))
	require.NoError(t, err)
	return plan
}

// A member whose image has more connections to the members' IPs than one
// value of the session holds fails its restore with the limit, and tells the
// group nothing.
func TestGroupRestoreRefusesToPublishMoreConnectionsThanAValueHolds(t *testing.T) {
	member, peer := joinMembers(t)
	ctx := groupTestContext(t)
	admitted := make(chan error, 1)
	go func() {
		admitted <- peer.Admit(ctx, group.Admission{PodIP: netip.MustParseAddr("10.0.0.2"), CaptureID: "capture-1"})
	}()
	require.NoError(t, member.Admit(ctx, group.Admission{PodIP: netip.MustParseAddr("10.0.0.1"), CaptureID: "capture-1"}))
	require.NoError(t, <-admitted)
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.1", nil),
		types.OverlayManifest{}, types.HostManifest{})
	manifest.PodGroup = capturedAs("member-0", "member-0", "member-1")
	manifest.CRIUDump.CRIU.TcpEstablished = true
	staging := t.TempDir()
	var connections [][2]netip.AddrPort
	local, remote := netip.MustParseAddr("10.0.0.1"), netip.MustParseAddrPort("10.0.0.2:6001")
	for port := uint16(20000); len(connections) < 40000; port++ {
		connections = append(connections, [2]netip.AddrPort{netip.AddrPortFrom(local, port), remote})
	}
	writeConnectionsImage(t, staging, connections...)
	stubInstallHold(t, &fakeHold{})
	snap := &types.RestoreContainerSnapshot{CgroupRoots: []*criurpc.CgroupRoot{{Ctrl: proto.String(""), Path: proto.String("/kubepods.slice/cri-containerd-5256.scope")}}}

	_, err := keepConnections(ctx, testr.New(t), member, manifest, "10.0.0.1", snap, staging)

	require.ErrorContains(t, err, "the member's 40000 TCP candidates")
	require.ErrorContains(t, err, fmt.Sprintf("over the limit of %d bytes", maxConnectionsValue))
	read, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	_, err = peer.ExchangeConnections(read, []byte(`{}`))
	require.ErrorIs(t, err, context.DeadlineExceeded, "whether the peer read connections of the member")
}

// A capture with tcpClose, and so without tcpEstablished, has CRIU restore
// every TCP socket closed. Its restore keeps no connection: it installs no
// hold, and its plan has none, so nsrestore's rewrite of the image disconnects
// the sockets as it does for a Pod restored on its own. The member still tells
// the group of its image, and passes sockets-restored with it.
func TestGroupRestoreKeepsNoConnectionOfACaptureThatClosedThem(t *testing.T) {
	member, peer := joinMembers(t)
	ctx := groupTestContext(t)
	peerEnded := make(chan error, 1)
	go func() {
		err := peer.Admit(ctx, group.Admission{PodIP: netip.MustParseAddr("10.0.0.1"), CaptureID: "capture-1"})
		if err == nil {
			err = peer.Barrier(ctx, group.Admitted)
		}
		if err == nil {
			// The peer must see an explicit empty record. An absent record
			// would leave a real peer waiting until the session deadline.
			var inventories [][]byte
			inventories, err = peer.ExchangeConnections(ctx, []byte(`{"candidates":["10.0.0.2:6001>10.0.0.1:40000"]}`))
			if err == nil {
				assert.JSONEq(t, "{}", string(inventories[member.Rank()]))
			}
		}
		for _, barrier := range []string{group.SocketsRestored, group.Release} {
			if err == nil {
				err = peer.Barrier(ctx, barrier)
			}
		}
		if err == nil {
			err = peer.Leave(ctx)
		}
		peerEnded <- err
	}()
	base := writeGroupArtifact(t, capturedAs("member-0", "member-0", "member-1"))
	directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
	require.NoError(t, err)
	manifest, err := types.ReadManifest(directory)
	require.NoError(t, err)
	manifest.CRIUDump.CRIU.TcpClose = true
	require.NoError(t, types.WriteManifest(directory, manifest))
	// The dump found an established connection to the peer, which the restore
	// of a capture with tcpEstablished keeps.
	staging := t.TempDir()
	writeConnectionsImage(t, staging, [2]netip.AddrPort{netip.MustParseAddrPort("10.0.0.1:40000"), netip.MustParseAddrPort("10.0.0.2:6001")})
	unmoved := criu.IPMap{
		netip.MustParseAddr("10.0.0.1"): netip.MustParseAddr("10.0.0.1"),
		netip.MustParseAddr("10.0.0.2"): netip.MustParseAddr("10.0.0.2"),
	}
	inImage, err := criu.ReadMemberSockets(staging, netip.MustParseAddr("10.0.0.1"), unmoved)
	require.NoError(t, err)
	require.Equal(t, []criu.TCPTuple{tcpTuple("10.0.0.1:40000", "10.0.0.2:6001")}, inImage.Candidates)
	socket := serveCheckpointStaging(t, staging)
	// nsrestore is replaced by its post-restore hook, as in
	// TestGroupRestoreCompletesOnlyOnceEveryMemberArrivesAtRelease. It records
	// the connections the agent holds and what the agent passes nsrestore.
	originalExec, originalValidate := execNSRestoreFunc, validateRestoredProcessFunc
	t.Cleanup(func() { execNSRestoreFunc, validateRestoredProcessFunc = originalExec, originalValidate })
	var held []criu.TCPConnection
	var passed []string
	var plan criu.KeepPlan
	execNSRestoreFunc = func(_ context.Context, _ logr.Logger, _ RestoreRequest, _ *types.RestoreContainerSnapshot,
		_ nsmount.MountPoint, _ string, _ *pagebroker.CustomStorageExecution, kept *keptConnections,
	) (*RestoreInNamespaceResult, error) {
		held = kept.connections
		cmd := &exec.Cmd{}
		kept.inherit(cmd)
		passed = cmd.Args
		plan = passedPlan(t, kept)
		if err := awaitPeers(kept.nsrestore)(); err != nil {
			return nil, err
		}
		return &RestoreInNamespaceResult{RestoredPID: 4242}, nil
	}
	validateRestoredProcessFunc = func(string, int, logr.Logger) error { return nil }
	req := RestoreRequest{
		BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		TargetPodIP: "10.0.0.1", HostNetwork: true, WithoutProxy: true, SkipCompatCheck: true, Group: member,
		GroupDestination:            testGroupRestoreDestination{},
		PageBrokerControlSocketPath: socket, PageBrokerRestoreMode: "staged",
	}
	_, err = Restore(ctx, &restoreFakeRuntime{}, testr.New(t), req, &cleanupMounter{events: make(chan string, 8)})

	// A hold could not be installed here, so a restore that tried fails.
	require.NoError(t, err)
	assert.Empty(t, held, "the connections the agent holds")
	assert.Equal(t, []string{"--peer-ips", "", "--peer-sync-fd", "3", "--keep-plan-fd", "4"}, passed,
		"what the agent passes nsrestore")
	assert.Empty(t, plan.Connections, "the connections the plan keeps")
	require.NoError(t, member.Leave(ctx))
	require.NoError(t, <-peerEnded)
}

// writeConnectionsImage writes in dir the image of the files a CRIU dump found
// open: one established IPv4 TCP connection for each of connections, from its
// first address to its second.
func writeConnectionsImage(t *testing.T, dir string, connections ...[2]netip.AddrPort) {
	t.Helper()
	words := func(addr netip.Addr) []uint32 {
		address := addr.As4()
		return []uint32{binary.LittleEndian.Uint32(address[:])}
	}
	var entries []*crit.CriuEntry
	for i, connection := range connections {
		local, remote := connection[0], connection[1]
		id := uint32(i + 1)
		entries = append(entries, &crit.CriuEntry{Message: &fdinfo.FileEntry{
			Type: fdinfo.FdTypes_INETSK.Enum(),
			Id:   proto.Uint32(id),
			Isk: &sk_inet.InetSkEntry{
				Id:      proto.Uint32(id),
				Ino:     proto.Uint32(100 + id),
				Family:  proto.Uint32(unix.AF_INET),
				Type:    proto.Uint32(unix.SOCK_STREAM),
				Proto:   proto.Uint32(unix.IPPROTO_TCP),
				State:   proto.Uint32(1), // TCP_ESTABLISHED
				SrcPort: proto.Uint32(uint32(local.Port())),
				DstPort: proto.Uint32(uint32(remote.Port())),
				SrcAddr: words(local.Addr()),
				DstAddr: words(remote.Addr()),
				Flags:   proto.Uint32(0),
				Backlog: proto.Uint32(0),
				Fown: &fown.FownEntry{
					Uid: proto.Uint32(0), Euid: proto.Uint32(0), Signum: proto.Uint32(0), PidType: proto.Uint32(0), Pid: proto.Uint32(0),
				},
				Opts: &sk_opts.SkOptsEntry{
					SoSndbuf: proto.Uint32(0), SoRcvbuf: proto.Uint32(0),
					SoSndTmoSec: proto.Uint64(0), SoSndTmoUsec: proto.Uint64(0),
					SoRcvTmoSec: proto.Uint64(0), SoRcvTmoUsec: proto.Uint64(0),
				},
				NsId: proto.Uint32(9),
			},
		}})
	}
	file, err := os.Create(filepath.Join(dir, "files.img"))
	require.NoError(t, err)
	defer file.Close()
	image := &crit.CriuImage{Magic: "FILES", EntryType: &fdinfo.FileEntry{}, Entries: entries}
	require.NoError(t, crit.New(nil, file, "", false, false).Encode(image))
}
