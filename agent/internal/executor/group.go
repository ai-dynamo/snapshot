// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"time"

	"github.com/go-logr/logr"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"

	"github.com/ai-dynamo/snapshot/agent/internal/cuda"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

// groupFailTimeout bounds failing an attempt after a member's capture or
// restore failed, which may have to wait for the coordinator.
const groupFailTimeout = 30 * time.Second

// inspectWithRelayFunc is overridden in tests: cuda.InspectCuInterpose runs
// the cuInterpose coordinator in the source's namespaces, which a unit test
// cannot satisfy.
var inspectWithRelayFunc = cuda.InspectCuInterpose

// admitCapture runs a capture's admission: the member refuses a hostNetwork
// Pod when the capture keeps its TCP connections, and a source container whose
// cgroup cannot hold its traffic. It then publishes its Pod IP, its Pod's UID,
// its captured container and whether it runs a cuInterpose relay, reads every
// other member's, inspects with the other relays, whose leader validates the
// group's topology and records which relays share GPU memory over NVLink, and
// passes the admitted barrier, after which the attempt commits. It returns the
// members whose Pods share GPU memory over NVLink with this member's.
func admitCapture(ctx context.Context, g *group.Member, podIP, podUID, container string,
	hostNetwork, keepsConnections bool, state *types.CheckpointContainerSnapshot, check func() error,
) (group.FabricPeers, error) {
	if err := checkPodNetwork("the source Pod", hostNetwork, keepsConnections); err != nil {
		return group.FabricPeers{}, err
	}
	if keepsConnections {
		if state.HostCgroupPath == "" {
			return group.FabricPeers{}, errors.New("the cgroup of the source Pod's container is not known")
		}
		if err := checkSourceHoldFunc(state.HostCgroupPath); err != nil {
			return group.FabricPeers{}, err
		}
		if err := checkSourceFreezeFunc(state.HostCgroupPath); err != nil {
			return group.FabricPeers{}, err
		}
	}
	ip, err := netip.ParseAddr(podIP)
	if err != nil {
		return group.FabricPeers{}, fmt.Errorf("the Pod's IP: %w", err)
	}
	runsRelay := state.CuInterpose.UsesCoordinator()
	admission := group.Admission{PodIP: ip, PodUID: podUID, Containers: []string{container}, RunsRelay: runsRelay}
	if err := g.Admit(ctx, admission); err != nil {
		return group.FabricPeers{}, err
	}
	if keepsConnections {
		seen := make(map[netip.Addr]bool)
		for _, member := range g.Admissions() {
			if seen[member.PodIP] {
				return group.FabricPeers{}, fmt.Errorf("multiple members share Pod IP %s", member.PodIP)
			}
			seen[member.PodIP] = true
		}
	}
	var fabricPeers group.FabricPeers
	if runsRelay {
		if err := check(); err != nil {
			return group.FabricPeers{}, err
		}
		err := withRelay(ctx, g, func(relay *cuda.CuInterposeRelay) error {
			return inspectWithRelayFunc(ctx, coordinatorTarget(state.PID, state.CuInterpose.PIDs, relay))
		})
		if err != nil {
			return group.FabricPeers{}, fmt.Errorf("inspect cuinterpose: %w", err)
		}
		if fabricPeers, err = g.FabricPeers(ctx); err != nil {
			return group.FabricPeers{}, err
		}
	}
	if err := enterAdmitted(ctx, g, check); err != nil {
		return group.FabricPeers{}, err
	}
	return fabricPeers, nil
}

// withRelay runs a cuInterpose coordinator through run, as g's relay when g is
// set, while the agent serves the relay's session socket.
func withRelay(ctx context.Context, g *group.Member, run func(*cuda.CuInterposeRelay) error) error {
	if g == nil {
		return run(nil)
	}
	relay, err := g.OpenRelay(ctx)
	if err != nil {
		return err
	}
	if relay == nil {
		return run(nil)
	}
	err = run(&cuda.CuInterposeRelay{Session: relay.File, Args: relay.Args})
	return errors.Join(err, relay.Close())
}

// groupManifest records g's part in the capture, once it has been admitted,
// with fabricPeers, the members whose Pods share GPU memory over NVLink with
// this member's.
func groupManifest(g *group.Member, fabricPeers group.FabricPeers) *types.PodGroupManifest {
	ids := g.MemberIDs()
	members := make([]types.PodGroupManifestMember, len(ids))
	for rank, a := range g.Admissions() {
		members[rank] = types.PodGroupManifestMember{ID: ids[rank], PodUID: a.PodUID, Containers: a.Containers, PodIP: a.PodIP}
	}
	return &types.PodGroupManifest{
		Version:        types.PodGroupManifestVersion,
		CaptureUID:     g.Attempt(),
		MemberID:       g.ID(),
		Members:        members,
		FabricPeers:    fabricPeers.Peers,
		MulticastPeers: fabricPeers.Multicast,
	}
}

// admitRestore runs a restore's admission: the member checks that its artifact
// is its own part of a group capture, publishes its new Pod IP, the capture it
// restores, whether it runs a cuInterpose relay and, if its Pod shared GPU
// memory over NVLink at capture, where gpus, its restore container's GPUs, are
// in their NVLink fabric. It reads every other member's, checks that the
// members that shared GPU memory can share it again, as checkFabric does, runs
// check, and passes the admitted barrier, after which the attempt commits.
// check can read every member's admission, and its failure refuses the
// attempt.
func admitRestore(ctx context.Context, g *group.Member, targetPodIP string, manifest *types.CheckpointManifest, gpus []string,
	check func() error,
) error {
	captured := manifest.PodGroup
	if err := checkGroupArtifact(captured, g.ID(), g.Rank(), len(g.MemberIDs())); err != nil {
		return err
	}
	ip, err := netip.ParseAddr(targetPodIP)
	if err != nil {
		return fmt.Errorf("the restore Pod's IP: %w", err)
	}
	admission := group.Admission{PodIP: ip, CaptureID: captured.CaptureUID, RunsRelay: manifest.CuInterpose.UsesCoordinator()}
	// A member whose Pod shared no GPU memory over NVLink needs no fabric.
	if len(captured.FabricPeers) > 0 {
		fabric, err := readGPUFabricFunc(ctx, gpus)
		if err != nil {
			return fmt.Errorf("read the NVLink fabric of the restore Pod's GPUs: %w", err)
		}
		admission.Fabric = &group.FabricAdmission{
			Peers: captured.FabricPeers, Multicast: captured.MulticastPeers, GPUs: fabric,
		}
	}
	if err := g.Admit(ctx, admission); err != nil {
		return err
	}
	unchecked, err := checkFabric(g.Rank(), g.Admissions())
	if err != nil {
		return err
	}
	if unchecked != "" {
		logr.FromContextOrDiscard(ctx).Info("Checked the members that shared a multicast object by their legacy "+
			"NVLink clique alone", "reason", unchecked)
	}
	return enterAdmitted(ctx, g, check)
}

// Each member rechecks its container after admission and any relay work.
// Until it enters the barrier it can still refuse the attempt for everyone.
func enterAdmitted(ctx context.Context, g *group.Member, check func() error) error {
	if err := check(); err != nil {
		return err
	}
	return g.Barrier(ctx, group.Admitted)
}

// ErrPinnedContainerChanged reports that the inspected process exited or the
// runtime now associates the original container ID with a different process.
var ErrPinnedContainerChanged = errors.New("the pinned container changed")

func checkPinnedContainer(ctx context.Context, rt snapshotruntime.Runtime, id string, expectedPID int) error {
	// An exited container can remain visible to CRI after its PID is gone.
	state, err := rt.ContainerState(ctx, id)
	if err != nil {
		return fmt.Errorf("check the state of container %q: %w", id, err)
	}
	if state == runtimeapi.ContainerState_CONTAINER_EXITED {
		return fmt.Errorf("%w: container %q is %s", ErrPinnedContainerChanged, id, state)
	}
	if state != runtimeapi.ContainerState_CONTAINER_RUNNING {
		return fmt.Errorf("container %q is %s", id, state)
	}
	pid, _, err := rt.ResolveContainer(ctx, id)
	if errors.Is(err, snapshotruntime.ErrContainerNotFound) {
		return fmt.Errorf("%w: resolve container %q: %w", ErrPinnedContainerChanged, id, err)
	}
	if err != nil {
		return fmt.Errorf("resolve the pinned container %q again: %w", id, err)
	}
	if pid <= 0 {
		return fmt.Errorf("the runtime reported no PID for container %q", id)
	}
	if pid != expectedPID {
		return fmt.Errorf("%w: container %q has PID %d, expected %d", ErrPinnedContainerChanged, id, pid, expectedPID)
	}
	return nil
}

// checkGroupArtifact refuses an artifact that is not member's part, at rank,
// of a group capture whose number of members is members, in the version of
// its manifest this agent restores, or whose fabric peers are not other
// members' ranks, or whose multicast peers are not among its fabric peers.
func checkGroupArtifact(captured *types.PodGroupManifest, member string, rank, members int) error {
	switch {
	case captured == nil:
		return errors.New("the artifact was not captured as a member of a pod group")
	case captured.Version != types.PodGroupManifestVersion:
		return fmt.Errorf("the artifact's pod group section has version %d, and this agent restores version %d",
			captured.Version, types.PodGroupManifestVersion)
	case len(captured.Members) != members:
		return fmt.Errorf("the capture had %d members, the restore has %d", len(captured.Members), members)
	case captured.MemberID != member || captured.Rank() != rank:
		return fmt.Errorf("the artifact is member %s at rank %d of its capture, not member %s at rank %d",
			captured.MemberID, captured.Rank(), member, rank)
	}
	for _, peer := range captured.FabricPeers {
		if peer < 0 || peer >= members || peer == rank {
			return fmt.Errorf("the artifact lists rank %d as a member it shared GPU memory with, "+
				"which is not another member's rank", peer)
		}
	}
	for _, peer := range captured.MulticastPeers {
		if !slices.Contains(captured.FabricPeers, peer) {
			return fmt.Errorf("the artifact lists rank %d as a member it shared a multicast object with, "+
				"which is not among the members it shared GPU memory with", peer)
		}
	}
	return nil
}

// failGroupOnFailure is what a capture and a restore defer, with their named
// error result, to fail g's attempt once they fail. A panic fails the attempt
// too, and then goes on, or the other members would wait for this one until
// the deadline. It does nothing for a Pod on its own, whose g is nil.
func failGroupOnFailure(ctx context.Context, log logr.Logger, g *group.Member, retErr *error) {
	if g == nil {
		return
	}
	if r := recover(); r != nil {
		failGroup(ctx, log, g)
		panic(r)
	}
	if *retErr != nil {
		failGroup(ctx, log, g)
	}
}

// failGroup ends g's attempt for every member, after this member's capture or
// restore failed.
func failGroup(ctx context.Context, log logr.Logger, g *group.Member) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), groupFailTimeout)
	defer cancel()
	if err := g.Fail(ctx); err != nil {
		log.Error(err, "Failed to fail the pod group's attempt", "attempt", g.Attempt())
	}
}
