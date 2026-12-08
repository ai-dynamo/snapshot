// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"time"

	"github.com/go-logr/logr"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"

	"github.com/ai-dynamo/snapshot/agent/internal/group"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

// groupFailTimeout bounds failing an attempt after a member's capture or
// restore failed, which may have to wait for the coordinator.
const groupFailTimeout = 30 * time.Second

// admitCapture runs a capture's admission: the member publishes its Pod IP, its
// Pod's UID and its captured container, reads every other member's, and passes
// the admitted barrier, after which the attempt commits.
func admitCapture(ctx context.Context, g *group.Member, podIP, podUID, container string, check func() error) error {
	ip, err := netip.ParseAddr(podIP)
	if err != nil {
		return fmt.Errorf("the Pod's IP: %w", err)
	}
	return admitMember(ctx, g, group.Admission{PodIP: ip, PodUID: podUID, Containers: []string{container}}, check)
}

// groupManifest records g's part in the capture, once it has been admitted.
func groupManifest(g *group.Member) *types.PodGroupManifest {
	ids := g.MemberIDs()
	members := make([]types.PodGroupManifestMember, len(ids))
	for rank, a := range g.Admissions() {
		members[rank] = types.PodGroupManifestMember{ID: ids[rank], PodUID: a.PodUID, Containers: a.Containers, PodIP: a.PodIP}
	}
	return &types.PodGroupManifest{
		Version:    types.PodGroupManifestVersion,
		CaptureUID: g.Attempt(),
		MemberID:   g.ID(),
		Members:    members,
	}
}

// admitRestore runs a restore's admission: the member checks that its artifact
// is its own part of a group capture, publishes its new Pod IP and the capture
// it restores, reads every other member's, and passes the admitted barrier,
// after which the attempt commits.
func admitRestore(ctx context.Context, g *group.Member, targetPodIP string, captured *types.PodGroupManifest, check func() error) error {
	if err := checkGroupArtifact(captured, g.ID(), g.Rank(), len(g.MemberIDs())); err != nil {
		return err
	}
	ip, err := netip.ParseAddr(targetPodIP)
	if err != nil {
		return fmt.Errorf("the restore Pod's IP: %w", err)
	}
	return admitMember(ctx, g, group.Admission{PodIP: ip, CaptureID: captured.CaptureUID}, check)
}

// Each member rechecks its container after waiting for the other admissions.
// Until it enters the barrier it can still refuse the attempt for everyone.
func admitMember(ctx context.Context, g *group.Member, admission group.Admission, check func() error) error {
	if err := g.Admit(ctx, admission); err != nil {
		return err
	}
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
// its manifest this agent restores.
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

// recordMemberStarted calls record, the caller's record that the member
// started, once the attempt has committed. This member has changed nothing
// yet, so a record that cannot be written leaves it as Snapshot found it, and
// fails the attempt for the members that already started.
func recordMemberStarted(ctx context.Context, record func(context.Context) error) error {
	if record == nil {
		return nil
	}
	return record(ctx)
}
