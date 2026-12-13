// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	containerdapi "github.com/containerd/containerd/api/services/containers/v1"
	"github.com/go-logr/logr"
	"github.com/go-logr/logr/testr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	"google.golang.org/protobuf/proto"
)

func TestRestoreUsesSavedCUDAFormat(t *testing.T) {
	for _, customStorageAvailable := range []bool{false, true} {
		for _, storage := range []string{"cpu", "driver", "custom"} {
			t.Run(fmt.Sprintf("available-%t/%s", customStorageAvailable, storage), func(t *testing.T) {
				base := t.TempDir()
				directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
				if err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(directory, 0700); err != nil {
					t.Fatal(err)
				}
				manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
					types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
				if storage != "cpu" {
					manifest.CUDA = types.CUDAManifest{PIDs: []int{12}, CustomStorage: storage == "custom"}
				}
				if err := types.WriteManifest(directory, manifest); err != nil {
					t.Fatal(err)
				}
				log := testr.New(t)
				// checkpointPathRuntime stops at ResolveContainer, before PageBroker
				// preparation, so no fixture content past the manifest is ever read.
				_, err = Restore(context.Background(), checkpointPathRuntime{}, log, RestoreRequest{
					BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
					CustomStorageAvailable: customStorageAvailable,
				}, nsmount.New(log))
				want := "stop after path preparation"
				if storage == "custom" && !customStorageAvailable {
					want = "PageBroker does not support CustomStorage restore"
				}
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("restore error=%v; want %s", err, want)
				}
			})
		}
	}
}

func TestCustomStorageRestoreRequiresExecutionSocket(t *testing.T) {
	directory := t.TempDir()
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	manifest.CUDA = types.CUDAManifest{PIDs: []int{12}, CustomStorage: true}
	if err := types.WriteManifest(directory, manifest); err != nil {
		t.Fatal(err)
	}
	_, err := RestoreInNamespace(context.Background(), RestoreOptions{CheckpointPath: directory}, testr.New(t))
	if err == nil || !strings.Contains(err.Error(), "CustomStorage checkpoint requires PageBroker execution") {
		t.Fatalf("unexpected missing-session result: %v", err)
	}
}

func TestDriverRestoreRejectsCustomStorageExecution(t *testing.T) {
	directory := t.TempDir()
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	if err := types.WriteManifest(directory, manifest); err != nil {
		t.Fatal(err)
	}
	_, err := RestoreInNamespace(context.Background(), RestoreOptions{
		CheckpointPath:         directory,
		CustomStorageExecution: &pagebroker.CustomStorageExecution{},
	}, testr.New(t))
	if err == nil || !strings.Contains(err.Error(), "checkpoint does not use CustomStorage") {
		t.Fatalf("unexpected format mismatch: %v", err)
	}
}

func TestInspectCompatibilityChecksMappedGPUMountAndOrdinaryMounts(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "dev"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "dev/nvidia1"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	manifest := &types.CheckpointManifest{
		CUDA: types.CUDAManifest{
			SourceGPUUUIDs: []string{"GPU-source"},
			DevicePaths:    map[string]string{"GPU-source": "/dev/nvidia0"},
		},
		CRIUDump: types.CRIUDumpManifest{ExtMnt: map[string]string{"/dev/nvidia0": "/dev/nvidia0"}},
	}
	target := compat.GPUInfo{Devices: []compat.GPUDevice{{UUID: "GPU-target"}}}
	paths := map[string]string{"GPU-target": "/dev/nvidia1"}
	check := func() error {
		_, aliases, err := prepareGPUMapping(testr.New(t), manifest, []string{"GPU-target"},
			func() (map[string]string, error) { return paths, nil })
		if err != nil {
			return err
		}
		if aliases["/dev/nvidia0"] != "/dev/nvidia1" {
			t.Fatalf("restore plan = %v", aliases)
		}
		return inspectCompatibility(testr.New(t), manifest, target, aliases, root, "", false)
	}
	if err := check(); err != nil {
		t.Fatalf("validated destination alias refused: %v", err)
	}
	manifest.CRIUDump.ExtMnt["/missing-data"] = "/missing-data"
	if err := check(); err == nil {
		t.Fatal("missing ordinary mount was accepted")
	}
	delete(manifest.CRIUDump.ExtMnt, "/missing-data")
	delete(paths, "GPU-target")
	if err := check(); err == nil {
		t.Fatal("missing GPU mount without a validated destination was accepted")
	}
}

func TestGPUMappingLeavesCountPolicyToInspectGate(t *testing.T) {
	manifest := &types.CheckpointManifest{
		CUDA: types.CUDAManifest{SourceGPUUUIDs: []string{"GPU-source"}},
	}
	target := compat.GPUInfo{Devices: []compat.GPUDevice{{UUID: "GPU-a"}, {UUID: "GPU-b"}}}
	deviceMap, aliases, err := prepareGPUMapping(testr.New(t), manifest, []string{"GPU-a", "GPU-b"},
		func() (map[string]string, error) {
			t.Fatal("count mismatch should not resolve device paths")
			return nil, nil
		})
	if err != nil || deviceMap != "" || len(aliases) != 0 {
		t.Fatalf("mapping preparation = %q, %v, %v", deviceMap, aliases, err)
	}
	err = inspectCompatibility(testr.New(t), manifest, target, aliases, t.TempDir(), "", false)
	var incompatible *compat.IncompatibleError
	if !errors.As(err, &incompatible) || incompatible.Gate != compat.GateInspect {
		t.Fatalf("expected registered inspect refusal, got %v", err)
	}
	if len(incompatible.Mismatches) != 1 || incompatible.Mismatches[0].Check != compat.CheckGPUCount {
		t.Fatalf("expected GPU count check, got %+v", incompatible.Mismatches)
	}
}

func TestInspectCompatibilityManagedCuInterposeMount(t *testing.T) {
	for _, tc := range []struct {
		name      string
		delivered bool
		mount     string
		wantError bool
	}{
		{"delivered tools installed later", true, podcontract.CuInterposeMountPath, false},
		{"unmanaged tools still required", false, podcontract.CuInterposeMountPath, true},
		{"workload mount still required", true, "/models", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manifest := &types.CheckpointManifest{}
			if tc.delivered {
				manifest.CuInterpose = testCuInterposeIdentity()
			}
			manifest.CRIUDump.ExtMnt = map[string]string{tc.mount: tc.mount}
			err := inspectCompatibility(testr.New(t), manifest, compat.GPUInfo{}, nil, t.TempDir(), "", false)
			if (err != nil) != tc.wantError {
				t.Fatalf("inspectCompatibility() = %v, wantError %v", err, tc.wantError)
			}
		})
	}
}

// TestMain reports the restore proxy as every container's PID 1, and drops
// the refresh environment: the fake runtimes return PIDs that do not exist on
// the test machine.
func TestMain(m *testing.M) {
	readInitCmdline = func(int) (string, error) { return podcontract.RestoreProxyPath, nil }
	writeRefreshEnvironmentFunc = func(int, *specs.Process) error { return nil }
	os.Exit(m.Run())
}

type restoreFakeRuntime struct {
	resolvedID               string
	resolveContainerAgainPID int
	resolveContainerAgain    func(context.Context, string) (int, *specs.Spec, error)
	resolveContainerOnceErr  error
	resolvedByPodContainer   string
	resolveByPodHit          bool
	imageID                  string
	imageIDError             error
	imageIDHit               bool
	env                      []string
	apparmorProfile          string
	selinuxLabel             string
	mountLabel               string
	namespaces               []specs.LinuxNamespace
	podUIDFn                 func(context.Context, string) (string, error)
	stopFn                   func(context.Context, string) error
}

func (r *restoreFakeRuntime) ResolveContainer(ctx context.Context, id string) (int, *specs.Spec, error) {
	pid := 123
	if r.resolveContainerOnceErr != nil {
		err := r.resolveContainerOnceErr
		r.resolveContainerOnceErr = nil
		return 0, nil, err
	}
	if r.resolvedID == id {
		if r.resolveContainerAgain != nil {
			return r.resolveContainerAgain(ctx, id)
		}
		if r.resolveContainerAgainPID != 0 {
			pid = r.resolveContainerAgainPID
		}
	}
	r.resolvedID = id
	return pid, &specs.Spec{
		Process: &specs.Process{Env: r.env, ApparmorProfile: r.apparmorProfile, SelinuxLabel: r.selinuxLabel},
		Linux:   &specs.Linux{MountLabel: r.mountLabel, Namespaces: r.namespaces},
	}, nil
}

func (r *restoreFakeRuntime) ResolveContainerIDByPod(ctx context.Context, pod, ns, ctr string) (string, error) {
	return "", errors.New("pod lookup should not be used")
}

func (r *restoreFakeRuntime) ResolveContainerByPod(ctx context.Context, pod, ns, ctr string) (int, *specs.Spec, error) {
	r.resolveByPodHit = true
	r.resolvedByPodContainer = ctr
	return 0, nil, errors.New("pod lookup should not be used")
}

func (r *restoreFakeRuntime) ResolveContainerImageID(_ context.Context, _ string) (string, error) {
	r.imageIDHit = true
	return r.imageID, r.imageIDError
}

func (r *restoreFakeRuntime) ResolveContainerPodUID(ctx context.Context, id string) (string, error) {
	if r.podUIDFn != nil {
		return r.podUIDFn(ctx, id)
	}
	return "", errors.New("not implemented")
}

func (r *restoreFakeRuntime) ContainerRunning(context.Context, string) (bool, error) {
	return false, errors.New("not implemented")
}

func (r *restoreFakeRuntime) ContainerState(context.Context, string) (runtimeapi.ContainerState, error) {
	return runtimeapi.ContainerState_CONTAINER_RUNNING, nil
}

func (r *restoreFakeRuntime) TerminateContainer(ctx context.Context, id string) error {
	if r.stopFn != nil {
		return r.stopFn(ctx, id)
	}
	return errors.New("not implemented")
}

func (r *restoreFakeRuntime) ExecSync(context.Context, string, []string, time.Duration) ([]byte, []byte, error) {
	return nil, nil, errors.New("not implemented")
}

func (r *restoreFakeRuntime) Close() error { return nil }

func TestInspectRestoreUsesContainerIDWhenProvided(t *testing.T) {
	manifest := types.NewCheckpointManifest(
		"content-uid-123",
		"main",
		types.CRIUDumpManifest{},
		types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.11", nil),
		types.OverlayManifest{},
		types.HostManifest{},
	)
	rt := &restoreFakeRuntime{}
	_, _, err := inspectRestore(
		context.Background(),
		rt,
		testr.New(t),
		RestoreRequest{
			ContentUID:               "content-uid-123",
			ContainerID:              "placeholder-id",
			PodName:                  "virtual-pod-name",
			PodNamespace:             "default",
			ArtifactContainerName:    "main",
			DestinationContainerName: "engine-0",
		},
		manifest,
	)
	if err != nil {
		t.Fatalf("inspectRestore: %v", err)
	}
	if rt.resolvedID != "placeholder-id" {
		t.Fatalf("ResolveContainer called with %q, want placeholder-id", rt.resolvedID)
	}
	if rt.resolveByPodHit {
		t.Fatal("ResolveContainerByPod should not be used when ContainerID is provided")
	}
}

func TestInspectRestoreRejectsCgroupV1(t *testing.T) {
	original := resolveCgroupRootFromHostPID
	t.Cleanup(func() { resolveCgroupRootFromHostPID = original })
	resolveCgroupRootFromHostPID = func(pid int) (string, error) {
		if pid != 123 {
			t.Fatalf("resolved cgroup for PID %d, want destination PID 123", pid)
		}
		return "", fmt.Errorf("destination membership: %w", snapshotruntime.ErrCgroupV1Unsupported)
	}
	for _, skipCompatCheck := range []bool{false, true} {
		manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
			types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
		snap, _, err := inspectRestore(context.Background(), &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
			ContainerID: "placeholder-id", SkipCompatCheck: skipCompatCheck,
		}, manifest)
		if snap != nil || !errors.Is(err, snapshotruntime.ErrCgroupV1Unsupported) {
			t.Fatalf("inspectRestore(skipCompatCheck=%t) = %v, %v; want unsupported cgroup v1", skipCompatCheck, snap, err)
		}
	}
}

func TestInspectRestorePreservesCgroupV2Root(t *testing.T) {
	original := resolveCgroupRootFromHostPID
	t.Cleanup(func() { resolveCgroupRootFromHostPID = original })
	resolveCgroupRootFromHostPID = func(int) (string, error) {
		return "/kubepods/restore/main", nil
	}
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	snap, _, err := inspectRestore(context.Background(), &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
		ContainerID: "placeholder-id",
	}, manifest)
	if err != nil || snap == nil || snap.CgroupRoot != "/kubepods/restore/main" {
		t.Fatalf("inspectRestore = %v, %v; want destination cgroup v2 root", snap, err)
	}
}

func TestInspectRestoreComparesRuntimeImageID(t *testing.T) {
	const (
		captured = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
		rebuilt  = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	)
	tests := []struct {
		name            string
		sourceID        string
		targetID        string
		targetError     error
		skipCompatCheck bool
		want            []compat.Mismatch
		wantNoLookup    bool
	}{
		{
			name:     "same runtime content",
			sourceID: captured,
			targetID: captured,
		},
		{
			name:     "different runtime content",
			sourceID: captured,
			targetID: rebuilt,
			want:     []compat.Mismatch{{Check: compat.CheckImageDigest, Source: captured, Target: rebuilt}},
		},
		{
			name:     "artifact without a runtime image ID",
			targetID: captured,
		},
		{
			name:     "target without a runtime image ID",
			sourceID: captured,
		},
		{
			name:        "runtime image ID unavailable is left uncompared",
			sourceID:    captured,
			targetError: errors.New("runtime unavailable"),
		},
		{
			name:            "skipped check never asks the runtime",
			sourceID:        captured,
			targetID:        rebuilt,
			skipCompatCheck: true,
			wantNoLookup:    true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			manifest := types.NewCheckpointManifest(
				"content-uid-123",
				"main",
				types.CRIUDumpManifest{},
				types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.11", nil),
				types.OverlayManifest{},
				types.HostManifest{},
			)
			manifest.K8s.ImageID = tc.sourceID
			rt := &restoreFakeRuntime{imageID: tc.targetID, imageIDError: tc.targetError}

			_, _, err := inspectRestore(
				context.Background(),
				rt,
				testr.New(t),
				RestoreRequest{
					ContentUID:               "content-uid-123",
					ContainerID:              "placeholder-id",
					PodName:                  "restore-pod",
					PodNamespace:             "default",
					ArtifactContainerName:    "main",
					DestinationContainerName: "main",
					SkipCompatCheck:          tc.skipCompatCheck,
				},
				manifest,
			)
			if tc.wantNoLookup && rt.imageIDHit {
				t.Fatal("resolved the runtime image ID while the check was skipped")
			}
			if len(tc.want) == 0 {
				if err != nil {
					t.Fatalf("inspectRestore: %v", err)
				}
				return
			}
			var incompatible *compat.IncompatibleError
			if !errors.As(err, &incompatible) {
				t.Fatalf("error = %v, want *compat.IncompatibleError", err)
			}
			if incompatible.Gate != compat.GateInspect {
				t.Fatalf("gate = %q, want %q", incompatible.Gate, compat.GateInspect)
			}
			if !reflect.DeepEqual(incompatible.Mismatches, tc.want) {
				t.Fatalf("mismatches = %+v, want %+v", incompatible.Mismatches, tc.want)
			}
		})
	}
}

func TestLSMProfileFromSpec(t *testing.T) {
	for name, tc := range map[string]struct {
		spec *specs.Spec
		want string
	}{
		"AppArmor": {spec: &specs.Spec{Process: &specs.Process{ApparmorProfile: "cri-containerd.apparmor.d"}},
			want: "apparmor:cri-containerd.apparmor.d"},
		"SELinux": {spec: &specs.Spec{Process: &specs.Process{SelinuxLabel: "system_u:system_r:container_t:s0:c1,c2"}},
			want: "selinux:system_u:system_r:container_t:s0:c1,c2"},
		"unconfined AppArmor": {spec: &specs.Spec{Process: &specs.Process{ApparmorProfile: "unconfined"}},
			want: criu.LSMProfileNone},
		"no label":   {spec: &specs.Spec{Process: &specs.Process{}}, want: criu.LSMProfileNone},
		"no process": {spec: &specs.Spec{}, want: criu.LSMProfileNone},
		"no spec":    {want: criu.LSMProfileNone},
	} {
		t.Run(name, func(t *testing.T) {
			if got := lsmProfileFromSpec(tc.spec); got != tc.want {
				t.Fatalf("lsmProfileFromSpec = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestInspectRestoreTakesThePlaceholdersLSMProfile(t *testing.T) {
	newManifest := func(dump types.CRIUDumpManifest) *types.CheckpointManifest {
		return types.NewCheckpointManifest(
			"content-uid-123",
			"main",
			dump,
			types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.11", nil),
			types.OverlayManifest{},
			types.HostManifest{},
		)
	}
	rt := &restoreFakeRuntime{apparmorProfile: "cri-containerd.apparmor.d"}
	req := RestoreRequest{
		ContentUID:               "content-uid-123",
		ContainerID:              "placeholder-id",
		PodName:                  "restore-pod",
		PodNamespace:             "default",
		ArtifactContainerName:    "main",
		DestinationContainerName: "main",
	}

	snap, _, err := inspectRestore(context.Background(), rt, testr.New(t), req, newManifest(types.CRIUDumpManifest{LSMLabels: true}))
	if err != nil {
		t.Fatalf("inspectRestore: %v", err)
	}
	if snap.LSMProfile != "apparmor:cri-containerd.apparmor.d" {
		t.Fatalf("LSMProfile = %q", snap.LSMProfile)
	}

	// An unlabeled checkpoint would restore unconfined, and the compatibility
	// bypass does not change that.
	req.SkipCompatCheck = true
	_, _, err = inspectRestore(context.Background(), rt, testr.New(t), req, newManifest(types.CRIUDumpManifest{}))
	var incompatible *compat.IncompatibleError
	if !errors.As(err, &incompatible) || incompatible.Mismatches[0].Check != compat.CheckLSMLabels {
		t.Fatalf("inspectRestore(unlabeled) = %v, want an lsm-labels refusal", err)
	}
}

// The agent takes the spec's users for the node's, so the compatibility bypass
// does not admit a container with a user namespace of its own.
func TestInspectRestoreRefusesAUserNamespace(t *testing.T) {
	manifest := types.NewCheckpointManifest(
		"content-uid-123",
		"main",
		types.CRIUDumpManifest{},
		types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.11", nil),
		types.OverlayManifest{},
		types.HostManifest{},
	)
	rt := &restoreFakeRuntime{namespaces: []specs.LinuxNamespace{{Type: specs.UserNamespace, Path: "/proc/42/ns/user"}}}
	req := RestoreRequest{
		ContentUID:               "content-uid-123",
		ContainerID:              "placeholder-id",
		PodName:                  "restore-pod",
		PodNamespace:             "default",
		ArtifactContainerName:    "main",
		DestinationContainerName: "main",
		SkipCompatCheck:          true,
	}

	_, _, err := inspectRestore(context.Background(), rt, testr.New(t), req, manifest)

	var incompatible *compat.IncompatibleError
	if !errors.As(err, &incompatible) || incompatible.Mismatches[0].Check != compat.CheckUserNamespace {
		t.Fatalf("inspectRestore(user namespace) = %v, want a user-namespace refusal", err)
	}
}

func TestMountLabelFromSpec(t *testing.T) {
	for name, tc := range map[string]struct {
		spec *specs.Spec
		want string
	}{
		"SELinux": {spec: &specs.Spec{Linux: &specs.Linux{MountLabel: "system_u:object_r:container_file_t:s0:c1,c2"}},
			want: "system_u:object_r:container_file_t:s0:c1,c2"},
		"no label": {spec: &specs.Spec{Linux: &specs.Linux{}}},
		"no linux": {spec: &specs.Spec{}},
		"no spec":  {},
	} {
		t.Run(name, func(t *testing.T) {
			if got := mountLabelFromSpec(tc.spec); got != tc.want {
				t.Fatalf("mountLabelFromSpec = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestInspectRestoreTakesThePlaceholdersMountLabel(t *testing.T) {
	manifest := types.NewCheckpointManifest(
		"content-uid-123",
		"main",
		types.CRIUDumpManifest{LSMLabels: true},
		types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.11", nil),
		types.OverlayManifest{},
		types.HostManifest{},
	)
	rt := &restoreFakeRuntime{
		selinuxLabel: "system_u:system_r:container_t:s0:c254,c373",
		mountLabel:   "system_u:object_r:container_file_t:s0:c254,c373",
	}
	req := RestoreRequest{
		ContentUID:               "content-uid-123",
		ContainerID:              "placeholder-id",
		PodName:                  "restore-pod",
		PodNamespace:             "default",
		ArtifactContainerName:    "main",
		DestinationContainerName: "main",
	}

	snap, _, err := inspectRestore(context.Background(), rt, testr.New(t), req, manifest)
	if err != nil {
		t.Fatalf("inspectRestore: %v", err)
	}
	if snap.LSMMountContext != rt.mountLabel {
		t.Fatalf("LSMMountContext = %q, want %q", snap.LSMMountContext, rt.mountLabel)
	}
}

// The MIG check and GPU discovery read one nvidia-smi listing between them.
func TestInspectRestoreRunsNvidiaSMIOnce(t *testing.T) {
	calls := filepath.Join(t.TempDir(), "calls")
	dir := t.TempDir()
	script := "#!/bin/sh\necho call >> " + calls + "\nprintf '%s\\n' 'GPU 0: NVIDIA B200 (UUID: GPU-a)'\n"
	if err := os.WriteFile(filepath.Join(dir, "nsenter"), []byte(script), 0o755); err != nil {
		t.Fatalf("write fake nsenter: %v", err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	manifest := types.NewCheckpointManifest(
		"content-uid-123",
		"main",
		types.CRIUDumpManifest{},
		types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.11", nil),
		types.OverlayManifest{},
		types.HostManifest{},
	)
	manifest.CUDA = types.CUDAManifest{PIDs: []int{1}, SourceGPUUUIDs: []string{"GPU-a"}}
	// Container visibility alone, so discovery needs no Kubernetes or kubelet.
	rt := &restoreFakeRuntime{env: []string{"NVIDIA_VISIBLE_DEVICES=none"}}

	// Inspection goes on to read device nodes this test has none of. Only the
	// nvidia-smi count matters here.
	_, _, _ = inspectRestore(context.Background(), rt, testr.New(t), RestoreRequest{
		ContentUID:               "content-uid-123",
		ContainerID:              "placeholder-id",
		PodName:                  "restore-pod",
		PodNamespace:             "default",
		ArtifactContainerName:    "main",
		DestinationContainerName: "main",
		WithoutProxy:             true,
	}, manifest)

	if recorded, err := os.ReadFile(calls); err != nil || string(recorded) != "call\n" {
		t.Fatalf("nvidia-smi ran %q, want once (%v)", recorded, err)
	}
}

func TestInspectRestoreRequiresTheRestoreProxy(t *testing.T) {
	manifest := types.NewCheckpointManifest(
		"content-uid-123",
		"main",
		types.CRIUDumpManifest{},
		types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.11", nil),
		types.OverlayManifest{},
		types.HostManifest{},
	)
	for name, tc := range map[string]struct {
		cmdline      string
		readErr      error
		withoutProxy bool
		wantErr      string
	}{
		"the proxy":                       {cmdline: "/snapshot-control/snapshot-restore-proxy"},
		"the proxy with a command":        {cmdline: "/snapshot-control/snapshot-restore-proxy -- python -m server --port 8000"},
		"a -- in the command's arguments": {cmdline: "/snapshot-control/snapshot-restore-proxy -- python -m server -- --port 8000"},
		"the proxy with no command":       {cmdline: "/snapshot-control/snapshot-restore-proxy --"},
		"a node without it":               {cmdline: "sleep infinity", withoutProxy: true},
		"the image's command":             {cmdline: "sleep infinity", wantErr: "NRI plugin did not set up this container"},
		"the proxy with a flag":           {cmdline: "/snapshot-control/snapshot-restore-proxy --x"},
		"another program in that folder":  {cmdline: "/snapshot-control/snapshot-restore-proxy-other -- sleep", wantErr: "NRI plugin"},
		"PID 1 cannot be read":            {readErr: errors.New("no such process"), wantErr: "no such process"},
	} {
		t.Run(name, func(t *testing.T) {
			var readPID int
			original := readInitCmdline
			readInitCmdline = func(pid int) (string, error) {
				readPID = pid
				return tc.cmdline, tc.readErr
			}
			t.Cleanup(func() { readInitCmdline = original })

			_, _, err := inspectRestore(context.Background(), &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
				ContentUID:               "content-uid-123",
				ContainerID:              "placeholder-id",
				PodName:                  "restore-pod",
				PodNamespace:             "default",
				ArtifactContainerName:    "main",
				DestinationContainerName: "main",
				WithoutProxy:             tc.withoutProxy,
			}, manifest)

			if tc.withoutProxy {
				if err != nil || readPID != 0 {
					t.Fatalf("inspectRestore: %v, read PID %d; want no error and no PID 1 check", err, readPID)
				}
				return
			}
			if readPID != 123 {
				t.Fatalf("read PID %d, want the container's PID 1, 123", readPID)
			}
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("inspectRestore: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

func TestInspectRestoreUsesDestinationNameForPodLookup(t *testing.T) {
	manifest := types.NewCheckpointManifest(
		"content-uid-123",
		"main",
		types.CRIUDumpManifest{},
		types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.11", nil),
		types.OverlayManifest{},
		types.NewHostManifest("6.17.0", nil),
	)
	rt := &restoreFakeRuntime{}
	_, _, err := inspectRestore(
		context.Background(),
		rt,
		testr.New(t),
		RestoreRequest{
			ContentUID:               "content-uid-123",
			PodName:                  "virtual-pod-name",
			PodNamespace:             "default",
			ArtifactContainerName:    "main",
			DestinationContainerName: "engine-0",
		},
		manifest,
	)
	if err == nil {
		t.Fatal("inspectRestore should report the fake pod lookup error")
	}
	if rt.resolvedByPodContainer != "engine-0" {
		t.Fatalf("ResolveContainerByPod called with container %q, want engine-0", rt.resolvedByPodContainer)
	}
}

func TestNewRestoreCleanupError(t *testing.T) {
	cleanupErr := errors.New("unmount failed")
	retErr := NewRestoreCleanupError(fmt.Errorf("unmount artifact: %w", cleanupErr))
	if !errors.Is(retErr, cleanupErr) || !strings.Contains(retErr.Error(), "unmount artifact") {
		t.Fatalf("cleanup error = %v", retErr)
	}
	var typedErr *RestoreCleanupError
	if !errors.As(retErr, &typedErr) {
		t.Fatalf("cleanup error type = %T, want *RestoreCleanupError", retErr)
	}
}

func TestValidateRestoreManifest(t *testing.T) {
	manifest := types.NewCheckpointManifest(
		"content-uid-123",
		"main",
		types.CRIUDumpManifest{},
		types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "team-a", "10.0.0.11", nil),
		types.OverlayManifest{},
		types.HostManifest{},
	)

	for _, tc := range []struct {
		name string
		req  RestoreRequest
		want string
	}{
		{name: "matching identity", req: RestoreRequest{ContentUID: "content-uid-123", ArtifactContainerName: "main", DestinationContainerName: "engine-0"}},
		{
			name: "content UID mismatch",
			req:  RestoreRequest{ContentUID: "other", ArtifactContainerName: "main", DestinationContainerName: "engine-0"},
			want: "does not match requested artifact",
		},
		{
			name: "container mismatch",
			req:  RestoreRequest{ContentUID: "content-uid-123", ArtifactContainerName: "worker", DestinationContainerName: "engine-0"},
			want: "does not match requested artifact",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateRestoreManifest(tc.req, manifest)
			if tc.want == "" && err != nil {
				t.Fatalf("validateRestoreManifest() error = %v", err)
			}
			if tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("validateRestoreManifest() error = %v, want substring %q", err, tc.want)
			}
		})
	}
}

func TestRestoreInNamespaceJobFileRequirement(t *testing.T) {
	for _, tc := range []struct {
		name            string
		cuInterposePIDs []int // nil means native CUDA, empty means frontend only
		wantStopsAt     string
	}{
		{name: "native multi-GPU missing", wantStopsAt: "multi-GPU CUDA checkpoint is missing"},
		{name: "frontend-only multi-GPU missing", cuInterposePIDs: []int{}, wantStopsAt: "multi-GPU CUDA checkpoint is missing"},
		{name: "coordinator multi-GPU missing", cuInterposePIDs: []int{43}, wantStopsAt: "invalid target pod IP"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkpointDir := t.TempDir()
			manifest := types.NewCheckpointManifest(
				"content-uid-123", "main", types.CRIUDumpManifest{},
				types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.11", nil),
				types.OverlayManifest{}, types.HostManifest{},
			)
			manifest.CUDA.PIDs = []int{42, 43}
			manifest.CUDA.SourceGPUUUIDs = []string{"GPU-aaa", "GPU-bbb"}
			if tc.cuInterposePIDs != nil {
				manifest.CuInterpose = testCuInterposeIdentity()
				manifest.CuInterpose.PIDs = tc.cuInterposePIDs
			}
			// Stopping at IP validation exercises jobfile selection in the real restore
			// preflight without reaching namespace or CUDA operations.
			manifest.CRIUDump.CRIU.TcpEstablished = true
			t.Setenv(criu.InetRemapEnvVar, "")
			if err := types.WriteManifest(checkpointDir, manifest); err != nil {
				t.Fatal(err)
			}
			_, err := RestoreInNamespace(context.Background(), RestoreOptions{
				CheckpointPath: checkpointDir, TargetPodIP: "invalid",
			}, testr.New(t))
			if err == nil || !strings.Contains(err.Error(), tc.wantStopsAt) {
				t.Fatalf("RestoreInNamespace() = %v, want preflight to stop at %q", err, tc.wantStopsAt)
			}
		})
	}
}

func TestRemainingDuration(t *testing.T) {
	got := remainingDuration(10*time.Second, 4*time.Second, 3*time.Second)
	if got != 3*time.Second {
		t.Fatalf("remainingDuration = %s, want 3s", got)
	}
	if remainingDuration(5*time.Second, 4*time.Second, 3*time.Second) != 0 {
		t.Fatal("remainingDuration should not go negative")
	}
}

func TestExistingMountPaths(t *testing.T) {
	targetRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(targetRoot, "model-cache"), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(targetRoot, "etc-hostname"), nil, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	got := existingMountPaths(targetRoot, []string{"/model-cache", "/data", "/etc-hostname"}, nil)
	want := []string{"/model-cache", "/etc-hostname"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("existingMountPaths = %#v, want %#v", got, want)
	}

	if got := existingMountPaths(targetRoot, nil, nil); len(got) != 0 {
		t.Errorf("existingMountPaths of nothing = %#v, want empty", got)
	}
}

type restoreSourceMounter struct {
	bundleDone chan struct{}
	artifact   string
	staged     string
	fail       bool
	cancel     context.CancelFunc
	events     *[]string
}

type restoreSourceMount struct {
	done   chan struct{}
	name   string
	events *[]string
}

func (m restoreSourceMount) NsFd() *os.File { return nil }
func (m restoreSourceMount) Release() error { return nil }
func (m restoreSourceMount) Unmount(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	*m.events = append(*m.events, "unmount "+m.name)
	if m.done != nil {
		close(m.done)
	}
	return nil
}
func (m *restoreSourceMounter) MountBundle(context.Context, int) (nsmount.MountPoint, error) {
	return restoreSourceMount{done: m.bundleDone, name: "bundle", events: m.events}, nil
}
func (m *restoreSourceMounter) MountCuInterpose(context.Context, nsmount.MountPoint) (nsmount.MountPoint, error) {
	return restoreSourceMount{name: "snapshot-cuda", events: m.events}, nil
}
func (m *restoreSourceMounter) source(name string) (nsmount.MountPoint, error) {
	*m.events = append(*m.events, "mount "+name)
	if m.cancel != nil {
		m.cancel()
	}
	if m.fail {
		return nil, errors.New("mount failed")
	}
	return restoreSourceMount{name: name, events: m.events}, nil
}
func (m *restoreSourceMounter) MountArtifact(_ context.Context, _ nsmount.MountPoint, path string) (nsmount.MountPoint, error) {
	m.artifact = path
	return m.source("artifact")
}
func (m *restoreSourceMounter) MountPageBroker(_ context.Context, _ nsmount.MountPoint, path string) (nsmount.MountPoint, error) {
	m.staged = path
	return m.source("staged")
}

func TestRestoreSourceAndAbortCleanup(t *testing.T) {
	for _, tc := range []struct {
		name         string
		mode         string
		mountFailure bool
		cancel       bool
	}{
		{name: "default direct"},
		{name: "explicit staged", mode: "staged"},
		{name: "direct", mode: "direct"},
		{name: "direct mount failure", mode: "direct", mountFailure: true},
		{name: "direct cancellation", mode: "direct", mountFailure: true, cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			artifact, err := nsmount.ResolveArtifactPath(base, "content", "main")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(artifact, 0700); err != nil {
				t.Fatal(err)
			}
			manifest := &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "content", ContainerName: "main"}}
			if err := types.WriteManifest(artifact, manifest); err != nil {
				t.Fatal(err)
			}
			listener, err := net.Listen("unix", filepath.Join(t.TempDir(), "broker.sock"))
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var events []string
			bundleDone := make(chan struct{})
			mounts := &restoreSourceMounter{fail: tc.mountFailure, events: &events, bundleDone: bundleDone}
			if tc.cancel {
				mounts.cancel = cancel
			}
			server := make(chan error, 1)
			go func() {
				transaction := ""
				for i := 0; i < 2; i++ {
					connection, err := listener.Accept()
					if err != nil {
						server <- err
						return
					}
					err = func() error {
						defer connection.Close()
						request, err := readPageBrokerTestRequest(connection)
						if err != nil {
							return err
						}
						response := &pagebroker.Response{}
						if i == 0 {
							transaction = request.GetTransactionId()
							if transaction == "" {
								return errors.New("missing transaction")
							}
							if tc.mode != "staged" {
								if request.GetDirectRestore().GetSource().GetFilesystem().GetDirectory() != artifact {
									return errors.New("wrong direct restore source")
								}
								response.Result = &pagebroker.Response_DirectRestoreReady{DirectRestoreReady: &pagebroker.DirectRestoreReady{}}
							} else {
								if request.GetStagedRestore().GetSource().GetFilesystem().GetDirectory() != artifact {
									return errors.New("wrong staged restore source")
								}
								response.Result = &pagebroker.Response_StagedRestoreDirectory{StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: proto.String("/pagebroker/staging/restore/test")}}
							}
						} else {
							if request.GetAbort() == nil || request.GetTransactionId() != transaction {
								return errors.New("expected abort of prepared restore")
							}
							select {
							case <-bundleDone:
							default:
								return errors.New("abort arrived before mount cleanup")
							}
							response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
						}
						return replyPageBrokerTest(connection, request, response)
					}()
					if err != nil {
						server <- err
						return
					}
				}
				server <- nil
			}()
			_, err = Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
				BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
				SkipCompatCheck:       true,
				PageBrokerRestoreMode: tc.mode, PageBrokerControlSocketPath: listener.Addr().String(),
			}, mounts)
			// The fixture has no namespace FD, so nsrestore cannot launch.
			if err == nil {
				t.Fatal("restore unexpectedly succeeded")
			}
			select {
			case err := <-server:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(6 * time.Second):
				t.Fatal("restore did not abort its transaction")
			}
			name := "staged"
			if tc.mode != "staged" {
				name = "artifact"
				if mounts.artifact != artifact || mounts.staged != "" {
					t.Fatalf("wrong source mount: %+v", mounts)
				}
			} else if mounts.staged != "/pagebroker/staging/restore/test" || mounts.artifact != "" {
				t.Fatalf("wrong staging mount: %+v", mounts)
			}
			want := []string{"mount " + name}
			if !tc.mountFailure {
				want = append(want, "unmount "+name)
			}
			want = append(want, "unmount bundle")
			if !reflect.DeepEqual(events, want) {
				t.Fatalf("cleanup = %v, want %v", events, want)
			}
			if _, err := types.ReadManifest(artifact); err != nil {
				t.Fatalf("source was removed: %v", err)
			}
		})
	}
}

func testCuInterposeIdentity() *types.CuInterposeManifest {
	return &types.CuInterposeManifest{
		Libraries: map[string]types.CuInterposeLibraryIdentity{
			types.CuInterposeFrontend: {SHA256: strings.Repeat("a", 64)},
			types.CuInterposeCore:     {SHA256: strings.Repeat("b", 64)},
		},
		PIDs: []int{},
	}
}

type cleanupMount struct {
	count  *int
	events chan<- string
	name   string
}

func (m cleanupMount) Unmount(context.Context) error {
	*m.count++
	m.events <- "unmount " + m.name
	return nil
}

func (m cleanupMount) NsFd() *os.File {
	return nil
}

func (m cleanupMount) Release() error { return nil }

type cleanupMounter struct {
	bundle, staging, mounted int
	events                   chan<- string
}

func (m *cleanupMounter) MountBundle(context.Context, int) (nsmount.MountPoint, error) {
	m.mounted++
	return cleanupMount{&m.bundle, m.events, "bundle"}, nil
}
func (m *cleanupMounter) MountCuInterpose(context.Context, nsmount.MountPoint) (nsmount.MountPoint, error) {
	return nil, errors.New("unexpected cuinterpose mount")
}
func (m *cleanupMounter) MountPageBroker(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	m.mounted++
	return cleanupMount{&m.staging, m.events, "staging"}, nil
}
func (m *cleanupMounter) MountArtifact(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	return nil, errors.New("unexpected artifact mount")
}

// failingUnmountMount always fails Unmount, so a test can verify the caller
// keeps retrying it (via the deferred cleanup) instead of dropping it after
// one failed attempt.
type failingUnmountMount struct {
	count  *int
	events chan<- string
	name   string
}

func (m failingUnmountMount) Unmount(context.Context) error {
	*m.count++
	m.events <- "unmount " + m.name
	return fmt.Errorf("unmount %s failed", m.name)
}

func (m failingUnmountMount) NsFd() *os.File { return nil }

func (m failingUnmountMount) Release() error { return nil }

// failingStagingMounter mounts the bundle normally but returns a staging
// mount whose Unmount always fails.
type failingStagingMounter struct {
	bundle, staging int
	events          chan<- string
}

func (m *failingStagingMounter) MountBundle(context.Context, int) (nsmount.MountPoint, error) {
	m.bundle++
	return cleanupMount{&m.bundle, m.events, "bundle"}, nil
}
func (m *failingStagingMounter) MountCuInterpose(context.Context, nsmount.MountPoint) (nsmount.MountPoint, error) {
	return nil, errors.New("unexpected cuinterpose mount")
}
func (m *failingStagingMounter) MountPageBroker(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	m.staging++
	return failingUnmountMount{&m.staging, m.events, "staging"}, nil
}
func (m *failingStagingMounter) MountArtifact(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	return nil, errors.New("unexpected artifact mount")
}

func TestRestoreSkipsAbortAfterFailedConnection(t *testing.T) {
	base := t.TempDir()
	artifact, err := nsmount.ResolveArtifactPath(base, "content", "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(artifact, 0700); err != nil {
		t.Fatal(err)
	}
	manifest := &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "content", ContainerName: "main"}}
	if err := types.WriteManifest(artifact, manifest); err != nil {
		t.Fatal(err)
	}

	// A permanent dial error (ENOTDIR): the control socket path has a regular
	// file where a directory belongs. No listener ever runs, so an Abort
	// attempt here would surface as a second "abort PageBroker restore" error.
	regularFile := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(regularFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	socketPath := filepath.Join(regularFile, "pagebroker.sock")

	ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
	defer cancel()
	var events []string
	mounts := &restoreSourceMounter{events: &events}
	_, err = Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
		BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		PageBrokerControlSocketPath: socketPath, SkipCompatCheck: true,
	}, mounts)
	if err == nil || !strings.Contains(err.Error(), "while preparing PageBroker restore") || StepOf(err) != StepPrepareRestore {
		t.Fatalf("restore error = %v, want a prepare failure", err)
	}
	if strings.Contains(err.Error(), "abort PageBroker restore") {
		t.Fatalf("restore error = %v, want no Abort attempt after a failed connection", err)
	}
}

func TestRestoreReturnsBothRestoreAndAbortErrorsOnCleanupFailure(t *testing.T) {
	base := t.TempDir()
	directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	if err := types.WriteManifest(directory, manifest); err != nil {
		t.Fatal(err)
	}

	listener := listenPageBroker(t)
	server := make(chan error, 1)
	go func() {
		// Stage: succeed, so nsrestore runs and fails (no real nsrestore binary).
		// Abort: close without a reply, so the Abort below also fails.
		connection, err := listener.Accept()
		if err != nil {
			server <- err
			return
		}
		request, err := readPageBrokerTestRequest(connection)
		if err != nil {
			connection.Close()
			server <- err
			return
		}
		response := &pagebroker.Response{
			Result: &pagebroker.Response_StagedRestoreDirectory{StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: &directory}},
		}
		if err := replyPageBrokerTest(connection, request, response); err != nil {
			connection.Close()
			server <- err
			return
		}
		connection.Close()

		connection, err = listener.Accept()
		if err != nil {
			server <- err
			return
		}
		if _, err := readPageBrokerTestRequest(connection); err != nil {
			connection.Close()
			server <- err
			return
		}
		connection.Close() // No reply: the client's Abort fails.
		server <- nil
	}()

	mounts := &cleanupMounter{events: make(chan string, 8)}
	ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
	defer cancel()
	_, err = Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
		BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		PageBrokerControlSocketPath: listener.Addr().String(),
		PageBrokerRestoreMode:       "staged", SkipCompatCheck: true,
	}, mounts)
	if err == nil || !strings.Contains(err.Error(), "while running nsrestore") {
		t.Fatalf("restore error = %v, want the nsrestore failure", err)
	}
	if !strings.Contains(err.Error(), "abort PageBroker restore") {
		t.Fatalf("restore error = %v, want the Abort failure joined in too", err)
	}
	waitPageBrokerTest(t, server)
}

func TestStepErrorNamesTheStepAndKeepsTheCause(t *testing.T) {
	cause := errors.New("boom")
	err := failStep(StepMountBundle, cause)
	if err.Error() != "while mounting agent bundle into placeholder: boom" {
		t.Fatalf("StepError = %q", err.Error())
	}
	if !errors.Is(err, cause) {
		t.Fatalf("StepError does not unwrap to its cause: %v", err)
	}
	if got := StepOf(err); got != StepMountBundle {
		t.Fatalf("StepOf = %q, want %q", got, StepMountBundle)
	}
	joined := errors.Join(failStep(StepRunNSRestore, cause), failStep(StepCommitRestore, cause))
	if got := StepOf(joined); got != StepRunNSRestore {
		t.Fatalf("StepOf(joined) = %q, want the first step", got)
	}
	cleanup := NewRestoreCleanupError(errors.Join(failStep(StepCommitRestore, cause)))
	if got := StepOf(cleanup); got != StepCommitRestore {
		t.Fatalf("StepOf(cleanup) = %q, want %q", got, StepCommitRestore)
	}
	if got := StepOf(cause); got != "" {
		t.Fatalf("StepOf(plain) = %q, want empty", got)
	}
	if failStep(StepMountBundle, nil) != nil {
		t.Fatal("failStep(nil) must stay nil")
	}
}

func TestRestoreStepsNameTheFailingPhase(t *testing.T) {
	writeManifest := func(t *testing.T, base, contentUID string) {
		t.Helper()
		directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(directory, 0700); err != nil {
			t.Fatal(err)
		}
		manifest := &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: contentUID, ContainerName: "main"}}
		if err := types.WriteManifest(directory, manifest); err != nil {
			t.Fatal(err)
		}
	}
	unreachableSocket := func(t *testing.T) string {
		t.Helper()
		regularFile := filepath.Join(t.TempDir(), "not-a-directory")
		if err := os.WriteFile(regularFile, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		return filepath.Join(regularFile, "pagebroker.sock")
	}
	tests := []struct {
		name  string
		setup func(t *testing.T, base string) string
		want  Step
	}{
		{
			name:  "artifact missing",
			setup: func(t *testing.T, base string) string { return unreachableSocket(t) },
			want:  StepResolveArtifact,
		},
		{
			name: "manifest for another artifact",
			setup: func(t *testing.T, base string) string {
				writeManifest(t, base, "someone-else")
				return unreachableSocket(t)
			},
			want: StepValidateManifest,
		},
		{
			name: "PageBroker unreachable",
			setup: func(t *testing.T, base string) string {
				writeManifest(t, base, "content")
				return unreachableSocket(t)
			},
			want: StepPrepareRestore,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			base := t.TempDir()
			socketPath := tt.setup(t, base)
			ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
			defer cancel()
			var events []string
			_, err := Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
				BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
				PageBrokerControlSocketPath: socketPath, SkipCompatCheck: true,
			}, &restoreSourceMounter{events: &events})
			if got := StepOf(err); got != tt.want {
				t.Fatalf("StepOf(%v) = %q, want %q", err, got, tt.want)
			}
			if !strings.HasPrefix(err.Error(), "while "+string(tt.want)+": ") {
				t.Fatalf("restore error = %q, want it to open with the step", err.Error())
			}
		})
	}
}

// bundleMounter records the bundle mount, the first change the restore makes
// in the placeholder.
type bundleMounter struct{ restoreSourceMounter }

func (m *bundleMounter) MountBundle(ctx context.Context, pid int) (nsmount.MountPoint, error) {
	*m.events = append(*m.events, "mount bundle")
	return m.restoreSourceMounter.MountBundle(ctx, pid)
}

// The refresh environment is written before anything else changes in the
// placeholder, so it is there before the restored process runs.
func TestRestoreWritesTheRefreshEnvironmentFirst(t *testing.T) {
	base := t.TempDir()
	directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	manifest := &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "content", ContainerName: "main"}}
	if err := types.WriteManifest(directory, manifest); err != nil {
		t.Fatal(err)
	}
	// PageBroker is unreachable, so the restore stops after the bundle mount.
	notADirectory := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(notADirectory, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	socketPath := filepath.Join(notADirectory, "pagebroker.sock")

	tests := []struct {
		name       string
		writeErr   error
		wantStep   Step
		wantEvents []string
	}{
		{
			name:       "written",
			wantStep:   StepPrepareRestore,
			wantEvents: []string{"write refresh environment", "mount bundle", "unmount bundle"},
		},
		{
			name:       "write fails",
			writeErr:   errors.New("control volume is read-only"),
			wantStep:   StepWriteRefreshEnv,
			wantEvents: []string{"write refresh environment"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var events []string
			var gotPID int
			var gotProcess *specs.Process
			defaultWrite := writeRefreshEnvironmentFunc
			t.Cleanup(func() { writeRefreshEnvironmentFunc = defaultWrite })
			writeRefreshEnvironmentFunc = func(pid int, process *specs.Process) error {
				events = append(events, "write refresh environment")
				gotPID, gotProcess = pid, process
				return tt.writeErr
			}
			rt := &restoreFakeRuntime{env: []string{"POD_NAME=restore-pod", "PATH=/usr/bin"}}
			ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
			defer cancel()

			_, err := Restore(ctx, rt, testr.New(t), RestoreRequest{
				BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
				PageBrokerControlSocketPath: socketPath, SkipCompatCheck: true,
			}, &bundleMounter{restoreSourceMounter{events: &events}})

			if got := StepOf(err); got != tt.wantStep {
				t.Fatalf("StepOf(%v) = %q, want %q", err, got, tt.wantStep)
			}
			if !reflect.DeepEqual(events, tt.wantEvents) {
				t.Errorf("events = %q, want %q", events, tt.wantEvents)
			}
			// restoreFakeRuntime resolves every container to PID 123.
			if gotPID != 123 {
				t.Errorf("refresh environment written for PID %d, want the placeholder's 123", gotPID)
			}
			if gotProcess == nil || !reflect.DeepEqual(gotProcess.Env, rt.env) {
				t.Errorf("refresh environment process = %+v, want the placeholder's with env %q", gotProcess, rt.env)
			}
		})
	}
}

func TestRestoreKeepsTheStepNSRestoreNamed(t *testing.T) {
	tests := []struct {
		name  string
		nsErr error
		want  Step
	}{
		{name: "inner step is kept", nsErr: failStep(StepApplyRootfsDiff, errors.New("rootfs diff failed: tar: boom")), want: StepApplyRootfsDiff},
		{name: "unnamed failure gets the launch step", nsErr: errors.New("nsrestore was killed (signal: killed)"), want: StepRunNSRestore},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			base := t.TempDir()
			directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(directory, 0700); err != nil {
				t.Fatal(err)
			}
			manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
				types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
			if err := types.WriteManifest(directory, manifest); err != nil {
				t.Fatal(err)
			}
			originalExec := execNSRestoreFunc
			t.Cleanup(func() { execNSRestoreFunc = originalExec })
			execNSRestoreFunc = func(context.Context, logr.Logger, RestoreRequest, *types.RestoreContainerSnapshot, nsmount.MountPoint, string, *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
				return nil, tt.nsErr
			}

			listener := listenPageBroker(t)
			server := make(chan error, 1)
			go func() {
				for _, step := range []string{"stage", "abort"} {
					connection, err := listener.Accept()
					if err != nil {
						server <- err
						return
					}
					request, err := readPageBrokerTestRequest(connection)
					if err != nil {
						connection.Close()
						server <- err
						return
					}
					response := &pagebroker.Response{}
					switch step {
					case "stage":
						response.Result = &pagebroker.Response_StagedRestoreDirectory{StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: &directory}}
					case "abort":
						if request.GetAbort() == nil {
							err = errors.New("expected Abort after the failed restore")
						}
						response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
					}
					if err == nil {
						err = replyPageBrokerTest(connection, request, response)
					}
					connection.Close()
					if err != nil {
						server <- err
						return
					}
				}
				server <- nil
			}()

			ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
			defer cancel()
			_, err = Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
				BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
				PageBrokerControlSocketPath: listener.Addr().String(),
				PageBrokerRestoreMode:       "staged", SkipCompatCheck: true,
			}, &cleanupMounter{events: make(chan string, 8)})
			if got := StepOf(err); got != tt.want {
				t.Fatalf("StepOf(%v) = %q, want %q", err, got, tt.want)
			}
			if !strings.HasPrefix(err.Error(), "while "+string(tt.want)+": ") {
				t.Fatalf("restore error = %q, want it to open with the step", err.Error())
			}
			if tt.want != StepRunNSRestore && strings.Contains(err.Error(), string(StepRunNSRestore)) {
				t.Fatalf("restore error = %q, want no second step prefix", err.Error())
			}
			waitPageBrokerTest(t, server)
		})
	}
}

func TestFailStepUnlessNamed(t *testing.T) {
	cause := errors.New("boom")
	if got := StepOf(failStepUnlessNamed(StepRunNSRestore, cause)); got != StepRunNSRestore {
		t.Fatalf("StepOf(unnamed) = %q", got)
	}
	named := failStep(StepRestoreCRIU, cause)
	if got := failStepUnlessNamed(StepRunNSRestore, named); got != named {
		t.Fatalf("failStepUnlessNamed(named) = %v, want the error unchanged", got)
	}
	if failStepUnlessNamed(StepRunNSRestore, nil) != nil {
		t.Fatal("failStepUnlessNamed(nil) must stay nil")
	}
}

func TestRestoreCommitFailureIsACleanupError(t *testing.T) {
	base := t.TempDir()
	directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	if err := types.WriteManifest(directory, manifest); err != nil {
		t.Fatal(err)
	}

	originalExec := execNSRestoreFunc
	t.Cleanup(func() { execNSRestoreFunc = originalExec })
	execNSRestoreFunc = func(context.Context, logr.Logger, RestoreRequest, *types.RestoreContainerSnapshot, nsmount.MountPoint, string, *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
		return &RestoreInNamespaceResult{RestoredPID: 4242}, nil
	}
	originalValidate := validateRestoredProcessFunc
	t.Cleanup(func() { validateRestoredProcessFunc = originalValidate })
	validateRestoredProcessFunc = func(string, int, logr.Logger) error { return nil }

	listener := listenPageBroker(t)
	server := make(chan error, 1)
	go func() {
		for _, step := range []string{"stage", "commit", "abort"} {
			connection, err := listener.Accept()
			if err != nil {
				server <- err
				return
			}
			request, err := readPageBrokerTestRequest(connection)
			if err != nil {
				connection.Close()
				server <- err
				return
			}
			response := &pagebroker.Response{}
			switch step {
			case "stage":
				if request.GetStagedRestore() == nil {
					err = errors.New("expected StagedRestore")
				}
				response.Result = &pagebroker.Response_StagedRestoreDirectory{StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: &directory}}
			case "commit":
				if request.GetCommit() == nil {
					err = errors.New("expected Commit")
				}
				response.Result = &pagebroker.Response_Failure{Failure: &pagebroker.Failure{
					Code: pagebroker.Failure_STORAGE_ERROR.Enum(), Message: proto.String("storage unavailable"),
				}}
			case "abort":
				if request.GetAbort() == nil {
					err = errors.New("expected Abort after the failed Commit")
				}
				response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
			}
			if err == nil {
				err = replyPageBrokerTest(connection, request, response)
			}
			connection.Close()
			if err != nil {
				server <- err
				return
			}
		}
		server <- nil
	}()

	mounts := &cleanupMounter{events: make(chan string, 8)}
	ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
	defer cancel()
	restored, err := Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
		BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		PageBrokerControlSocketPath: listener.Addr().String(),
		PageBrokerRestoreMode:       "staged", SkipCompatCheck: true,
	}, mounts)
	waitPageBrokerTest(t, server)

	var cleanupErr *RestoreCleanupError
	if !errors.As(err, &cleanupErr) {
		t.Fatalf("restore error = %v, want a *RestoreCleanupError carrying the commit failure", err)
	}
	if got := StepOf(err); got != StepCommitRestore {
		t.Fatalf("StepOf = %q, want %q", got, StepCommitRestore)
	}
	want := "while committing PageBroker restore: PageBroker STORAGE_ERROR: storage unavailable"
	if count := strings.Count(err.Error(), want); count != 1 {
		t.Fatalf("restore error = %v, want %q exactly once, got %d", err, want, count)
	}
	if restored.RestoredPID != 4242 {
		t.Fatalf("restore result = %+v, want the restored PID preserved", restored)
	}
}

func TestRestoreSuccessfulCPURestoreUnmountsBeforeCommitAndSkipsAbort(t *testing.T) {
	base := t.TempDir()
	directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	if err := types.WriteManifest(directory, manifest); err != nil {
		t.Fatal(err)
	}

	events := make(chan string, 8)
	originalExec := execNSRestoreFunc
	t.Cleanup(func() { execNSRestoreFunc = originalExec })
	execNSRestoreFunc = func(context.Context, logr.Logger, RestoreRequest, *types.RestoreContainerSnapshot, nsmount.MountPoint, string, *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
		return &RestoreInNamespaceResult{
			RestoredPID:  4242,
			CleanupError: &CleanupError{Action: "unmount something", Message: "fake cleanup failure"},
		}, nil
	}
	originalValidate := validateRestoredProcessFunc
	t.Cleanup(func() { validateRestoredProcessFunc = originalValidate })
	validateRestoredProcessFunc = func(string, int, logr.Logger) error { return nil }

	listener := listenPageBroker(t)
	server := make(chan error, 1)
	go func() {
		for _, step := range []string{"stage", "commit"} {
			connection, err := listener.Accept()
			if err != nil {
				server <- err
				return
			}
			request, err := readPageBrokerTestRequest(connection)
			if err != nil {
				connection.Close()
				server <- err
				return
			}
			response := &pagebroker.Response{}
			switch step {
			case "stage":
				if request.GetStagedRestore() == nil {
					err = errors.New("expected StagedRestore")
				}
				response.Result = &pagebroker.Response_StagedRestoreDirectory{StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: &directory}}
			case "commit":
				if request.GetCommit() == nil {
					err = errors.New("expected Commit")
				}
				events <- "commit request received"
				response.Result = &pagebroker.Response_CommitComplete{CommitComplete: &pagebroker.CommitComplete{}}
			}
			if err == nil {
				err = replyPageBrokerTest(connection, request, response)
			}
			connection.Close()
			if err != nil {
				server <- err
				return
			}
		}
		server <- nil
	}()

	mounts := &cleanupMounter{events: events}
	ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
	defer cancel()
	restored, err := Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
		BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		PageBrokerControlSocketPath: listener.Addr().String(),
		PageBrokerRestoreMode:       "staged", SkipCompatCheck: true,
	}, mounts)

	var cleanupErr *RestoreCleanupError
	if !errors.As(err, &cleanupErr) {
		t.Fatalf("restore error = %v, want a *RestoreCleanupError wrapping the fake nsrestore cleanup failure", err)
	}
	if !strings.Contains(err.Error(), "fake cleanup failure") {
		t.Fatalf("restore error = %v, want it to carry the fake cleanup failure", err)
	}
	if restored.RestoredPID != 4242 {
		t.Fatalf("restore result = %+v, want the successful restore's PID preserved despite the cleanup error", restored)
	}

	waitPageBrokerTest(t, server)
	close(events)
	var observed []string
	for event := range events {
		observed = append(observed, event)
	}
	want := []string{"unmount staging", "commit request received", "unmount bundle"}
	if !reflect.DeepEqual(observed, want) {
		t.Fatalf("event order = %v, want %v (source unmounted before Commit, Abort never sent)", observed, want)
	}
}

// TestRestoreFailedSourceUnmountSkipsCommitAndKeepsRetrying covers the branch
// CodeRabbit flagged: a failed source unmount must stay in activeMounts for
// the deferred cleanup to retry, and must not reach Commit or Abort.
func TestRestoreFailedSourceUnmountSkipsCommitAndKeepsRetrying(t *testing.T) {
	base := t.TempDir()
	directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	if err := types.WriteManifest(directory, manifest); err != nil {
		t.Fatal(err)
	}

	events := make(chan string, 8)
	originalExec := execNSRestoreFunc
	t.Cleanup(func() { execNSRestoreFunc = originalExec })
	execNSRestoreFunc = func(context.Context, logr.Logger, RestoreRequest, *types.RestoreContainerSnapshot, nsmount.MountPoint, string, *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
		return &RestoreInNamespaceResult{RestoredPID: 4242}, nil
	}
	originalValidate := validateRestoredProcessFunc
	t.Cleanup(func() { validateRestoredProcessFunc = originalValidate })
	validateRestoredProcessFunc = func(string, int, logr.Logger) error { return nil }

	listener := listenPageBroker(t)
	server := make(chan error, 1)
	go func() {
		connection, err := listener.Accept()
		if err != nil {
			server <- err
			return
		}
		request, err := readPageBrokerTestRequest(connection)
		if err == nil && request.GetStagedRestore() == nil {
			err = errors.New("expected StagedRestore")
		}
		response := &pagebroker.Response{
			Result: &pagebroker.Response_StagedRestoreDirectory{StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: &directory}},
		}
		if err == nil {
			err = replyPageBrokerTest(connection, request, response)
		}
		connection.Close()
		// No further request (Commit or Abort) should ever arrive: the failed
		// unmount must leave the transaction alone for expiry to reclaim.
		server <- err
	}()

	mounts := &failingStagingMounter{events: events}
	ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
	defer cancel()
	restored, err := Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
		BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		PageBrokerControlSocketPath: listener.Addr().String(),
		PageBrokerRestoreMode:       "staged", SkipCompatCheck: true,
	}, mounts)

	var cleanupErr *RestoreCleanupError
	if !errors.As(err, &cleanupErr) {
		t.Fatalf("restore error = %v, want a *RestoreCleanupError wrapping the failed unmount", err)
	}
	if !strings.Contains(err.Error(), "unmount staging failed") {
		t.Fatalf("restore error = %v, want it to carry the unmount failure", err)
	}
	if restored.RestoredPID != 4242 {
		t.Fatalf("restore result = %+v, want the successful restore's PID preserved despite the cleanup error", restored)
	}

	waitPageBrokerTest(t, server)
	close(events)
	var observed []string
	for event := range events {
		observed = append(observed, event)
	}
	// The explicit unmount attempt fails, then the deferred cleanup retries
	// it (in reverse mount order) before unmounting the bundle.
	want := []string{"unmount staging", "unmount staging", "unmount bundle"}
	if !reflect.DeepEqual(observed, want) {
		t.Fatalf("event order = %v, want %v (failed unmount retried by cleanup, Commit never sent)", observed, want)
	}
}

// TestRestoreCommitFailureAfterSuccessfulUnmountReturnsCleanupError covers
// the branch CodeRabbit flagged: a Commit failure after a successful source
// unmount must still surface as a *RestoreCleanupError, not be dropped.
func TestRestoreCommitFailureAfterSuccessfulUnmountReturnsCleanupError(t *testing.T) {
	base := t.TempDir()
	directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	if err := types.WriteManifest(directory, manifest); err != nil {
		t.Fatal(err)
	}

	events := make(chan string, 8)
	originalExec := execNSRestoreFunc
	t.Cleanup(func() { execNSRestoreFunc = originalExec })
	execNSRestoreFunc = func(context.Context, logr.Logger, RestoreRequest, *types.RestoreContainerSnapshot, nsmount.MountPoint, string, *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
		return &RestoreInNamespaceResult{RestoredPID: 4242}, nil
	}
	originalValidate := validateRestoredProcessFunc
	t.Cleanup(func() { validateRestoredProcessFunc = originalValidate })
	validateRestoredProcessFunc = func(string, int, logr.Logger) error { return nil }

	listener := listenPageBroker(t)
	server := make(chan error, 1)
	go func() {
		for _, step := range []string{"stage", "commit", "abort"} {
			connection, err := listener.Accept()
			if err != nil {
				server <- err
				return
			}
			request, err := readPageBrokerTestRequest(connection)
			if err != nil {
				connection.Close()
				server <- err
				return
			}
			response := &pagebroker.Response{}
			switch step {
			case "stage":
				if request.GetStagedRestore() == nil {
					err = errors.New("expected StagedRestore")
				}
				response.Result = &pagebroker.Response_StagedRestoreDirectory{StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: &directory}}
			case "commit":
				if request.GetCommit() == nil {
					err = errors.New("expected Commit")
				}
				events <- "commit request received"
				code := pagebroker.Failure_STORAGE_ERROR
				response.Result = &pagebroker.Response_Failure{Failure: &pagebroker.Failure{Code: &code, Message: proto.String("commit failed")}}
			case "abort":
				if request.GetAbort() == nil {
					err = errors.New("expected Abort")
				}
				response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
			}
			if err == nil {
				err = replyPageBrokerTest(connection, request, response)
			}
			connection.Close()
			if err != nil {
				server <- err
				return
			}
		}
		server <- nil
	}()

	mounts := &cleanupMounter{events: events}
	ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
	defer cancel()
	restored, err := Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
		BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		PageBrokerControlSocketPath: listener.Addr().String(),
		PageBrokerRestoreMode:       "staged", SkipCompatCheck: true,
	}, mounts)

	var cleanupErr *RestoreCleanupError
	if !errors.As(err, &cleanupErr) {
		t.Fatalf("restore error = %v, want a *RestoreCleanupError wrapping the Commit failure", err)
	}
	if !strings.Contains(err.Error(), "committing PageBroker restore") {
		t.Fatalf("restore error = %v, want it to carry the Commit failure", err)
	}
	if restored.RestoredPID != 4242 {
		t.Fatalf("restore result = %+v, want the successful restore's PID preserved despite the cleanup error", restored)
	}

	waitPageBrokerTest(t, server)
	close(events)
	var observed []string
	for event := range events {
		observed = append(observed, event)
	}
	want := []string{"unmount staging", "commit request received", "unmount bundle"}
	if !reflect.DeepEqual(observed, want) {
		t.Fatalf("event order = %v, want %v (source unmounted, Commit attempted and failed)", observed, want)
	}
}

func TestStagedRestoreFailureOrdersMountCleanupAndAbort(t *testing.T) {
	const gpuUUID = "GPU-11111111-1111-1111-1111-111111111111"
	for _, mode := range []string{"cpu", "invalid-context", "custom-storage", "custom-storage-changed", "shutdown", "group", "group replaced during staging", "group container absent during staging", "group runtime temporarily unavailable"} {
		t.Run(mode, func(t *testing.T) {
			customStorage := mode != "cpu" && mode != "invalid-context"
			replacedDuringStaging := mode == "group replaced during staging"
			transientCRI := mode == "group runtime temporarily unavailable"
			absentDuringStaging := mode == "group container absent during staging"
			grouped := mode == "group" || replacedDuringStaging || absentDuringStaging || transientCRI
			ctx, cancel := context.WithTimeout(t.Context(), pageBrokerTestTimeout)
			defer cancel()
			base := t.TempDir()
			directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(directory, 0700); err != nil {
				t.Fatal(err)
			}
			manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
				types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
			manifest.CUDA.CustomStorage = mode != "cpu"
			runtime := &restoreFakeRuntime{}
			if customStorage {
				manifest.CUDA.PIDs = []int{12}
				manifest.CUDA.SourceGPUUUIDs = []string{gpuUUID}
				runtime.env = []string{"NVIDIA_VISIBLE_DEVICES=" + gpuUUID}
				tools := t.TempDir()
				if err := os.WriteFile(filepath.Join(tools, "nvidia-smi"), []byte("#!/bin/sh\necho '"+gpuUUID+", Test GPU, 590.00'\n"), 0700); err != nil {
					t.Fatal(err)
				}
				// The placeholder's own listing puts the selected GPU in bus order.
				if err := os.WriteFile(filepath.Join(tools, "nsenter"), []byte("#!/bin/sh\necho 'GPU 0: Test GPU (UUID: "+gpuUUID+")'\n"), 0700); err != nil {
					t.Fatal(err)
				}
				hostProc := t.TempDir()
				card := filepath.Join(hostProc, "driver", "nvidia", "gpus", "0000:10:00.0")
				if err := os.MkdirAll(card, 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(card, "information"), []byte("GPU UUID: \t "+gpuUUID+"\n"), 0600); err != nil {
					t.Fatal(err)
				}
				originalHostProc := hostProcPath
				t.Cleanup(func() { hostProcPath = originalHostProc })
				hostProcPath = hostProc
				t.Setenv("PATH", tools)
			}
			var member *group.Member
			var peerResult chan error
			if grouped {
				local, peer := joinMembers(t)
				member = local
				manifest.PodGroup = capturedAs("member-0", "member-0", "member-1")
				peerResult = make(chan error, 1)
				go func() {
					peerManifest := &types.CheckpointManifest{PodGroup: capturedAs("member-1", "member-0", "member-1")}
					peerResult <- admitRestore(ctx, peer, "10.0.0.2", peerManifest, nil, func() error { return nil })
				}()
			}
			if err := types.WriteManifest(directory, manifest); err != nil {
				t.Fatal(err)
			}
			listener := listenPageBroker(t)
			server := make(chan error, 1)
			// Leave room for duplicate cleanup events so the order assertion reports them.
			events := make(chan string, 8)
			liveContainer := "placeholder"
			executed := false
			if customStorage {
				runtime.stopFn = func(_ context.Context, id string) error {
					if id == liveContainer {
						liveContainer = ""
					}
					events <- "stop " + id
					return nil
				}
				originalExec := execNSRestoreFunc
				t.Cleanup(func() { execNSRestoreFunc = originalExec })
				execNSRestoreFunc = func(context.Context, logr.Logger, RestoreRequest, *types.RestoreContainerSnapshot, nsmount.MountPoint, string, *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
					executed = true
					if replacedDuringStaging || absentDuringStaging {
						t.Error("nsrestore ran after the staged destination was replaced or removed")
					}
					if mode == "shutdown" {
						cancel()
						return nil, fmt.Errorf("while running nsrestore: %w", ctx.Err())
					}
					liveContainer = "replacement"
					if mode == "custom-storage-changed" {
						return nil, &changedContainerError{err: errors.New("nsrestore was killed (signal: killed)")}
					}
					return nil, errors.New("while running nsrestore: original container disappeared")
				}
			}
			go func() {
				steps := []string{"stage", "abort"}
				if mode == "invalid-context" {
					steps = nil
				}
				for _, step := range steps {
					connection, err := listener.Accept()
					if err != nil {
						server <- err
						return
					}
					request, err := readPageBrokerTestRequest(connection)
					if err != nil {
						connection.Close()
						server <- err
						return
					}
					response := &pagebroker.Response{}
					switch step {
					case "stage":
						if request.GetStagedRestore() == nil {
							err = errors.New("expected StagedRestore")
						}
						response.Result = &pagebroker.Response_StagedRestoreDirectory{StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: &directory}}
					case "abort":
						if request.GetAbort() == nil {
							err = errors.New("expected Abort")
						}
						events <- "abort"
						response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
					}
					if err == nil {
						err = replyPageBrokerTest(connection, request, response)
					}
					connection.Close()
					if err != nil {
						server <- err
						return
					}
				}
				server <- nil
			}()
			mounts := &cleanupMounter{events: events}
			var mounter RestoreMounter = mounts
			switch {
			case absentDuringStaging:
				backend := newMissingContainerd(t)
				mounter = restoreMountHook{cleanupMounter: mounts, afterMount: func() {
					runtime.resolveContainerAgain = backend.ResolveContainer
				}}
			case replacedDuringStaging:
				mounter = restoreMountHook{cleanupMounter: mounts, afterMount: func() {
					runtime.resolveContainerAgainPID = 456
				}}
			case transientCRI:
				mounter = restoreMountHook{cleanupMounter: mounts, afterMount: func() {
					runtime.resolveContainerOnceErr = status.Error(codes.Unavailable, "CRI is restarting")
				}}
			}
			var destination GroupRestoreDestination
			if grouped {
				volume := snapshotruntime.PodControlVolumes{PodsDir: t.TempDir()}
				uid := "verified-host-pod"
				require.NoError(t, os.MkdirAll(filepath.Join(volume.PodsDir, uid, "volumes", "kubernetes.io~empty-dir",
					podcontract.SnapshotControlVolumeName), 0o700))
				destination = testGroupRestoreDestination{markFailed: func(ctx context.Context) error {
					if err := volume.Write(ctx, uid, "engine", podcontract.RestoreFailedFile, []byte("restore failed\n")); err != nil {
						return err
					}
					events <- uid + "/engine/" + podcontract.RestoreFailedFile
					return nil
				}}
			}
			_, err = Restore(ctx, runtime, testr.New(t), RestoreRequest{
				BasePath: base, ContentUID: "content", ArtifactContainerName: "main", DestinationContainerName: "engine", ContainerID: "placeholder",
				PageBrokerControlSocketPath: listener.Addr().String(),
				PageBrokerRestoreMode:       "staged", CustomStorageAvailable: true, SkipCompatCheck: true,
				TargetPodIP: "10.0.0.1", Group: member, GroupDestination: destination, WithoutProxy: grouped,
			}, mounter)
			if err == nil {
				t.Fatal("expected restore failure")
			}
			wantCleanup := 0
			if mode != "invalid-context" {
				wantCleanup = 1
			}
			if mode == "invalid-context" && !strings.Contains(err.Error(), "GPU context requires captured PIDs") {
				t.Fatalf("expected GPU context failure before staging: %v", err)
			}
			if transientCRI {
				require.True(t, executed, "a transient CRI error must not suppress nsrestore")
			}
			if absentDuringStaging {
				require.NotErrorIs(t, err, context.DeadlineExceeded)
			}
			if replacedDuringStaging || absentDuringStaging {
				require.ErrorIs(t, err, ErrPinnedContainerChanged)
			} else if customStorage && !strings.Contains(err.Error(), "while running nsrestore") {
				t.Fatalf("expected failure after staging mount: %v", err)
			}
			var failure *RestoreFailure
			if !errors.As(err, &failure) || failure.ContainerChanged != (mode == "custom-storage-changed") {
				t.Fatalf("restore failure = %+v, want ContainerChanged only for a changed container", failure)
			}
			if mounts.mounted != 2*wantCleanup || mounts.bundle != wantCleanup || mounts.staging != wantCleanup {
				t.Fatalf("mount cleanup: %+v; restore: %v", mounts, err)
			}
			waitPageBrokerTest(t, server)
			if peerResult != nil {
				require.NoError(t, <-peerResult)
			}
			close(events)
			var observed []string
			for event := range events {
				observed = append(observed, event)
			}
			var want []string
			switch mode {
			case "cpu":
				want = []string{"unmount staging", "unmount bundle", "abort"}
			case "shutdown":
				want = []string{"abort", "unmount staging", "unmount bundle"}
			case "group", "group replaced during staging", "group container absent during staging", "group runtime temporarily unavailable":
				want = []string{"verified-host-pod/engine/restore-failed", "abort", "unmount staging", "unmount bundle"}
			case "custom-storage":
				if liveContainer != "replacement" {
					t.Fatalf("live container = %q", liveContainer)
				}
				want = []string{"abort", "unmount staging", "unmount bundle"}
			case "custom-storage-changed":
				if liveContainer != "replacement" {
					t.Fatalf("live container = %q", liveContainer)
				}
				want = []string{"abort", "stop placeholder", "unmount staging", "unmount bundle"}
			}
			if !reflect.DeepEqual(observed, want) {
				t.Fatalf("cleanup order = %v, want %v", observed, want)
			}
		})
	}
}

// restoreMountHook changes the runtime observation after staging.
type restoreMountHook struct {
	*cleanupMounter
	afterMount func()
}

func (m restoreMountHook) MountPageBroker(ctx context.Context, bundle nsmount.MountPoint, path string) (nsmount.MountPoint, error) {
	point, err := m.cleanupMounter.MountPageBroker(ctx, bundle, path)
	m.afterMount()
	return point, err
}

// newMissingContainerd uses the real adapter. The containerd SDK translates
// this service's gRPC error into native errdefs.NotFound before returning it.
func newMissingContainerd(t *testing.T) *snapshotruntime.ContainerdRuntime {
	t.Helper()
	listener, err := net.Listen("unix", filepath.Join(t.TempDir(), "cri.sock"))
	require.NoError(t, err)
	server := grpc.NewServer()
	containerdapi.RegisterContainersServer(server, missingContainerd{})
	runtimeapi.RegisterRuntimeServiceServer(server, missingContainerd{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	backend, err := snapshotruntime.NewContainerdRuntime(listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, backend.Close()) })
	return backend
}

type missingContainerd struct {
	containerdapi.UnimplementedContainersServer
	runtimeapi.UnimplementedRuntimeServiceServer
}

func (missingContainerd) Get(context.Context, *containerdapi.GetContainerRequest) (*containerdapi.GetContainerResponse, error) {
	return nil, status.Error(codes.NotFound, "destination gone during staging")
}

func (missingContainerd) Version(context.Context, *runtimeapi.VersionRequest) (*runtimeapi.VersionResponse, error) {
	return &runtimeapi.VersionResponse{RuntimeApiVersion: "v1"}, nil
}

func TestCustomStorageFilesReachChild(t *testing.T) {
	if os.Getenv("SNAPSHOT_TEST_CUSTOM_STORAGE_CHILD") == "wait-cancel" {
		file := os.NewFile(3, "cancellation")
		defer file.Close()
		var data [1]byte
		if _, err := file.Read(data[:]); !errors.Is(err, io.EOF) {
			t.Fatalf("cancellation pipe: %v", err)
		}
		_, _ = os.Stdout.WriteString("child observed cancellation\n")
		return
	}
	if os.Getenv("SNAPSHOT_TEST_CUSTOM_STORAGE_CHILD") == "1" {
		values := make(map[string]string)
		for i := 0; i < len(os.Args)-1; i++ {
			if strings.HasPrefix(os.Args[i], "--") {
				values[os.Args[i]] = os.Args[i+1]
			}
		}
		if values["--pagebroker-transaction"] != "restore" || values["--pagebroker-socket-name"] != "broker.sock" {
			t.Fatal("CustomStorage flags did not reach child")
		}
		for flag, want := range map[string]int{
			"--pagebroker-socket-directory-fd": firstExtraFileDescriptor + 2,
			"--host-proc-fd":                   firstExtraFileDescriptor + 3,
		} {
			fd, err := strconv.Atoi(values[flag])
			if err != nil || fd != want {
				t.Fatalf("%s=%q, want %d", flag, values[flag], want)
			}
			file := os.NewFile(uintptr(fd), flag)
			defer file.Close()
			data, err := os.ReadFile(fmt.Sprintf("/proc/self/fd/%d/marker", fd))
			if err != nil || string(data) != flag {
				t.Fatalf("inherited %s: %q, %v", flag, data, err)
			}
		}
		for flag, kind := range map[string]uint32{
			"--pagebroker-execution-fd": unix.S_IFSOCK,
			"--cancel-fd":               unix.S_IFIFO,
		} {
			fd, err := strconv.Atoi(values[flag])
			if err != nil {
				t.Fatal(err)
			}
			var info unix.Stat_t
			if err := unix.Fstat(fd, &info); err != nil || info.Mode&unix.S_IFMT != kind {
				t.Fatalf("inherited %s has wrong type: %v", flag, err)
			}
		}
		brokerFD, err := strconv.Atoi(values["--pagebroker-process-fd"])
		if err != nil {
			t.Fatal(err)
		}
		identity, err := os.ReadFile(fmt.Sprintf("/proc/self/fdinfo/%d", brokerFD))
		if err != nil || !strings.Contains(string(identity), fmt.Sprintf("Pid:\t%d\n", os.Getppid())) {
			t.Fatalf("inherited broker identity: %s, %v", identity, err)
		}
		gpuContext := new(pagebroker.GpuContext)
		if err := json.Unmarshal([]byte(values["--gpu-context"]), gpuContext); err != nil || len(gpuContext.CapturedPids) != 1 || gpuContext.CapturedPids[0] != 12 {
			t.Fatalf("inherited GPU context: %v, %v", gpuContext, err)
		}
		cancelFD, err := strconv.Atoi(values["--cancel-fd"])
		if err != nil {
			t.Fatal(err)
		}
		// Model nsenter exiting while nsrestore still owns the stdout pipe.
		child := exec.Command(os.Args[0], "-test.run=^TestCustomStorageFilesReachChild$")
		child.Env = append(os.Environ(), "SNAPSHOT_TEST_CUSTOM_STORAGE_CHILD=wait-cancel")
		child.ExtraFiles = []*os.File{os.NewFile(uintptr(cancelFD), "cancellation")}
		child.Stdout, child.Stderr = os.Stdout, os.Stderr
		if err := child.Start(); err != nil {
			t.Fatal(err)
		}
		return
	}
	openDirectory := func(marker string) *os.File {
		directory := t.TempDir()
		if err := os.WriteFile(filepath.Join(directory, "marker"), []byte(marker), 0600); err != nil {
			t.Fatal(err)
		}
		file, err := os.Open(directory)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		return file
	}
	socket, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	executionSocket := os.NewFile(uintptr(socket), "execution-socket")
	defer executionSocket.Close()
	brokerFD, err := unix.PidfdOpen(os.Getpid(), 0)
	if err != nil {
		t.Fatal(err)
	}
	brokerProcess := os.NewFile(uintptr(brokerFD), "broker")
	defer brokerProcess.Close()
	execution := &pagebroker.CustomStorageExecution{
		Socket:          executionSocket,
		BrokerProcess:   brokerProcess,
		SocketDirectory: openDirectory("--pagebroker-socket-directory-fd"),
		SocketName:      "broker.sock",
		GPUContext:      &pagebroker.GpuContext{CapturedPids: []uint32{12}},
		TransactionID:   "restore",
	}
	hostProc := openDirectory("--host-proc-fd")
	ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCustomStorageFilesReachChild$", "--")
	cmd.Env = append(os.Environ(), "SNAPSHOT_TEST_CUSTOM_STORAGE_CHILD=1")
	cmd.ExtraFiles = []*os.File{openDirectory("mount-namespace"), openDirectory("nsrestore-binary")}
	closeFiles, err := addCustomStorageFiles(ctx, cmd, execution, hostProc)
	if err != nil {
		t.Fatal(err)
	}
	defer closeFiles()
	// After the wrapper exits, Cmd's process watcher no longer cancels it.
	// Disable that path so this test requires the independent context callback.
	cmd.Cancel = nil
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	wrapperPidfd := -1
	cmd.SysProcAttr = &syscall.SysProcAttr{PidFD: &wrapperPidfd}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer unix.Close(wrapperPidfd)
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	finished := make(chan error, 1)
	go func() { finished <- cmd.Wait() }()
	poll := []unix.PollFd{{Fd: int32(wrapperPidfd), Events: unix.POLLIN}}
	if n, err := unix.Poll(poll, int(pageBrokerTestTimeout/time.Millisecond)); err != nil || n != 1 || poll[0].Revents&unix.POLLIN == 0 {
		t.Fatalf("wrapper did not exit: %v, %v", poll, err)
	}
	select {
	case err := <-finished:
		t.Fatalf("child did not retain stdout after wrapper exit: %v\n%s", err, output.String())
	default:
	}
	cancel()
	select {
	case err := <-finished:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("child descriptor handoff: %v\n%s", err, output.String())
		}
		if !strings.Contains(output.String(), "child observed cancellation") {
			t.Fatalf("cancellation did not reach surviving child: %s", output.String())
		}
	case <-time.After(pageBrokerTestTimeout):
		t.Fatal("wrapper exit stopped cancellation of surviving child")
	}
}

func TestRestoreBoundFetchesMetadataAndStagesPublishedArtifact(t *testing.T) {
	publishedArtifact := &pagebroker.PublishedArtifact{
		StoreId:        "store-v1-" + strings.Repeat("a", 64),
		ArtifactHandle: "artifacts/content/containers/main",
	}
	manifestDir := t.TempDir()
	manifest := &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "content", ContainerName: "main"}}
	if err := types.WriteManifest(manifestDir, manifest); err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen("unix", filepath.Join(t.TempDir(), "broker.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var events []string
	bundleDone := make(chan struct{})
	mounts := &restoreSourceMounter{events: &events, bundleDone: bundleDone}

	server := make(chan error, 1)
	go func() {
		var metadataTx, mainTx string
		// 0: GetArtifactMetadata. 1: its Abort (fires before the main
		// transaction starts). 2: StagedRestore. 3: Abort of the main transaction.
		for i := 0; i < 4; i++ {
			connection, err := listener.Accept()
			if err != nil {
				server <- err
				return
			}
			err = func() error {
				defer connection.Close()
				if err := connection.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
					return err
				}
				var size uint32
				if err := binary.Read(connection, binary.BigEndian, &size); err != nil {
					return err
				}
				data := make([]byte, size)
				if _, err := io.ReadFull(connection, data); err != nil {
					return err
				}
				request := new(pagebroker.Request)
				if err := proto.Unmarshal(data, request); err != nil {
					return err
				}
				response := &pagebroker.Response{RequestId: request.RequestId, TransactionId: request.TransactionId}
				switch i {
				case 0:
					metadataTx = request.GetTransactionId()
					metadataReq := request.GetGetArtifactMetadata()
					if metadataReq == nil || !proto.Equal(metadataReq.GetArtifact(), publishedArtifact) {
						return fmt.Errorf("expected GetArtifactMetadata for the published artifact, got %v", request.GetCommand())
					}
					response.Result = &pagebroker.Response_GetArtifactMetadataComplete{
						GetArtifactMetadataComplete: &pagebroker.GetArtifactMetadataComplete{
							ManifestDirectory: manifestDir, Artifact: metadataReq.GetArtifact(),
						},
					}
				case 1:
					if request.GetAbort() == nil || request.GetTransactionId() != metadataTx {
						return fmt.Errorf("expected abort of the metadata transaction %q, got %v", metadataTx, request)
					}
					response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
				case 2:
					mainTx = request.GetTransactionId()
					if mainTx == metadataTx {
						return errors.New("main transaction reused the metadata transaction ID")
					}
					staged := request.GetStagedRestore()
					if staged == nil || !proto.Equal(staged.GetArtifact(), publishedArtifact) {
						return fmt.Errorf("expected StagedRestore with the published artifact, got %v", request.GetCommand())
					}
					if staged.GetSource() != nil {
						return fmt.Errorf("bound restore must not set a legacy source: %v", staged.GetSource())
					}
					response.Result = &pagebroker.Response_StagedRestoreDirectory{
						StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: proto.String("/pagebroker/staging/restore/test")},
					}
				case 3:
					if request.GetAbort() == nil || request.GetTransactionId() != mainTx {
						return fmt.Errorf("expected abort of the main transaction %q, got %v", mainTx, request)
					}
					response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
				}
				data, err = proto.Marshal(response)
				if err != nil {
					return err
				}
				if err := binary.Write(connection, binary.BigEndian, uint32(len(data))); err != nil {
					return err
				}
				_, err = connection.Write(data)
				return err
			}()
			if err != nil {
				server <- err
				return
			}
		}
		server <- nil
	}()

	_, err = Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
		ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		SkipCompatCheck: true, PageBrokerControlSocketPath: listener.Addr().String(),
		PublishedArtifact: publishedArtifact,
	}, mounts)
	// The fixture has no namespace FD, so nsrestore cannot launch.
	if err == nil {
		t.Fatal("restore unexpectedly succeeded")
	}
	select {
	case err := <-server:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("restore did not complete its PageBroker exchange")
	}
	if mounts.staged != "/pagebroker/staging/restore/test" || mounts.artifact != "" {
		t.Fatalf("bound restore must mount via MountPageBroker, not MountArtifact: %+v", mounts)
	}
}

func TestRestoreAbortsARefusedGPUCommitWithoutTheGPUExecution(t *testing.T) {
	const gpuUUID = "GPU-11111111-1111-1111-1111-111111111111"
	base := t.TempDir()
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	manifest.CUDA.CustomStorage = true
	manifest.CUDA.PIDs = []int{12}
	manifest.CUDA.SourceGPUUUIDs = []string{gpuUUID}
	directory := writeTestRestoreArtifact(t, base, manifest)
	useFakeRestoreGPU(t, gpuUUID)
	stubRestoredProcess(t, nil)
	events := make(chan string, 8)
	socket := serveStagedRestore(t, directory, events, "stage", "refuse commit", "abort")

	ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
	defer cancel()
	restored, err := Restore(ctx, &restoreFakeRuntime{env: []string{"NVIDIA_VISIBLE_DEVICES=" + gpuUUID}}, testr.New(t), RestoreRequest{
		BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		PageBrokerControlSocketPath: socket, PageBrokerRestoreMode: "staged",
		CustomStorageAvailable: true, SkipCompatCheck: true,
	}, &cleanupMounter{events: events})

	var cleanupErr *RestoreCleanupError
	if !errors.As(err, &cleanupErr) || restored.RestoredPID != 4242 {
		t.Fatalf("Restore() = %+v, %v; want the restored PID with the refused commit as a cleanup error", restored, err)
	}
	want := []string{"stage", "unmount staging", "refuse commit", "abort", "unmount bundle"}
	if got := receivedEvents(events); !reflect.DeepEqual(got, want) {
		t.Fatalf("restore steps = %v, want %v", got, want)
	}
}

func TestRestoreKeepsTheCuInterposeLibrariesOnlyAfterASuccessfulRestore(t *testing.T) {
	for _, tc := range []struct {
		name        string
		validateErr error
		want        []string
	}{
		{
			name: "a restored process keeps them",
			want: []string{"stage", "unmount staging", "commit", "release cuinterpose", "unmount bundle"},
		},
		{
			name:        "a failed validation unmounts them",
			validateErr: errors.New("the restored process exited"),
			want:        []string{"stage", "unmount staging", "commit", "unmount cuinterpose", "unmount bundle"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
				types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
			manifest.CuInterpose = useTestCuInterposeBundle(t)
			directory := writeTestRestoreArtifact(t, base, manifest)
			stubRestoredProcess(t, tc.validateErr)
			events := make(chan string, 8)
			socket := serveStagedRestore(t, directory, events, "stage", "commit")

			ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
			defer cancel()
			_, err := Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
				BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
				PageBrokerControlSocketPath: socket, PageBrokerRestoreMode: "staged", SkipCompatCheck: true,
			}, eventMounter{events: events})

			if (err != nil) != (tc.validateErr != nil) {
				t.Fatalf("Restore() error = %v, want %v", err, tc.validateErr)
			}
			if got := receivedEvents(events); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("restore steps = %v, want %v", got, tc.want)
			}
		})
	}
}

func writeTestRestoreArtifact(t *testing.T, base string, manifest *types.CheckpointManifest) string {
	t.Helper()
	directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	if err := types.WriteManifest(directory, manifest); err != nil {
		t.Fatal(err)
	}
	return directory
}

func useFakeRestoreGPU(t *testing.T, gpuUUID string) {
	t.Helper()
	tools := t.TempDir()
	if err := os.WriteFile(filepath.Join(tools, "nvidia-smi"), []byte("#!/bin/sh\necho '"+gpuUUID+", Test GPU, 590.00'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tools, "nsenter"), []byte("#!/bin/sh\necho 'GPU 0: Test GPU (UUID: "+gpuUUID+")'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	hostProc := t.TempDir()
	card := filepath.Join(hostProc, "driver", "nvidia", "gpus", "0000:10:00.0")
	if err := os.MkdirAll(card, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(card, "information"), []byte("GPU UUID: \t "+gpuUUID+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	originalHostProc := hostProcPath
	t.Cleanup(func() { hostProcPath = originalHostProc })
	hostProcPath = hostProc
	t.Setenv("PATH", tools)
}

func useTestCuInterposeBundle(t *testing.T) *types.CuInterposeManifest {
	t.Helper()
	bundle := t.TempDir()
	identity := &types.CuInterposeManifest{Libraries: map[string]types.CuInterposeLibraryIdentity{}, PIDs: []int{}}
	for _, library := range types.CuInterposeLibraries {
		if err := os.WriteFile(filepath.Join(bundle, library), []byte(library), 0600); err != nil {
			t.Fatal(err)
		}
		identity.Libraries[library] = types.CuInterposeLibraryIdentity{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(library)))}
	}
	original := cuInterposeBundlePath
	t.Cleanup(func() { cuInterposeBundlePath = original })
	cuInterposeBundlePath = bundle
	return identity
}

func stubRestoredProcess(t *testing.T, validateErr error) {
	t.Helper()
	originalExec, originalValidate := execNSRestoreFunc, validateRestoredProcessFunc
	t.Cleanup(func() { execNSRestoreFunc, validateRestoredProcessFunc = originalExec, originalValidate })
	execNSRestoreFunc = func(context.Context, logr.Logger, RestoreRequest, *types.RestoreContainerSnapshot, nsmount.MountPoint, string, *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
		return &RestoreInNamespaceResult{RestoredPID: 4242}, nil
	}
	validateRestoredProcessFunc = func(string, int, logr.Logger) error { return validateErr }
}

// serveStagedRestore answers one request per step: "stage", "commit",
// "refuse commit" or "abort". An abort that carries the broker's pidfd went
// through the GPU execution and is recorded as such.
func serveStagedRestore(t *testing.T, directory string, events chan<- string, steps ...string) string {
	t.Helper()
	listener := listenPageBroker(t)
	server := make(chan error, 1)
	go func() {
		for _, step := range steps {
			if err := answerStagedRestore(listener, directory, events, step); err != nil {
				server <- err
				return
			}
		}
		server <- nil
	}()
	t.Cleanup(func() { waitPageBrokerTest(t, server) })
	return listener.Addr().String()
}

func answerStagedRestore(listener *net.UnixListener, directory string, events chan<- string, step string) error {
	connection, err := listener.AcceptUnix()
	if err != nil {
		return err
	}
	defer connection.Close()
	request, descriptors, err := readPageBrokerTestRequestWithDescriptors(connection)
	if err != nil {
		return err
	}
	response := &pagebroker.Response{}
	switch {
	case step == "stage" && request.GetStagedRestore() != nil:
		response.Result = &pagebroker.Response_StagedRestoreDirectory{StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: proto.String(directory)}}
	case step == "commit" && request.GetCommit() != nil:
		response.Result = &pagebroker.Response_CommitComplete{CommitComplete: &pagebroker.CommitComplete{}}
	case step == "refuse commit" && request.GetCommit() != nil:
		response.Result = &pagebroker.Response_Failure{Failure: &pagebroker.Failure{Code: pagebroker.Failure_STORAGE_ERROR.Enum(), Message: proto.String("commit refused")}}
	case step == "abort" && request.GetAbort() != nil:
		if descriptors > 0 {
			step = "abort through the GPU execution"
		}
		response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
	default:
		return fmt.Errorf("PageBroker request %v, want %s", request, step)
	}
	events <- step
	return replyPageBrokerTest(connection, request, response)
}

func readPageBrokerTestRequestWithDescriptors(connection *net.UnixConn) (*pagebroker.Request, int, error) {
	if err := connection.SetDeadline(time.Now().Add(pageBrokerTestTimeout)); err != nil {
		return nil, 0, err
	}
	header := make([]byte, 4)
	oob := make([]byte, unix.CmsgSpace(4*8))
	n, oobn, _, _, err := connection.ReadMsgUnix(header, oob)
	if err != nil {
		return nil, 0, err
	}
	messages, err := unix.ParseSocketControlMessage(oob[:oobn])
	if err != nil {
		return nil, 0, err
	}
	descriptors := 0
	for i := range messages {
		fds, err := unix.ParseUnixRights(&messages[i])
		if err != nil {
			return nil, 0, err
		}
		for _, fd := range fds {
			_ = unix.Close(fd)
		}
		descriptors += len(fds)
	}
	if _, err := io.ReadFull(connection, header[n:]); err != nil {
		return nil, 0, err
	}
	data := make([]byte, binary.BigEndian.Uint32(header))
	if _, err := io.ReadFull(connection, data); err != nil {
		return nil, 0, err
	}
	request := &pagebroker.Request{}
	if err := proto.Unmarshal(data, request); err != nil {
		return nil, 0, err
	}
	return request, descriptors, nil
}

type eventMounter struct {
	events chan<- string
}

func (m eventMounter) MountBundle(context.Context, int) (nsmount.MountPoint, error) {
	return eventMount{events: m.events, name: "bundle"}, nil
}

func (m eventMounter) MountCuInterpose(context.Context, nsmount.MountPoint) (nsmount.MountPoint, error) {
	return eventMount{events: m.events, name: "cuinterpose"}, nil
}

func (m eventMounter) MountArtifact(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	return nil, errors.New("unexpected artifact mount")
}

func (m eventMounter) MountPageBroker(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	return eventMount{events: m.events, name: "staging"}, nil
}

type eventMount struct {
	events chan<- string
	name   string
}

func (m eventMount) Unmount(context.Context) error {
	m.events <- "unmount " + m.name
	return nil
}

func (m eventMount) Release() error {
	m.events <- "release " + m.name
	return nil
}

func (eventMount) NsFd() *os.File { return nil }

type testGroupRestoreDestination struct {
	writeEnvironment func(context.Context, *specs.Process) error
	markFailed       func(context.Context) error
}

func (d testGroupRestoreDestination) WriteRefreshEnvironment(ctx context.Context, process *specs.Process) error {
	if d.writeEnvironment == nil {
		return nil
	}
	return d.writeEnvironment(ctx, process)
}

func (d testGroupRestoreDestination) MarkFailed(ctx context.Context) error {
	if d.markFailed == nil {
		return nil
	}
	return d.markFailed(ctx)
}
