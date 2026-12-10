// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package types

import (
	"strings"

	specs "github.com/opencontainers/runtime-spec/specs-go"

	"github.com/ai-dynamo/snapshot/api/compat"
)

// MountInfo holds parsed mount information from /proc/pid/mountinfo.
type MountInfo struct {
	MountPoint string
	FSType     string
	VFSOptions string // superblock options (e.g. "upperdir=...")
	ReadOnly   bool   // per-mount "ro" option, which CRIU reapplies on restore
	Device     string // "major:minor" of the filesystem; binds of one filesystem share it

	// IsOCIManaged is true when the mount destination matches an OCI spec entry
	// (including /run/ ↔ /var/run/ aliasing). Set by ClassifyMounts.
	IsOCIManaged bool
}

// CheckpointContainerSnapshot holds runtime container state collected during checkpoint inspection.
type CheckpointContainerSnapshot struct {
	PID            int
	ImageID        string
	RootFS         string
	UpperDir       string
	OCISpec        *specs.Spec
	Mounts         []MountInfo
	NetNSInode     uint64
	StdioFDs       []string // readlink targets for FDs 0, 1, 2 (e.g. "pipe:[12345]")
	HostCgroupPath string   // host filesystem path for CRIU's --freeze-cgroup
	CUDAHostPIDs   []int    // host-visible PIDs used for checkpoint-side CUDA actions
	CUDANSPIDs     []int    // namespace-relative PIDs stored in the checkpoint manifest
	GPUDevicePaths map[string]string
	CuInterpose    *CuInterposeManifest

	// GPUs holds the GPUs the checkpointed container could see, in allocation
	// order, with the model and driver version where they could be read.
	GPUs compat.GPUInfo
}

// CgroupRoot represents one CRIU cgroup root remapping entry.
// Use NewGlobalCgroupRoot, NewUnifiedCgroupRoot, and NewV1CgroupRoot rather than
// inspecting Controller directly.
type CgroupRoot struct {
	Controller *string `json:"controller,omitempty"`
	Path       string  `json:"path"`
}

// NewGlobalCgroupRoot creates a global CRIU cgroup root (pure cgroup v2).
func NewGlobalCgroupRoot(path string) CgroupRoot {
	return CgroupRoot{Path: path}
}

// NewUnifiedCgroupRoot creates an explicit cgroup v2-only root (hybrid hosts)
// that does not act as a fallback for unmatched v1 controllers.
func NewUnifiedCgroupRoot(path string) CgroupRoot {
	ctrl := ""
	return CgroupRoot{Controller: &ctrl, Path: path}
}

// NewV1CgroupRoot creates a controller-specific cgroup v1 root (preserving
// co-mounted controller groups such as "net_cls,net_prio" or "name=systemd").
func NewV1CgroupRoot(controller, path string) CgroupRoot {
	return CgroupRoot{Controller: &controller, Path: path}
}

// IsGlobal reports whether this entry targets CRIU's global cgroup root.
func (r CgroupRoot) IsGlobal() bool {
	return r.Controller == nil
}

// IsUnified reports whether this entry targets the unified cgroup v2 hierarchy.
func (r CgroupRoot) IsUnified() bool {
	return r.Controller == nil || *r.Controller == ""
}

// Controllers returns the individual v1 controller names for this entry, or nil
// for global/unified v2 entries.
func (r CgroupRoot) Controllers() []string {
	if r.IsUnified() {
		return nil
	}
	parts := strings.Split(*r.Controller, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

// RestoreContainerSnapshot holds inspected state for the restore target.
type RestoreContainerSnapshot struct {
	TargetGPUUUIDs []string
	PlaceholderPID int
	TargetRoot     string
	CgroupRoots    []CgroupRoot
	// LSMProfile is the placeholder container's AppArmor profile or SELinux
	// label, as CRIU's lsm_profile takes it ("apparmor:<name>" or
	// "selinux:<label>"), or criu.LSMProfileNone ("none:") when it has none.
	LSMProfile string
	// LSMMountContext is the SELinux label the runtime gives the placeholder
	// container's mounts, empty when it gives none.
	LSMMountContext string
	CUDADeviceMap   string
	GPUMountAliases map[string]string
	// Process is the placeholder container's process in its runtime spec: the
	// environment and user the runtime starts it with. Nil when the runtime
	// gave no process.
	Process *specs.Process
}
