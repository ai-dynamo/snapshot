// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package types

import (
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

// RestoreContainerSnapshot holds inspected state for the restore target.
type RestoreContainerSnapshot struct {
	TargetGPUUUIDs []string
	PlaceholderPID int
	TargetRoot     string
	CgroupRoot     string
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

// GPUFabric is where a GPU is in its NVLink fabric, as nvidia-smi reports it.
// GPUs share memory over NVLink only within one clique of one cluster.
type GPUFabric struct {
	UUID        string `json:"uuid"`
	ClusterUUID string `json:"clusterUUID"`
	CliqueID    string `json:"cliqueID"`
	// State and Status are the GPU's registration with the fabric, which
	// assigns its cluster and clique.
	State  string `json:"state"`
	Status string `json:"status"`
}

// Ready reports that the GPU has registered with its fabric.
func (f GPUFabric) Ready() bool {
	return f.State == "Completed" && f.Status == "Success"
}
