// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package types

import (
	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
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
	CgroupRoots    []*criurpc.CgroupRoot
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
	// CliqueID is the GPU's legacy clique ID, which is the ID of the first of
	// its Unicast Pointer cliques.
	CliqueID string `json:"cliqueID"`
	// State and Status are the GPU's registration with the fabric, which
	// assigns its cluster and clique.
	State  string `json:"state"`
	Status string `json:"status"`
	// Cliques are the GPU's cliques by type, which nvidia-smi lists from v615
	// on. They are empty when nvidia-smi did not report them: an older
	// nvidia-smi, or a GPU for which it printed no entry. A GPU whose cliques
	// it reported has at least one, so cliques without a Multicast Pointer
	// clique say that the GPU is in none, as in a partition with no multicast
	// teams.
	Cliques []FabricClique `json:"cliques,omitempty"`
}

// FabricCliqueMulticastPointer is the type of the cliques within which GPUs
// can share a multicast object, as nvidia-smi names it.
const FabricCliqueMulticastPointer = "Multicast Pointer"

// FabricClique is one of a GPU's cliques in its NVLink fabric. A GPU has
// cliques of several types, one type for each kind of operation on the fabric.
type FabricClique struct {
	// Type is the clique's type as nvidia-smi names it: Unicast Pointer,
	// Multicast Pointer, Unicast LE or Multicast LE.
	Type string `json:"type"`
	ID   uint32 `json:"id"`
}

// MulticastCliques returns the IDs of the GPU's Multicast Pointer cliques, and
// whether nvidia-smi reported the GPU's cliques by type at all. Without that,
// the IDs say nothing.
func (f GPUFabric) MulticastCliques() (ids []uint32, reported bool) {
	for _, clique := range f.Cliques {
		if clique.Type == FabricCliqueMulticastPointer {
			ids = append(ids, clique.ID)
		}
	}
	return ids, len(f.Cliques) > 0
}

// Ready reports that the GPU has registered with its fabric.
func (f GPUFabric) Ready() bool {
	return f.State == "Completed" && f.Status == "Success"
}

// UnifiedCgroupRoot returns the v2 path used for the grouped TCP hold.
// A v1 freezer or network hierarchy cannot host that filter.
func (s *RestoreContainerSnapshot) UnifiedCgroupRoot() string {
	for _, root := range s.CgroupRoots {
		if root != nil && root.Ctrl != nil && root.GetCtrl() == "" {
			return root.GetPath()
		}
	}
	return ""
}
