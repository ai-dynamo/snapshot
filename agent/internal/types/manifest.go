// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package types

import (
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"time"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"
	"gopkg.in/yaml.v3"

	"github.com/ai-dynamo/snapshot/api/compat"
)

const manifestFilename = "manifest.yaml"

// CheckpointManifest is saved as manifest.yaml at checkpoint time and loaded at restore.
type CheckpointManifest struct {
	Artifact  ArtifactManifest `yaml:"artifact"`
	CreatedAt time.Time        `yaml:"createdAt"`

	CRIUDump CRIUDumpManifest  `yaml:"criuDump"`
	K8s      SourcePodManifest `yaml:"k8s"`
	Overlay  OverlayManifest   `yaml:"overlay"`
	CUDA     CUDAManifest      `yaml:"cudaRestore,omitempty"`
	Host     HostManifest      `yaml:"host,omitempty"`
	// CuInterpose identifies the libraries verified in the source processes.
	CuInterpose *CuInterposeManifest `yaml:"cuinterpose,omitempty"`
	// PodGroup records the pod group capture this checkpoint is one member of.
	// Nil for a Pod captured on its own.
	PodGroup *PodGroupManifest `yaml:"podGroup,omitempty"`
}

// PodGroupManifestVersion is the version of PodGroupManifest this agent
// writes, and the only one it restores.
const PodGroupManifestVersion = 1

// PodGroupManifest is a member's part in a pod group capture: what a group
// restore checks every member against, and builds its IP map from. It is the
// same for every member of one capture except for MemberID, FabricPeers and
// MulticastPeers.
type PodGroupManifest struct {
	Version int `yaml:"version"`
	// CaptureUID is the PodGroupSnapshot's UID. Every member must restore the
	// same one.
	CaptureUID string `yaml:"captureUID"`
	// MemberID identifies this artifact's own member.
	MemberID string `yaml:"memberID"`
	// Members is the ordered member table, so a member's index is its rank.
	Members []PodGroupManifestMember `yaml:"members"`
	// FabricPeers are the ranks of the members whose Pods shared GPU memory
	// over NVLink with this member's, in either direction. A restore checks
	// that their GPUs and this member's are all in one NVLink clique.
	FabricPeers []int `yaml:"fabricPeers,omitempty"`
	// MulticastPeers are those of FabricPeers whose Pods shared a multicast
	// object with this member's. A restore checks that their GPUs and this
	// member's also have a multicast clique in common. An artifact without
	// them shared no multicast object.
	MulticastPeers []int `yaml:"multicastPeers,omitempty"`
}

// Rank returns the rank of the artifact's own member, its index in Members, or
// -1 if Members does not list it.
func (g *PodGroupManifest) Rank() int {
	return slices.IndexFunc(g.Members, func(m PodGroupManifestMember) bool { return m.ID == g.MemberID })
}

// PodGroupManifestMember is one member of a pod group capture, as it was at
// capture.
type PodGroupManifestMember struct {
	ID     string `yaml:"id"`
	PodUID string `yaml:"podUID"`
	// Containers are the member's captured containers: one today.
	Containers []string   `yaml:"containers"`
	PodIP      netip.Addr `yaml:"podIP"`
}

// ArtifactManifest pins an on-disk checkpoint to the Kubernetes content object
// and container whose immutable identity determines its path.
type ArtifactManifest struct {
	ContentUID    string `yaml:"contentUID"`
	ContainerName string `yaml:"containerName"`
}

func NewCheckpointManifest(
	contentUID string,
	containerName string,
	criuDump CRIUDumpManifest,
	k8s SourcePodManifest,
	overlay OverlayManifest,
	host HostManifest,
) *CheckpointManifest {
	return &CheckpointManifest{
		Artifact: ArtifactManifest{
			ContentUID:    contentUID,
			ContainerName: containerName,
		},
		CreatedAt: time.Now().UTC(),
		CRIUDump:  criuDump,
		K8s:       k8s,
		Overlay:   overlay,
		Host:      host,
	}
}

// HostManifest records the machine a checkpoint was captured on. A value the
// agent could not read is left out rather than written empty, so it reads as
// unknown instead of as a value that happens to be blank.
type HostManifest struct {
	KernelVersion string   `yaml:"kernelVersion,omitempty"`
	CPUArch       string   `yaml:"cpuArch,omitempty"`
	CPUFeatures   []string `yaml:"cpuFeatures,omitempty"`
}

// NewHostManifest takes the architecture from the agent binary rather than
// asking the node: this binary is running on that node, so they agree.
func NewHostManifest(kernelVersion string, cpuFeatures []string) HostManifest {
	return HostManifest{
		KernelVersion: kernelVersion,
		CPUArch:       runtime.GOARCH,
		CPUFeatures:   cpuFeatures,
	}
}

// CRIUDumpManifest stores the resolved dump-time CRIU mount plan used for
// restore, and what the dump recorded about security labels.
type CRIUDumpManifest struct {
	CRIU     CRIUSettings      `yaml:"criu"`
	ExtMnt   map[string]string `yaml:"extMnt,omitempty"`
	External []string          `yaml:"external,omitempty"`
	SkipMnt  []string          `yaml:"skipMnt,omitempty"`
	// NativeTmpfs records additional tmpfs paths and their mountinfo size options.
	NativeTmpfs map[string]string `yaml:"nativeTmpfs,omitempty"`
	// LSMLabels is set when the dump recorded a security label for every
	// process with credentials, as criu.RecordedLSMLabels reads the images.
	// A checkpoint captured before it was recorded reads as unlabeled.
	LSMLabels bool `yaml:"lsmLabels,omitempty"`
}

func NewCRIUDumpManifest(criuOpts *criurpc.CriuOpts, settings CRIUSettings) CRIUDumpManifest {
	m := CRIUDumpManifest{CRIU: settings}
	if criuOpts == nil {
		return m
	}

	m.ExtMnt = make(map[string]string, len(criuOpts.ExtMnt))
	for _, mount := range criuOpts.ExtMnt {
		if mount == nil || mount.GetKey() == "" {
			continue
		}
		m.ExtMnt[mount.GetKey()] = mount.GetVal()
	}
	if len(m.ExtMnt) == 0 {
		m.ExtMnt = nil
	}
	m.External = append([]string(nil), criuOpts.External...)
	m.SkipMnt = append([]string(nil), criuOpts.SkipMnt...)
	return m
}

// SourcePodManifest records the source pod identity at checkpoint time.
type SourcePodManifest struct {
	ContainerID  string `yaml:"containerId"`
	PID          int    `yaml:"pid"`
	SourceNode   string `yaml:"sourceNode"`
	PodName      string `yaml:"podName"`
	PodNamespace string `yaml:"podNamespace"`
	PodIP        string `yaml:"podIP,omitempty"`

	// StdioFDs holds readlink targets for FDs 0, 1, 2 (e.g. "pipe:[12345]").
	StdioFDs []string `yaml:"stdioFDs,omitempty"`

	// ImageID is CRI ContainerStatus.image_id, not kubelet's image_ref alias.
	Image       string `yaml:"image,omitempty"`
	ImageID     string `yaml:"imageId,omitempty"`
	CPULimit    string `yaml:"cpuLimit,omitempty"`
	MemoryLimit string `yaml:"memoryLimit,omitempty"`
}

func NewSourcePodManifest(containerID string, pid int, sourceNode, podName, podNamespace, podIP string, stdioFDs []string) SourcePodManifest {
	return SourcePodManifest{
		ContainerID:  containerID,
		PID:          pid,
		SourceNode:   sourceNode,
		PodName:      podName,
		PodNamespace: podNamespace,
		PodIP:        podIP,
		StdioFDs:     append([]string(nil), stdioFDs...),
	}
}

// OverlayManifest holds runtime overlay state captured at checkpoint time.
type OverlayManifest struct {
	Exclusions     OverlaySettings `yaml:"exclusions"`
	UpperDir       string          `yaml:"upperDir,omitempty"`
	ExternalPaths  []string        `yaml:"externalPaths,omitempty"`
	BindMountDests []string        `yaml:"bindMountDests,omitempty"`
	// RootfsDiff records whether the overlay rootfs diff was captured, so a
	// restore can tell "nothing to capture" from a captured diff that was
	// lost. Nil in a manifest written before this was recorded: such a
	// snapshot keeps the old restore behaviour, where a missing diff is a
	// no-op.
	RootfsDiff *RootfsDiffManifest `yaml:"rootfsDiff,omitempty"`
}

// RootfsDiffManifest records the rootfs diff a checkpoint captured.
type RootfsDiffManifest struct {
	// Captured is true when rootfs-diff.tar was published in the snapshot.
	// It is false when there was no overlay upperdir to capture, or when the
	// best-effort capture failed and the checkpoint continued without it.
	Captured bool `yaml:"captured"`
	// SizeBytes is the size of the published rootfs-diff.tar. A restore
	// fails when a captured diff is missing, empty, or a different size.
	SizeBytes int64 `yaml:"sizeBytes,omitempty"`
}

func NewOverlayManifest(exclusions OverlaySettings, upperDir string, ociSpec *specs.Spec) OverlayManifest {
	meta := OverlayManifest{
		Exclusions: exclusions,
		UpperDir:   upperDir,
	}
	if ociSpec == nil {
		return meta
	}

	if ociSpec.Linux != nil {
		meta.ExternalPaths = make([]string, 0, len(ociSpec.Linux.MaskedPaths)+len(ociSpec.Linux.ReadonlyPaths))
		meta.ExternalPaths = append(meta.ExternalPaths, ociSpec.Linux.MaskedPaths...)
		meta.ExternalPaths = append(meta.ExternalPaths, ociSpec.Linux.ReadonlyPaths...)
	}
	for _, m := range ociSpec.Mounts {
		if m.Type == "bind" {
			meta.BindMountDests = append(meta.BindMountDests, m.Destination)
		}
	}
	return meta
}

// CUDAManifest captures CUDA state from checkpoint time for restore.
type CUDAManifest struct {
	// CustomStorage stores GPU data through the embedded PageBroker GPU engine.
	CustomStorage        bool              `yaml:"customStorage,omitempty"`
	PIDs                 []int             `yaml:"pids"`
	SourceGPUUUIDs       []string          `yaml:"sourceGpuUuids"`
	DevicePaths          map[string]string `yaml:"devicePaths,omitempty"`
	NVIDIAVisibleDevices *string           `yaml:"nvidiaVisibleDevices,omitempty"`

	// SourceGPUs describes the same GPUs as SourceGPUUUIDs, in the same order.
	// The UUIDs stay where they are because the device map is built from them
	// and artifacts written before this field exists still restore.
	SourceGPUs          []GPUManifest `yaml:"sourceGpus,omitempty"`
	SourceDriverVersion string        `yaml:"sourceDriverVersion,omitempty"`
}

// GPUManifest is one GPU the checkpointed process could see.
type GPUManifest struct {
	UUID        string `yaml:"uuid"`
	ProductName string `yaml:"productName,omitempty"`
}

func NewCUDAManifest(pids []int, gpus compat.GPUInfo) CUDAManifest {
	m := CUDAManifest{
		PIDs:                append([]int(nil), pids...),
		SourceDriverVersion: gpus.DriverVersion,
	}
	for _, device := range gpus.Devices {
		m.SourceGPUUUIDs = append(m.SourceGPUUUIDs, device.UUID)
		m.SourceGPUs = append(m.SourceGPUs, GPUManifest{
			UUID:        device.UUID,
			ProductName: device.ProductName,
		})
	}
	return m
}

func (m CUDAManifest) IsEmpty() bool {
	return len(m.PIDs) == 0
}

// WriteManifest writes a checkpoint manifest file in the checkpoint directory.
func WriteManifest(checkpointDir string, data *CheckpointManifest) error {
	if data == nil {
		return fmt.Errorf("checkpoint manifest is required")
	}
	if err := validateArtifactManifest(data.Artifact); err != nil {
		return err
	}
	if err := data.validateCuInterpose(); err != nil {
		return err
	}

	content, err := yaml.Marshal(data)
	if err != nil {
		return fmt.Errorf("failed to marshal checkpoint manifest: %w", err)
	}

	manifestPath := filepath.Join(checkpointDir, manifestFilename)
	if err := os.WriteFile(manifestPath, content, 0600); err != nil {
		return fmt.Errorf("failed to write checkpoint manifest: %w", err)
	}

	return nil
}

// safeReadRegularFile reads path only when it is a regular file: it does not
// follow a symbolic link and does not block on a named pipe.
func safeReadRegularFile(path string) ([]byte, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", path)
	}
	return io.ReadAll(file)
}

// ReadManifest reads checkpoint manifest from a checkpoint directory.
func ReadManifest(checkpointDir string) (*CheckpointManifest, error) {
	manifestPath := filepath.Join(checkpointDir, manifestFilename)

	content, err := safeReadRegularFile(manifestPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read checkpoint manifest: %w", err)
	}

	var data CheckpointManifest
	if err := yaml.Unmarshal(content, &data); err != nil {
		return nil, fmt.Errorf("failed to unmarshal checkpoint manifest: %w", err)
	}
	if err := validateArtifactManifest(data.Artifact); err != nil {
		return nil, err
	}

	if err := data.validateCuInterpose(); err != nil {
		return nil, err
	}

	return &data, nil
}

// validateCuInterpose also requires every coordinator PID to be a native CUDA
// participant, because native CUDA restore must recreate its driver state first.
func (m *CheckpointManifest) validateCuInterpose() error {
	if m.CuInterpose == nil {
		return nil
	}
	if err := m.CuInterpose.Validate(); err != nil {
		return err
	}
	for _, pid := range m.CuInterpose.PIDs {
		if !slices.Contains(m.CUDA.PIDs, pid) {
			return fmt.Errorf("cuinterpose PID %d is not a CUDA participant", pid)
		}
	}
	return nil
}

func validateArtifactManifest(artifact ArtifactManifest) error {
	if strings.TrimSpace(artifact.ContentUID) == "" {
		return fmt.Errorf("checkpoint manifest is missing artifact.contentUID")
	}
	if strings.TrimSpace(artifact.ContainerName) == "" {
		return fmt.Errorf("checkpoint manifest is missing artifact.containerName")
	}
	return nil
}

// CompatEnvironment maps the manifest onto what the compatibility gates
// compare. Both gates read it from here, so the two cannot disagree about what
// the checkpoint recorded.
func (m *CheckpointManifest) CompatEnvironment() compat.Environment {
	gpus := m.gpuInfo()
	return compat.Environment{
		KernelVersion:      m.Host.KernelVersion,
		CPUArch:            m.Host.CPUArch,
		CPUFeatures:        m.Host.CPUFeatures,
		Image:              m.K8s.Image,
		ImageID:            m.K8s.ImageID,
		CPULimit:           m.K8s.CPULimit,
		MemoryLimit:        m.K8s.MemoryLimit,
		DriverVersion:      gpus.DriverVersion,
		GPUDevices:         gpus.Devices,
		ExternalizedMounts: m.externalizedMounts(),
	}
}

// WithPodEnvironment records what the captured container ran as. It is the inverse of
// the pod half of CompatEnvironment, and sits next to it so the two field lists cannot
// drift apart.
func (m SourcePodManifest) WithPodEnvironment(env compat.Environment) SourcePodManifest {
	m.Image = env.Image
	m.ImageID = env.ImageID
	m.CPULimit = env.CPULimit
	m.MemoryLimit = env.MemoryLimit
	return m
}

// gpuInfo prefers the described GPUs and falls back to the UUID list, so an
// artifact captured before the models were recorded still reports its GPU count.
func (m *CheckpointManifest) gpuInfo() compat.GPUInfo {
	env := compat.GPUInfo{DriverVersion: m.CUDA.SourceDriverVersion}
	if len(m.CUDA.SourceGPUs) > 0 {
		for _, gpu := range m.CUDA.SourceGPUs {
			env.Devices = append(env.Devices, compat.GPUDevice{
				UUID:        gpu.UUID,
				ProductName: gpu.ProductName,
			})
		}
		return env
	}
	for _, uuid := range m.CUDA.SourceGPUUUIDs {
		env.Devices = append(env.Devices, compat.GPUDevice{UUID: uuid})
	}
	return env
}

// externalizedMounts returns the destinations CRIU externalized at capture, in a
// stable order so a refusal always names them the same way.
func (m *CheckpointManifest) externalizedMounts() []string {
	if len(m.CRIUDump.ExtMnt) == 0 {
		return nil
	}
	destinations := make([]string, 0, len(m.CRIUDump.ExtMnt))
	for destination := range m.CRIUDump.ExtMnt {
		destinations = append(destinations, destination)
	}
	sort.Strings(destinations)
	return destinations
}
