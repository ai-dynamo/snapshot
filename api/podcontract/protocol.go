// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package podcontract

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

// Snapshot workload Pod annotations and control protocol.
const (
	// RestoreFromAnnotation names the PodSnapshot to restore in the Pod's
	// namespace.
	RestoreFromAnnotation = "nvidia.com/restore-from"

	// RestoreContainerMapAnnotation optionally maps the single captured source
	// container to one or more restore destinations. Its value is a
	// comma-separated list of source=destination pairs. When absent, restore
	// uses the captured container name as the destination. A group restore
	// Pod uses one pair when the destination has a different name.
	RestoreContainerMapAnnotation = "nvidia.com/restore-container-map"

	// RestoreFromGroupAnnotation names the PodGroupSnapshot in the Pod's
	// namespace. BuildGroupTarget sets it when shaping a new Pod. A Pod without
	// it is never a group target. The operator indexes Pods by this annotation.
	RestoreFromGroupAnnotation = "nvidia.com/restore-from-group"

	// RestoreGroupLabelsAnnotation lists the comma-separated label keys that
	// identify the Pods that restore together. The group key is their key=value
	// pairs sorted by key. The list must not include nvidia.com/podgroupsnapshot,
	// which Snapshot reserves for the attempt's snapshot name.
	RestoreGroupLabelsAnnotation = "nvidia.com/restore-group-labels"

	// RestoreMemberLabelAnnotation names the label whose value must equal a
	// member ID declared by the group content.
	// Each Pod's member ID is read from its own label.
	RestoreMemberLabelAnnotation = "nvidia.com/restore-member-label"

	// RestoreGroupUIDAnnotation holds the UID of the PodGroupRestore that
	// claimed the Pod. Only the operator writes it, in a patch conditional
	// on the Pod's resourceVersion. A Pod is claimed once and never rebound.
	// The claim names the only attempt that may act or report on the Pod.
	RestoreGroupUIDAnnotation = "nvidia.com/restore-group-uid"

	// RestoreContainerIDsAnnotation records, when a Pod's restore ends, the
	// container each destination was restored in. Its value is a
	// comma-separated list of destination=container-ID pairs, and is empty
	// when the restore ended before it reached any destination. Only the
	// Snapshot agent writes it.
	RestoreContainerIDsAnnotation = "nvidia.com/restore-container-ids"

	// SkipCompatCheckAnnotation disables compatibility checks for one restore.
	SkipCompatCheckAnnotation = "nvidia.com/snapshot-skip-compat-check"

	// CuInterposeAnnotation enables multi-GPU support, which runs checkpoint
	// targets under the CUDA interposer.
	CuInterposeAnnotation = "nvidia.com/snapshot-multi-gpu"

	// DefaultSeccompLocalhostProfile is the kubelet-local profile installed by
	// the Snapshot Helm chart to block io_uring for CRIU.
	DefaultSeccompLocalhostProfile = "profiles/block-iouring.json"

	// SnapshotControlVolumeName is the per-Pod emptyDir used to carry capture and
	// restore lifecycle files between Snapshot and the workload.
	SnapshotControlVolumeName = "snapshot-control"

	// SnapshotControlMountPath is where the control volume is mounted inside a
	// Snapshot-managed workload container.
	SnapshotControlMountPath = "/snapshot-control"

	// SnapshotControlDirEnv is the canonical environment variable exposing the
	// control mount path to the workload.
	SnapshotControlDirEnv = "SNAPSHOT_CONTROL_DIR"

	// LegacySnapshotControlDirEnv is the deprecated environment variable
	// exposing the control mount path to the workload.
	//
	// Deprecated: use SnapshotControlDirEnv instead.
	LegacySnapshotControlDirEnv = "DYN_SNAPSHOT_CONTROL_DIR"

	// ReadyForSnapshotFile is written by the workload in StatusDirPath when
	// the model is loaded and the workload is ready for capture. The source
	// Pod's kubelet readiness probe observes it there.
	ReadyForSnapshotFile = "ready-for-snapshot"

	// ReadyForSnapshotPath is ReadyForSnapshotFile as the source container sees
	// it.
	ReadyForSnapshotPath = StatusDirPath + "/" + ReadyForSnapshotFile

	// CUDAJobFileName is the stable name under which the
	// cuda-checkpoint-helper launch-job wrapper persists the CUDA checkpoint job
	// file inside the control volume.
	CUDAJobFileName = "cuda-checkpoint-job"

	// CUDAJobFilePath is the full stable path to the persisted CUDA checkpoint
	// job file.
	CUDAJobFilePath = SnapshotControlMountPath + "/" + CUDAJobFileName

	// CoordinationDir is the directory of the control volume reserved for the
	// rendezvous endpoints of a group member's communication libraries.
	CoordinationDir = "coordination"

	// RestoreStandbyModeEnv asked standby-aware workload entrypoints to remain
	// inert until Snapshot replaced them with restored processes. Snapshot
	// published the name but never injected it.
	//
	// Deprecated: Snapshot now replaces a restore container's command with
	// RestoreProxyPath, so the entrypoint never runs and nothing needs to stay
	// inert. Restore Pods can keep the source's command.
	RestoreStandbyModeEnv = "SNAPSHOT_RESTORE_STANDBY"

	// LegacyRestoreStandbyModeEnv is the previous name of RestoreStandbyModeEnv,
	// kept for existing workload integrations that still read it. Snapshot
	// publishes the name but does not inject it.
	//
	// Deprecated: see RestoreStandbyModeEnv. This alias is removed in the next
	// release.
	LegacyRestoreStandbyModeEnv = "DYN_SNAPSHOT_RESTORE_STANDBY"

	// StatusDirPath is the directory, in a container's own root filesystem,
	// that holds the files that tell the status of checkpoint and restore:
	// ReadyForSnapshotFile in a source container, and RestoreCompleteFile,
	// RestoreFailedFile and ColdStartFile in a destination container. It is
	// for Snapshot's files only; the checkpoint leaves it out. A container that
	// starts again gets a new root filesystem, and with it no status file.
	StatusDirPath = "/tmp/snapshot-status"

	// RestoreCompleteFile is written by the Snapshot agent in
	// StatusDirPath when restore has completed and the workload may
	// resume. Its contents are key=value lines built by FormatRestoreComplete;
	// workloads that only gate on the file's existence may ignore them.
	RestoreCompleteFile = "restore-complete"

	// RestoreFailedFile is written by the Snapshot agent in StatusDirPath
	// before it kills a destination container whose restore failed. The failing
	// container never acts on it.
	RestoreFailedFile = "restore-failed"

	// ColdStartFile is an empty file the Snapshot agent writes in
	// StatusDirPath to tell a destination container's restore proxy to
	// give up on the restore and run the container's own command in its place
	// (an in-place cold start).
	ColdStartFile = "cold-start"

	// RefreshEnvironmentFile is written by the Snapshot agent before it
	// restores into a destination container, so it exists before
	// RestoreCompleteFile does. It holds the environment the container runtime
	// gives the destination container's own process, with Kubernetes
	// references such as the Downward API and Secrets already resolved. The
	// restored process keeps the source Pod's environment, and reads this file
	// for values that must follow the restore Pod, such as its name.
	//
	// The format is that of /proc/<pid>/environ: NAME=value entries, each
	// followed by a NUL byte. The file belongs to the user and group the
	// container's process starts as, and only that user can read it, because
	// the environment can hold Secret values. A restored process that runs as
	// another user cannot read it.
	RefreshEnvironmentFile = "refresh-environment"

	// RestoreCompletePIDKey names the restored process's PID, relative to the
	// destination container's PID namespace, in RestoreCompleteFile.
	RestoreCompletePIDKey = "pid"

	// RestoreCompleteAttemptKey names, in RestoreCompleteFile, the UID of the
	// PodGroupRestore that released a group target. A standalone restore omits it.
	RestoreCompleteAttemptKey = "attempt"

	// RestoreCompleteContainerIDKey names the container instance released by a
	// group restore.
	RestoreCompleteContainerIDKey = "containerID"

	// RestoreProxyBinaryName is the PID 1 process Snapshot runs in restore
	// destination containers. It waits for RestoreCompleteFile, then follows
	// the restored process and exits with its status.
	RestoreProxyBinaryName = "snapshot-restore-proxy"

	// RestoreProxyPath is the proxy as the container sees it, in the control
	// volume. It is the whole command of a restore destination container.
	RestoreProxyPath = SnapshotControlMountPath + "/" + RestoreProxyBinaryName
)

// IsReservedControlFile reports whether name is a file that Snapshot or its
// helpers write in the snapshot-control volume or in StatusDirPath.
// A workload's post-restore file action must not name one: writing it would
// act as Snapshot's own signal.
func IsReservedControlFile(name string) bool {
	switch name {
	case RestoreCompleteFile, RestoreFailedFile, ColdStartFile, RefreshEnvironmentFile,
		RestoreProxyBinaryName, CUDAJobFileName:
		return true
	}
	return false
}

// Exit codes reserved by the restore proxy. Every other code is the restored
// workload's own, or SignalExitCodeBase plus the signal that killed it. After
// a cold start (see ColdStartFile) the proxy has become the container's own
// command, so its code is that command's own.
const (
	// RestoreNotRepeatableExitCode means the proxy found RestoreCompleteFile or
	// RestoreFailedFile at start, which only a volume mounted at /tmp keeps from
	// an earlier container, or RestoreFailedFile appeared while it waited.
	RestoreNotRepeatableExitCode = 112

	// RestoreProxyErrorExitCode means the proxy could not follow the restored
	// process, for example because RestoreCompleteFile was malformed or the
	// restored PID was not its child.
	RestoreProxyErrorExitCode = 113

	// ColdStartCommandNotFoundExitCode means a cold start was requested and the
	// container's command was not found, as a shell reports a missing program.
	ColdStartCommandNotFoundExitCode = 127

	// ColdStartExecFailedExitCode means a cold start was requested and the
	// container's command could not run.
	ColdStartExecFailedExitCode = 126

	// SignalExitCodeBase plus a signal's number is the exit code of a process
	// that signal ended, as a shell reports it.
	SignalExitCodeBase = 128
)

// RestoreComplete is the content of RestoreCompleteFile.
type RestoreComplete struct {
	// PID is the restored process, relative to the destination container's
	// PID namespace.
	PID int

	// Attempt is the UID of the PodGroupRestore that released a group target, and
	// empty for a standalone restore.
	Attempt types.UID

	// ContainerID is the runtime ID of the destination without its CRI scheme.
	// Standalone restores and older agents omit it.
	ContainerID string
}

// FormatRestoreComplete renders the content of RestoreCompleteFile. The
// attempt key is written only for a group target, so a standalone restore's
// file is unchanged.
func FormatRestoreComplete(rc RestoreComplete) []byte {
	content := RestoreCompletePIDKey + "=" + strconv.Itoa(rc.PID) + "\n"
	if rc.Attempt != "" {
		content += RestoreCompleteAttemptKey + "=" + string(rc.Attempt) + "\n"
		if rc.ContainerID != "" {
			content += RestoreCompleteContainerIDKey + "=" + rc.ContainerID + "\n"
		}
	}
	return []byte(content)
}

// ParseRestoreComplete reads the content of RestoreCompleteFile. Unknown keys
// are ignored so the agent can add fields without breaking older readers.
func ParseRestoreComplete(data []byte) (RestoreComplete, error) {
	var rc RestoreComplete
	for line := range strings.Lines(string(data)) {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			return RestoreComplete{}, fmt.Errorf("invalid %s line %q: expected key=value", RestoreCompleteFile, line)
		}
		switch key {
		case RestoreCompletePIDKey:
			if rc.PID != 0 {
				return RestoreComplete{}, fmt.Errorf("duplicate %s key %q", RestoreCompleteFile, key)
			}
			pid, err := strconv.Atoi(value)
			if err != nil || pid <= 0 {
				return RestoreComplete{}, fmt.Errorf("invalid %s %s %q", RestoreCompleteFile, key, value)
			}
			rc.PID = pid
		case RestoreCompleteAttemptKey:
			if rc.Attempt != "" {
				return RestoreComplete{}, fmt.Errorf("duplicate %s key %q", RestoreCompleteFile, key)
			}
			if value == "" {
				return RestoreComplete{}, fmt.Errorf("invalid %s %s %q", RestoreCompleteFile, key, value)
			}
			rc.Attempt = types.UID(value)
		case RestoreCompleteContainerIDKey:
			if rc.ContainerID != "" {
				return RestoreComplete{}, fmt.Errorf("duplicate %s key %q", RestoreCompleteFile, key)
			}
			if value == "" {
				return RestoreComplete{}, fmt.Errorf("invalid %s %s %q", RestoreCompleteFile, key, value)
			}
			rc.ContainerID = value
		}
	}
	if rc.PID == 0 {
		return RestoreComplete{}, fmt.Errorf("%s has no %s", RestoreCompleteFile, RestoreCompletePIDKey)
	}
	return rc, nil
}

// ContainerMapping maps the one captured source container to a restore
// destination in the target Pod.
type ContainerMapping struct {
	Source      string
	Destination string
}

// String returns the mapping as source=destination, one pair of
// RestoreContainerMapAnnotation's format.
func (m ContainerMapping) String() string {
	return m.Source + "=" + m.Destination
}

// GetRestoreFromSnapshotName returns the same-namespace PodSnapshot named by
// the restore-from annotation.
func GetRestoreFromSnapshotName(annotations map[string]string) (string, error) {
	return validateRestoreFromSnapshotName(annotations[RestoreFromAnnotation])
}

func validateRestoreFromSnapshotName(value string) (string, error) {
	snapshotName := strings.TrimSpace(value)
	if snapshotName == "" {
		return "", fmt.Errorf("%s must name a PodSnapshot", RestoreFromAnnotation)
	}
	if errs := validation.IsDNS1123Subdomain(snapshotName); len(errs) != 0 {
		return "", fmt.Errorf(
			"%s value %q is not a valid PodSnapshot name: %s",
			RestoreFromAnnotation,
			snapshotName,
			strings.Join(errs, "; "),
		)
	}
	return snapshotName, nil
}

// ContainerMappingsFromAnnotations parses the optional flat restore mapping.
// Absence keeps the existing same-name restore behavior.
func ContainerMappingsFromAnnotations(
	annotations map[string]string,
	capturedSource string,
) ([]ContainerMapping, error) {
	raw, ok := annotations[RestoreContainerMapAnnotation]
	if !ok {
		capturedSource = strings.TrimSpace(capturedSource)
		return []ContainerMapping{{Source: capturedSource, Destination: capturedSource}}, nil
	}
	parts := strings.Split(strings.TrimSpace(raw), ",")
	mappings := make([]ContainerMapping, 0, len(parts))
	for _, part := range parts {
		pair := strings.Split(part, "=")
		if len(pair) != 2 {
			return nil, fmt.Errorf(
				"invalid %s entry %q: expected source=destination",
				RestoreContainerMapAnnotation,
				strings.TrimSpace(part),
			)
		}
		mappings = append(mappings, ContainerMapping{
			Source:      strings.TrimSpace(pair[0]),
			Destination: strings.TrimSpace(pair[1]),
		})
	}
	return mappings, nil
}

// ValidateContainerMappings enforces the one-source-to-many-destinations
// contract after parsing.
func ValidateContainerMappings(mappings []ContainerMapping, capturedSource string) error {
	capturedSource = strings.TrimSpace(capturedSource)
	if errs := validation.IsDNS1123Label(capturedSource); len(errs) != 0 {
		return fmt.Errorf("captured source container %q is invalid: %s", capturedSource, strings.Join(errs, "; "))
	}
	if len(mappings) == 0 {
		return fmt.Errorf("restore container mapping must contain at least one destination")
	}
	destinations := make(map[string]struct{}, len(mappings))
	for _, mapping := range mappings {
		if err := validateContainerMappingNames(mapping); err != nil {
			return err
		}
		if mapping.Source != capturedSource {
			return fmt.Errorf("restore source container %q does not match captured container %q",
				mapping.Source, capturedSource)
		}
		if _, duplicate := destinations[mapping.Destination]; duplicate {
			return fmt.Errorf("duplicate restore destination container %q", mapping.Destination)
		}
		destinations[mapping.Destination] = struct{}{}
	}
	return nil
}

// validateContainerMappingNames checks that both containers of a mapping have
// valid container names. It needs no snapshot, so a group target's claim can
// be checked without knowing which container the member checkpointed.
func validateContainerMappingNames(mapping ContainerMapping) error {
	if err := validateRestoreContainerName("source", mapping.Source); err != nil {
		return err
	}
	return validateRestoreContainerName("destination", mapping.Destination)
}

func validateRestoreContainerName(role, name string) error {
	if errs := validation.IsDNS1123Label(name); len(errs) != 0 {
		return fmt.Errorf("invalid restore %s container %q: %s", role, name, strings.Join(errs, "; "))
	}
	return nil
}

// FormatRestoreContainerIDs renders ids, destination to container ID, as the
// value of RestoreContainerIDsAnnotation.
func FormatRestoreContainerIDs(ids map[string]string) string {
	pairs := make([]string, 0, len(ids))
	for destination, containerID := range ids {
		pairs = append(pairs, destination+"="+containerID)
	}
	sort.Strings(pairs)
	return strings.Join(pairs, ",")
}

// RestoreContainerIDsFromAnnotations reads RestoreContainerIDsAnnotation and
// reports whether the Pod has it. Anyone who can update the Pod can rewrite
// it, so an entry that does not parse is skipped rather than failing the Pod.
func RestoreContainerIDsFromAnnotations(annotations map[string]string) (map[string]string, bool) {
	raw, ok := annotations[RestoreContainerIDsAnnotation]
	if !ok {
		return nil, false
	}
	ids := map[string]string{}
	for _, pair := range strings.Split(raw, ",") {
		destination, containerID, found := strings.Cut(strings.TrimSpace(pair), "=")
		if !found || destination == "" || containerID == "" {
			continue
		}
		ids[destination] = containerID
	}
	return ids, true
}

// SkipCompatCheckFromAnnotations reports whether compatibility checks are disabled.
func SkipCompatCheckFromAnnotations(annotations map[string]string) bool {
	skip, err := strconv.ParseBool(strings.TrimSpace(annotations[SkipCompatCheckAnnotation]))
	return err == nil && skip
}
