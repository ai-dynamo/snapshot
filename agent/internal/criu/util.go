// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"fmt"
	"os"
	"strings"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

// parseManageCgroupsMode normalizes and validates the CRIU cgroup mode setting.
func parseManageCgroupsMode(raw string) (criurpc.CriuCgMode, string, error) {
	mode := strings.ToLower(strings.TrimSpace(raw))
	switch mode {
	case "":
		// Default to SOFT when unset (matches Helm default of "soft")
		return criurpc.CriuCgMode_SOFT, "soft", nil
	case "ignore":
		return criurpc.CriuCgMode_IGNORE, "ignore", nil
	case "none":
		return criurpc.CriuCgMode_CG_NONE, mode, nil
	case "soft":
		return criurpc.CriuCgMode_SOFT, mode, nil
	case "full":
		return criurpc.CriuCgMode_FULL, mode, nil
	case "strict":
		return criurpc.CriuCgMode_STRICT, mode, nil
	default:
		return criurpc.CriuCgMode_IGNORE, "", fmt.Errorf("invalid manageCgroupsMode %q", raw)
	}
}

// parseImageIoMode normalizes and validates the CRIU image I/O mode setting.
// Empty defaults to DIRECT (O_DIRECT), matching the Helm default.
func parseImageIoMode(raw string) (criurpc.CriuImageIoMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "direct":
		return criurpc.CriuImageIoMode_IMAGE_IO_DIRECT, nil
	case "writeback":
		return criurpc.CriuImageIoMode_IMAGE_IO_WRITEBACK, nil
	default:
		return criurpc.CriuImageIoMode_IMAGE_IO_WRITEBACK, fmt.Errorf("invalid imageIoMode %q", raw)
	}
}

func shouldSetCgroupRoot(cgMode criurpc.CriuCgMode) bool {
	switch cgMode {
	case criurpc.CriuCgMode_CG_NONE, criurpc.CriuCgMode_SOFT, criurpc.CriuCgMode_FULL, criurpc.CriuCgMode_STRICT:
		return true
	default:
		return false
	}
}

// ValidateRestoreManageCgroupsMode validates that the manifest's CRIU cgroup
// mode is safe for destination remapping across both cgroup v1 and cgroup v2.
func ValidateRestoreManageCgroupsMode(raw string, cgroupRoots []types.CgroupRoot) error {
	if len(cgroupRoots) == 0 {
		return nil
	}
	cgMode, _, err := parseManageCgroupsMode(raw)
	if err != nil {
		return fmt.Errorf("invalid cgroup mode: %w", err)
	}
	return validateRestoreManageCgroupsMode(cgMode, cgroupRoots)
}

// validateRestoreManageCgroupsMode enforces property-preserving cgroup modes
// ("soft" or "none") whenever destination cgroup remapping is requested,
// guaranteeing consistent destination resource and device policy preservation
// across both cgroup v1 and cgroup v2.
func validateRestoreManageCgroupsMode(cgMode criurpc.CriuCgMode, cgroupRoots []types.CgroupRoot) error {
	if len(cgroupRoots) == 0 {
		return nil
	}
	switch cgMode {
	case criurpc.CriuCgMode_SOFT, criurpc.CriuCgMode_CG_NONE:
		return nil
	case criurpc.CriuCgMode_FULL:
		return fmt.Errorf("manageCgroupsMode %q is unsafe for restore: CRIU would overwrite destination container cgroup properties; use \"soft\" or \"none\"", "full")
	case criurpc.CriuCgMode_STRICT:
		return fmt.Errorf("manageCgroupsMode %q is unsupported for restore into pre-created destination cgroups; use \"soft\" or \"none\"", "strict")
	case criurpc.CriuCgMode_IGNORE:
		return fmt.Errorf("manageCgroupsMode %q cannot remap restored processes into destination cgroups; use \"soft\" or \"none\"", "ignore")
	default:
		return fmt.Errorf("unsupported manageCgroupsMode %v for restore with cgroup remapping", cgMode)
	}
}

// applyCommonSettings sets CRIU options shared between dump and restore.
func applyCommonSettings(opts *criurpc.CriuOpts, settings *types.CRIUSettings) error {
	if settings.TcpClose && settings.TcpEstablished {
		return fmt.Errorf("tcpClose and tcpEstablished cannot both be true")
	}

	opts.LogLevel = proto.Int32(settings.LogLevel)
	opts.ShellJob = proto.Bool(settings.ShellJob)
	opts.TcpClose = proto.Bool(settings.TcpClose)
	opts.TcpEstablished = proto.Bool(settings.TcpEstablished)
	opts.FileLocks = proto.Bool(settings.FileLocks)
	opts.ExtUnixSk = proto.Bool(settings.ExtUnixSk)
	opts.LinkRemap = proto.Bool(settings.LinkRemap)

	opts.ManageCgroups = proto.Bool(true)
	cgMode, _, err := parseManageCgroupsMode(settings.ManageCgroupsMode)
	if err != nil {
		return fmt.Errorf("invalid cgroup mode: %w", err)
	}
	opts.ManageCgroupsMode = &cgMode

	ioMode, err := parseImageIoMode(settings.ImageIoMode)
	if err != nil {
		return fmt.Errorf("invalid image I/O mode: %w", err)
	}
	opts.ImageIoMode = ioMode.Enum()
	return nil
}

// openPathForCRIU opens a path (directory or file) and clears the CLOEXEC flag
// so the FD can be inherited by CRIU child processes.
// Returns the opened file and its FD. Caller must close the file when done.
// The caller must also retain the *os.File reference for the entire lifetime the
// raw FD is in use — if the *os.File is garbage collected, Go's finalizer will
// close the underlying FD.
func openPathForCRIU(path string) (*os.File, int32, error) {
	dir, err := os.Open(path)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to open %s: %w", path, err)
	}

	// Clear CLOEXEC so the FD is inherited by CRIU child process.
	// Go's os.Open() sets O_CLOEXEC by default, but go-criu's swrk mode
	// requires the FD to be inherited.
	if _, err := unix.FcntlInt(dir.Fd(), unix.F_SETFD, 0); err != nil {
		dir.Close()
		return nil, 0, fmt.Errorf("failed to clear CLOEXEC on %s: %w", path, err)
	}

	return dir, int32(dir.Fd()), nil
}

// toExtMountMaps converts the mount policy's externalized map to CRIU protobuf entries.
func toExtMountMaps(extMap map[string]string) []*criurpc.ExtMountMap {
	entries := make([]*criurpc.ExtMountMap, 0, len(extMap))
	for key, val := range extMap {
		entries = append(entries, &criurpc.ExtMountMap{
			Key: proto.String(key),
			Val: proto.String(val),
		})
	}
	return entries
}
