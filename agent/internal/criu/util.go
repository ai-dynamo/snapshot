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

// RestoresIntoCgroupRoot reports whether a restore from a capture with the
// manageCgroupsMode mode moves the restored processes into the cgroup root
// that it is given. Otherwise CRIU leaves them in its own cgroup.
func RestoresIntoCgroupRoot(mode string) (bool, error) {
	settings := types.CRIUSettings{ManageCgroupsMode: mode}
	cgMode, err := settings.CgroupMode()
	return err == nil && cgMode != criurpc.CriuCgMode_IGNORE, err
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
	cgMode, err := settings.CgroupMode()
	if err != nil {
		return err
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
