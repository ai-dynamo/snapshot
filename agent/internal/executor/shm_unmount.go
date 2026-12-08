// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
)

const (
	shmMountPath         = "/dev/shm"
	maxShmHolderReports  = 5
	maxShmExecutableSize = 64
)

// shmUnmountOps holds the unmount call and proc root used to diagnose a busy
// /dev/shm, so tests can substitute them.
type shmUnmountOps struct {
	unmount  func(path string, flags int) error
	procRoot string
}

var realShmUnmountOps = shmUnmountOps{
	unmount:  unix.Unmount,
	procRoot: "/proc",
}

// unmountShmForCRIU frees /dev/shm so CRIU can mount a fresh tmpfs there and
// fill it with the checkpointed content. A busy mount is fatal: on nodes
// without the restore proxy it can mean the destination cold-started its
// workload, which would otherwise keep running beside the restored one.
func unmountShmForCRIU(ops shmUnmountOps) error {
	err := ops.unmount(shmMountPath, 0)
	if err == nil {
		return nil
	}
	if !errors.Is(err, unix.EBUSY) {
		return fmt.Errorf("failed to unmount %s before restore: %w", shmMountPath, err)
	}
	return fmt.Errorf("failed to unmount %s before restore: %w; on nodes without the restore proxy, the destination command must be inert as required by the restore Pod contract (Nodes Without the Restore Proxy), or a cold-started workload can run beside the restored one; possible %s holders (best effort): %s",
		shmMountPath, err, shmMountPath, describeShmHolders(ops.procRoot, shmMountPath))
}

type shmHolder struct {
	pid        int
	executable string
	references []string
}

// describeShmHolders reports possible userspace holders of shmPath. Proc paths
// are heuristic across mount namespaces and process races, so the report never
// proves that a process holds the mount or that no holder exists.
func describeShmHolders(procRoot, shmPath string) string {
	processes, err := snapshotruntime.ReadProcessTable(procRoot)
	if err != nil {
		return "diagnostics unavailable (cannot read the process table)"
	}

	ownNS := ownMountNamespace(procRoot)
	shmDev := shmMountDevice(procRoot)
	var holders []shmHolder
	for _, process := range processes {
		// Prefer same-namespace processes: a Pod with shareProcessNamespace
		// lists every process in the PID namespace, including sidecars whose
		// /dev/shm is a different tmpfs. A process that entered another mount
		// namespace, though, keeps the files it opened here — the open file
		// pins the mount it was opened on across setns — so a cross-namespace
		// process is skipped only when its open references carry a different
		// mount's device. When that device, or the candidate's references,
		// cannot be read, the process is kept: the report is best effort, and
		// skipping it could hide a real holder.
		crossNamespace := false
		if ownNS != "" {
			if procNS, err := os.Readlink(filepath.Join(procRoot, strconv.Itoa(process.ObservedPID), "ns", "mnt")); err == nil {
				crossNamespace = procNS != ownNS
			}
		}
		if crossNamespace && !referencesOurShmMount(procRoot, process.ObservedPID, shmDev) {
			continue
		}
		references := shmProcessReferences(procRoot, process.ObservedPID, shmPath)
		if len(references) == 0 {
			continue
		}
		holders = append(holders, shmHolder{
			pid:        process.ObservedPID,
			executable: shmExecutableName(procRoot, process.ObservedPID),
			references: references,
		})
	}
	if len(holders) == 0 {
		return "none identified"
	}

	shown := min(len(holders), maxShmHolderReports)
	parts := make([]string, 0, shown+1)
	for _, holder := range holders[:shown] {
		parts = append(parts, fmt.Sprintf("pid %d %q (%s)",
			holder.pid, holder.executable, strings.Join(holder.references, ", ")))
	}
	if remaining := len(holders) - shown; remaining > 0 {
		parts = append(parts, fmt.Sprintf("%d more", remaining))
	}
	return strings.Join(parts, "; ")
}

// ownMountNamespace returns the mount namespace nsrestore runs in, read from
// procRoot's self link. Empty when it cannot be read, which disables the
// same-namespace filter.
func ownMountNamespace(procRoot string) string {
	target, err := os.Readlink(filepath.Join(procRoot, "self", "ns", "mnt"))
	if err != nil {
		return ""
	}
	return target
}

// shmMountDevice returns the device of the tmpfs mounted at shmPath in
// nsrestore's own view, from procRoot's self mountinfo. Empty when there is no
// such mount or it cannot be read.
func shmMountDevice(procRoot string) string {
	data, err := os.ReadFile(filepath.Join(procRoot, "self", "mountinfo"))
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		// mountinfo: ID parent device root mountpoint options... - fstype ...
		if len(fields) < 7 {
			continue
		}
		separator := slices.Index(fields, "-")
		if separator < 4 || separator+1 >= len(fields) {
			continue
		}
		if fields[4] == shmMountPath && fields[separator+1] == "tmpfs" {
			return fields[2]
		}
	}
	return ""
}

// referencesOurShmMount reports whether a cross-namespace process keeps a
// reference on the mount device of our shm tmpfs. An open file pins the mount
// it was opened on across setns, and st_dev of the proc symlink target, and
// the dev field of a maps line, identify that mount. An unknown device keeps
// the candidate: the report is best effort.
func referencesOurShmMount(procRoot string, pid int, shmDev string) bool {
	shmMajor, shmMinor, known := parseDevicePair(shmDev, 10)
	if !known {
		return true
	}
	matchesDevice := func(device string, base int) bool {
		major, minor, ok := parseDevicePair(device, base)
		return ok && major == shmMajor && minor == shmMinor
	}
	processDir := filepath.Join(procRoot, strconv.Itoa(pid))
	if matchesDevice(shmDeviceOf(filepath.Join(processDir, "cwd")), 10) {
		return true
	}
	if matchesDevice(shmDeviceOf(filepath.Join(processDir, "root")), 10) {
		return true
	}
	fdDir := filepath.Join(processDir, "fd")
	if entries, err := os.ReadDir(fdDir); err == nil {
		for _, entry := range entries {
			if matchesDevice(shmDeviceOf(filepath.Join(fdDir, entry.Name())), 10) {
				return true
			}
		}
	}
	maps, err := os.Open(filepath.Join(processDir, "maps"))
	if err != nil {
		return false
	}
	defer maps.Close()
	scanner := bufio.NewScanner(maps)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 4 {
			continue
		}
		// maps prints the device zero-padded hexadecimal, mountinfo decimal:
		// the same tmpfs reads 00:2a here and 0:42 there.
		if matchesDevice(fields[3], 16) {
			return true
		}
	}
	return false
}

// parseDevicePair reads a "major:minor" device pair in the given base:
// mountinfo and st_dev print decimal, maps prints zero-padded hexadecimal.
func parseDevicePair(device string, base int) (major, minor uint64, ok bool) {
	majorField, minorField, found := strings.Cut(device, ":")
	if !found {
		return 0, 0, false
	}
	var err error
	major, err = strconv.ParseUint(majorField, base, 32)
	if err != nil {
		return 0, 0, false
	}
	minor, err = strconv.ParseUint(minorField, base, 32)
	if err != nil {
		return 0, 0, false
	}
	return major, minor, true
}

// shmDeviceOf stats a proc path (an fd symlink, cwd, root) and returns the
// device of the mount holding the file. Empty when it cannot be read. A var so
// tests can stub the device of symlink targets that only exist on a real proc.
var shmDeviceOf = func(path string) string {
	info, err := os.Stat(path)
	if err != nil {
		return ""
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return ""
	}
	return fmt.Sprintf("%d:%d", unix.Major(stat.Dev), unix.Minor(stat.Dev))
}

// shmProcessReferences returns the kinds of references one process has to
// shmPath. Missing or unreadable proc entries are ignored: the process may
// exit while it is inspected, and diagnostics must not mask the unmount error.
func shmProcessReferences(procRoot string, pid int, shmPath string) []string {
	processDir := filepath.Join(procRoot, strconv.Itoa(pid))
	var references []string
	if shmHeldByFD(processDir, shmPath) {
		references = append(references, "fd")
	}
	for _, name := range []string{"cwd", "root"} {
		target, err := os.Readlink(filepath.Join(processDir, name))
		if err == nil && pathOnMount(target, shmPath) {
			references = append(references, name)
		}
	}
	if shmHeldByMapping(processDir, shmPath) {
		references = append(references, "mmap")
	}
	return references
}

func shmHeldByFD(processDir, shmPath string) bool {
	fdDir := filepath.Join(processDir, "fd")
	entries, err := os.ReadDir(fdDir)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		target, err := os.Readlink(filepath.Join(fdDir, entry.Name()))
		if err == nil && pathOnMount(target, shmPath) {
			return true
		}
	}
	return false
}

func shmHeldByMapping(processDir, shmPath string) bool {
	maps, err := os.Open(filepath.Join(processDir, "maps"))
	if err != nil {
		return false
	}
	defer maps.Close()

	scanner := bufio.NewScanner(maps)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 6 {
			continue
		}
		// Joining the remaining fields preserves mapped paths with spaces.
		if pathOnMount(strings.Join(fields[5:], " "), shmPath) {
			return true
		}
	}
	return false
}

func pathOnMount(path, mountPath string) bool {
	path = strings.TrimSuffix(path, " (deleted)")
	return path == mountPath || strings.HasPrefix(path, mountPath+"/")
}

// shmExecutableName identifies a process without trusting argv: argv[0] is a
// convention, not the executable identity, and can itself contain secrets.
func shmExecutableName(procRoot string, pid int) string {
	processDir := filepath.Join(procRoot, strconv.Itoa(pid))
	if target, err := os.Readlink(filepath.Join(processDir, "exe")); err == nil {
		target = strings.TrimSuffix(target, " (deleted)")
		if name := filepath.Base(target); name != "" && name != "." && name != string(filepath.Separator) {
			return boundShmExecutableName(name)
		}
	}
	if data, err := os.ReadFile(filepath.Join(processDir, "comm")); err == nil {
		if name := strings.TrimSpace(string(data)); name != "" {
			return boundShmExecutableName(name)
		}
	}
	return "unknown"
}

func boundShmExecutableName(name string) string {
	if len(name) > maxShmExecutableSize {
		name = name[:maxShmExecutableSize] + "..."
	}
	return name
}
