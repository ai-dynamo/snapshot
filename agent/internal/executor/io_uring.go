// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// ioUringAnonInode is how the kernel names an io_uring ring in both the
// /proc/<pid>/fd symlink targets and the pathname field of /proc/<pid>/maps.
const ioUringAnonInode = "anon_inode:[io_uring]"

// checkIOUring rejects a source process tree that holds an io_uring ring,
// which CRIU cannot dump. It runs before GPU capture so the checkpoint fails
// before that work instead of at the CRIU dump. A ring shows up as an open
// file descriptor, as a mapping, or both: closing the descriptor leaves the
// mappings behind, and CRIU still fails on those, so both are checked. A
// process that closed the descriptor and unmapped the ring passes, and the
// absence of a seccomp profile alone is not a reason to reject.
func checkIOUring(procRoot string, rootPID int) error {
	pids, err := processTreePIDs(procRoot, rootPID)
	if err != nil {
		return err
	}
	for _, pid := range pids {
		kind, err := ioUringKind(procRoot, pid)
		if err != nil {
			return err
		}
		if kind != "" {
			return fmt.Errorf("process %d has %s: CRIU cannot checkpoint a process with an io_uring ring, "+
				"so block io_uring on the source Pod with a seccomp profile such as profiles/block-iouring.json "+
				"(see docs/reference/workload-contract.md, Pod Requirements) and restart the workload without a ring",
				pid, kind)
		}
	}
	return nil
}

// ioUringKind reports how pid holds an io_uring ring: an open file
// descriptor, a live mapping, or "" for neither. A process that exits while
// it is being scanned holds nothing.
func ioUringKind(procRoot string, pid int) (string, error) {
	dir := filepath.Join(procRoot, strconv.Itoa(pid))
	fds, err := os.ReadDir(filepath.Join(dir, "fd"))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", nil
		}
		return "", fmt.Errorf("inspect file descriptors of process %d: %w", pid, err)
	}
	for _, fd := range fds {
		fdPath := filepath.Join(dir, "fd", fd.Name())
		target, err := os.Readlink(fdPath)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				// The descriptor closed between listing and reading it.
				continue
			}
			return "", fmt.Errorf("inspect file descriptor %s of process %d: %w", fdPath, pid, err)
		}
		if target == ioUringAnonInode {
			return "an open io_uring file descriptor", nil
		}
	}

	maps, err := os.Open(filepath.Join(dir, "maps"))
	if err != nil {
		if processExited(err) {
			return "", nil
		}
		return "", fmt.Errorf("inspect memory mappings of process %d: %w", pid, err)
	}
	defer maps.Close()
	mapped, err := ioUringMapped(maps)
	if err != nil {
		if processExited(err) {
			return "", nil
		}
		return "", fmt.Errorf("inspect memory mappings of process %d: %w", pid, err)
	}
	if mapped {
		return "a live io_uring mapping", nil
	}
	return "", nil
}

// processExited reports whether err means the process being inspected is
// gone. Opening or reading /proc/<pid>/maps for a process that exited and
// was reaped during inspection returns ESRCH, not ENOENT, when the kernel
// cannot obtain the task.
func processExited(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH)
}

// ioUringMapped reports whether maps names an io_uring ring.
func ioUringMapped(maps io.Reader) (bool, error) {
	scanner := bufio.NewScanner(maps)
	for scanner.Scan() {
		// The pathname is the sixth field; a mapping of a ring names the
		// ring itself there.
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 6 && strings.Join(fields[5:], " ") == ioUringAnonInode {
			return true, nil
		}
	}
	if err := scanner.Err(); err != nil {
		return false, err
	}
	return false, nil
}

// processTreePIDs walks the process tree rooted at rootPID under procRoot,
// root first, following the children of every thread. A process that has
// already exited is left out. Any other inspection failure is returned:
// silently skipping a live process could hide a child holding a ring.
func processTreePIDs(procRoot string, rootPID int) ([]int, error) {
	if rootPID <= 0 {
		return nil, nil
	}
	queue := []int{rootPID}
	seen := map[int]struct{}{}
	var all []int
	for len(queue) > 0 {
		pid := queue[0]
		queue = queue[1:]
		if _, ok := seen[pid]; ok {
			continue
		}
		seen[pid] = struct{}{}
		dir := filepath.Join(procRoot, strconv.Itoa(pid))
		if _, err := os.Stat(dir); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("inspect process %d: %w", pid, err)
		}
		all = append(all, pid)
		tasks, err := os.ReadDir(filepath.Join(dir, "task"))
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("inspect threads of process %d: %w", pid, err)
		}
		for _, task := range tasks {
			taskDir := filepath.Join(dir, "task", task.Name())
			children, err := os.ReadFile(filepath.Join(taskDir, "children"))
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					// A missing children file on a live task (for
					// example a kernel without CONFIG_PROC_CHILDREN)
					// leaves descendants unenumerated, so only an
					// exited task may be skipped.
					if _, statErr := os.Stat(taskDir); errors.Is(statErr, fs.ErrNotExist) {
						continue
					} else if statErr != nil {
						return nil, fmt.Errorf("inspect children of process %d thread %s: %w", pid, task.Name(), statErr)
					}
				}
				return nil, fmt.Errorf("inspect children of process %d thread %s: %w", pid, task.Name(), err)
			}
			for _, child := range strings.Fields(string(children)) {
				if childPID, err := strconv.Atoi(child); err == nil {
					queue = append(queue, childPID)
				}
			}
		}
	}
	return all, nil
}
