// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// WriteRestoreSentinel writes a restore sentinel into the workload container's
// RestoreSentinelDirPath, accessed through the agent's /host/proc/<pid>/root
// view of the container's mount namespace, and creates the directory when it
// is missing.
//
// hostPID must be a PID inside the container's mount namespace (the container
// task PID is the canonical choice). The sentinel is observed by the restore
// proxy via inotify on the directory.
//
// It writes through a handle on the directory (openContainerSentinelDir), with
// WriteFileInDir.
func WriteRestoreSentinel(hostPID int, name string, contents []byte) error {
	return writeRestoreSentinel(HostProcPath, hostPID, name, contents)
}

func writeRestoreSentinel(procRoot string, hostPID int, name string, contents []byte) error {
	dir, err := openContainerSentinelDir(procRoot, hostPID, podcontract.RestoreSentinelDirPath, true)
	if err != nil {
		return fmt.Errorf("restore sentinel %q: %w", name, err)
	}
	defer dir.Close()
	return WriteFileInDir(dir, name, 0o644, func(w io.Writer) error {
		_, err := w.Write(contents)
		return err
	})
}

// openContainerSentinelDir opens dirPath, an absolute path, in the container
// that hostPID runs in, through procRoot/<pid>/root. Its parent resolves inside
// the container's root (RESOLVE_IN_ROOT), and the directory itself is opened
// without following a symlink, since the container can plant one there. With
// create, it makes the directory, and its parent when the image has none.
// Without create, a missing directory is a nil file and no error.
func openContainerSentinelDir(procRoot string, hostPID int, dirPath string, create bool) (*os.File, error) {
	if hostPID <= 0 {
		return nil, fmt.Errorf("invalid host PID %d", hostPID)
	}
	if !filepath.IsAbs(dirPath) || filepath.Clean(dirPath) != dirPath || dirPath == "/" {
		return nil, fmt.Errorf("invalid sentinel directory %q", dirPath)
	}
	rootPath := filepath.Join(procRoot, strconv.Itoa(hostPID), "root")
	rootFD, err := unix.Open(rootPath, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open container root %s: %w", rootPath, err)
	}
	defer unix.Close(rootFD)
	parent, base := filepath.Split(strings.TrimPrefix(dirPath, "/"))
	parent = strings.TrimSuffix(parent, "/")
	if parent == "" {
		parent = "."
	}
	createdParent := false
	if create {
		err := unix.Mkdirat(rootFD, parent, 0o755)
		if err != nil && !errors.Is(err, unix.EEXIST) {
			return nil, fmt.Errorf("create /%s in container root %s: %w", parent, rootPath, err)
		}
		createdParent = err == nil
	}
	parentFD, err := unix.Openat2(rootFD, parent, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS,
	})
	if !create && errors.Is(err, unix.ENOENT) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open /%s in container root %s: %w", parent, rootPath, err)
	}
	defer unix.Close(parentFD)
	// Through the handle, not the path: the container could swap the path for
	// a link, and the umask narrowed the mode Mkdirat gave it.
	if createdParent {
		if err := unix.Fchmod(parentFD, 0o1777); err != nil {
			return nil, fmt.Errorf("set the mode of /%s in container root %s: %w", parent, rootPath, err)
		}
	}
	if create {
		if err := unix.Mkdirat(parentFD, base, 0o755); err != nil && !errors.Is(err, unix.EEXIST) {
			return nil, fmt.Errorf("create %s in container root %s: %w", dirPath, rootPath, err)
		}
	}
	fd, err := unix.Openat(parentFD, base, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if !create && errors.Is(err, unix.ENOENT) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open %s in container root %s: %w", dirPath, rootPath, err)
	}
	return os.NewFile(uintptr(fd), filepath.Join(rootPath, dirPath)), nil
}

// RestoreSentinelExists reports whether a restore sentinel exists in dirPath
// in the workload container: RestoreSentinelDirPath, or
// SnapshotControlMountPath, where agents before v0.4.0 wrote it. A missing
// directory holds no sentinel. It returns an error when the container's root
// cannot be inspected, so callers do not mistake an inaccessible container for
// a missing sentinel. Only a regular file counts; anything else under the name
// is an error.
func RestoreSentinelExists(hostPID int, dirPath, name string) (bool, error) {
	return restoreSentinelExists(HostProcPath, hostPID, dirPath, name)
}

func restoreSentinelExists(procRoot string, hostPID int, dirPath, name string) (bool, error) {
	if name == "" || name != filepath.Base(name) || name == ".." {
		return false, fmt.Errorf("invalid restore sentinel name %q", name)
	}
	dir, err := openContainerSentinelDir(procRoot, hostPID, dirPath, false)
	if err != nil {
		return false, fmt.Errorf("restore sentinel %q: %w", name, err)
	}
	if dir == nil {
		return false, nil
	}
	defer dir.Close()
	var st unix.Stat_t
	if err := unix.Fstatat(int(dir.Fd()), name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return false, nil
		}
		return false, fmt.Errorf("stat restore sentinel %s in %s: %w", name, dir.Name(), err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return false, fmt.Errorf("restore sentinel %s in %s is not a regular file", name, dir.Name())
	}
	return true, nil
}
