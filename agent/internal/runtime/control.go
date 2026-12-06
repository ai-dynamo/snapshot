// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"crypto/rand"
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

// WriteRestoreResult writes a restore result file into the workload
// container's RestoreResultDirPath, accessed through the agent's
// /host/proc/<pid>/root view of the container's mount namespace, and creates
// the directory when it is missing.
//
// hostPID must be a PID inside the container's mount namespace (the container
// task PID is the canonical choice). The result is observed by the restore
// proxy via inotify on the directory.
//
// It writes through a handle on the directory (openContainerResultDir), with
// WriteFileInDir.
func WriteRestoreResult(hostPID int, name string, contents []byte) error {
	return writeRestoreResult(HostProcPath, hostPID, name, contents)
}

func writeRestoreResult(procRoot string, hostPID int, name string, contents []byte) error {
	dir, err := openContainerResultDir(procRoot, hostPID, true)
	if err != nil {
		return fmt.Errorf("restore result %q: %w", name, err)
	}
	defer dir.Close()
	return WriteFileInDir(dir, name, 0o644, func(w io.Writer) error {
		_, err := w.Write(contents)
		return err
	})
}

// openContainerResultDir opens RestoreResultDirPath in the container that
// hostPID runs in, through procRoot/<pid>/root. Its parent resolves inside the
// container's root (RESOLVE_IN_ROOT), and the directory itself is opened
// without following a symlink, since the container can plant one there. With
// create, it makes the directory, and its parent when the image has none.
// Without create, a missing directory is a nil file and no error.
func openContainerResultDir(procRoot string, hostPID int, create bool) (*os.File, error) {
	if hostPID <= 0 {
		return nil, fmt.Errorf("invalid host PID %d", hostPID)
	}
	rootPath := filepath.Join(procRoot, strconv.Itoa(hostPID), "root")
	rootFD, err := unix.Open(rootPath, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open container root %s: %w", rootPath, err)
	}
	defer unix.Close(rootFD)
	parent, base := filepath.Split(strings.TrimPrefix(podcontract.RestoreResultDirPath, "/"))
	parent = strings.TrimSuffix(parent, "/")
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
			return nil, fmt.Errorf("create %s in container root %s: %w", podcontract.RestoreResultDirPath, rootPath, err)
		}
	}
	fd, err := unix.Openat(parentFD, base, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if !create && errors.Is(err, unix.ENOENT) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open %s in container root %s: %w", podcontract.RestoreResultDirPath, rootPath, err)
	}
	return os.NewFile(uintptr(fd), filepath.Join(rootPath, podcontract.RestoreResultDirPath)), nil
}

// KubeletPodsDir is kubelet's per-Pod directory, seen through the node's root
// filesystem: the agent runs with hostPID, so /host/proc/1 is the node's init.
// Unlike a hostPath mount it is not rewritten by vCluster, and it sees
// emptyDirs that kubelet mounts after the agent started, such as
// medium: Memory.
const KubeletPodsDir = HostProcPath + "/1/root/var/lib/kubelet/pods"

// podControlVolumeDir is the Pod's snapshot-control emptyDir under podsDir. It
// also checks containerName, which callers open inside it.
func podControlVolumeDir(podsDir, podUID, containerName string) (string, error) {
	for _, part := range []string{podUID, containerName} {
		if part == "" || part != filepath.Base(part) || part == ".." {
			return "", fmt.Errorf("invalid control directory part %q", part)
		}
	}
	return filepath.Join(podsDir, podUID, "volumes", "kubernetes.io~empty-dir",
		podcontract.SnapshotControlVolumeName), nil
}

// OpenPodControlDir opens a container's snapshot-control directory as seen
// from the node: the container's subPath directory inside the Pod's control
// emptyDir, created if kubelet has not. Unlike the /host/proc/<pid>/root view,
// it needs no process in the container, so it works before the container
// starts and after its process is gone. Write into it with WriteFileInDir.
//
// The volume directory belongs to kubelet, but everything inside it can be
// changed by the Pod. So the container's directory is opened without
// following symlinks, and files are created relative to it, never by path.
func OpenPodControlDir(podUID, containerName string) (*os.File, error) {
	return openPodControlDir(KubeletPodsDir, podUID, containerName)
}

func openPodControlDir(podsDir, podUID, containerName string) (*os.File, error) {
	volumePath, err := podControlVolumeDir(podsDir, podUID, containerName)
	if err != nil {
		return nil, err
	}
	volume, err := os.OpenFile(volumePath, os.O_RDONLY|unix.O_DIRECTORY, 0)
	if err != nil {
		return nil, err
	}
	defer volume.Close()
	vfd := int(volume.Fd())
	if err := unix.Mkdirat(vfd, containerName, 0o755); err != nil && !errors.Is(err, unix.EEXIST) {
		return nil, fmt.Errorf("create control directory %s/%s: %w", volumePath, containerName, err)
	}
	fd, err := unix.Openat(vfd, containerName, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open control directory %s/%s: %w", volumePath, containerName, err)
	}
	return os.NewFile(uintptr(fd), filepath.Join(volumePath, containerName)), nil
}

// WriteFileInDir writes name in dir: write fills a new file under a random
// name, which is then renamed over name. Readers never see a partial file, and
// the rename replaces whatever name was, without following it.
func WriteFileInDir(dir *os.File, name string, perm os.FileMode, write func(io.Writer) error) (retErr error) {
	if name == "" || name != filepath.Base(name) || name == ".." {
		return fmt.Errorf("invalid file name %q", name)
	}
	dfd := int(dir.Fd())
	var tmp string
	var fd int
	for {
		tmp = "." + name + "." + rand.Text()
		var err error
		fd, err = unix.Openat(dfd, tmp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, uint32(perm))
		if err == nil {
			break
		}
		if !errors.Is(err, unix.EEXIST) {
			return fmt.Errorf("create %s in %s: %w", tmp, dir.Name(), err)
		}
	}
	f := os.NewFile(uintptr(fd), filepath.Join(dir.Name(), tmp))
	defer func() {
		if retErr != nil {
			_ = unix.Unlinkat(dfd, tmp, 0)
		}
	}()
	if err := write(f); err != nil {
		_ = f.Close()
		return err
	}
	// The umask may have narrowed perm at creation.
	if err := f.Chmod(perm); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := unix.Renameat(dfd, tmp, dfd, name); err != nil {
		return fmt.Errorf("rename %s to %s in %s: %w", tmp, name, dir.Name(), err)
	}
	return nil
}

// WritePodControlSentinel writes a sentinel into OpenPodControlDir.
func WritePodControlSentinel(podUID, containerName, name string, contents []byte) error {
	dir, err := OpenPodControlDir(podUID, containerName)
	if err != nil {
		return err
	}
	defer dir.Close()
	return WriteFileInDir(dir, name, 0o644, func(w io.Writer) error {
		_, err := w.Write(contents)
		return err
	})
}

// RestoreResultExists reports whether a restore result exists in the workload
// container's RestoreResultDirPath. A missing directory holds no result. It
// returns an error when the container's root cannot be inspected, so callers
// do not mistake an inaccessible container for a missing result. Only a
// regular file counts; anything else under the name is an error.
func RestoreResultExists(hostPID int, name string) (bool, error) {
	return restoreResultExists(HostProcPath, hostPID, name)
}

func restoreResultExists(procRoot string, hostPID int, name string) (bool, error) {
	if name == "" || name != filepath.Base(name) || name == ".." {
		return false, fmt.Errorf("invalid restore result name %q", name)
	}
	dir, err := openContainerResultDir(procRoot, hostPID, false)
	if err != nil {
		return false, fmt.Errorf("restore result %q: %w", name, err)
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
		return false, fmt.Errorf("stat restore result %s in %s: %w", name, dir.Name(), err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return false, fmt.Errorf("restore result %s in %s is not a regular file", name, dir.Name())
	}
	return true, nil
}

// RemoveControlSentinel removes a sentinel from the snapshot-control mount at
// dir. The directory must exist: a missing file is already removed, but a
// missing mount is an error so callers do not confuse "cannot see the volume"
// with "volume is clean".
func RemoveControlSentinel(dir, name string) error {
	return removeSentinelInDir(dir, name)
}

func removeSentinelInDir(dir, name string) error {
	info, err := os.Stat(dir)
	if err != nil {
		return fmt.Errorf("control sentinel dir %s: %w", dir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("control sentinel dir %s: not a directory", dir)
	}
	path := filepath.Join(dir, name)
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove control sentinel %s: %w", path, err)
	}
	return nil
}
