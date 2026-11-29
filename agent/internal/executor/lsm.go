// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	"github.com/ai-dynamo/snapshot/agent/internal/fsutil"
)

// CRIU looks for the node's LSM through files a container does not always
// have: securityfs for AppArmor, and selinuxfs plus a config file for SELinux.
// Without them CRIU records no labels at dump and refuses the LSM's
// lsm_profile at restore. This file mounts those files where CRIU runs.

const (
	// securityFSPath is where securityfs is mounted, and where CRIU looks for
	// AppArmor before it applies an apparmor lsm_profile.
	securityFSPath = "/sys/kernel/security"

	// securityFSUnmountTimeout bounds the securityfs unmount. CRIU waits for
	// it, and a timeout aborts the restore.
	securityFSUnmountTimeout = 10 * time.Second

	// selinuxFSPath is where libselinux, which CRIU detects SELinux with,
	// looks for selinuxfs.
	selinuxFSPath = "/sys/fs/selinux"

	// selinuxConfigDir holds the config file libselinux requires before it
	// reports SELinux as enabled. It only checks that the file exists.
	selinuxConfigDir      = "/etc/selinux"
	selinuxConfigFilename = "config"

	selfLabelPath = "/proc/self/attr/current"
)

// exposeLSMForCRIU makes the restore target's LSM visible to CRIU for
// lsmProfile: securityfs for AppArmor, then selinuxfs and a config file for
// SELinux. The returned func removes both, runs once, and serves as CRIU's
// pre-restore hook, where an error aborts the restore.
func exposeLSMForCRIU(lsmProfile string, log logr.Logger) (func() error, error) {
	unmountSecurityFS, err := mountSecurityFSForCRIU(securityFSPath, lsmProfile, log)
	if err != nil {
		return nil, err
	}
	hideSELinux, err := exposeSELinuxForCRIU(lsmProfile, log)
	if err != nil {
		return nil, errors.Join(err, unmountSecurityFS())
	}
	return sync.OnceValue(func() error { return errors.Join(unmountSecurityFS(), hideSELinux()) }), nil
}

// mountSecurityFSForCRIU mounts securityfs read-only where it is missing, so
// CRIU can detect AppArmor, including for "none:" restores on AppArmor hosts.
// The returned unmount detaches it from the caller's mount namespace, within
// securityFSUnmountTimeout. It is safe to call more than once.
func mountSecurityFSForCRIU(path, lsmProfile string, log logr.Logger) (unmount func() error, err error) {
	noop := func() error { return nil }
	if !strings.HasPrefix(lsmProfile, "apparmor:") && lsmProfile != criu.LSMProfileNone {
		return noop, nil
	}
	if _, err := os.Stat(filepath.Join(path, "apparmor")); err == nil {
		return noop, nil
	}
	if err := unix.Mount("securityfs", path, "securityfs",
		unix.MS_RDONLY|unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC, ""); err != nil {
		return nil, fmt.Errorf("mount securityfs at %s for lsm_profile %q: %w", path, lsmProfile, err)
	}
	log.V(1).Info("Mounted securityfs for CRIU", "path", path)
	var once sync.Once
	var unmountErr error
	return func() error {
		once.Do(func() {
			err := within(securityFSUnmountTimeout, func() error { return unix.Unmount(path, unix.MNT_DETACH) })
			if err != nil {
				unmountErr = fmt.Errorf("unmount securityfs at %s: %w", path, err)
				return
			}
			log.V(1).Info("Unmounted securityfs", "path", path)
		})
		return unmountErr
	}, nil
}

// exposeSELinuxForCRIU is the SELinux counterpart of mountSecurityFSForCRIU:
// it makes SELinux visible to CRIU in the restore target for an SELinux
// lsm_profile. The returned func removes what it mounted, and is safe to call
// more than once.
func exposeSELinuxForCRIU(lsmProfile string, log logr.Logger) (func() error, error) {
	if !strings.HasPrefix(lsmProfile, "selinux:") {
		return func() error { return nil }, nil
	}
	hide, err := exposeSELinux(selinuxFSPath, selinuxConfigDir, log)
	if err != nil {
		return nil, fmt.Errorf("make SELinux visible to CRIU for lsm_profile %q: %w", lsmProfile, err)
	}
	return hide, nil
}

// ExposeSELinuxForCheckpoint makes SELinux visible to CRIU in the agent's own
// container when the node runs SELinux, so checkpoints record each process's
// label. It does for SELinux what the chart's securityfs mount does for
// AppArmor. Call it before CRIU first runs, as CRIU caches whether it found an
// LSM.
func ExposeSELinuxForCheckpoint(log logr.Logger) error {
	if !runsUnderSELinux() {
		return nil
	}
	_, err := exposeSELinux(selinuxFSPath, selinuxConfigDir, log)
	return err
}

// exposeSELinux mounts selinuxfs at fsPath and gives configDir a config file.
// A container usually has neither: CRI-O covers /sys/fs/selinux with an empty
// read-only tmpfs, and few images carry the config. The returned func removes
// what exposeSELinux mounted or created, and is safe to call more than once.
func exposeSELinux(fsPath, configDir string, log logr.Logger) (func() error, error) {
	unmountFS, err := mountSELinuxFS(fsPath)
	if err != nil {
		return nil, err
	}
	removeConfig, err := fsutil.ProvideFile(configDir, selinuxConfigFilename)
	if err != nil {
		return nil, errors.Join(err, unmountFS())
	}
	log.V(1).Info("Made SELinux visible to CRIU", "selinuxfs", fsPath, "configDir", configDir)
	return sync.OnceValue(func() error { return errors.Join(removeConfig(), unmountFS()) }), nil
}

// mountSELinuxFS mounts selinuxfs at path unless it is already there
// read-write. libselinux treats a read-only selinuxfs as SELinux disabled.
func mountSELinuxFS(path string) (func() error, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return nil, fmt.Errorf("stat %s: %w", path, err)
	}
	if st.Type == unix.SELINUX_MAGIC && st.Flags&unix.ST_RDONLY == 0 {
		return func() error { return nil }, nil
	}
	return fsutil.Mount("selinuxfs", path, "selinuxfs", unix.MS_NOSUID|unix.MS_NOEXEC, "")
}

// runsUnderSELinux reports whether this process has an SELinux label, which
// tells a container that its node runs SELinux even when selinuxfs is hidden.
func runsUnderSELinux() bool {
	label, err := os.ReadFile(selfLabelPath)
	if err != nil {
		return false
	}
	return isSELinuxLabel(strings.TrimRight(string(label), "\x00\n"))
}

// isSELinuxLabel applies CRIU's own test: an SELinux label has at least three
// colons, as in system_u:system_r:container_t:s0:c1,c2. An AppArmor label such
// as "unconfined" or "cri-containerd.apparmor.d (enforce)" has none.
func isSELinuxLabel(label string) bool {
	return strings.Count(label, ":") >= 3
}
