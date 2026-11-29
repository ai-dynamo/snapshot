// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/checkpoint-restore/go-criu/v8/crit"
	criu_core "github.com/checkpoint-restore/go-criu/v8/crit/images/criu-core"
	"github.com/go-logr/logr"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/fsutil"
)

// LSMProfileNone is CRIU's lsm_profile for a restore target without a
// security label: CRIU then applies no label at all. Without it, CRIU would
// apply the labels it recorded at dump time.
const LSMProfileNone = "none:"

const (
	coreImagePattern  = "core-*.img"
	coreImageMagic    = "CORE"
	kdatCacheDir      = "run"
	kdatCacheFilename = "criu.kdat"

	coreImageReaders = 32
)

// RecordedLSMLabels reports whether a dump recorded a security label for every
// process with credentials. CRIU applies a restore target's label only to
// processes it recorded a label for, and records none when it could not see
// the node's LSM at dump time. Capture records the answer in the manifest, so
// a restore needs no image reads to refuse an unlabeled checkpoint.
func RecordedLSMLabels(checkpointDir string) (bool, error) {
	paths, err := filepath.Glob(filepath.Join(checkpointDir, coreImagePattern))
	if err != nil {
		return false, fmt.Errorf("list CRIU core images: %w", err)
	}
	// A checkpoint has one core image per thread, often thousands. They are
	// small, so reading them one at a time from network storage is bound by
	// round trips: 1,799 images took 1.7 s serially and 0.1 s 32 at a time.
	var withLabel, withoutLabel atomic.Int64
	var g errgroup.Group
	g.SetLimit(coreImageReaders)
	for _, path := range paths {
		g.Go(func() error {
			labeled, unlabeled, err := countRecordedLSMLabels(path)
			withLabel.Add(int64(labeled))
			withoutLabel.Add(int64(unlabeled))
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return false, err
	}
	return withLabel.Load() > 0 && withoutLabel.Load() == 0, nil
}

// countRecordedLSMLabels counts the credentials in one core image with and
// without a recorded security label. Entries without credentials, as for a
// zombie, count as neither: CRIU restores no label for them.
func countRecordedLSMLabels(path string) (withLabel, withoutLabel int, err error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return 0, 0, fmt.Errorf("open %s: %w", filepath.Base(path), err)
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, 0, fmt.Errorf("stat %s: %w", filepath.Base(path), err)
	}
	if !info.Mode().IsRegular() {
		return 0, 0, fmt.Errorf("%s is not a regular file", filepath.Base(path))
	}
	image, err := crit.New(f, nil, "", false, false).Decode(&criu_core.CoreEntry{})
	if err != nil {
		return 0, 0, fmt.Errorf("decode %s: %w", filepath.Base(path), err)
	}
	if image.Magic != coreImageMagic {
		return 0, 0, fmt.Errorf("%s is a %s image, not a core image", filepath.Base(path), image.Magic)
	}
	for _, entry := range image.Entries {
		core, ok := entry.Message.(*criu_core.CoreEntry)
		if !ok {
			return 0, 0, fmt.Errorf("unexpected %s entry type %T", filepath.Base(path), entry.Message)
		}
		creds := core.GetThreadCore().GetCreds()
		if creds == nil {
			continue
		}
		if creds.GetLsmProfile() == "" {
			withoutLabel++
		} else {
			withLabel++
		}
	}
	return withLabel, withoutLabel, nil
}

// RemoveKdatCache deletes CRIU's cache of kernel facts from the restore
// target, so CRIU detects the kernel's features itself. Call it after the
// rootfs diff is applied. /run resolves inside root, and the file is unlinked
// without following a symlink.
func RemoveKdatCache(root string) error {
	rootFD, err := unix.Open(root, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open %s: %w", root, err)
	}
	defer unix.Close(rootFD)
	runFD, err := unix.Openat2(rootFD, kdatCacheDir, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS,
	})
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open /%s: %w", kdatCacheDir, err)
	}
	defer unix.Close(runFD)
	if err := unix.Unlinkat(runFD, kdatCacheFilename, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return fmt.Errorf("remove /%s/%s: %w", kdatCacheDir, kdatCacheFilename, err)
	}
	return nil
}

// CRIU looks for the node's LSM through files a container does not always
// have: securityfs for AppArmor, and selinuxfs plus a config file for SELinux.
// Without them CRIU records no labels at dump and refuses the LSM's
// lsm_profile at restore. The functions below mount those files where CRIU
// runs.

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

// ExposeLSMForRestore makes the restore target's LSM visible to CRIU for
// lsmProfile: securityfs for AppArmor, then selinuxfs and a config file for
// SELinux. The returned func removes both, runs once, and serves as CRIU's
// pre-restore hook, where an error aborts the restore.
func ExposeLSMForRestore(lsmProfile string, log logr.Logger) (func() error, error) {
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
	if !strings.HasPrefix(lsmProfile, "apparmor:") && lsmProfile != LSMProfileNone {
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

// within runs fn, and returns an error if it takes longer than timeout. fn
// keeps running after that, and its result is dropped.
func within(timeout time.Duration, fn func() error) error {
	errC := make(chan error, 1)
	go func() { errC <- fn() }()
	select {
	case err := <-errC:
		return err
	case <-time.After(timeout):
		return fmt.Errorf("no answer in %s", timeout)
	}
}
