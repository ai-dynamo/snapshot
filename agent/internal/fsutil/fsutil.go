// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package fsutil holds file and mount helpers that no one feature owns.
package fsutil

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"

	"golang.org/x/sys/unix"
)

// Mount mounts source at target and returns a func that detaches it.
func Mount(source, target, fstype string, flags uintptr, data string) (func() error, error) {
	if err := unix.Mount(source, target, fstype, flags, data); err != nil {
		return nil, fmt.Errorf("mount %s at %s: %w", fstype, target, err)
	}
	return func() error { return Detach(target) }, nil
}

// MountInOrder runs each mount step in order and returns one func that undoes
// them all in reverse order, runs once, and joins their errors. If a step
// fails, MountInOrder undoes the steps before it.
func MountInOrder(steps ...func() (func() error, error)) (func() error, error) {
	var undos []func() error
	undoAll := func() error {
		errs := make([]error, 0, len(undos))
		for i := len(undos) - 1; i >= 0; i-- {
			errs = append(errs, undos[i]())
		}
		return errors.Join(errs...)
	}
	for _, step := range steps {
		undo, err := step()
		if err != nil {
			return nil, errors.Join(err, undoAll())
		}
		undos = append(undos, undo)
	}
	return sync.OnceValue(undoAll), nil
}

// Detach lazily unmounts path.
func Detach(path string) error {
	if err := unix.Unmount(path, unix.MNT_DETACH); err != nil {
		return fmt.Errorf("unmount %s: %w", path, err)
	}
	return nil
}

// EnsureDir creates dir and reports whether it did. An existing dir must be a
// real directory: a container image could make it a symlink.
func EnsureDir(dir string) (bool, error) {
	if err := os.Mkdir(dir, 0o755); err == nil {
		return true, nil
	} else if !errors.Is(err, fs.ErrExist) {
		return false, fmt.Errorf("create %s: %w", dir, err)
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return false, fmt.Errorf("stat %s: %w", dir, err)
	}
	if !info.IsDir() {
		return false, fmt.Errorf("%s is not a directory", dir)
	}
	return false, nil
}

// ProvideFile makes an empty file name exist in dir without writing to the
// file system that holds dir. When the file is missing, it mounts a small tmpfs
// over dir, creating dir first if needed, and creates the file there. The tmpfs
// hides the rest of dir until the returned func removes what ProvideFile
// mounted or created.
func ProvideFile(dir, name string) (func() error, error) {
	file := filepath.Join(dir, name)
	if _, err := os.Stat(file); err == nil {
		return func() error { return nil }, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("stat %s: %w", file, err)
	}
	created, err := EnsureDir(dir)
	if err != nil {
		return nil, err
	}
	removeDir := func() error { return nil }
	if created {
		removeDir = func() error { return os.Remove(dir) }
	}
	unmount, err := Mount("tmpfs", dir, "tmpfs", unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC, "mode=0755,size=4k")
	if err != nil {
		return nil, errors.Join(err, removeDir())
	}
	undo := func() error {
		if err := unmount(); err != nil {
			return err
		}
		return removeDir()
	}
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		return nil, errors.Join(fmt.Errorf("write %s: %w", file, err), undo())
	}
	return undo, nil
}
