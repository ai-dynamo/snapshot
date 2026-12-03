// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package fsutil

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// recordedStep returns a mount step that appends its mount and unmount to calls.
func recordedStep(calls *[]string, name string, mountErr, unmountErr error) func() (func() error, error) {
	return func() (func() error, error) {
		*calls = append(*calls, "mount "+name)
		if mountErr != nil {
			return nil, mountErr
		}
		return func() error {
			*calls = append(*calls, "unmount "+name)
			return unmountErr
		}, nil
	}
}

func TestMountInOrderUndoesInReverseOnce(t *testing.T) {
	var calls []string
	errA, errB := errors.New("unmount a"), errors.New("unmount b")
	undo, err := MountInOrder(recordedStep(&calls, "a", nil, errA), recordedStep(&calls, "b", nil, errB))
	if err != nil {
		t.Fatalf("MountInOrder: %v", err)
	}
	first := undo()
	if !errors.Is(first, errA) || !errors.Is(first, errB) {
		t.Fatalf("undo = %v, want both unmount errors", first)
	}
	if second := undo(); !errors.Is(second, first) {
		t.Fatalf("second undo = %v, want the first result %v", second, first)
	}
	if want := []string{"mount a", "mount b", "unmount b", "unmount a"}; !slices.Equal(calls, want) {
		t.Fatalf("calls = %q, want %q", calls, want)
	}
}

func TestMountInOrderUndoesEarlierStepsOnFailure(t *testing.T) {
	var calls []string
	errA, errB := errors.New("unmount a"), errors.New("mount b")
	undo, err := MountInOrder(
		recordedStep(&calls, "a", nil, errA),
		recordedStep(&calls, "b", errB, nil),
		recordedStep(&calls, "c", nil, nil),
	)
	if undo != nil || !errors.Is(err, errB) || !errors.Is(err, errA) {
		t.Fatalf("MountInOrder returned an undo: %t, err %v; want no undo and both errors", undo != nil, err)
	}
	if want := []string{"mount a", "mount b", "unmount a"}; !slices.Equal(calls, want) {
		t.Fatalf("calls = %q, want %q", calls, want)
	}
}

func TestEnsureDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new")
	if created, err := EnsureDir(dir); err != nil || !created {
		t.Fatalf("EnsureDir(missing) = %t, %v; want true, nil", created, err)
	}
	if created, err := EnsureDir(dir); err != nil || created {
		t.Fatalf("EnsureDir(existing) = %t, %v; want false, nil", created, err)
	}
}

func TestEnsureDirRefusesASymlink(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "elsewhere")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureDir(link); err == nil || !strings.Contains(err.Error(), "is not a directory") {
		t.Fatalf("EnsureDir = %v, want a not-a-directory error", err)
	}
}

func TestProvideFileKeepsAnExistingFile(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "config")
	if err := os.WriteFile(file, []byte("kept\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	undo, err := ProvideFile(dir, "config")
	if err != nil {
		t.Fatalf("ProvideFile: %v", err)
	}
	if err := undo(); err != nil {
		t.Fatalf("undo: %v", err)
	}
	if data, err := os.ReadFile(file); err != nil || string(data) != "kept\n" {
		t.Fatalf("file after undo = %q, %v", data, err)
	}
}

func TestProvideFileMountsAndRemovesIt(t *testing.T) {
	if os.Getenv("SNAPSHOT_PRIVILEGED_TESTS") != "1" {
		t.Skip("set SNAPSHOT_PRIVILEGED_TESTS=1 in a privileged Linux environment")
	}
	for name, dirExists := range map[string]bool{"missing dir": false, "dir without the file": true} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "dir")
			other := filepath.Join(dir, "other")
			if dirExists {
				if err := os.Mkdir(dir, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(other, nil, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			undo, err := ProvideFile(dir, "config")
			if err != nil {
				t.Fatalf("ProvideFile: %v", err)
			}
			file := filepath.Join(dir, "config")
			if _, err := os.Stat(file); err != nil {
				t.Fatalf("file while mounted: %v", err)
			}
			if err := undo(); err != nil {
				t.Fatalf("undo: %v", err)
			}
			if _, err := os.Stat(file); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("file after undo: %v, want it gone", err)
			}
			_, err = os.Stat(other)
			if dirExists && err != nil {
				t.Fatalf("existing file after undo: %v", err)
			}
			if _, err := os.Stat(dir); !dirExists && !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("created dir after undo: %v, want it removed", err)
			}
		})
	}
}
