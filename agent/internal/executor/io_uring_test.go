// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

// writeProcProcess creates a fake /proc/<pid> with the given children, FD
// symlink targets and maps contents.
func writeProcProcess(t *testing.T, procRoot string, pid int, children []int, fdTargets []string, maps string) {
	t.Helper()
	dir := filepath.Join(procRoot, strconv.Itoa(pid))
	if err := os.MkdirAll(filepath.Join(dir, "fd"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "task", strconv.Itoa(pid)), 0o755); err != nil {
		t.Fatal(err)
	}
	childText := make([]string, len(children))
	for i, child := range children {
		childText[i] = strconv.Itoa(child)
	}
	if err := os.WriteFile(filepath.Join(dir, "task", strconv.Itoa(pid), "children"),
		[]byte(strings.Join(childText, " ")), 0o644); err != nil {
		t.Fatal(err)
	}
	for i, target := range fdTargets {
		if err := os.Symlink(target, filepath.Join(dir, "fd", strconv.Itoa(i+3))); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "maps"), []byte(maps), 0o644); err != nil {
		t.Fatal(err)
	}
}

const plainMaps = "00400000-0040c000 r--p 00000000 08:02 1234 /usr/bin/app\n" +
	"7f0000000000-7f0000001000 rw-p 00000000 00:00 0 \n"

const ioUringMaps = plainMaps +
	"7f0000001000-7f0000002000 rw-s 00000000 00:0d 5678 anon_inode:[io_uring]\n"

func TestCheckIOUring(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(t *testing.T, procRoot string)
		wantErr string
	}{
		{
			name: "no ring passes",
			setup: func(t *testing.T, procRoot string) {
				writeProcProcess(t, procRoot, 100, []int{101}, []string{"/dev/null", "socket:[42]"}, plainMaps)
				writeProcProcess(t, procRoot, 101, nil, []string{"pipe:[43]"}, plainMaps)
			},
		},
		{
			name: "root open FD rejected",
			setup: func(t *testing.T, procRoot string) {
				writeProcProcess(t, procRoot, 100, nil, []string{"anon_inode:[io_uring]"}, plainMaps)
			},
			wantErr: "process 100 has an open io_uring file descriptor",
		},
		{
			name: "root mapping with closed FD rejected",
			setup: func(t *testing.T, procRoot string) {
				writeProcProcess(t, procRoot, 100, nil, []string{"/dev/null"}, ioUringMaps)
			},
			wantErr: "process 100 has a live io_uring mapping",
		},
		{
			name: "child only FD rejected with child PID",
			setup: func(t *testing.T, procRoot string) {
				writeProcProcess(t, procRoot, 100, []int{101}, []string{"/dev/null"}, plainMaps)
				writeProcProcess(t, procRoot, 101, nil, []string{"anon_inode:[io_uring]"}, plainMaps)
			},
			wantErr: "process 101 has an open io_uring file descriptor",
		},
		{
			name: "grandchild only mapping rejected with grandchild PID",
			setup: func(t *testing.T, procRoot string) {
				writeProcProcess(t, procRoot, 100, []int{101}, nil, plainMaps)
				writeProcProcess(t, procRoot, 101, []int{102}, nil, plainMaps)
				writeProcProcess(t, procRoot, 102, nil, nil, ioUringMaps)
			},
			wantErr: "process 102 has a live io_uring mapping",
		},
		{
			name: "unrelated process outside tree ignored",
			setup: func(t *testing.T, procRoot string) {
				writeProcProcess(t, procRoot, 100, nil, nil, plainMaps)
				writeProcProcess(t, procRoot, 999, nil, []string{"anon_inode:[io_uring]"}, ioUringMaps)
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			procRoot := t.TempDir()
			tc.setup(t, procRoot)
			err := checkIOUring(procRoot, 100)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("checkIOUring() = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("checkIOUring() = nil, want error containing %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("checkIOUring() = %q, want it to contain %q", err, tc.wantErr)
			}
			if !strings.Contains(err.Error(), "profiles/block-iouring.json") {
				t.Fatalf("checkIOUring() = %q, want seccomp guidance naming profiles/block-iouring.json", err)
			}
		})
	}
}

// An inspection failure that is not a process exiting must fail the check:
// silently skipping the process could hide a child holding a ring.
func TestCheckIOUringPropagatesInspectionErrors(t *testing.T) {
	tests := []struct {
		name    string
		breakIt func(t *testing.T, procRoot string)
		wantErr string
	}{
		{
			name: "children unreadable",
			breakIt: func(t *testing.T, procRoot string) {
				children := filepath.Join(procRoot, "100", "task", "100", "children")
				if err := os.Remove(children); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(children, 0o755); err != nil {
					t.Fatal(err)
				}
			},
			wantErr: "inspect children of process 100",
		},
		{
			// A kernel without CONFIG_PROC_CHILDREN has no children
			// file for a live task; descendants would go unchecked.
			name: "children missing on a live task",
			breakIt: func(t *testing.T, procRoot string) {
				if err := os.Remove(filepath.Join(procRoot, "100", "task", "100", "children")); err != nil {
					t.Fatal(err)
				}
			},
			wantErr: "inspect children of process 100",
		},
		{
			// A regular file where a descriptor symlink belongs makes
			// Readlink fail without the descriptor having closed.
			name: "descriptor target unreadable",
			breakIt: func(t *testing.T, procRoot string) {
				if err := os.WriteFile(filepath.Join(procRoot, "100", "fd", "3"), nil, 0o644); err != nil {
					t.Fatal(err)
				}
			},
			wantErr: "inspect file descriptor",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			procRoot := t.TempDir()
			writeProcProcess(t, procRoot, 100, nil, nil, plainMaps)
			tc.breakIt(t, procRoot)
			err := checkIOUring(procRoot, 100)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("checkIOUring() = %v, want an error containing %q", err, tc.wantErr)
			}
		})
	}
}

// A process that exits and is reaped while its maps file is open makes the
// read fail with ESRCH. That is process exit, not an inspection failure, so
// it must not reject the checkpoint. A permission error on a live process
// still fails the check.
func TestIOUringMappedProcessExit(t *testing.T) {
	mapped, err := ioUringMapped(&failingReader{err: fmt.Errorf("read maps: %w", syscall.ESRCH)})
	if mapped || !processExited(err) {
		t.Fatalf("ioUringMapped() = %v, %v; want false and an exited-process error", mapped, err)
	}
	if !processExited(fmt.Errorf("open maps: %w", syscall.ESRCH)) {
		t.Fatal("processExited() = false for ESRCH on open, want true")
	}

	mapped, err = ioUringMapped(&failingReader{err: fs.ErrPermission})
	if mapped || err == nil || processExited(err) {
		t.Fatalf("ioUringMapped() = %v, %v; want false and a fatal inspection error", mapped, err)
	}
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("ioUringMapped() error = %v, want it to wrap ErrPermission", err)
	}
}

type failingReader struct{ err error }

func (r *failingReader) Read([]byte) (int, error) { return 0, r.err }
