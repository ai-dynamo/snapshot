// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestUnmountShmForCRIU(t *testing.T) {
	testCases := []struct {
		name         string
		strictErr    error
		missingProc  bool
		wantErr      error
		wantContract bool
		wantDetail   string
	}{
		{
			name: "strict unmount succeeds",
		},
		{
			name:      "other error is fatal without diagnostics",
			strictErr: unix.ENOENT,
			wantErr:   unix.ENOENT,
		},
		{
			name:         "busy mount reports contract and no identified holder",
			strictErr:    unix.EBUSY,
			wantErr:      unix.EBUSY,
			wantContract: true,
			wantDetail:   "none identified",
		},
		{
			name:         "busy mount tolerates unavailable proc",
			strictErr:    unix.EBUSY,
			missingProc:  true,
			wantErr:      unix.EBUSY,
			wantContract: true,
			wantDetail:   "diagnostics unavailable",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			procRoot := t.TempDir()
			if tc.missingProc {
				procRoot = filepath.Join(procRoot, "missing")
			}
			var calls []int
			ops := shmUnmountOps{
				procRoot: procRoot,
				unmount: func(path string, flags int) error {
					if path != shmMountPath {
						t.Errorf("unmount path = %q, want %q", path, shmMountPath)
					}
					calls = append(calls, flags)
					return tc.strictErr
				},
			}

			err := unmountShmForCRIU(ops)

			if len(calls) != 1 || calls[0] != 0 {
				t.Errorf("unmount calls = %v, want exactly [0]", calls)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("unmountShmForCRIU() error = %v, want %v", err, tc.wantErr)
			}
			message := ""
			if err != nil {
				message = err.Error()
			}
			if got := strings.Contains(message, "restore Pod contract") && strings.Contains(message, "inert"); got != tc.wantContract {
				t.Errorf("contract guidance present = %t, want %t; error = %q", got, tc.wantContract, message)
			}
			if tc.wantDetail != "" && !strings.Contains(message, tc.wantDetail) {
				t.Errorf("error = %q, want detail %q", message, tc.wantDetail)
			}
		})
	}
}

func TestDescribeShmHolders(t *testing.T) {
	const secretArgument = "--token=do-not-report"
	testCases := []struct {
		name          string
		emptyArgvZero bool
		arrange       func(t *testing.T, processDir string)
		want          string
	}{
		{
			name: "deleted file descriptor",
			arrange: func(t *testing.T, processDir string) {
				addShmFD(t, processDir, "3", "/dev/shm/ipc-queue (deleted)")
			},
			want: `pid 20 "worker" (fd)`,
		},
		{
			name: "working directory",
			arrange: func(t *testing.T, processDir string) {
				addShmLink(t, processDir, "cwd", "/dev/shm")
			},
			want: `pid 20 "worker" (cwd)`,
		},
		{
			name: "process root",
			arrange: func(t *testing.T, processDir string) {
				addShmLink(t, processDir, "root", "/dev/shm/chroot")
			},
			want: `pid 20 "worker" (root)`,
		},
		{
			name: "deleted mapping with spaces",
			arrange: func(t *testing.T, processDir string) {
				writeShmMaps(t, processDir, "/dev/shm/model weights (deleted)")
			},
			want: `pid 20 "worker" (mmap)`,
		},
		{
			name: "references are deduplicated in fixed order",
			arrange: func(t *testing.T, processDir string) {
				addShmFD(t, processDir, "3", "/dev/shm/one")
				addShmFD(t, processDir, "4", "/dev/shm/two")
				addShmLink(t, processDir, "cwd", "/dev/shm")
				addShmLink(t, processDir, "root", "/dev/shm")
				writeShmMaps(t, processDir, "/dev/shm/one", "/dev/shm/two")
			},
			want: `pid 20 "worker" (fd, cwd, root, mmap)`,
		},
		{
			name: "unrelated paths and mount prefix are ignored",
			arrange: func(t *testing.T, processDir string) {
				addShmFD(t, processDir, "3", "/dev/shm-other/file")
				addShmLink(t, processDir, "cwd", "/tmp")
				writeShmMaps(t, processDir, "/tmp/shared", "/dev/shm-other/mapped")
			},
			want: "none identified",
		},
		{
			name:          "missing executable identity never falls back to arguments",
			emptyArgvZero: true,
			arrange: func(t *testing.T, processDir string) {
				if err := os.Remove(filepath.Join(processDir, "exe")); err != nil {
					t.Fatal(err)
				}
				addShmFD(t, processDir, "3", "/dev/shm/ipc")
			},
			want: `pid 20 "unknown" (fd)`,
		},
		{
			name:          "comm is the fallback executable identity",
			emptyArgvZero: true,
			arrange: func(t *testing.T, processDir string) {
				if err := os.Remove(filepath.Join(processDir, "exe")); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(processDir, "comm"), []byte("worker-from-comm\n"), 0600); err != nil {
					t.Fatal(err)
				}
				addShmFD(t, processDir, "3", "/dev/shm/ipc")
			},
			want: `pid 20 "worker-from-comm" (fd)`,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			procRoot := t.TempDir()
			cmdline := "/usr/bin/worker\x00" + secretArgument + "\x00"
			if tc.emptyArgvZero {
				// ReadProcessDetails flattens this to secretArgument. Diagnostics
				// must still get the name from exe/comm or report unknown.
				cmdline = "\x00" + secretArgument + "\x00"
			}
			processDir := writeShmProcess(t, procRoot, 20, cmdline)
			tc.arrange(t, processDir)

			got := describeShmHolders(procRoot, shmMountPath)
			if got != tc.want {
				t.Errorf("describeShmHolders() = %q, want %q", got, tc.want)
			}
			if strings.Contains(got, secretArgument) {
				t.Errorf("diagnostics leaked command-line argument %q", secretArgument)
			}
		})
	}
}

func TestDescribeShmHoldersSkipsOtherMountNamespaces(t *testing.T) {
	procRoot := t.TempDir()
	writeShmMountInfo(t, procRoot, "0:42")
	// nsrestore's own mount namespace, as /proc/self/ns/mnt reports it.
	if err := os.MkdirAll(filepath.Join(procRoot, "self", "ns"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("mnt:[1]", filepath.Join(procRoot, "self", "ns", "mnt")); err != nil {
		t.Fatal(err)
	}

	// Same mount namespace: a real possible holder.
	sameNS := writeShmProcess(t, procRoot, 20, "/usr/bin/worker\x00")
	addShmMountNS(t, sameNS, "mnt:[1]")
	addShmFD(t, sameNS, "3", "/dev/shm/ipc")

	// A sidecar in another mount namespace (a Pod with shareProcessNamespace)
	// holds its own /dev/shm: its open references carry a different device.
	otherNS := writeShmProcess(t, procRoot, 21, "/usr/bin/sidecar\x00")
	addShmMountNS(t, otherNS, "mnt:[2]")
	addShmFD(t, otherNS, "3", "/dev/shm/ipc")
	stubShmDeviceOf(t, map[string]string{"/21/": "0:99"})

	want := `pid 20 "worker" (fd)`
	if got := describeShmHolders(procRoot, shmMountPath); got != want {
		t.Errorf("describeShmHolders() = %q, want %q", got, want)
	}
}

// A process that opened /dev/shm here and then entered another mount
// namespace keeps the mount pinned through its open file: the device of its
// fd target is this tmpfs, and it must stay in the report.
func TestDescribeShmHoldersRetainsCrossNamespaceHolders(t *testing.T) {
	procRoot := t.TempDir()
	writeShmMountInfo(t, procRoot, "0:42")
	if err := os.MkdirAll(filepath.Join(procRoot, "self", "ns"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("mnt:[1]", filepath.Join(procRoot, "self", "ns", "mnt")); err != nil {
		t.Fatal(err)
	}

	jumped := writeShmProcess(t, procRoot, 20, "/usr/bin/worker\x00")
	addShmMountNS(t, jumped, "mnt:[2]")
	addShmFD(t, jumped, "3", "/dev/shm/ipc")
	stubShmDeviceOf(t, map[string]string{"/20/fd/3": "0:42"})

	want := `pid 20 "worker" (fd)`
	if got := describeShmHolders(procRoot, shmMountPath); got != want {
		t.Errorf("describeShmHolders() = %q, want %q", got, want)
	}
}

// maps prints the device zero-padded hexadecimal where mountinfo prints
// decimal: a maps-only cross-namespace holder reads 00:2a for this 0:42
// tmpfs, and must be retained; a different device is not.
func TestDescribeShmHoldersRetainsCrossNamespaceMapsOnlyHolders(t *testing.T) {
	procRoot := t.TempDir()
	writeShmMountInfo(t, procRoot, "0:42")
	if err := os.MkdirAll(filepath.Join(procRoot, "self", "ns"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("mnt:[1]", filepath.Join(procRoot, "self", "ns", "mnt")); err != nil {
		t.Fatal(err)
	}

	ours := writeShmProcess(t, procRoot, 20, "/usr/bin/worker\x00")
	addShmMountNS(t, ours, "mnt:[2]")
	writeShmMapsDevice(t, ours, "00:2a", "/dev/shm/ipc")

	theirs := writeShmProcess(t, procRoot, 21, "/usr/bin/sidecar\x00")
	addShmMountNS(t, theirs, "mnt:[2]")
	writeShmMapsDevice(t, theirs, "00:2b", "/dev/shm/other")

	want := `pid 20 "worker" (mmap)`
	if got := describeShmHolders(procRoot, shmMountPath); got != want {
		t.Errorf("describeShmHolders() = %q, want %q", got, want)
	}
}

func writeShmMapsDevice(t *testing.T, processDir, device string, paths ...string) {
	t.Helper()
	var contents strings.Builder
	for i, path := range paths {
		fmt.Fprintf(&contents, "7f000000-7f001000 rw-s 00000000 %s %d %s\n", device, i+100, path)
	}
	if err := os.WriteFile(filepath.Join(processDir, "maps"), []byte(contents.String()), 0600); err != nil {
		t.Fatal(err)
	}
}

func writeShmMountInfo(t *testing.T, procRoot, device string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(procRoot, "self"), 0700); err != nil {
		t.Fatal(err)
	}
	line := fmt.Sprintf("36 35 %s / /dev/shm rw,nosuid,nodev - tmpfs shm rw,uid=0\n", device)
	if err := os.WriteFile(filepath.Join(procRoot, "self", "mountinfo"), []byte(line), 0600); err != nil {
		t.Fatal(err)
	}
}

func stubShmDeviceOf(t *testing.T, devices map[string]string) {
	t.Helper()
	original := shmDeviceOf
	t.Cleanup(func() { shmDeviceOf = original })
	shmDeviceOf = func(path string) string {
		for fragment, device := range devices {
			if strings.Contains(path, fragment) {
				return device
			}
		}
		return ""
	}
}

func TestDescribeShmHoldersBoundsOutput(t *testing.T) {
	procRoot := t.TempDir()
	for pid := 7; pid >= 1; pid-- {
		processDir := writeShmProcess(t, procRoot, pid, "/usr/bin/worker\x00--secret\x00")
		addShmFD(t, processDir, "3", "/dev/shm/ipc")
	}

	want := "pid 1 \"worker\" (fd); pid 2 \"worker\" (fd); pid 3 \"worker\" (fd); " +
		"pid 4 \"worker\" (fd); pid 5 \"worker\" (fd); 2 more"
	if got := describeShmHolders(procRoot, shmMountPath); got != want {
		t.Errorf("describeShmHolders() = %q, want %q", got, want)
	}
}

func TestDescribeShmHoldersSkipsUnusableProcessEntries(t *testing.T) {
	procRoot := t.TempDir()
	processDir := filepath.Join(procRoot, "20")
	if err := os.MkdirAll(processDir, 0700); err != nil {
		t.Fatal(err)
	}
	// No status file: the process may have exited before it could be inspected.
	addShmFD(t, processDir, "3", "/dev/shm/ipc")
	if got := describeShmHolders(procRoot, shmMountPath); got != "none identified" {
		t.Errorf("describeShmHolders() = %q, want none identified", got)
	}

	missingRoot := filepath.Join(procRoot, "missing")
	if got := describeShmHolders(missingRoot, shmMountPath); !strings.Contains(got, "diagnostics unavailable") {
		t.Errorf("describeShmHolders(missing proc) = %q, want diagnostics unavailable", got)
	}
}

func TestShmExecutableNameIsBounded(t *testing.T) {
	procRoot := t.TempDir()
	processDir := writeShmProcess(t, procRoot, 20, "\x00--secret\x00")
	if err := os.Remove(filepath.Join(processDir, "exe")); err != nil {
		t.Fatal(err)
	}
	name := strings.Repeat("x", 100)
	if err := os.Symlink("/usr/bin/"+name, filepath.Join(processDir, "exe")); err != nil {
		t.Fatal(err)
	}

	got := shmExecutableName(procRoot, 20)
	if strings.Contains(got, name) || strings.Contains(got, "--secret") {
		t.Fatalf("executable name was not bounded or leaked arguments: %q", got)
	}
	if want := strings.Repeat("x", maxShmExecutableSize) + "..."; got != want {
		t.Errorf("shmExecutableName() = %q, want %q", got, want)
	}
}

func writeShmProcess(t *testing.T, procRoot string, pid int, cmdline string) string {
	t.Helper()
	processDir := filepath.Join(procRoot, strconv.Itoa(pid))
	if err := os.MkdirAll(processDir, 0700); err != nil {
		t.Fatal(err)
	}
	status := fmt.Sprintf("PPid:\t0\nNSpid:\t%d\n", pid)
	if err := os.WriteFile(filepath.Join(processDir, "status"), []byte(status), 0600); err != nil {
		t.Fatal(err)
	}
	if cmdline != "" {
		if err := os.WriteFile(filepath.Join(processDir, "cmdline"), []byte(cmdline), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("/usr/bin/worker", filepath.Join(processDir, "exe")); err != nil {
		t.Fatal(err)
	}
	return processDir
}

func addShmMountNS(t *testing.T, processDir, namespace string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(processDir, "ns"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(namespace, filepath.Join(processDir, "ns", "mnt")); err != nil {
		t.Fatal(err)
	}
}

func addShmFD(t *testing.T, processDir, fd, target string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(processDir, "fd"), 0700); err != nil {
		t.Fatal(err)
	}
	addShmLink(t, processDir, filepath.Join("fd", fd), target)
}

func addShmLink(t *testing.T, processDir, name, target string) {
	t.Helper()
	if err := os.Symlink(target, filepath.Join(processDir, name)); err != nil {
		t.Fatal(err)
	}
}

func writeShmMaps(t *testing.T, processDir string, paths ...string) {
	t.Helper()
	var contents strings.Builder
	for i, path := range paths {
		fmt.Fprintf(&contents, "7f000000-7f001000 rw-s 00000000 00:01 %d %s\n", i+100, path)
	}
	if err := os.WriteFile(filepath.Join(processDir, "maps"), []byte(contents.String()), 0600); err != nil {
		t.Fatal(err)
	}
}
