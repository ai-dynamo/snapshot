// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package executor

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	"github.com/go-logr/logr/testr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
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
					if len(calls) > 1 {
						return nil
					}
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

const selinuxLSMProfile = "selinux:system_u:system_r:container_t:s0:c14,c29"

// fakeSELinux stands in for criu.ExposeLSMForRestore. Its undo hides SELinux
// once, as the real one does.
type fakeSELinux struct {
	exposeErr error
	profile   string
	visible   bool
}

func (f *fakeSELinux) expose(profile string, _ logr.Logger) (func() error, error) {
	f.profile = profile
	if f.exposeErr != nil {
		return nil, f.exposeErr
	}
	f.visible = true
	return sync.OnceValue(func() error {
		f.visible = false
		return nil
	}), nil
}

// stubCRIURestore replaces the LSM and CRIU calls of runCRIURestore for one
// test. runCRIU gets the pre-restore hook that CRIU would call.
func stubCRIURestore(t *testing.T, selinux *fakeSELinux, runCRIU func(preRestore func() error) (int32, error)) {
	t.Helper()
	originalExpose, originalRestore := exposeLSMForRestoreFunc, executeCRIURestoreFunc
	t.Cleanup(func() { exposeLSMForRestoreFunc, executeCRIURestoreFunc = originalExpose, originalRestore })
	exposeLSMForRestoreFunc = selinux.expose
	executeCRIURestoreFunc = func(_ *criurpc.CriuOpts, _ *types.CheckpointManifest, _, _ string,
		preRestore func() error, _ logr.Logger) (int32, func() error, time.Duration, time.Duration, error) {
		pid, err := runCRIU(preRestore)
		return pid, func() error { return nil }, 0, 0, err
	}
}

func runSELinuxRestore(t *testing.T) (int32, error) {
	t.Helper()
	pid, _, _, _, err := runCRIURestore(&criurpc.CriuOpts{}, &types.CheckpointManifest{},
		RestoreOptions{LSMProfile: selinuxLSMProfile}, testr.New(t))
	return pid, err
}

// CRIU starts with SELinux visible, and its pre-restore hook hides SELinux
// before any restored process exists.
func TestRunCRIURestoreShowsSELinuxUntilPreRestore(t *testing.T) {
	selinux := &fakeSELinux{}
	stubCRIURestore(t, selinux, func(preRestore func() error) (int32, error) {
		if !selinux.visible {
			t.Error("CRIU started without SELinux visible")
		}
		if err := preRestore(); err != nil {
			return 0, err
		}
		if selinux.visible {
			t.Error("SELinux is still visible after the pre-restore hook")
		}
		return 42, nil
	})

	pid, err := runSELinuxRestore(t)
	if err != nil {
		t.Fatalf("runCRIURestore: %v", err)
	}
	if pid != 42 || selinux.profile != selinuxLSMProfile {
		t.Fatalf("pid %d, profile %q; want 42, %q", pid, selinux.profile, selinuxLSMProfile)
	}
}

// The restore fails at the CRIU step, with SELinux hidden again, when SELinux
// cannot be shown to CRIU or CRIU refuses the SELinux label before its
// pre-restore hook.
func TestRunCRIURestoreFailsWithoutSELinux(t *testing.T) {
	for name, tc := range map[string]struct {
		exposeErr, criuErr error
	}{
		"SELinux cannot be shown to CRIU": {exposeErr: errors.New("mount selinuxfs at /sys/fs/selinux: no such device")},
		"CRIU refuses the SELinux label":  {criuErr: errors.New("selinux LSM specified but selinux not supported by kernel")},
	} {
		t.Run(name, func(t *testing.T) {
			selinux := &fakeSELinux{exposeErr: tc.exposeErr}
			criuRan := false
			stubCRIURestore(t, selinux, func(func() error) (int32, error) {
				criuRan = true
				return 0, tc.criuErr
			})

			_, err := runSELinuxRestore(t)
			want := cmp.Or(tc.exposeErr, tc.criuErr)
			if StepOf(err) != StepRestoreCRIU || !errors.Is(err, want) {
				t.Fatalf("runCRIURestore = %v, want %v at step %q", err, want, StepRestoreCRIU)
			}
			if wantRan := tc.exposeErr == nil; criuRan != wantRan {
				t.Errorf("CRIU ran: %t, want %t", criuRan, wantRan)
			}
			if selinux.visible {
				t.Error("SELinux is still visible after the failed restore")
			}
		})
	}
}
