// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// fakeContainer lays out procRoot/<pid>/root/tmp, as the agent sees a
// container through /host/proc, and returns procRoot, the PID and the restore
// sentinel directory, which it does not create. The PID is arbitrary: nothing
// reads the real /proc.
func fakeContainer(t *testing.T) (procRoot string, pid int, sentinelDir string) {
	t.Helper()
	procRoot = t.TempDir()
	pid = 4242
	sentinelDir = filepath.Join(procRoot, "4242", "root", "tmp", "snapshot-restore")
	if err := os.MkdirAll(filepath.Dir(sentinelDir), 0o1777); err != nil {
		t.Fatal(err)
	}
	return procRoot, pid, sentinelDir
}

func readSentinel(t *testing.T, path string) string {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("sentinel not found: %v", err)
	}
	if !info.Mode().IsRegular() {
		t.Fatalf("sentinel %s is %v, not a regular file", path, info.Mode())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestWriteRestoreSentinelCreatesAndOverwrites(t *testing.T) {
	procRoot, pid, sentinelDir := fakeContainer(t)

	for _, contents := range []string{"pid=1\n", "pid=2\n"} {
		if err := writeRestoreSentinel(procRoot, pid, "restore-complete", []byte(contents)); err != nil {
			t.Fatalf("writeRestoreSentinel: %v", err)
		}
		if got := readSentinel(t, filepath.Join(sentinelDir, "restore-complete")); got != contents {
			t.Errorf("sentinel = %q, want %q", got, contents)
		}
	}
	entries, err := os.ReadDir(sentinelDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Errorf("sentinel dir has %d entries, want only the sentinel", len(entries))
	}
}

// An image without /tmp gets one, open to every user as /tmp normally is.
func TestWriteRestoreSentinelCreatesTmp(t *testing.T) {
	procRoot, pid, sentinelDir := fakeContainer(t)
	tmp := filepath.Dir(sentinelDir)
	if err := os.Remove(tmp); err != nil {
		t.Fatal(err)
	}

	if err := writeRestoreSentinel(procRoot, pid, "restore-complete", []byte("pid=1\n")); err != nil {
		t.Fatalf("writeRestoreSentinel: %v", err)
	}

	info, err := os.Stat(tmp)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode() & (os.ModePerm | os.ModeSticky); got != os.ModePerm|os.ModeSticky {
		t.Errorf("/tmp mode = %v, want drwxrwxrwt", info.Mode())
	}
	if got := readSentinel(t, filepath.Join(sentinelDir, "restore-complete")); got != "pid=1\n" {
		t.Errorf("sentinel = %q, want %q", got, "pid=1\n")
	}
}

// Existing entries in the sentinel directory are replaced, not written into.
func TestWriteRestoreSentinelReplacesExistingEntries(t *testing.T) {
	for name, entry := range map[string]string{
		"a temporary name": ".restore-complete.tmp",
		"the final name":   "restore-complete",
	} {
		t.Run(name, func(t *testing.T) {
			procRoot, pid, sentinelDir := fakeContainer(t)
			if err := os.Mkdir(sentinelDir, 0o755); err != nil {
				t.Fatal(err)
			}
			target := filepath.Join(t.TempDir(), "target")
			if err := os.WriteFile(target, []byte("original\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, filepath.Join(sentinelDir, entry)); err != nil {
				t.Fatal(err)
			}

			if err := writeRestoreSentinel(procRoot, pid, "restore-complete", []byte("pid=42\n")); err != nil {
				t.Fatalf("writeRestoreSentinel: %v", err)
			}

			if got, _ := os.ReadFile(target); string(got) != "original\n" {
				t.Errorf("link target = %q, want it unchanged", got)
			}
			if got := readSentinel(t, filepath.Join(sentinelDir, "restore-complete")); got != "pid=42\n" {
				t.Errorf("sentinel = %q, want %q", got, "pid=42\n")
			}
		})
	}
}

// /tmp resolves inside the container's root.
func TestWriteRestoreSentinelResolvesInContainerRoot(t *testing.T) {
	procRoot, pid, sentinelDir := fakeContainer(t)
	tmp := filepath.Dir(sentinelDir)
	root := filepath.Dir(tmp)
	if err := os.Remove(tmp); err != nil {
		t.Fatal(err)
	}
	inRoot := filepath.Join(root, "elsewhere")
	if err := os.Mkdir(inRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	// An absolute link resolves against the container's root.
	if err := os.Symlink("/elsewhere", tmp); err != nil {
		t.Fatal(err)
	}

	if err := writeRestoreSentinel(procRoot, pid, "restore-failed", []byte("x\n")); err != nil {
		t.Fatalf("writeRestoreSentinel: %v", err)
	}

	if got := readSentinel(t, filepath.Join(inRoot, "snapshot-restore", "restore-failed")); got != "x\n" {
		t.Errorf("sentinel = %q, want %q", got, "x\n")
	}
}

// The container can plant a link at the sentinel directory. It must not lead
// a write anywhere else.
func TestWriteRestoreSentinelRefusesSymlinkedSentinelDir(t *testing.T) {
	procRoot, pid, sentinelDir := fakeContainer(t)
	elsewhere := t.TempDir()
	if err := os.Symlink(elsewhere, sentinelDir); err != nil {
		t.Fatal(err)
	}

	if err := writeRestoreSentinel(procRoot, pid, "restore-complete", nil); err == nil {
		t.Fatal("expected an error for a symlinked sentinel directory")
	}
	if entries, _ := os.ReadDir(elsewhere); len(entries) != 0 {
		t.Fatalf("wrote through the link: %v", entries)
	}
}

func TestWriteRestoreSentinelErrors(t *testing.T) {
	procRoot, pid, _ := fakeContainer(t)
	for name, tc := range map[string]struct {
		pid  int
		name string
	}{
		"PID 0":              {pid: 0, name: "restore-complete"},
		"negative PID":       {pid: -1, name: "restore-complete"},
		"no such container":  {pid: pid + 1, name: "restore-complete"},
		"a path, not a name": {pid: pid, name: "../restore-complete"},
	} {
		t.Run(name, func(t *testing.T) {
			if err := writeRestoreSentinel(procRoot, tc.pid, tc.name, nil); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func TestRestoreSentinelExists(t *testing.T) {
	procRoot, pid, sentinelDir := fakeContainer(t)
	check := func(wantExists, wantErr bool) {
		t.Helper()
		exists, err := restoreSentinelExists(procRoot, pid, podcontract.RestoreSentinelDirPath, "restore-complete")
		if (err != nil) != wantErr {
			t.Fatalf("err = %v, want error %v", err, wantErr)
		}
		if exists != wantExists {
			t.Fatalf("exists = %v, want %v", exists, wantExists)
		}
	}

	check(false, false) // no sentinel directory

	if err := os.Mkdir(sentinelDir, 0o755); err != nil {
		t.Fatal(err)
	}
	check(false, false) // nothing in it

	path := filepath.Join(sentinelDir, "restore-complete")
	if err := os.Symlink(filepath.Join(t.TempDir(), "anything"), path); err != nil {
		t.Fatal(err)
	}
	check(false, true) // not a regular file

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	check(true, false)
}

func TestRestoreSentinelExistsWithoutTmp(t *testing.T) {
	procRoot, pid, sentinelDir := fakeContainer(t)
	if err := os.Remove(filepath.Dir(sentinelDir)); err != nil {
		t.Fatal(err)
	}
	exists, err := restoreSentinelExists(procRoot, pid, podcontract.RestoreSentinelDirPath, "restore-complete")
	if err != nil || exists {
		t.Fatalf("restoreSentinelExists = %v, %v; want no sentinel and no error", exists, err)
	}
}

// A container that is gone is an error, not a missing sentinel.
func TestRestoreSentinelExistsWithoutContainer(t *testing.T) {
	procRoot, pid, _ := fakeContainer(t)
	if _, err := restoreSentinelExists(procRoot, pid+1, podcontract.RestoreSentinelDirPath, "restore-complete"); err == nil {
		t.Fatal("expected an error for a container that is gone")
	}
}

// Agents before v0.4.0 wrote their results on the control volume, a directory
// at the container's root.
func TestRestoreSentinelExistsInTheControlVolume(t *testing.T) {
	procRoot, pid, _ := fakeContainer(t)
	controlDir := filepath.Join(procRoot, "4242", "root", "snapshot-control")
	if err := os.Mkdir(controlDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(controlDir, "restore-failed"), nil, 0o644); err != nil {
		t.Fatal(err)
	}

	exists, err := restoreSentinelExists(procRoot, pid, podcontract.SnapshotControlMountPath, "restore-failed")
	if err != nil || !exists {
		t.Fatalf("restoreSentinelExists = %v, %v; want the sentinel", exists, err)
	}
	exists, err = restoreSentinelExists(procRoot, pid, podcontract.RestoreSentinelDirPath, "restore-failed")
	if err != nil || exists {
		t.Fatalf("restoreSentinelExists in %s = %v, %v; want no sentinel", podcontract.RestoreSentinelDirPath, exists, err)
	}
}

func TestRestoreSentinelExistsRejectsADirectoryThatIsNotAbsolute(t *testing.T) {
	procRoot, pid, _ := fakeContainer(t)
	for _, dir := range []string{"", "/", "tmp/snapshot-restore", "/tmp/../tmp/snapshot-restore"} {
		if _, err := restoreSentinelExists(procRoot, pid, dir, "restore-complete"); err == nil {
			t.Errorf("restoreSentinelExists(%q) = no error, want one", dir)
		}
	}
}
