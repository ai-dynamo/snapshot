// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
)

// TestMain lets the test binary stand in for nsrestore behind a shim symlink,
// the way the bundle starts it.
func TestMain(m *testing.M) {
	if name := filepath.Base(os.Args[0]); nsmount.IsShim(name) {
		runShim(name, os.Args[1:])
	}
	os.Exit(m.Run())
}

func TestUseInjectedBundle(t *testing.T) {
	t.Setenv("PATH", "/usr/bin:/bin")
	t.Setenv("LD_LIBRARY_PATH", "/opt/lib")
	if err := useInjectedBundle("/tmp/snapshot-binaries"); err != nil {
		t.Fatalf("useInjectedBundle: %v", err)
	}
	// shim/ must come first: criu starts tar and ip from PATH, and the copies
	// in the bundle root would run under the placeholder's loader.
	if got, want := os.Getenv("PATH"), "/tmp/snapshot-binaries/shim:/tmp/snapshot-binaries:/usr/bin:/bin"; got != want {
		t.Fatalf("PATH = %q, want %q", got, want)
	}
	// lib/ stays off LD_LIBRARY_PATH: the placeholder's own binaries inherit
	// it and would load the bundle's libraries instead of theirs.
	if got, want := os.Getenv("LD_LIBRARY_PATH"), "/opt/lib"; got != want {
		t.Fatalf("LD_LIBRARY_PATH = %q, want the inherited %q only", got, want)
	}
}

// shimBundle lays out a bundle whose nsrestore is this test binary and whose
// loader is a script that prints the argv it got, one argument per line.
func shimBundle(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, sub := range []string{nsmount.BundleLibcDir, nsmount.BundleLibDir, nsmount.BundleShimDir} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	src, err := os.Open(self)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	dst, err := os.OpenFile(filepath.Join(dir, "nsrestore"), os.O_CREATE|os.O_WRONLY, 0o755)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(dst, src); err != nil {
		t.Fatal(err)
	}
	if err := dst.Close(); err != nil {
		t.Fatal(err)
	}
	for _, name := range nsmount.BundleShims {
		if err := os.Symlink("../nsrestore", filepath.Join(dir, nsmount.BundleShimDir, name)); err != nil {
			t.Fatal(err)
		}
	}
	loader := "#!/bin/sh\nfor a in \"$0\" \"$@\"; do printf '%s\\n' \"$a\"; done\n"
	if err := os.WriteFile(filepath.Join(dir, nsmount.BundleLibcDir, nsmount.BundleLoader), []byte(loader), 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestShimRunsBundledBinaryUnderLoader(t *testing.T) {
	dir := shimBundle(t)
	wantPrefix := func(name string) []string {
		return []string{
			filepath.Join(dir, "libc", nsmount.BundleLoader),
			"--library-path", filepath.Join(dir, "libc") + ":" + filepath.Join(dir, "lib"),
			filepath.Join(dir, name),
		}
	}

	t.Run("as go-criu starts criu, by absolute path", func(t *testing.T) {
		out, err := exec.Command(filepath.Join(dir, "shim", "criu"), "swrk", "3").Output()
		if err != nil {
			t.Fatalf("shim criu: %v", err)
		}
		want := append(wantPrefix("criu"), "swrk", "3")
		if got := strings.Split(strings.TrimSuffix(string(out), "\n"), "\n"); !slices.Equal(got, want) {
			t.Fatalf("loader argv = %q, want %q", got, want)
		}
	})

	t.Run("as criu starts tar, by bare name from PATH", func(t *testing.T) {
		t.Setenv("PATH", filepath.Join(dir, "shim")+":"+dir+":/usr/bin:/bin")
		out, err := exec.Command("tar", "--extract", "-f", "-").Output()
		if err != nil {
			t.Fatalf("shim tar: %v", err)
		}
		want := append(wantPrefix("tar"), "--extract", "-f", "-")
		if got := strings.Split(strings.TrimSuffix(string(out), "\n"), "\n"); !slices.Equal(got, want) {
			t.Fatalf("loader argv = %q, want %q", got, want)
		}
	})

	t.Run("a missing loader fails with status 127", func(t *testing.T) {
		if err := os.Remove(filepath.Join(dir, "libc", nsmount.BundleLoader)); err != nil {
			t.Fatal(err)
		}
		out, err := exec.Command(filepath.Join(dir, "shim", "ip"), "-V").CombinedOutput()
		exitErr, ok := err.(*exec.ExitError)
		if !ok || exitErr.ExitCode() != 127 {
			t.Fatalf("err = %v, want exit status 127", err)
		}
		if !strings.Contains(string(out), "cannot run bundled ip") {
			t.Fatalf("output = %q, want the shim's error", out)
		}
	})
}
