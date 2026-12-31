// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nsmount

import (
	"slices"
	"testing"
)

func TestLoaderCommand(t *testing.T) {
	t.Run("runs the bundled binary under the bundled loader", func(t *testing.T) {
		loader, argv, err := LoaderCommand("/tmp/snapshot-binaries", BundleCRIU, "swrk", "3")
		if err != nil {
			t.Fatalf("LoaderCommand: %v", err)
		}
		wantLoader := "/tmp/snapshot-binaries/libc/" + BundleLoader
		if loader != wantLoader {
			t.Fatalf("loader = %q, want %q", loader, wantLoader)
		}
		want := []string{
			wantLoader,
			"--library-path", "/tmp/snapshot-binaries/libc:/tmp/snapshot-binaries/lib",
			"/tmp/snapshot-binaries/criu",
			"swrk", "3",
		}
		if !slices.Equal(argv, want) {
			t.Fatalf("argv = %q, want %q", argv, want)
		}
	})

	t.Run("a non-absolute bundle dir is rejected", func(t *testing.T) {
		for _, bundleDir := range []string{"", "snapshot-binaries", "./rel"} {
			if _, _, err := LoaderCommand(bundleDir, BundleTar); err == nil {
				t.Fatalf("LoaderCommand(%q) should fail", bundleDir)
			}
		}
	})
}

func TestShimCommand(t *testing.T) {
	t.Run("each shim resolves to the bundled binary of its name", func(t *testing.T) {
		for _, name := range BundleShims {
			_, argv, err := ShimCommand("/tmp/snapshot-binaries/nsrestore", name, []string{"--version"})
			if err != nil {
				t.Fatalf("ShimCommand(%q): %v", name, err)
			}
			want := []string{
				"/tmp/snapshot-binaries/libc/" + BundleLoader,
				"--library-path", "/tmp/snapshot-binaries/libc:/tmp/snapshot-binaries/lib",
				"/tmp/snapshot-binaries/" + name,
				"--version",
			}
			if !slices.Equal(argv, want) {
				t.Fatalf("argv for %q = %q, want %q", name, argv, want)
			}
		}
	})

	t.Run("names that are not shims are rejected", func(t *testing.T) {
		for _, name := range []string{"nsrestore", "cuda-checkpoint-helper", "sh", ""} {
			if IsShim(name) {
				t.Fatalf("IsShim(%q) = true", name)
			}
			if _, _, err := ShimCommand("/tmp/snapshot-binaries/nsrestore", name, nil); err == nil {
				t.Fatalf("ShimCommand(%q) should fail", name)
			}
		}
	})

	t.Run("a relative executable path is rejected", func(t *testing.T) {
		if _, _, err := ShimCommand("nsrestore", BundleTar, nil); err == nil {
			t.Fatal("ShimCommand with a relative executable should fail")
		}
	})
}
