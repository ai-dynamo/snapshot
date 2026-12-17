// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
)

func TestBundledCRIUPath(t *testing.T) {
	layout := func(t *testing.T, shim, criu bool) string {
		t.Helper()
		dir := t.TempDir()
		if shim {
			if err := os.MkdirAll(filepath.Join(dir, nsmount.BundleShimDir), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("../nsrestore", filepath.Join(dir, nsmount.BundleShimDir, nsmount.BundleCRIU)); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "nsrestore"), nil, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		if criu {
			if err := os.WriteFile(filepath.Join(dir, nsmount.BundleCRIU), nil, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}

	t.Run("go-criu starts the shim, not criu itself", func(t *testing.T) {
		dir := layout(t, true, true)
		got, err := bundledCRIUPath(dir)
		if err != nil {
			t.Fatalf("bundledCRIUPath: %v", err)
		}
		if want := filepath.Join(dir, "shim", "criu"); got != want {
			t.Fatalf("criu path = %q, want %q", got, want)
		}
	})

	t.Run("a missing shim is an error", func(t *testing.T) {
		_, err := bundledCRIUPath(layout(t, false, true))
		if err == nil || !strings.Contains(err.Error(), "shim") {
			t.Fatalf("error = %v, want one naming the missing shim", err)
		}
	})

	t.Run("a missing criu behind the shim is an error", func(t *testing.T) {
		dir := layout(t, true, false)
		_, err := bundledCRIUPath(dir)
		if err == nil || !strings.Contains(err.Error(), filepath.Join(dir, "criu")+":") {
			t.Fatalf("error = %v, want one naming the missing criu", err)
		}
	})
}
