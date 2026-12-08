// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nsmount

import (
	"fmt"
	"path/filepath"
	"slices"
)

// LoaderCommand returns the path and argv that run the bundled binary under
// the bundled loader: `<bundle>/libc/<loader> --library-path <bundle>/libc:<bundle>/lib
// <bundle>/<binary> args...`. argv[0] is the loader path.
//
// Naming the loader keeps the kernel from consulting the binary's PT_INTERP,
// which inside a placeholder resolves to the placeholder's own loader and
// glibc. libc/ comes first on the library path so the loader and its glibc
// stay a matched pair; see the bundle layout comment in injector.go.
//
// bundleDir must be absolute. There is deliberately no PATH fallback: a lookup
// inside the placeholder would find the placeholder's own binary.
func LoaderCommand(bundleDir, binary string, args ...string) (string, []string, error) {
	if !filepath.IsAbs(bundleDir) {
		return "", nil, fmt.Errorf("bundle dir must be an absolute path, got %q", bundleDir)
	}
	libcDir := filepath.Join(bundleDir, BundleLibcDir)
	loader := filepath.Join(libcDir, BundleLoader)
	argv := append([]string{
		loader,
		"--library-path", libcDir + ":" + filepath.Join(bundleDir, BundleLibDir),
		filepath.Join(bundleDir, binary),
	}, args...)
	return loader, argv, nil
}

// IsShim reports whether name, the base name nsrestore was started under, is
// one of the bundle's shims.
func IsShim(name string) bool {
	return slices.Contains(BundleShims, name)
}

// ShimCommand resolves a shim to the loader command for the bundled binary of
// the same name. executable is the resolved path of the running nsrestore
// (os.Executable), which sits in the bundle root; name is the base name it was
// started under. The argv[0] criu passes is not used to find the bundle:
// criu starts tar from PATH, so its argv[0] is the bare name "tar".
func ShimCommand(executable, name string, args []string) (string, []string, error) {
	if !IsShim(name) {
		return "", nil, fmt.Errorf("%q is not a bundle shim", name)
	}
	return LoaderCommand(filepath.Dir(executable), name, args...)
}
