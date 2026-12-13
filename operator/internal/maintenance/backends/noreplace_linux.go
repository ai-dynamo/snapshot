// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package backends

import "golang.org/x/sys/unix"

// renameNoReplace renames oldpath to newpath and fails with an error that
// wraps `os.ErrExist` when newpath exists. The check and the rename are one
// atomic step.
func renameNoReplace(oldpath, newpath string) error {
	return unix.Renameat2(unix.AT_FDCWD, oldpath, unix.AT_FDCWD, newpath, unix.RENAME_NOREPLACE)
}
