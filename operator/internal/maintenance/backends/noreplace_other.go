// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//go:build !linux

package backends

import "syscall"

// renameNoReplace is not available outside Linux, so the caller fails closed.
func renameNoReplace(string, string) error {
	return syscall.ENOTSUP
}
