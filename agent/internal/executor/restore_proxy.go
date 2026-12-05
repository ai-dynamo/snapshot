// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

// CheckRestoreProxy returns an error unless the process with the given host
// PID is the restore proxy, running as PID 1 of its container. It is the check
// Restore makes before it changes anything, for a caller that must make it
// again later: a cold start is asked of the proxy, so it needs the proxy to
// still be there.
func CheckRestoreProxy(pid int) error {
	return checkRestoreProxy(pid)
}
