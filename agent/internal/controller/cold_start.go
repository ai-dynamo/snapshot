// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import "github.com/ai-dynamo/snapshot/agent/internal/executor"

// coldStartable reports whether the container of a failed restore can run its
// own command in place. It is false when the attempt changed the container
// (ContainerChanged), or left something it could not undo (Cleanup).
//
// The NonRetryable boolean is ignored on purpose. NonRetryable is true when
// another restore attempt cannot succeed. A cold start does not retry the
// restore, so NonRetryable does not make it unsafe.
//
// This function does not check that the restore proxy is still PID 1. The
// caller must check that.
func coldStartable(f *executor.RestoreFailure) bool {
	return f != nil && !f.ContainerChanged && f.Cleanup == nil
}
