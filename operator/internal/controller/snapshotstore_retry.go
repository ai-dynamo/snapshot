// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import "time"

func (r *SnapshotStoreReconciler) nextRetry(name string) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failures == nil {
		r.failures = map[string]int{}
	}
	r.failures[name]++
	return retryDelay(r.failures[name])
}

func (r *SnapshotStoreReconciler) forget(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.failures, name)
}

func retryDelay(failures int) time.Duration {
	delay := storeRetryBase
	for i := 1; i < failures && delay < storeRetryMax; i++ {
		delay *= 2
	}
	return min(delay, storeRetryMax)
}
