// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package testclock

import (
	"bytes"
	"context"
	"runtime/pprof"
	"testing"
	"time"
)

// Within bounds a test operation and captures goroutines if its real-time
// watchdog expires. Cleanup joins the callback before the test exits.
func Within(t testing.TB) context.Context {
	const timeout = 20 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	done := make(chan struct{})
	dump := func() {
		var out bytes.Buffer
		if err := pprof.Lookup("goroutine").WriteTo(&out, 2); err != nil {
			t.Logf("write the deadline goroutine dump: %v", err)
		}
		t.Logf("test watchdog exceeded %s\n%s", timeout, &out)
	}
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		if ctx.Err() == context.DeadlineExceeded {
			dump()
		}
	})
	t.Cleanup(func() {
		if stop() {
			if ctx.Err() == context.DeadlineExceeded {
				dump()
			}
		} else {
			<-done
		}
		cancel()
	})
	return ctx
}
