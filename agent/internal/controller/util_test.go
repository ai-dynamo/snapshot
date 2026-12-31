// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"strings"
	"testing"
)

func TestTruncateUTF8(t *testing.T) {
	if got := truncateUTF8("abc", 3); got != "abc" {
		t.Fatalf("got %q", got)
	}
	if got := truncateUTF8("abcd", 3); got != "abc" {
		t.Fatalf("got %q", got)
	}
	// "é" is 2 bytes; a 3-byte limit must not keep half of the second rune.
	if got := truncateUTF8("éé", 3); got != "é" {
		t.Fatalf("got %q", got)
	}
	if got := truncateUTF8("é", 1); got != "" {
		t.Fatalf("got %q", got)
	}

	node := strings.Repeat("n", eventReportingInstanceLengthLimit+100)
	if got := truncateUTF8(node, eventReportingInstanceLengthLimit); len(got) != eventReportingInstanceLengthLimit {
		t.Fatalf("reporting instance not capped: len %d", len(got))
	}
}
