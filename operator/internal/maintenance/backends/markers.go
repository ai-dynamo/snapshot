// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package backends

import "fmt"

const (
	// MarkerOrigin names the cluster that created the directory of a content.
	MarkerOrigin = ".origin"
	// MarkerRetained keeps the directory of a content after its deletion.
	MarkerRetained = ".retained"

	// maxMarkerSize bounds what a read returns. A marker is a small JSON file.
	maxMarkerSize = 64 << 10
)

func validateMarkerName(name string) error {
	if name != MarkerOrigin && name != MarkerRetained {
		return fmt.Errorf("unknown marker %q", name)
	}
	return nil
}
