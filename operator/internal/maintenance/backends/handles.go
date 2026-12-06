// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package backends

import "strings"

// handleSubpath returns the part of an artifact handle below the directory of
// the content, for example "containers/main" for
// "artifacts/<uid>/containers/main". It reports false for a handle that does
// not name a place below that directory, that has a "." or ".." segment, or
// that names a marker file. Such a handle is not the content's to delete.
func handleSubpath(contentUID, handle string) (string, bool) {
	rest, ok := strings.CutPrefix(handle, "artifacts/"+contentUID+"/")
	if !ok || rest == "" {
		return "", false
	}
	for _, segment := range strings.Split(rest, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return "", false
		}
	}
	if rest == MarkerOrigin || rest == MarkerRetained {
		return "", false
	}
	return rest, true
}
