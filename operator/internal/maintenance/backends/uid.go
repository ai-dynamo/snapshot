// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package backends

import "regexp"

// contentUIDPattern is the form of a Kubernetes UID: the name of the directory of a content.
var contentUIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// IsContentUID reports whether name has the form of a content UID. A sweep deletes only such a name.
func IsContentUID(name string) bool {
	return contentUIDPattern.MatchString(name)
}
