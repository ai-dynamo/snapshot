// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package podcontract

import (
	"fmt"
	"strconv"
	"strings"
)

// RestoreRetryLimitAnnotation overrides the node agent's
// restore.defaultRetryLimit for one restore Pod: how many more attempts a
// destination container gets after its first restore attempt fails. Its value
// is a non-negative integer, and 0 means one attempt.
const RestoreRetryLimitAnnotation = "nvidia.com/restore-retry-limit"

// RestoreRetryLimitFromAnnotations returns the retry limit a restore Pod sets.
// found is false when the annotation is absent, so the caller applies its
// default. A value that is not a non-negative integer is an error.
func RestoreRetryLimitFromAnnotations(annotations map[string]string) (limit int, found bool, err error) {
	raw, found := annotations[RestoreRetryLimitAnnotation]
	if !found {
		return 0, false, nil
	}
	limit, err = parseRestoreRetryLimit(raw)
	if err != nil {
		return 0, true, err
	}
	return limit, true, nil
}

func parseRestoreRetryLimit(raw string) (int, error) {
	limit, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 31)
	if err != nil {
		return 0, fmt.Errorf("%s value %q must be a non-negative integer: %w", RestoreRetryLimitAnnotation, raw, err)
	}
	return int(limit), nil
}
