// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package podcontract

import (
	"fmt"
	"strings"
)

// RestoreFailurePolicyAnnotation sets what happens to a restore Pod when its
// restore fails. Its value is a RestoreFailurePolicy. Without it, a failed
// restore ends the container, as it always has.
const RestoreFailurePolicyAnnotation = "nvidia.com/restore-failure-policy"

// RestoreFailurePolicy is what a restore Pod asks for when its restore fails.
type RestoreFailurePolicy string

const (
	// RestoreFailurePolicyFail is the default: a failed restore ends the
	// container.
	RestoreFailurePolicyFail RestoreFailurePolicy = "fail"
	// RestoreFailurePolicyColdStart starts the container's own command in
	// place after a failed restore that can cold start.
	RestoreFailurePolicyColdStart RestoreFailurePolicy = "cold-start"
)

// RestoreFailurePolicyFromAnnotations returns the policy a restore Pod sets. An
// absent annotation gives RestoreFailurePolicyFail. A value that is not a
// policy also gives RestoreFailurePolicyFail, with an error that the caller
// logs, because the agent cannot reject the Pod and a typo must never turn a
// cold start on.
func RestoreFailurePolicyFromAnnotations(annotations map[string]string) (RestoreFailurePolicy, error) {
	raw, found := annotations[RestoreFailurePolicyAnnotation]
	if !found {
		return RestoreFailurePolicyFail, nil
	}
	switch policy := RestoreFailurePolicy(strings.TrimSpace(raw)); policy {
	case RestoreFailurePolicyFail, RestoreFailurePolicyColdStart:
		return policy, nil
	default:
		return RestoreFailurePolicyFail, fmt.Errorf("%s value %q must be %q or %q; the restore fails as usual",
			RestoreFailurePolicyAnnotation, raw, RestoreFailurePolicyFail, RestoreFailurePolicyColdStart)
	}
}
