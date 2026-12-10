// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package podcontract

import (
	"testing"

	"k8s.io/utils/ptr"
)

func TestRestoreFailurePolicyFromAnnotations(t *testing.T) {
	// The valid values come from the constants, as the parser's switch does.
	failValue := string(RestoreFailurePolicyFail)
	coldStartValue := string(RestoreFailurePolicyColdStart)
	tests := []struct {
		name       string
		value      *string
		wantPolicy RestoreFailurePolicy
		wantErr    bool
	}{
		{name: "absent", wantPolicy: RestoreFailurePolicyFail},
		{name: "fail", value: ptr.To(failValue), wantPolicy: RestoreFailurePolicyFail},
		{name: "cold-start", value: ptr.To(coldStartValue), wantPolicy: RestoreFailurePolicyColdStart},
		{name: "surrounding space", value: ptr.To(" " + coldStartValue + " "), wantPolicy: RestoreFailurePolicyColdStart},
		{name: "empty", value: ptr.To(""), wantPolicy: RestoreFailurePolicyFail, wantErr: true},
		{name: "other case", value: ptr.To("Cold-Start"), wantPolicy: RestoreFailurePolicyFail, wantErr: true},
		{name: "underscore", value: ptr.To("cold_start"), wantPolicy: RestoreFailurePolicyFail, wantErr: true},
		{name: "enabled", value: ptr.To("enabled"), wantPolicy: RestoreFailurePolicyFail, wantErr: true},
		{name: "true", value: ptr.To("true"), wantPolicy: RestoreFailurePolicyFail, wantErr: true},
		{name: "trailing text", value: ptr.To("cold-start,fail"), wantPolicy: RestoreFailurePolicyFail, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			annotations := map[string]string{}
			if test.value != nil {
				annotations[RestoreFailurePolicyAnnotation] = *test.value
			}
			policy, err := RestoreFailurePolicyFromAnnotations(annotations)
			if (err != nil) != test.wantErr {
				t.Fatalf("RestoreFailurePolicyFromAnnotations() error = %v, wantErr %v", err, test.wantErr)
			}
			if policy != test.wantPolicy {
				t.Fatalf("RestoreFailurePolicyFromAnnotations() = %q, want %q", policy, test.wantPolicy)
			}
		})
	}

	if policy, err := RestoreFailurePolicyFromAnnotations(nil); policy != RestoreFailurePolicyFail || err != nil {
		t.Fatalf("nil annotations = %q, error %v", policy, err)
	}
}
