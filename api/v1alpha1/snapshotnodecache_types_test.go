// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"encoding/json"
	"testing"
)

func TestNodeCacheInitializationSurvivesEmptyStatusList(t *testing.T) {
	var status SnapshotNodeCacheStatus
	if err := json.Unmarshal([]byte(`{"initialized":true}`), &status); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(status)
	if err != nil || !status.Initialized || string(data) != `{"initialized":true}` {
		t.Fatalf("unexpected cache status %s, err %v", data, err)
	}
}
