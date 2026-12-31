// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package types

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
	"k8s.io/utils/ptr"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func validAgentConfig() *AgentConfig {
	return &AgentConfig{
		Storage: StorageSpec{
			Type:     "pvc",
			BasePath: "/checkpoints",
		},
		Restore: RestoreSpec{
			TimeoutSeconds: 60,
		},
		PageBroker: PageBrokerSpec{ControlSocketPath: "/pagebroker/control/pagebroker.sock"},
	}
}

// The key an admin flips in the ConfigMap has to be the key the agent reads,
// and an agent whose ConfigMap predates it has to keep the gate on.
func TestRestoreSpecParsesSkipCompatCheck(t *testing.T) {
	cases := map[string]bool{
		"restore:\n  skipCompatCheck: true\n":  true,
		"restore:\n  skipCompatCheck: false\n": false,
		"restore:\n  timeoutSeconds: 60\n":     false,
	}
	for document, want := range cases {
		cfg := &AgentConfig{}
		if err := yaml.Unmarshal([]byte(document), cfg); err != nil {
			t.Fatalf("unmarshal %q: %v", document, err)
		}
		if cfg.Restore.SkipCompatCheck != want {
			t.Errorf("%q parsed skipCompatCheck = %v, want %v", document, cfg.Restore.SkipCompatCheck, want)
		}
	}
}

func TestAgentConfigValidateRequiresFixedStorageBasePath(t *testing.T) {
	for _, basePath := range []string{"checkpoints", " /checkpoints ", "/checkpoints/../other", "/other"} {
		cfg := validAgentConfig()
		cfg.Storage.BasePath = basePath
		if err := cfg.Validate(); err == nil {
			t.Errorf("Validate accepted storage base path %q", basePath)
		}
	}
}

func TestStorageSpecParsesTheClaimNamesTheChartWrites(t *testing.T) {
	cfg := validAgentConfig()
	document := "storage:\n  type: pvc\n  basePath: /checkpoints\n  claimName: \"snapshot-pvc\"\n  claimNames:\n    - \"team-a\"\n    - \"team-b\"\n"
	require.NoError(t, yaml.Unmarshal([]byte(document), cfg))

	require.NoError(t, cfg.Validate())
	assert.Equal(t, "snapshot-pvc", cfg.Storage.ClaimName)
	assert.Equal(t, []string{"team-a", "team-b"}, cfg.Storage.ClaimNames)
}

func TestAgentConfigValidateRequiresClaimNamesThatAreDirectoryNames(t *testing.T) {
	for _, claims := range [][]string{{""}, {"a/b"}, {".."}, {"."}, {"team-a", "team-a"}} {
		cfg := validAgentConfig()
		cfg.Storage.ClaimNames = claims
		assert.Error(t, cfg.Validate(), "claims %q", claims)
	}
}

func TestAgentConfigValidateRequiresPageBrokerControlSocket(t *testing.T) {
	cfg := validAgentConfig()
	cfg.PageBroker.ControlSocketPath = ""

	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for missing PageBroker control socket")
	}
}

func TestPageBrokerRestoreMode(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  string
	}{
		{"", "direct"}, {"  ", "direct"}, {"staged", "staged"}, {"direct", "direct"}, {" DIRECT ", "direct"},
	} {
		t.Run(tc.input, func(t *testing.T) {
			cfg := validAgentConfig()
			cfg.PageBroker.RestoreMode = tc.input
			if err := cfg.Validate(); err != nil {
				t.Fatal(err)
			}
			if cfg.PageBroker.RestoreMode != tc.want {
				t.Fatalf("mode = %q, want %q", cfg.PageBroker.RestoreMode, tc.want)
			}
		})
	}
	cfg := validAgentConfig()
	cfg.PageBroker.RestoreMode = "invalid"
	if err := cfg.Validate(); err == nil {
		t.Fatal("accepted invalid restore mode")
	}
}

// A config written before checkpoint.timeoutSeconds existed must still load, and must come up with
// the guard on rather than unbounded.
func TestCheckpointSpecDefaultsWhenAbsent(t *testing.T) {
	var spec CheckpointSpec
	require.NoError(t, yaml.Unmarshal([]byte("{}"), &spec))

	require.NoError(t, spec.Validate())
	assert.Equal(t, time.Duration(DefaultCheckpointTimeoutSeconds)*time.Second, spec.CheckpointTimeout())
}

func TestCheckpointSpecRejectsAnExplicitNonPositiveTimeout(t *testing.T) {
	for _, raw := range []string{"timeoutSeconds: 0\n", "timeoutSeconds: -1\n"} {
		var spec CheckpointSpec
		require.NoError(t, yaml.Unmarshal([]byte(raw), &spec))
		require.Error(t, spec.Validate(), raw)
	}
}

func TestCheckpointSpecHonoursAnExplicitTimeout(t *testing.T) {
	var spec CheckpointSpec
	require.NoError(t, yaml.Unmarshal([]byte("timeoutSeconds: 45\n"), &spec))

	require.NoError(t, spec.Validate())
	assert.Equal(t, 45*time.Second, spec.CheckpointTimeout())
}

// time.Duration counts nanoseconds in an int64, so a large enough seconds value wraps negative and
// every call site reads that as "no timeout" — the bound silently disappears. Reject it instead.
func TestTimeoutsRejectValuesThatOverflowDuration(t *testing.T) {
	overflow := int(maxTimeoutSeconds) + 1
	require.Less(t, time.Duration(overflow)*time.Second, time.Duration(0),
		"the test value must actually overflow, or this proves nothing")

	checkpoint := CheckpointSpec{TimeoutSeconds: &overflow}
	require.Error(t, checkpoint.Validate())

	restore := RestoreSpec{TimeoutSeconds: overflow}
	require.Error(t, restore.Validate())

	snapshotWait := RestoreSpec{TimeoutSeconds: 60, SnapshotWaitSeconds: overflow}
	require.Error(t, snapshotWait.Validate())
}

func TestTimeoutsAcceptTheLargestRepresentableValue(t *testing.T) {
	limit := int(maxTimeoutSeconds)
	require.Positive(t, time.Duration(limit)*time.Second)

	checkpoint := CheckpointSpec{TimeoutSeconds: &limit}
	require.NoError(t, checkpoint.Validate())

	restore := RestoreSpec{TimeoutSeconds: limit, SnapshotWaitSeconds: limit}
	require.NoError(t, restore.Validate())
	assert.Equal(t, time.Duration(limit)*time.Second, restore.SnapshotWait())
}

// Absent and explicit zero are different answers: zero asks for no retry, absent
// expresses no preference and takes the default.
func TestResolveRetryLimit(t *testing.T) {
	for _, tc := range []struct {
		name       string
		configured *int
		requested  *int32
		want       int
	}{
		{"neither set takes the default", nil, nil, defaultCheckpointRetryLimit},
		{"the cluster default applies when the request is silent", ptr.To(3), nil, 3},
		{"a configured zero is honoured", ptr.To(0), nil, 0},
		{"an explicit request wins", ptr.To(3), ptr.To(int32(1)), 1},
		{"an explicit zero is a request, not absence", ptr.To(3), ptr.To(int32(0)), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &CheckpointSpec{DefaultRetryLimit: tc.configured}
			if got := c.ResolveRetryLimit(tc.requested); got != tc.want {
				t.Errorf("ResolveRetryLimit() = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestResolveRestoreRetryLimit(t *testing.T) {
	for _, tc := range []struct {
		name     string
		document string
		want     int
	}{
		{"absent keeps retry off", "restore:\n  timeoutSeconds: 60\n", 0},
		{"a configured limit is honoured", "restore:\n  defaultRetryLimit: 4\n", 4},
		{"a configured zero is honoured", "restore:\n  defaultRetryLimit: 0\n", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cfg AgentConfig
			require.NoError(t, yaml.Unmarshal([]byte(tc.document), &cfg))
			if got := cfg.Restore.ResolveRetryLimit(); got != tc.want {
				t.Errorf("ResolveRetryLimit() = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestRestoreSpecRejectsANegativeRetryLimit(t *testing.T) {
	if err := (&RestoreSpec{TimeoutSeconds: 60, DefaultRetryLimit: ptr.To(-1)}).Validate(); err == nil {
		t.Error("a negative defaultRetryLimit should not validate")
	}
	for _, limit := range []*int{nil, ptr.To(0), ptr.To(5)} {
		if err := (&RestoreSpec{TimeoutSeconds: 60, DefaultRetryLimit: limit}).Validate(); err != nil {
			t.Errorf("defaultRetryLimit %v should validate, got %v", limit, err)
		}
	}
}

// The cluster default is bounded like the spec fields it stands in for. Without
// the upper bound it could hand a request more attempts than the request would
// have been allowed to ask for.
func TestCheckpointSpecBoundsTheDefaultRetryLimit(t *testing.T) {
	for _, tc := range []struct {
		limit int
		valid bool
	}{
		{-1, false},
		{0, true},
		{snapshotv1alpha1.MaxCheckpointRetryLimit, true},
		{snapshotv1alpha1.MaxCheckpointRetryLimit + 1, false},
	} {
		err := (&CheckpointSpec{DefaultRetryLimit: ptr.To(tc.limit)}).Validate()
		if tc.valid && err != nil {
			t.Errorf("defaultRetryLimit %d should validate, got %v", tc.limit, err)
		}
		if !tc.valid && err == nil {
			t.Errorf("defaultRetryLimit %d should not validate", tc.limit)
		}
	}
}

func TestRestoreSpecSnapshotWait(t *testing.T) {
	for _, tc := range []struct {
		name     string
		document string
		want     time.Duration
		wantErr  bool
	}{
		{
			name:     "absent keeps waiting unbounded",
			document: "restore:\n  timeoutSeconds: 60\n",
			want:     0,
		},
		{
			name:     "explicit zero keeps waiting unbounded",
			document: "restore:\n  timeoutSeconds: 60\n  snapshotWaitSeconds: 0\n",
			want:     0,
		},
		{
			name:     "positive limit is honoured",
			document: "restore:\n  timeoutSeconds: 60\n  snapshotWaitSeconds: 90\n",
			want:     90 * time.Second,
		},
		{
			name:     "negative limit is rejected",
			document: "restore:\n  timeoutSeconds: 60\n  snapshotWaitSeconds: -1\n",
			wantErr:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validAgentConfig()
			require.NoError(t, yaml.Unmarshal([]byte(tc.document), cfg))
			err := cfg.Validate()
			if tc.wantErr {
				var configErr *ConfigError
				require.ErrorAs(t, err, &configErr)
				assert.Equal(t, "restore.snapshotWaitSeconds", configErr.Field)
				assert.Zero(t, cfg.Restore.SnapshotWait())
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, cfg.Restore.SnapshotWait())
		})
	}
}

func TestRestoreSpecParsesPreserveLogs(t *testing.T) {
	document := "restore:\n  timeoutSeconds: 60\n  preserveLogs:\n    enabled: true\n    maxTotalBytes: 1073741824\n    maxFiles: 200\n"
	cfg := &AgentConfig{}
	require.NoError(t, yaml.Unmarshal([]byte(document), cfg))
	assert.Equal(t, PreserveLogsSpec{Enabled: true, MaxTotalBytes: 1 << 30, MaxFiles: 200}, cfg.Restore.PreserveLogs)
}

// A ConfigMap that predates the setting, or turns it off, needs no limits.
func TestPreserveLogsNeedsLimitsOnlyWhenEnabled(t *testing.T) {
	for _, tc := range []struct {
		name  string
		spec  PreserveLogsSpec
		field string
	}{
		{name: "disabled", spec: PreserveLogsSpec{}},
		{name: "enabled", spec: PreserveLogsSpec{Enabled: true, MaxTotalBytes: 1, MaxFiles: 1}},
		{name: "no size limit", spec: PreserveLogsSpec{Enabled: true, MaxFiles: 1}, field: "restore.preserveLogs.maxTotalBytes"},
		{name: "negative size limit", spec: PreserveLogsSpec{Enabled: true, MaxTotalBytes: -1, MaxFiles: 1}, field: "restore.preserveLogs.maxTotalBytes"},
		{name: "no file limit", spec: PreserveLogsSpec{Enabled: true, MaxTotalBytes: 1}, field: "restore.preserveLogs.maxFiles"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validAgentConfig()
			cfg.Restore.PreserveLogs = tc.spec
			err := cfg.Validate()
			if tc.field == "" {
				assert.NoError(t, err)
				return
			}
			var configErr *ConfigError
			require.ErrorAs(t, err, &configErr)
			assert.Equal(t, tc.field, configErr.Field)
		})
	}
}
