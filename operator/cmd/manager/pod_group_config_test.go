// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/labels"
)

func TestPodGroupFlags(t *testing.T) {
	for _, tc := range []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name: "valid",
			args: []string{"--enable-pod-groups=true", "--agent-namespace=snapshot-system",
				"--agent-selector=app.kubernetes.io/component=snapshot-agent,app.kubernetes.io/instance=snapshot"},
		},
		{
			name:    "no namespace",
			args:    []string{"--enable-pod-groups=true", "--agent-selector=app=agent"},
			wantErr: "--agent-namespace is required with --enable-pod-groups",
		},
		{
			name:    "no selector",
			args:    []string{"--enable-pod-groups=true", "--agent-namespace=snapshot-system"},
			wantErr: "--agent-selector is required with --enable-pod-groups",
		},
		{
			name:    "an invalid selector",
			args:    []string{"--enable-pod-groups=true", "--agent-namespace=snapshot-system", "--agent-selector=a b"},
			wantErr: "parse --agent-selector",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags := flag.NewFlagSet("test", flag.ContinueOnError)
			cfg := bindPodGroupFlags(flags)
			require.NoError(t, flags.Parse(tc.args))
			require.True(t, cfg.enabled)

			selector, err := cfg.selector()
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.True(t, selector.Matches(labels.Set{
				"app.kubernetes.io/component": "snapshot-agent", "app.kubernetes.io/instance": "snapshot",
			}))
			assert.False(t, selector.Matches(labels.Set{
				"app.kubernetes.io/component": "snapshot-agent", "app.kubernetes.io/instance": "other",
			}), "another release's agents are not this release's")
		})
	}
}

func TestPodGroupFlagsOffByDefault(t *testing.T) {
	flags := flag.NewFlagSet("test", flag.ContinueOnError)
	cfg := bindPodGroupFlags(flags)
	require.NoError(t, flags.Parse(nil))
	assert.False(t, cfg.enabled)
}

// TestPodGroupRestoreBounds checks the defaults and whole-second limits on both flags.
func TestPodGroupRestoreBounds(t *testing.T) {
	flags := flag.NewFlagSet("defaults", flag.ContinueOnError)
	cfg := bindPodGroupFlags(flags)
	require.NoError(t, flags.Parse(nil))
	assert.Equal(t, time.Hour, cfg.restoreDeadline)
	assert.Equal(t, 30*time.Minute, cfg.formationTimeout)
	require.NoError(t, cfg.validateRestoreBounds())

	for _, name := range []string{"pod-group-restore-deadline", "pod-group-formation-timeout"} {
		for _, tc := range []struct {
			value string
			valid bool
		}{
			{"0s", false},
			{"999ms", false},
			{"1s", true},
			{"1500ms", false},
			{"24h", true},
			{"24h1s", false},
		} {
			t.Run(name+"/"+tc.value, func(t *testing.T) {
				flags := flag.NewFlagSet("test", flag.ContinueOnError)
				cfg := bindPodGroupFlags(flags)
				require.NoError(t, flags.Parse([]string{"--" + name + "=" + tc.value}))
				err := cfg.validateRestoreBounds()
				if tc.valid {
					require.NoError(t, err)
					return
				}
				require.ErrorContains(t, err, "--"+name+" must be a whole number of seconds from 1 to 86400")
			})
		}
	}
}
