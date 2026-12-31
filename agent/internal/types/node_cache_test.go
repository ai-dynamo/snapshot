// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package types

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestWholeBytes(t *testing.T) {
	for _, tc := range []struct {
		size string
		want uint64
	}{
		{"0", 0},
		{"1e3", 1000},
		{"1.5Ki", 1536},
		{"9223372036854775807", 9223372036854775807},
	} {
		t.Run(tc.size, func(t *testing.T) {
			got, err := WholeBytes(resource.MustParse(tc.size))
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
	for _, size := range []string{"-1", "1m", "1.1Ki", "9223372036854775808", "8Ei"} {
		t.Run(size, func(t *testing.T) {
			_, err := WholeBytes(resource.MustParse(size))
			require.Error(t, err)
		})
	}
}

func TestNodeCacheStartupLimits(t *testing.T) {
	for _, tc := range []struct {
		size  string
		valid bool
		bytes uint64
	}{{"1Gi", true, 1073741824}, {"1.5Ki", true, 1536}, {"1.1Ki", false, 0}, {"1e3", true, 1000}, {"1e019", false, 0}, {"9223372036854775807", true, 9223372036854775807}, {"8Ei", false, 0}, {"100Ei", false, 0}, {"0", false, 0}, {"-1", false, 0}, {"0.1", false, 0}, {"1m", false, 0}, {"9223372036854775808", false, 0}, {"", false, 0}} {
		t.Run(tc.size, func(t *testing.T) {
			s := StorageSpec{NodeCacheMaxSize: &tc.size}
			err := s.validateNodeCache()
			if !tc.valid {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, s.NodeCacheSize)
			got, err := WholeBytes(*s.NodeCacheSize)
			require.NoError(t, err)
			assert.Equal(t, tc.bytes, got)
			assert.Equal(t, 2*time.Hour, s.NodeCacheTimeout)
		})
	}
	var absent StorageSpec
	require.NoError(t, absent.validateNodeCache())
	assert.Nil(t, absent.NodeCacheSize)
	for _, tc := range []struct {
		value string
		want  time.Duration
	}{
		{"1ns", time.Nanosecond},
		{"2h", 2 * time.Hour},
		{"30m", 30 * time.Minute},
		{"1h30m", 90 * time.Minute},
		{"4294967295s", 4294967295 * time.Second},
		{"4294967295s0.1ns", 4294967295 * time.Second},
	} {
		t.Run(tc.value, func(t *testing.T) {
			s := StorageSpec{NodeCacheFillTimeout: tc.value}
			require.NoError(t, s.validateNodeCache())
			assert.Equal(t, tc.want, s.NodeCacheTimeout)
		})
	}
	for _, value := range []string{
		"0.1ns", "4294967296s", "4294967295.000000001s",
		"4294967295s0.999999999999999999ns", "0.999999999999999999ns4294967295s",
		"10000000000000000000000000000h", "0s", "-1s", "no",
	} {
		t.Run(value, func(t *testing.T) {
			s := StorageSpec{NodeCacheFillTimeout: value}
			require.Error(t, s.validateNodeCache())
		})
	}
}
