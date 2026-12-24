// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package types

import (
	"testing"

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
