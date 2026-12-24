// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package types

import (
	"fmt"
	"math"

	"k8s.io/apimachinery/pkg/api/resource"
)

// WholeBytes rejects rounding and overflow before a quantity crosses the broker
// boundary. Zero is valid for accounting, but cannot enable a cache.
func WholeBytes(q resource.Quantity) (uint64, error) {
	// ParseQuantity saturates oversized binary quantities at MaxInt64. Refuse
	// that ambiguous boundary; an exact MaxInt64 can still use decimal bytes.
	if q.Sign() < 0 || q.CmpInt64(math.MaxInt64) > 0 || (q.Format == resource.BinarySI && q.CmpInt64(math.MaxInt64) == 0) {
		return 0, fmt.Errorf("size must be nonnegative whole bytes within int64")
	}
	value := q.Value()
	if q.CmpInt64(value) != 0 {
		return 0, fmt.Errorf("size must be whole bytes")
	}
	return uint64(value), nil
}
