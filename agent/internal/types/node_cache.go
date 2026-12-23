// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package types

import (
	"fmt"
	"math"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
)

const DefaultNodeCacheFillTimeout = 2 * time.Hour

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

func (s *StorageSpec) validateNodeCache() error {
	s.NodeCacheSize = nil
	s.NodeCacheTimeout = DefaultNodeCacheFillTimeout
	if s.NodeCacheMaxSize != nil {
		size, err := resource.ParseQuantity(*s.NodeCacheMaxSize)
		if err != nil {
			return &ConfigError{Field: "storage.nodeCacheMaxSize", Message: "must be a positive size in whole bytes"}
		}
		bytes, err := WholeBytes(size)
		if err != nil || bytes == 0 {
			return &ConfigError{Field: "storage.nodeCacheMaxSize", Message: "must be positive whole bytes within int64"}
		}
		s.NodeCacheSize = &size
	}
	if s.NodeCacheFillTimeout != "" {
		timeout, err := time.ParseDuration(s.NodeCacheFillTimeout)
		if err != nil || timeout <= 0 || timeout > time.Duration(math.MaxUint32)*time.Second {
			return &ConfigError{Field: "storage.nodeCacheFillTimeout", Message: "must be a positive duration within uint32 seconds"}
		}
		s.NodeCacheTimeout = timeout
	}
	return nil
}
