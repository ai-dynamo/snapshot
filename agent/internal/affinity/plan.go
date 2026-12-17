// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package affinity translates and verifies the CPU masks of CUDA processes.
package affinity

import (
	"fmt"
	"slices"

	"k8s.io/utils/cpuset"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

// Plan is keyed by thread ID in the saved PID namespace.
type Plan map[int]cpuset.CPUSet

// Resolve uses the same source-to-target pairing as the CUDA restore. GPU
// entries are in source order on both sides, including identity restores.
func Resolve(saved *types.CPUAffinity, target types.CPUTopology) (Plan, error) {
	if saved == nil {
		return nil, nil
	}
	if len(saved.Masks) == 0 || len(saved.Source.GPUNodes) == 0 || len(saved.Source.GPUNodes) != len(target.GPUNodes) || len(target.Allowed) == 0 {
		return nil, fmt.Errorf("incomplete CPU affinity or GPU topology")
	}
	allowed := cpuset.New(target.Allowed...)
	full := cpuset.New(saved.Source.Allowed...)
	if saved.CoLocate {
		// Only an explicitly unpinned workload can opt into sharing a
		// domain. Prefer the first assigned GPU with usable local CPUs.
		allowed = cpuset.New()
		for _, node := range target.GPUNodes {
			if len(target.Local[node]) > 0 {
				allowed = cpuset.New(target.Local[node]...)
				break
			}
		}
		if allowed.IsEmpty() {
			return nil, fmt.Errorf("no allowed CPUs near the assigned GPUs")
		}
	}
	var mapping map[int]int
	plan := make(Plan)
	for _, mask := range saved.Masks {
		source := cpuset.New(mask.CPUs...)
		if source.IsEmpty() || !source.IsSubsetOf(full) || len(mask.TIDs) == 0 {
			return nil, fmt.Errorf("invalid saved CPU affinity")
		}
		cpus := allowed
		if !source.Equals(full) {
			if saved.CoLocate {
				return nil, fmt.Errorf("cannot co-locate explicitly pinned threads")
			}
			if mapping == nil {
				var err error
				mapping, err = translate(saved.Source, target)
				if err != nil {
					return nil, err
				}
			}
			ids := make([]int, len(mask.CPUs))
			for i, cpu := range mask.CPUs {
				dst, ok := mapping[cpu]
				if !ok {
					return nil, fmt.Errorf("CPU %d has no destination near a mapped GPU", cpu)
				}
				ids[i] = dst
			}
			cpus = cpuset.New(ids...)
		}
		for _, tid := range mask.TIDs {
			if _, exists := plan[tid]; tid <= 0 || exists {
				return nil, fmt.Errorf("invalid or duplicate saved thread %d", tid)
			}
			plan[tid] = cpus
		}
	}
	return plan, nil
}

// Translate each CPU once across all workers. Preserve overlaps and disjoint
// masks even when both sockets still have CPUs with the old numbers.
func translate(src, dst types.CPUTopology) (map[int]int, error) {
	forward, reverse := map[int]int{}, map[int]int{}
	mapping := map[int]int{}
	for i, from := range src.GPUNodes {
		to := dst.GPUNodes[i]
		if other, ok := forward[from]; ok {
			if other != to {
				return nil, fmt.Errorf("GPUs on NUMA node %d split across destination nodes", from)
			}
			continue
		}
		if _, ok := reverse[to]; ok {
			return nil, fmt.Errorf("distinct source NUMA nodes map to node %d", to)
		}
		forward[from], reverse[to] = to, from
		a, b := src.Local[from], dst.Local[to]
		if from < 0 || to < 0 || !slices.IsSorted(a) || !slices.IsSorted(b) {
			return nil, fmt.Errorf("invalid CPU topology")
		}
		// A mask can span the whole node. Never shrink it, or assign
		// distinct source CPUs to the same destination CPU.
		for j, cpu := range a[:min(len(a), len(b))] {
			if _, exists := mapping[cpu]; exists {
				return nil, fmt.Errorf("duplicate source CPU %d", cpu)
			}
			mapping[cpu] = b[j]
		}
	}
	return mapping, nil
}
