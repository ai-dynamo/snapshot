// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"fmt"
	"slices"
	"strings"

	"github.com/ai-dynamo/snapshot/agent/internal/cuda"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

// readGPUFabricFunc is overridden in tests: cuda.ReadGPUFabric runs
// nvidia-smi against the node's GPUs.
var readGPUFabricFunc = cuda.ReadGPUFabric

// checkFabric refuses a restore that places members whose Pods shared GPU
// memory over NVLink at capture onto GPUs that cannot share it: every GPU of
// those members must be registered with its NVLink fabric, and all of them
// must be in one clique of one cluster, by the legacy clique ID. Rank's
// member checks every member it shared memory with, directly or through
// others, in rank order, so each of them reaches the same verdict. A member
// that shared none checks nothing.
//
// The legacy clique ID is that of a GPU's first unicast pointer clique, and
// says nothing of multicast. So among those members, the GPUs of each set
// that shared a multicast object, directly or through others, must also have
// a Multicast Pointer clique in common. A GPU in none, as in a partition with
// no multicast teams, has none in common. An nvidia-smi older than v615 does
// not report a GPU's cliques by type. The GPUs of a set whose cliques were
// reported must still have one in common, and the set then passes on the
// legacy ID alone for the others. checkFabric returns, with no error, the
// first GPU whose cliques were not reported, for the caller to log.
func checkFabric(rank int, admissions []group.Admission) (unchecked string, err error) {
	ranks := sharingGPUMemory(rank, admissions, false)
	if len(ranks) == 1 {
		return "", nil
	}
	var first types.GPUFabric
	firstRank := -1
	for _, r := range ranks {
		fabric := admissions[r].Fabric
		if fabric == nil || len(fabric.GPUs) == 0 {
			return "", fabricRefusal("rank %d reported no NVLink fabric for its GPUs", r)
		}
		for _, gpu := range fabric.GPUs {
			switch {
			case !gpu.Ready():
				return "", fabricRefusal("rank %d's GPU %s is not ready on its NVLink fabric (state %s, status %s)",
					r, gpu.UUID, gpu.State, gpu.Status)
			case firstRank < 0:
				first, firstRank = gpu, r
			case gpu.ClusterUUID != first.ClusterUUID:
				return "", fabricRefusal("rank %d's GPU %s is in NVLink cluster %s, but rank %d's GPU %s is in cluster %s",
					r, gpu.UUID, gpu.ClusterUUID, firstRank, first.UUID, first.ClusterUUID)
			case gpu.CliqueID != first.CliqueID:
				return "", fabricRefusal("rank %d's GPU %s is in NVLink clique %s, but rank %d's GPU %s is in clique %s",
					r, gpu.UUID, gpu.CliqueID, firstRank, first.UUID, first.CliqueID)
			}
		}
	}
	// Every member above checks every set among them, not only its own, so a
	// member outside a set that is refused reaches that verdict too.
	checked := make([]bool, len(admissions))
	for _, r := range ranks {
		if checked[r] {
			continue
		}
		set := sharingGPUMemory(r, admissions, true)
		for _, member := range set {
			checked[member] = true
		}
		if len(set) == 1 {
			continue
		}
		skipped, err := checkMulticastCliques(set, admissions)
		if err != nil {
			return "", err
		}
		if unchecked == "" {
			unchecked = skipped
		}
	}
	return unchecked, nil
}

// checkMulticastCliques refuses the GPUs of ranks, the members of one set that
// shared a multicast object, unless they have a Multicast Pointer clique in
// common. Every one of those members has published its GPUs' fabric.
//
// A GPU for which nvidia-smi reported no cliques by type says nothing, so it
// is left out, and checkMulticastCliques returns the first of them as skipped.
// What the other GPUs reported still decides: if they have no multicast clique
// in common, no clique of the left out GPUs could change that, and the set is
// refused. That holds for one reported GPU too. A GPU known to be in no
// multicast clique can share no multicast object, whatever the others are in.
func checkMulticastCliques(ranks []int, admissions []group.Admission) (skipped string, err error) {
	var common []uint32
	var cliques []string
	reported := 0
	for _, r := range ranks {
		for _, gpu := range admissions[r].Fabric.GPUs {
			multicast, ok := gpu.MulticastCliques()
			if !ok {
				if skipped == "" {
					skipped = fmt.Sprintf("nvidia-smi reported no cliques by type for rank %d's GPU %s", r, gpu.UUID)
				}
				cliques = append(cliques, fmt.Sprintf("rank %d's GPU %s reported no cliques by type", r, gpu.UUID))
				continue
			}
			if reported == 0 {
				common = multicast
			} else {
				common = slices.DeleteFunc(common, func(id uint32) bool { return !slices.Contains(multicast, id) })
			}
			reported++
			in := "none"
			if len(multicast) > 0 {
				in = "multicast cliques " + fmt.Sprint(multicast)
			}
			cliques = append(cliques, fmt.Sprintf("rank %d's GPU %s is in %s", r, gpu.UUID, in))
		}
	}
	if reported > 0 && len(common) == 0 {
		return "", fabricRefusal("ranks %v shared a multicast object, and their GPUs have no multicast clique in common: %s",
			ranks, strings.Join(cliques, ", "))
	}
	return skipped, nil
}

// fabricRefusal is checkFabric's refusal, with what format says differs.
func fabricRefusal(format string, args ...any) error {
	return fmt.Errorf("the members that shared GPU memory over NVLink at checkpoint must be restored onto GPUs "+
		"in one NVLink clique: "+format, args...)
}

// sharingGPUMemory returns rank and the ranks of the members whose Pods shared
// GPU memory over NVLink with rank's, directly or through others, in rank
// order. With multicast set, it follows only the members that shared a
// multicast object. Each member lists only its own peers, so two members are
// peers when either lists the other.
func sharingGPUMemory(rank int, admissions []group.Admission, multicast bool) []int {
	linked := make([][]int, len(admissions))
	for r, a := range admissions {
		if a.Fabric == nil {
			continue
		}
		// A member's multicast peers are among its peers. Following both
		// keeps a set that shared a multicast object within the members that
		// shared memory, whatever an admission lists.
		peers := a.Fabric.Multicast
		if !multicast {
			peers = slices.Concat(a.Fabric.Peers, a.Fabric.Multicast)
		}
		for _, peer := range peers {
			// Every member checked its peers' ranks before it published them,
			// so this only keeps a broken admission from reaching past the
			// group.
			if peer >= 0 && peer < len(admissions) {
				linked[r] = append(linked[r], peer)
				linked[peer] = append(linked[peer], r)
			}
		}
	}
	seen := make([]bool, len(admissions))
	seen[rank] = true
	ranks := []int{rank}
	for i := 0; i < len(ranks); i++ {
		for _, peer := range linked[ranks[i]] {
			if !seen[peer] {
				seen[peer] = true
				ranks = append(ranks, peer)
			}
		}
	}
	slices.Sort(ranks)
	return ranks
}
