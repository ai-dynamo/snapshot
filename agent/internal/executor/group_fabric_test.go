// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

func TestCheckFabric(t *testing.T) {
	const refusal = "the members that shared GPU memory over NVLink at checkpoint must be restored onto GPUs " +
		"in one NVLink clique: "
	logicalEndpoints := []types.FabricClique{{Type: "Unicast LE", ID: 9}, {Type: "Multicast LE", ID: 9}}
	notReady := types.GPUFabric{UUID: "GPU-a2", ClusterUUID: "N/A", CliqueID: "N/A", State: "In Progress", Status: "N/A"}
	for _, tc := range []struct {
		name       string
		admissions []group.Admission
		// want is each rank's verdict, by rank: an error, or "" for none.
		want []string
		// wantUnchecked is, by rank, what each rank could not check, if any
		// could not.
		wantUnchecked []string
	}{
		{
			name: "the GPUs are in one clique",
			admissions: []group.Admission{
				sharedWith([]int{1}, inClique("GPU-a", "cluster-a", "1"), inClique("GPU-a2", "cluster-a", "1")),
				sharedWith([]int{0}, inClique("GPU-b", "cluster-a", "1")),
			},
			want: []string{"", ""},
		},
		{
			name: "a peer's GPU is in another clique",
			admissions: []group.Admission{
				sharedWith([]int{1}, inClique("GPU-a", "cluster-a", "1")),
				sharedWith([]int{0}, inClique("GPU-b", "cluster-a", "2")),
			},
			want: []string{
				refusal + "rank 1's GPU GPU-b is in NVLink clique 2, but rank 0's GPU GPU-a is in clique 1",
				refusal + "rank 1's GPU GPU-b is in NVLink clique 2, but rank 0's GPU GPU-a is in clique 1",
			},
		},
		{
			name: "a peer's GPU is in another cluster",
			admissions: []group.Admission{
				sharedWith([]int{1}, inClique("GPU-a", "cluster-a", "1")),
				sharedWith([]int{0}, inClique("GPU-b", "cluster-b", "1")),
			},
			want: []string{
				refusal + "rank 1's GPU GPU-b is in NVLink cluster cluster-b, but rank 0's GPU GPU-a is in cluster cluster-a",
				refusal + "rank 1's GPU GPU-b is in NVLink cluster cluster-b, but rank 0's GPU GPU-a is in cluster cluster-a",
			},
		},
		{
			name: "one of the member's own GPUs is not ready",
			admissions: []group.Admission{
				sharedWith([]int{1}, inClique("GPU-a", "cluster-a", "1"), notReady),
				sharedWith([]int{0}, inClique("GPU-b", "cluster-a", "1")),
			},
			want: []string{
				refusal + "rank 0's GPU GPU-a2 is not ready on its NVLink fabric (state In Progress, status N/A)",
				refusal + "rank 0's GPU GPU-a2 is not ready on its NVLink fabric (state In Progress, status N/A)",
			},
		},
		{
			name: "a peer reported no fabric",
			admissions: []group.Admission{
				sharedWith([]int{1}, inClique("GPU-a", "cluster-a", "1")),
				{},
			},
			want: []string{
				refusal + "rank 1 reported no NVLink fabric for its GPUs",
				refusal + "rank 1 reported no NVLink fabric for its GPUs",
			},
		},
		{
			// Rank 0 shared memory with rank 1 only, and rank 1 with rank 2
			// too. Each of them checks all three.
			name: "a peer of a peer is in another clique",
			admissions: []group.Admission{
				sharedWith([]int{1}, inClique("GPU-a", "cluster-a", "1")),
				sharedWith([]int{0, 2}, inClique("GPU-b", "cluster-a", "1")),
				sharedWith([]int{1}, inClique("GPU-c", "cluster-a", "2")),
			},
			want: []string{
				refusal + "rank 2's GPU GPU-c is in NVLink clique 2, but rank 0's GPU GPU-a is in clique 1",
				refusal + "rank 2's GPU GPU-c is in NVLink clique 2, but rank 0's GPU GPU-a is in clique 1",
				refusal + "rank 2's GPU GPU-c is in NVLink clique 2, but rank 0's GPU GPU-a is in clique 1",
			},
		},
		{
			// Rank 2 shared no GPU memory, so it reports no fabric and is not
			// checked, whatever the others report.
			name: "a member that shared no memory",
			admissions: []group.Admission{
				sharedWith([]int{1}, inClique("GPU-a", "cluster-a", "1")),
				sharedWith([]int{0}, inClique("GPU-b", "cluster-a", "2")),
				{},
			},
			want: []string{
				refusal + "rank 1's GPU GPU-b is in NVLink clique 2, but rank 0's GPU GPU-a is in clique 1",
				refusal + "rank 1's GPU GPU-b is in NVLink clique 2, but rank 0's GPU GPU-a is in clique 1",
				"",
			},
		},
		{
			name: "two pairs in two cliques",
			admissions: []group.Admission{
				sharedWith([]int{1}, inClique("GPU-a", "cluster-a", "1")),
				sharedWith([]int{0}, inClique("GPU-b", "cluster-a", "1")),
				sharedWith([]int{3}, inClique("GPU-c", "cluster-a", "2")),
				sharedWith([]int{2}, inClique("GPU-d", "cluster-a", "2")),
			},
			want: []string{"", "", "", ""},
		},
		{
			name:       "members that shared no memory",
			admissions: []group.Admission{{}, {}},
			want:       []string{"", ""},
		},
		{
			name: "a multicast object, and a multicast clique in common",
			admissions: []group.Admission{
				sharedMulticastWith([]int{1}, inCliques("GPU-a", 1, 4), inCliques("GPU-a2", 1, 4)),
				sharedMulticastWith([]int{0}, inCliques("GPU-b", 1, 4)),
			},
			want: []string{"", ""},
		},
		{
			// The legacy clique ID is the same, which is all that members
			// that shared only memory need.
			name: "a multicast object, and no multicast clique in common",
			admissions: []group.Admission{
				sharedMulticastWith([]int{1}, inCliques("GPU-a", 1, 4)),
				sharedMulticastWith([]int{0}, inCliques("GPU-b", 1, 5)),
			},
			want: []string{
				refusal + "ranks [0 1] shared a multicast object, and their GPUs have no multicast clique in common: " +
					"rank 0's GPU GPU-a is in multicast cliques [4], rank 1's GPU GPU-b is in multicast cliques [5]",
				refusal + "ranks [0 1] shared a multicast object, and their GPUs have no multicast clique in common: " +
					"rank 0's GPU GPU-a is in multicast cliques [4], rank 1's GPU GPU-b is in multicast cliques [5]",
			},
		},
		{
			name: "memory alone, and no multicast clique in common",
			admissions: []group.Admission{
				sharedWith([]int{1}, inCliques("GPU-a", 1, 4)),
				sharedWith([]int{0}, inCliques("GPU-b", 1, 5)),
			},
			want: []string{"", ""},
		},
		{
			// nvidia-smi listed each GPU's cliques, and none is a multicast
			// pointer clique.
			name: "a multicast object, in a partition with no multicast teams",
			admissions: []group.Admission{
				sharedMulticastWith([]int{1}, inCliques("GPU-a", 1)),
				sharedMulticastWith([]int{0}, inCliques("GPU-b", 1)),
			},
			want: []string{
				refusal + "ranks [0 1] shared a multicast object, and their GPUs have no multicast clique in common: " +
					"rank 0's GPU GPU-a is in none, rank 1's GPU GPU-b is in none",
				refusal + "ranks [0 1] shared a multicast object, and their GPUs have no multicast clique in common: " +
					"rank 0's GPU GPU-a is in none, rank 1's GPU GPU-b is in none",
			},
		},
		{
			name: "memory alone, in a partition with no multicast teams",
			admissions: []group.Admission{
				sharedWith([]int{1}, inCliques("GPU-a", 1)),
				sharedWith([]int{0}, inCliques("GPU-b", 1)),
			},
			want: []string{"", ""},
		},
		{
			// Rank 1's nvidia-smi is older than v615, so nothing says which
			// multicast cliques its GPU is in.
			name: "a multicast object, and a node that does not report cliques by type",
			admissions: []group.Admission{
				sharedMulticastWith([]int{1}, inCliques("GPU-a", 1, 4)),
				sharedMulticastWith([]int{0}, inClique("GPU-b", "cluster-a", "1")),
			},
			want: []string{"", ""},
			wantUnchecked: []string{
				"nvidia-smi reported no cliques by type for rank 1's GPU GPU-b",
				"nvidia-smi reported no cliques by type for rank 1's GPU GPU-b",
			},
		},
		{
			// What ranks 0 and 1 reported is a conflict already. Whatever
			// multicast cliques rank 2's GPU is in, the three have none in
			// common.
			name: "a multicast object, no multicast clique in common, and a node that does not report cliques by type",
			admissions: []group.Admission{
				sharedMulticastWith([]int{1, 2}, inCliques("GPU-a", 1, 4)),
				sharedMulticastWith([]int{0}, inCliques("GPU-b", 1, 5)),
				sharedMulticastWith([]int{0}, inClique("GPU-c", "cluster-a", "1")),
			},
			want: []string{
				refusal + "ranks [0 1 2] shared a multicast object, and their GPUs have no multicast clique in common: " +
					"rank 0's GPU GPU-a is in multicast cliques [4], rank 1's GPU GPU-b is in multicast cliques [5], " +
					"rank 2's GPU GPU-c reported no cliques by type",
				refusal + "ranks [0 1 2] shared a multicast object, and their GPUs have no multicast clique in common: " +
					"rank 0's GPU GPU-a is in multicast cliques [4], rank 1's GPU GPU-b is in multicast cliques [5], " +
					"rank 2's GPU GPU-c reported no cliques by type",
				refusal + "ranks [0 1 2] shared a multicast object, and their GPUs have no multicast clique in common: " +
					"rank 0's GPU GPU-a is in multicast cliques [4], rank 1's GPU GPU-b is in multicast cliques [5], " +
					"rank 2's GPU GPU-c reported no cliques by type",
			},
		},
		{
			name: "a multicast object, a multicast clique in common, and a node that does not report cliques by type",
			admissions: []group.Admission{
				sharedMulticastWith([]int{1, 2}, inCliques("GPU-a", 1, 4)),
				sharedMulticastWith([]int{0}, inCliques("GPU-b", 1, 4)),
				sharedMulticastWith([]int{0}, inClique("GPU-c", "cluster-a", "1")),
			},
			want: []string{"", "", ""},
			wantUnchecked: []string{
				"nvidia-smi reported no cliques by type for rank 2's GPU GPU-c",
				"nvidia-smi reported no cliques by type for rank 2's GPU GPU-c",
				"nvidia-smi reported no cliques by type for rank 2's GPU GPU-c",
			},
		},
		{
			// Rank 0's GPU is known to be in no multicast clique, so it can
			// share no multicast object, whatever rank 1's GPU is in.
			name: "a multicast object, a GPU in no multicast clique, and a node that does not report cliques by type",
			admissions: []group.Admission{
				sharedMulticastWith([]int{1}, inCliques("GPU-a", 1)),
				sharedMulticastWith([]int{0}, inClique("GPU-b", "cluster-a", "1")),
			},
			want: []string{
				refusal + "ranks [0 1] shared a multicast object, and their GPUs have no multicast clique in common: " +
					"rank 0's GPU GPU-a is in none, rank 1's GPU GPU-b reported no cliques by type",
				refusal + "ranks [0 1] shared a multicast object, and their GPUs have no multicast clique in common: " +
					"rank 0's GPU GPU-a is in none, rank 1's GPU GPU-b reported no cliques by type",
			},
		},
		{
			name: "a multicast object, a node that does not report cliques by type, and another legacy clique",
			admissions: []group.Admission{
				sharedMulticastWith([]int{1}, inCliques("GPU-a", 1, 4)),
				sharedMulticastWith([]int{0}, inClique("GPU-b", "cluster-a", "2")),
			},
			want: []string{
				refusal + "rank 1's GPU GPU-b is in NVLink clique 2, but rank 0's GPU GPU-a is in clique 1",
				refusal + "rank 1's GPU GPU-b is in NVLink clique 2, but rank 0's GPU GPU-a is in clique 1",
			},
		},
		{
			// GPU-a is in two multicast cliques, and each other GPU is in
			// one of them and in another.
			name: "a GPU in several multicast cliques, one of them in common",
			admissions: []group.Admission{
				sharedMulticastWith([]int{1}, inCliques("GPU-a", 1, 4, 6), inCliques("GPU-a2", 1, 6, 8)),
				sharedMulticastWith([]int{0}, inCliques("GPU-b", 1, 5, 6)),
			},
			want: []string{"", ""},
		},
		{
			// Every GPU shares a multicast clique with every other, and no
			// clique holds all three.
			name: "three GPUs with a multicast clique in common only by pairs",
			admissions: []group.Admission{
				sharedMulticastWith([]int{1}, inCliques("GPU-a", 1, 4, 5), inCliques("GPU-a2", 1, 5, 6)),
				sharedMulticastWith([]int{0}, inCliques("GPU-b", 1, 4, 6)),
			},
			want: []string{
				refusal + "ranks [0 1] shared a multicast object, and their GPUs have no multicast clique in common: " +
					"rank 0's GPU GPU-a is in multicast cliques [4 5], rank 0's GPU GPU-a2 is in multicast cliques [5 6], " +
					"rank 1's GPU GPU-b is in multicast cliques [4 6]",
				refusal + "ranks [0 1] shared a multicast object, and their GPUs have no multicast clique in common: " +
					"rank 0's GPU GPU-a is in multicast cliques [4 5], rank 0's GPU GPU-a2 is in multicast cliques [5 6], " +
					"rank 1's GPU GPU-b is in multicast cliques [4 6]",
			},
		},
		{
			// The GPUs share logical endpoint cliques, which are not what a
			// multicast object needs.
			name: "a multicast object, and only a logical endpoint clique in common",
			admissions: []group.Admission{
				sharedMulticastWith([]int{1}, withCliques(inCliques("GPU-a", 1, 4), logicalEndpoints...)),
				sharedMulticastWith([]int{0}, withCliques(inCliques("GPU-b", 1, 5), logicalEndpoints...)),
			},
			want: []string{
				refusal + "ranks [0 1] shared a multicast object, and their GPUs have no multicast clique in common: " +
					"rank 0's GPU GPU-a is in multicast cliques [4], rank 1's GPU GPU-b is in multicast cliques [5]",
				refusal + "ranks [0 1] shared a multicast object, and their GPUs have no multicast clique in common: " +
					"rank 0's GPU GPU-a is in multicast cliques [4], rank 1's GPU GPU-b is in multicast cliques [5]",
			},
		},
		{
			// Rank 0 shared memory with rank 1 and a multicast object with
			// rank 2. Rank 1's GPU, in no multicast clique, is not held to
			// the multicast rule.
			name: "a multicast object with one peer and memory with another",
			admissions: []group.Admission{
				{Fabric: &group.FabricAdmission{
					Peers: []int{1, 2}, Multicast: []int{2}, GPUs: []types.GPUFabric{inCliques("GPU-a", 1, 4)},
				}},
				sharedWith([]int{0}, inCliques("GPU-b", 1)),
				sharedMulticastWith([]int{0}, inCliques("GPU-c", 1, 4)),
			},
			want: []string{"", "", ""},
		},
		{
			// Rank 1 shared no multicast object, and still reaches the
			// verdict of the two that did.
			name: "a multicast object with one peer, in no common multicast clique, and memory with another",
			admissions: []group.Admission{
				{Fabric: &group.FabricAdmission{
					Peers: []int{1, 2}, Multicast: []int{2}, GPUs: []types.GPUFabric{inCliques("GPU-a", 1, 4)},
				}},
				sharedWith([]int{0}, inCliques("GPU-b", 1, 4)),
				sharedMulticastWith([]int{0}, inCliques("GPU-c", 1, 5)),
			},
			want: []string{
				refusal + "ranks [0 2] shared a multicast object, and their GPUs have no multicast clique in common: " +
					"rank 0's GPU GPU-a is in multicast cliques [4], rank 2's GPU GPU-c is in multicast cliques [5]",
				refusal + "ranks [0 2] shared a multicast object, and their GPUs have no multicast clique in common: " +
					"rank 0's GPU GPU-a is in multicast cliques [4], rank 2's GPU GPU-c is in multicast cliques [5]",
				refusal + "ranks [0 2] shared a multicast object, and their GPUs have no multicast clique in common: " +
					"rank 0's GPU GPU-a is in multicast cliques [4], rank 2's GPU GPU-c is in multicast cliques [5]",
			},
		},
		{
			// Ranks 0 and 1 shared one multicast object, ranks 2 and 3
			// another, and ranks 1 and 2 memory. Each pair needs a multicast
			// clique of its own.
			name: "two sets that each shared a multicast object, linked by memory",
			admissions: []group.Admission{
				sharedMulticastWith([]int{1}, inCliques("GPU-a", 1, 4)),
				{Fabric: &group.FabricAdmission{
					Peers: []int{0, 2}, Multicast: []int{0}, GPUs: []types.GPUFabric{inCliques("GPU-b", 1, 4)},
				}},
				{Fabric: &group.FabricAdmission{
					Peers: []int{1, 3}, Multicast: []int{3}, GPUs: []types.GPUFabric{inCliques("GPU-c", 1, 5)},
				}},
				sharedMulticastWith([]int{2}, inCliques("GPU-d", 1, 5)),
			},
			want: []string{"", "", "", ""},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for rank, want := range tc.want {
				unchecked, err := checkFabric(rank, tc.admissions)
				if want == "" {
					assert.NoError(t, err, "rank %d", rank)
				} else {
					assert.EqualError(t, err, want, "rank %d", rank)
				}
				wantUnchecked := ""
				if tc.wantUnchecked != nil {
					wantUnchecked = tc.wantUnchecked[rank]
				}
				assert.Equal(t, wantUnchecked, unchecked, "what rank %d could not check", rank)
			}
		})
	}
}

// sharedWith is the admission of a member whose Pod shared GPU memory over
// NVLink with peers', and whose restore container has gpus.
func sharedWith(peers []int, gpus ...types.GPUFabric) group.Admission {
	return group.Admission{Fabric: &group.FabricAdmission{Peers: peers, GPUs: gpus}}
}

// sharedMulticastWith is sharedWith for a member whose Pod shared a multicast
// object with each of peers'.
func sharedMulticastWith(peers []int, gpus ...types.GPUFabric) group.Admission {
	return group.Admission{Fabric: &group.FabricAdmission{Peers: peers, Multicast: peers, GPUs: gpus}}
}

// inClique is a GPU registered with its NVLink fabric, in clique of cluster,
// as an nvidia-smi older than v615 reports it: without its cliques by type.
func inClique(uuid, cluster, clique string) types.GPUFabric {
	return types.GPUFabric{UUID: uuid, ClusterUUID: cluster, CliqueID: clique, State: "Completed", Status: "Success"}
}

// inCliques is a GPU of cluster-a with its cliques by type: the unicast
// pointer clique unicast, which is also its legacy clique, and the multicast
// pointer cliques multicast.
func inCliques(uuid string, unicast uint32, multicast ...uint32) types.GPUFabric {
	gpu := inClique(uuid, "cluster-a", strconv.FormatUint(uint64(unicast), 10))
	gpu.Cliques = []types.FabricClique{{Type: "Unicast Pointer", ID: unicast}}
	for _, clique := range multicast {
		gpu.Cliques = append(gpu.Cliques, types.FabricClique{Type: types.FabricCliqueMulticastPointer, ID: clique})
	}
	return gpu
}

// withCliques is gpu with more cliques.
func withCliques(gpu types.GPUFabric, more ...types.FabricClique) types.GPUFabric {
	gpu.Cliques = append(gpu.Cliques, more...)
	return gpu
}
