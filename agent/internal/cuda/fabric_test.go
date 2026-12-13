// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cuda

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

// These literals describe the driver's command line independently of the query
// built by the agent. The canned output has its columns in this order.
const (
	driverLegacyQuery = "--query-gpu=uuid,fabric.state,fabric.status,fabric.clusterUuid,fabric.cliqueId"
	driverTypedQuery  = driverLegacyQuery + ",fabric.cliques.entries"
)

// gb300Fabric is what nvidia-smi 580.173.02 prints for driverLegacyQuery on a
// GB300 node, whose four GPUs have registered with their NVLink fabric, with
// its UUIDs replaced.
const gb300Fabric = `GPU-00000000-0000-4000-8000-000000000000, Completed, Success, a1b2c3d4-0000-4000-8000-00000000c1a5, 1
GPU-00000000-0000-4000-8000-000000000001, Completed, Success, a1b2c3d4-0000-4000-8000-00000000c1a5, 1
GPU-00000000-0000-4000-8000-000000000002, Completed, Success, a1b2c3d4-0000-4000-8000-00000000c1a5, 1
GPU-00000000-0000-4000-8000-000000000003, Completed, Success, a1b2c3d4-0000-4000-8000-00000000c1a5, 1
`

// typedFabric is driverTypedQuery's output for two GPUs in a partition with
// multicast teams, as nvidia-smi 615.71.09 formats a GPU's cliques by type:
// "%s:%u" for each, joined by " | ". It was not read from a node with a
// fabric.
const typedFabric = `GPU-a, Completed, Success, cluster-a, 1, Unicast Pointer:1 | Multicast Pointer:1
GPU-b, Completed, Success, cluster-a, 1, Unicast Pointer:1 | Multicast Pointer:1
`

func TestParseNvidiaSmiFabric(t *testing.T) {
	for _, tc := range []struct {
		name string
		// typed is whether the output is driverTypedQuery's, with a GPU's cliques
		// by type, or driverLegacyQuery's.
		typed     bool
		output    string
		uuid      string
		want      types.GPUFabric
		wantReady bool
		wantErr   string
	}{
		{
			name:   "a GPU registered with its fabric",
			output: gb300Fabric,
			uuid:   "GPU-00000000-0000-4000-8000-000000000002",
			want: types.GPUFabric{
				UUID: "GPU-00000000-0000-4000-8000-000000000002", ClusterUUID: "a1b2c3d4-0000-4000-8000-00000000c1a5",
				CliqueID: "1", State: "Completed", Status: "Success",
			},
			wantReady: true,
		},
		{
			name:   "a GPU still registering",
			output: "GPU-a, In Progress, N/A, N/A, N/A\n",
			uuid:   "GPU-a",
			want:   types.GPUFabric{UUID: "GPU-a", ClusterUUID: "N/A", CliqueID: "N/A", State: "In Progress", Status: "N/A"},
		},
		{
			name:   "a GPU whose registration failed",
			output: "GPU-a, Completed, Unknown Error, 00000000-0000-0000-0000-000000000000, 0\n",
			uuid:   "GPU-a",
			want: types.GPUFabric{
				UUID: "GPU-a", ClusterUUID: "00000000-0000-0000-0000-000000000000", CliqueID: "0",
				State: "Completed", Status: "Unknown Error",
			},
		},
		{
			name:   "a GPU without an NVLink fabric",
			output: "\nGPU-a, [N/A], [N/A], [N/A], [N/A]\n\n",
			uuid:   "GPU-a",
			want:   types.GPUFabric{UUID: "GPU-a", ClusterUUID: "[N/A]", CliqueID: "[N/A]", State: "[N/A]", Status: "[N/A]"},
		},
		{
			name:    "a GPU listed without its fabric",
			output:  "GPU-a\n",
			wantErr: `nvidia-smi reported "GPU-a", not a GPU's UUID and its NVLink fabric`,
		},
		{
			name:   "a GPU with its cliques by type",
			typed:  true,
			output: typedFabric,
			uuid:   "GPU-b",
			want: types.GPUFabric{
				UUID: "GPU-b", ClusterUUID: "cluster-a", CliqueID: "1", State: "Completed", Status: "Success",
				Cliques: []types.FabricClique{{Type: "Unicast Pointer", ID: 1}, {Type: "Multicast Pointer", ID: 1}},
			},
			wantReady: true,
		},
		{
			name:   "a GPU registered with its fabric whose cliques by type nvidia-smi does not print",
			typed:  true,
			output: "GPU-a, Completed, Success, cluster-a, 1, N/A\n",
			uuid:   "GPU-a",
			want: types.GPUFabric{
				UUID: "GPU-a", ClusterUUID: "cluster-a", CliqueID: "1", State: "Completed", Status: "Success",
			},
			wantReady: true,
		},
		{
			name:    "a GPU listed without its cliques by type",
			typed:   true,
			output:  "GPU-a, Completed, Success, cluster-a, 1\n",
			wantErr: `nvidia-smi reported "GPU-a, Completed, Success, cluster-a, 1", not a GPU's UUID and its NVLink fabric`,
		},
		{
			name:    "a clique that is not a type and an ID",
			typed:   true,
			output:  "GPU-a, Completed, Success, cluster-a, 1, Unicast Pointer:1 | Multicast Pointer\n",
			wantErr: `the NVLink cliques of GPU GPU-a: nvidia-smi reported the clique "Multicast Pointer", not a type and an ID`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listed, err := parseNvidiaSmiFabric(tc.output, tc.typed)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, listed[tc.uuid])
			assert.Equal(t, tc.wantReady, listed[tc.uuid].Ready())
		})
	}
}

func TestParseFabricCliques(t *testing.T) {
	unicast := types.FabricClique{Type: "Unicast Pointer", ID: 1}
	multicast := types.FabricClique{Type: types.FabricCliqueMulticastPointer, ID: 7}
	for _, tc := range []struct {
		name    string
		entries string
		want    []types.FabricClique
		// wantMulticast and wantReported are what the restore's check reads.
		wantMulticast []uint32
		wantReported  bool
		wantErr       string
	}{
		{
			name:    "unicast before multicast",
			entries: "Unicast Pointer:1 | Multicast Pointer:7",
			want:    []types.FabricClique{unicast, multicast}, wantMulticast: []uint32{7}, wantReported: true,
		},
		{
			name:    "multicast before unicast",
			entries: "Multicast Pointer:7 | Unicast Pointer:1",
			want:    []types.FabricClique{multicast, unicast}, wantMulticast: []uint32{7}, wantReported: true,
		},
		{
			name:    "no spaces",
			entries: "Unicast Pointer:1|Multicast Pointer:7",
			want:    []types.FabricClique{unicast, multicast}, wantMulticast: []uint32{7}, wantReported: true,
		},
		{
			name:    "more spaces",
			entries: "Unicast Pointer : 1  |  Multicast Pointer :  7 ",
			want:    []types.FabricClique{unicast, multicast}, wantMulticast: []uint32{7}, wantReported: true,
		},
		{
			// The logical endpoint cliques are kept, and are no multicast
			// pointer cliques.
			name:    "every type, and two multicast pointer cliques",
			entries: "Unicast Pointer:1 | Multicast Pointer:7 | Multicast Pointer:9 | Unicast LE:3 | Multicast LE:7",
			want: []types.FabricClique{
				unicast, multicast, {Type: "Multicast Pointer", ID: 9}, {Type: "Unicast LE", ID: 3}, {Type: "Multicast LE", ID: 7},
			},
			wantMulticast: []uint32{7, 9}, wantReported: true,
		},
		{
			name:    "a partition without multicast teams",
			entries: "Unicast Pointer:1",
			want:    []types.FabricClique{unicast}, wantReported: true,
		},
		{name: "not available", entries: "N/A"},
		{name: "not supported", entries: "[N/A]"},
		{name: "nothing", entries: ""},
		{
			name: "an entry without an ID", entries: "Unicast Pointer:1 | Multicast Pointer",
			wantErr: `nvidia-smi reported the clique "Multicast Pointer", not a type and an ID`,
		},
		{
			name: "an ID that is not a number", entries: "Multicast Pointer:one",
			wantErr: `nvidia-smi reported the clique "Multicast Pointer:one", not a type and an ID`,
		},
		{
			name: "an ID without a type", entries: ":1",
			wantErr: `nvidia-smi reported the clique ":1", not a type and an ID`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cliques, err := parseFabricCliques(tc.entries)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, cliques)
			multicast, reported := types.GPUFabric{Cliques: cliques}.MulticastCliques()
			assert.Equal(t, tc.wantMulticast, multicast)
			assert.Equal(t, tc.wantReported, reported)
		})
	}
}

func TestReadGPUFabric(t *testing.T) {
	queries := fakeNodeFabric(t, `cat <<'EOF'
`+gb300Fabric+`EOF`)

	got, err := ReadGPUFabric(context.Background(),
		[]string{"GPU-00000000-0000-4000-8000-000000000003", "GPU-00000000-0000-4000-8000-000000000000"})
	require.NoError(t, err)
	// In the order asked for, not in the order nvidia-smi lists them.
	assert.Equal(t, []string{"GPU-00000000-0000-4000-8000-000000000003", "GPU-00000000-0000-4000-8000-000000000000"},
		[]string{got[0].UUID, got[1].UUID})

	got, err = ReadGPUFabric(context.Background(), []string{"GPU-00000000-0000-4000-8000-000000000001"})
	require.NoError(t, err)
	assert.True(t, got[0].Ready())
	assert.Equal(t, 1, queries(), "one query serves another restore's GPUs")

	_, err = ReadGPUFabric(context.Background(), []string{"GPU-00000000-0000-4000-8000-000000000003", "GPU-b"})
	require.EqualError(t, err, "nvidia-smi did not report the NVLink fabric of GPU GPU-b")
	assert.Equal(t, 2, queries(), "a GPU that the last query did not list is read again")
}

func TestReadGPUFabricReadsAgainAfterItsLifetime(t *testing.T) {
	queries := fakeNodeFabric(t, `echo "GPU-a, Completed, Success, cluster-a, 1"`)
	read := func() {
		t.Helper()
		got, err := ReadGPUFabric(context.Background(), []string{"GPU-a"})
		require.NoError(t, err)
		require.True(t, got[0].Ready())
	}

	read()
	read()
	require.Equal(t, 1, queries())

	nodeFabric.Lock()
	nodeFabric.readAt = nodeFabric.readAt.Add(-fabricLifetime)
	nodeFabric.Unlock()
	read()
	assert.Equal(t, 2, queries())
}

func TestReadGPUFabricReadsAGPUThatWasNotReadyAgain(t *testing.T) {
	// The GPU registers with its fabric between the first query and the next.
	queries := fakeNodeFabric(t, `if [ "$(wc -l < "$queries")" -eq 1 ]; then
  echo "GPU-a, In Progress, N/A, N/A, N/A"
else
  echo "GPU-a, Completed, Success, cluster-a, 1"
fi`)

	for _, wantReady := range []bool{false, true, true} {
		got, err := ReadGPUFabric(context.Background(), []string{"GPU-a"})
		require.NoError(t, err)
		assert.Equal(t, wantReady, got[0].Ready())
	}
	assert.Equal(t, 2, queries(), "only a ready GPU is reused")
}

func TestReadGPUFabricSharesOneQueryAmongRestores(t *testing.T) {
	// The query outlasts every restore's arrival.
	queries := fakeNodeFabric(t, `sleep 0.2
cat <<'EOF'
`+gb300Fabric+`EOF`)

	var restores errgroup.Group
	for range 8 {
		restores.Go(func() error {
			_, err := ReadGPUFabric(context.Background(), []string{"GPU-00000000-0000-4000-8000-000000000002"})
			return err
		})
	}
	require.NoError(t, restores.Wait())
	assert.Equal(t, 1, queries())
}

func TestReadGPUFabricSaysWhyNvidiaSMIFailed(t *testing.T) {
	// What nvidia-smi prints, on stdout, when it finds no GPU.
	queries := fakeNodeFabric(t, `echo 'No devices were found'; exit 6`)

	for range 2 {
		_, err := ReadGPUFabric(context.Background(), []string{"GPU-00000000-0000-0000-0000-000000000000"})
		require.EqualError(t, err, "nvidia-smi "+driverLegacyQuery+": exit status 6: No devices were found")
	}
	assert.Equal(t, 2, queries(), "a failed query is not reused")
}

func TestReadGPUFabricReadsTheCliquesByType(t *testing.T) {
	asked := fakeNvidiaSMI(t, driverTypedQuery, `cat <<'EOF'
`+typedFabric+`EOF`)

	for _, uuid := range []string{"GPU-a", "GPU-b"} {
		got, err := ReadGPUFabric(context.Background(), []string{uuid})
		require.NoError(t, err)
		assert.True(t, got[0].Ready())
		assert.Equal(t, []types.FabricClique{{Type: "Unicast Pointer", ID: 1}, {Type: "Multicast Pointer", ID: 1}},
			got[0].Cliques)
	}
	assert.Equal(t, 1, asked(driverTypedQuery), "one query serves another restore's GPUs")
	assert.Zero(t, asked(driverLegacyQuery))
}

// An nvidia-smi older than v615 does not know a GPU's cliques by type. The
// agent asks it for them once, and from then on only for the rest.
func TestReadGPUFabricAsksAnOlderNvidiaSMIForTheCliquesByTypeOnce(t *testing.T) {
	asked := fakeNvidiaSMI(t, driverLegacyQuery, `cat <<'EOF'
`+gb300Fabric+`EOF`)

	for range 3 {
		got, err := ReadGPUFabric(context.Background(), []string{"GPU-00000000-0000-4000-8000-000000000002"})
		require.NoError(t, err)
		assert.True(t, got[0].Ready())
		assert.Equal(t, "1", got[0].CliqueID)
		assert.Empty(t, got[0].Cliques)
		_, reported := got[0].MulticastCliques()
		assert.False(t, reported)
		// The next read queries again.
		nodeFabric.Lock()
		nodeFabric.readAt = nodeFabric.readAt.Add(-fabricLifetime)
		nodeFabric.Unlock()
	}
	assert.Equal(t, 1, asked(driverTypedQuery), "the queries for the cliques by type")
	assert.Equal(t, 3, asked(driverLegacyQuery))
}

// Only an nvidia-smi that does not know the field is asked again without it.
func TestReadGPUFabricDoesNotAskAgainWithoutTheCliquesByTypeAfterAnotherFailure(t *testing.T) {
	asked := fakeNvidiaSMI(t, driverTypedQuery, `echo 'No devices were found'; exit 6`)

	for range 2 {
		_, err := ReadGPUFabric(context.Background(), []string{"GPU-a"})
		require.EqualError(t, err, "nvidia-smi "+driverTypedQuery+": exit status 6: No devices were found")
	}
	assert.Equal(t, 2, asked(driverTypedQuery))
	assert.Zero(t, asked(driverLegacyQuery))
}

// fakeNodeFabric installs an nvidia-smi older than v615, as on a GB300 node,
// that answers driverLegacyQuery for every GPU of the node with body, which
// may read the file $queries. It returns how many times it has answered.
func fakeNodeFabric(t *testing.T, body string) (queries func() int) {
	t.Helper()
	asked := fakeNvidiaSMI(t, driverLegacyQuery, body)
	return func() int { return asked(driverLegacyQuery) }
}

// fakeNvidiaSMI installs an nvidia-smi that answers the query knows, which is
// driverTypedQuery or driverLegacyQuery, for every GPU of the node with body. Body
// may read the file $queries, which has a line for each time it ran. The
// nvidia-smi refuses any other query as one refuses a field it does not know.
// fakeNvidiaSMI forgets what ReadGPUFabric read and learned before, and
// returns how many times nvidia-smi was asked a query.
func fakeNvidiaSMI(t *testing.T, knows, body string) (asked func(query string) int) {
	t.Helper()
	forget := func() {
		nodeFabric.Lock()
		nodeFabric.gpus, nodeFabric.readAt, nodeFabric.legacy = nil, time.Time{}, false
		nodeFabric.Unlock()
	}
	forget()
	t.Cleanup(forget)

	dir := t.TempDir()
	answered, all := filepath.Join(dir, "queries"), filepath.Join(dir, "asked")
	script := `#!/bin/sh
set -eu
test "$#" = 2
test "$2" = "--format=csv,noheader"
echo "$1" >> '` + all + `'
if [ "$1" != "` + knows + `" ]; then
  echo 'Field "fabric.cliques.entries" is not a valid field to query.'
  echo
  exit 2
fi
queries='` + answered + `'
echo query >> "$queries"
` + body + "\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "nvidia-smi"), []byte(script), 0o755))
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return func(query string) int {
		recorded, err := os.ReadFile(all)
		if errors.Is(err, os.ErrNotExist) {
			return 0
		}
		require.NoError(t, err)
		return strings.Count(string(recorded), query+"\n")
	}
}
