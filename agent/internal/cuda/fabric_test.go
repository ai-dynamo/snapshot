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

// gb300Fabric is what nvidia-smi 580.173.02 prints for fabricQuery on a GB300
// node, whose four GPUs have registered with their NVLink fabric, with its UUIDs
// replaced.
const gb300Fabric = `GPU-00000000-0000-4000-8000-000000000000, Completed, Success, a1b2c3d4-0000-4000-8000-00000000c1a5, 1
GPU-00000000-0000-4000-8000-000000000001, Completed, Success, a1b2c3d4-0000-4000-8000-00000000c1a5, 1
GPU-00000000-0000-4000-8000-000000000002, Completed, Success, a1b2c3d4-0000-4000-8000-00000000c1a5, 1
GPU-00000000-0000-4000-8000-000000000003, Completed, Success, a1b2c3d4-0000-4000-8000-00000000c1a5, 1
`

func TestParseNvidiaSmiFabric(t *testing.T) {
	for _, tc := range []struct {
		name      string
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
	} {
		t.Run(tc.name, func(t *testing.T) {
			listed, err := parseNvidiaSmiFabric(tc.output)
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
		require.EqualError(t, err, "nvidia-smi "+fabricQuery+": exit status 6: No devices were found")
	}
	assert.Equal(t, 2, queries(), "a failed query is not reused")
}

// fakeNodeFabric installs an nvidia-smi that answers fabricQuery for every GPU
// of the node with body, which may read the file $queries. It forgets what
// ReadGPUFabric read before, and returns how many times nvidia-smi has run.
func fakeNodeFabric(t *testing.T, body string) (queries func() int) {
	t.Helper()
	forget := func() {
		nodeFabric.Lock()
		nodeFabric.gpus, nodeFabric.readAt = nil, time.Time{}
		nodeFabric.Unlock()
	}
	forget()
	t.Cleanup(forget)

	dir := t.TempDir()
	log := filepath.Join(dir, "queries")
	script := `#!/bin/sh
set -eu
test "$#" = 2
test "$1" = "` + fabricQuery + `"
test "$2" = "--format=csv,noheader"
queries='` + log + `'
echo query >> "$queries"
` + body + "\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "nvidia-smi"), []byte(script), 0o755))
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return func() int {
		recorded, err := os.ReadFile(log)
		if errors.Is(err, os.ErrNotExist) {
			return 0
		}
		require.NoError(t, err)
		return strings.Count(string(recorded), "\n")
	}
}
