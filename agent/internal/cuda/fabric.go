// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cuda

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

// fabricQuery asks nvidia-smi for the columns parseNvidiaSmiFabric reads.
const fabricQuery = "--query-gpu=uuid,fabric.state,fabric.status,fabric.clusterUuid,fabric.cliqueId"

// fabricLifetime is how long ReadGPUFabric reuses what nvidia-smi reported.
// The members of a group that restore onto one node read their GPUs within
// seconds of each other, so one query serves them all. A GPU that leaves its
// clique is read again within this time. Until then a restore onto it passes
// admission, and fails later, when its members cannot share their GPU memory.
const fabricLifetime = 30 * time.Second

// nodeFabric is where every GPU of the node was in its NVLink fabric when
// nvidia-smi last reported it, and the query that reads it again.
var nodeFabric struct {
	sync.Mutex
	gpus   map[string]types.GPUFabric
	readAt time.Time
	query  singleflight.Group
}

// ReadGPUFabric reads where each GPU of uuids is in its NVLink fabric, in the
// order of uuids. nvidia-smi runs in the agent, which sees every GPU of the
// node, as it does to resolve an NVIDIA_VISIBLE_DEVICES selection, so the
// container that holds the GPUs needs no nvidia-smi of its own.
//
// One query reads every GPU of the node, and the restores that ask while it
// runs share it. What it reports is reused for fabricLifetime, but only for
// GPUs that had registered with their fabric. A GPU that it did not list, or
// that was not ready, is read again, since a GPU may still be registering
// when the agent starts.
func ReadGPUFabric(ctx context.Context, uuids []string) ([]types.GPUFabric, error) {
	if fabrics, ok := recentFabric(uuids); ok {
		return fabrics, nil
	}
	query := nodeFabric.query.DoChan("", func() (any, error) { return queryNodeFabric() })
	select {
	case result := <-query:
		if result.Err != nil {
			return nil, result.Err
		}
		return fabricOf(result.Val.(map[string]types.GPUFabric), uuids)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// recentFabric returns what the last query reported of uuids, if it ran within
// fabricLifetime and every one of them had registered with its fabric.
func recentFabric(uuids []string) ([]types.GPUFabric, bool) {
	nodeFabric.Lock()
	defer nodeFabric.Unlock()
	if time.Since(nodeFabric.readAt) >= fabricLifetime {
		return nil, false
	}
	fabrics, err := fabricOf(nodeFabric.gpus, uuids)
	if err != nil {
		return nil, false
	}
	for _, fabric := range fabrics {
		if !fabric.Ready() {
			return nil, false
		}
	}
	return fabrics, true
}

// queryNodeFabric runs nvidia-smi for every GPU of the node and keeps what it
// reports. Every restore that waits for the query shares it, so it runs under
// no one restore's context.
func queryNodeFabric() (map[string]types.GPUFabric, error) {
	ctx, cancel := context.WithTimeout(context.Background(), nvidiaSMITimeout)
	defer cancel()
	readAt := time.Now()
	output, err := exec.CommandContext(ctx, "nvidia-smi", fabricQuery, "--format=csv,noheader").Output()
	if err != nil {
		// nvidia-smi says why on stdout, such as that it found no GPU.
		if reason := bytes.TrimSpace(output); len(reason) > 0 {
			err = fmt.Errorf("%w: %s", err, reason)
		}
		return nil, fmt.Errorf("nvidia-smi %s: %w", fabricQuery, err)
	}
	gpus, err := parseNvidiaSmiFabric(string(output))
	if err != nil {
		return nil, err
	}
	nodeFabric.Lock()
	nodeFabric.gpus, nodeFabric.readAt = gpus, readAt
	nodeFabric.Unlock()
	return gpus, nil
}

// fabricOf returns the fabric of each GPU of uuids from gpus, in the order of
// uuids.
func fabricOf(gpus map[string]types.GPUFabric, uuids []string) ([]types.GPUFabric, error) {
	fabrics := make([]types.GPUFabric, len(uuids))
	for i, uuid := range uuids {
		fabric, ok := gpus[uuid]
		if !ok {
			return nil, fmt.Errorf("nvidia-smi did not report the NVLink fabric of GPU %s", uuid)
		}
		fabrics[i] = fabric
	}
	return fabrics, nil
}

// parseNvidiaSmiFabric reads fabricQuery's unquoted CSV, a row per GPU, by
// UUID. nvidia-smi prints a value it cannot read as N/A, which leaves the GPU
// not ready. A row without every column is an error, rather than a GPU whose
// fabric is unknown.
func parseNvidiaSmiFabric(output string) (map[string]types.GPUFabric, error) {
	fabrics := map[string]types.GPUFabric{}
	for _, line := range strings.Split(output, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		fields := strings.Split(line, ",")
		if len(fields) != 5 {
			return nil, fmt.Errorf("nvidia-smi reported %q, not a GPU's UUID and its NVLink fabric", line)
		}
		for i := range fields {
			fields[i] = strings.TrimSpace(fields[i])
		}
		fabrics[fields[0]] = types.GPUFabric{
			UUID: fields[0], State: fields[1], Status: fields[2], ClusterUUID: fields[3], CliqueID: fields[4],
		}
	}
	return fabrics, nil
}
