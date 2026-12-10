// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cuda

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

// fabricQuery asks nvidia-smi for the columns parseNvidiaSmiFabric reads. Its
// last column, a GPU's cliques by type, is one that nvidia-smi knows from v615
// on. legacyFabricQuery asks an older nvidia-smi for the others.
const (
	legacyFabricQuery  = "--query-gpu=uuid,fabric.state,fabric.status,fabric.clusterUuid,fabric.cliqueId"
	fabricCliquesField = "fabric.cliques.entries"
	fabricQuery        = legacyFabricQuery + "," + fabricCliquesField
)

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
	// legacy is set, for the life of the process, once nvidia-smi has refused
	// fabricQuery because it does not know the cliques by type. Every query
	// after that is legacyFabricQuery.
	legacy bool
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
//
// A GPU's cliques by type come with the rest from nvidia-smi v615 on. An older
// nvidia-smi reports the rest alone, and the GPUs then have no Cliques.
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
//
// An nvidia-smi that does not know the cliques by type refuses fabricQuery.
// The query then runs again as legacyFabricQuery, this time and every time
// after it. Any other failure is the query's failure.
func queryNodeFabric() (map[string]types.GPUFabric, error) {
	ctx, cancel := context.WithTimeout(context.Background(), nvidiaSMITimeout)
	defer cancel()
	readAt := time.Now()
	nodeFabric.Lock()
	query := fabricQuery
	if nodeFabric.legacy {
		query = legacyFabricQuery
	}
	nodeFabric.Unlock()
	output, err := exec.CommandContext(ctx, "nvidia-smi", query, "--format=csv,noheader").Output()
	if query == fabricQuery && refusedCliquesField(err, output) {
		nodeFabric.Lock()
		nodeFabric.legacy = true
		nodeFabric.Unlock()
		query = legacyFabricQuery
		output, err = exec.CommandContext(ctx, "nvidia-smi", query, "--format=csv,noheader").Output()
	}
	if err != nil {
		// nvidia-smi says why on stdout, such as that it found no GPU.
		if reason := bytes.TrimSpace(output); len(reason) > 0 {
			err = fmt.Errorf("%w: %s", err, reason)
		}
		return nil, fmt.Errorf("nvidia-smi %s: %w", query, err)
	}
	gpus, err := parseNvidiaSmiFabric(string(output), query == fabricQuery)
	if err != nil {
		return nil, err
	}
	nodeFabric.Lock()
	nodeFabric.gpus, nodeFabric.readAt = gpus, readAt
	nodeFabric.Unlock()
	return gpus, nil
}

// refusedCliquesField reports that nvidia-smi, which failed with err and
// printed output, refused the query because it does not know the cliques by
// type. It then prints: Field "fabric.cliques.entries" is not a valid field to
// query.
func refusedCliquesField(err error, output []byte) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) &&
		bytes.Contains(output, []byte(fabricCliquesField)) && bytes.Contains(output, []byte("not a valid field"))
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

// parseNvidiaSmiFabric reads the unquoted CSV of fabricQuery or, unless typed
// is set, of legacyFabricQuery, a row per GPU, by UUID. nvidia-smi prints a
// value it cannot read as N/A, which leaves the GPU not ready. A row without
// every column is an error, rather than a GPU whose fabric is unknown.
func parseNvidiaSmiFabric(output string, typed bool) (map[string]types.GPUFabric, error) {
	columns := 5
	if typed {
		columns = 6
	}
	fabrics := map[string]types.GPUFabric{}
	for _, line := range strings.Split(output, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		fields := strings.Split(line, ",")
		if len(fields) != columns {
			return nil, fmt.Errorf("nvidia-smi reported %q, not a GPU's UUID and its NVLink fabric", line)
		}
		for i := range fields {
			fields[i] = strings.TrimSpace(fields[i])
		}
		fabric := types.GPUFabric{
			UUID: fields[0], State: fields[1], Status: fields[2], ClusterUUID: fields[3], CliqueID: fields[4],
		}
		if typed {
			cliques, err := parseFabricCliques(fields[5])
			if err != nil {
				return nil, fmt.Errorf("the NVLink cliques of GPU %s: %w", fabric.UUID, err)
			}
			fabric.Cliques = cliques
		}
		fabrics[fabric.UUID] = fabric
	}
	return fabrics, nil
}

// parseFabricCliques reads one GPU's cliques by type as nvidia-smi prints
// them: each as its type, a colon and its ID, with a pipe between them, such
// as "Unicast Pointer:1 | Multicast Pointer:1". The spaces around the pipe
// and the colon may be missing. A GPU for which nvidia-smi prints N/A, or
// nothing, reported none.
func parseFabricCliques(entries string) ([]types.FabricClique, error) {
	if entries == "" || entries == "N/A" || entries == "[N/A]" {
		return nil, nil
	}
	var cliques []types.FabricClique
	for _, entry := range strings.Split(entries, "|") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		// The ID follows the last colon, whatever the type's name holds.
		colon := strings.LastIndex(entry, ":")
		if colon < 0 {
			return nil, fmt.Errorf("nvidia-smi reported the clique %q, not a type and an ID", entry)
		}
		kind := strings.TrimSpace(entry[:colon])
		id, err := strconv.ParseUint(strings.TrimSpace(entry[colon+1:]), 10, 32)
		if kind == "" || err != nil {
			return nil, fmt.Errorf("nvidia-smi reported the clique %q, not a type and an ID", entry)
		}
		cliques = append(cliques, types.FabricClique{Type: kind, ID: uint32(id)})
	}
	return cliques, nil
}
