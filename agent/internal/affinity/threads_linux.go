// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package affinity

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
	"k8s.io/utils/cpuset"

	"github.com/ai-dynamo/snapshot/agent/internal/cuda"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

// Topology runs in the agent, where both the host's PCI topology and the
// container's effective cgroup limits are visible.
func Topology(proc, sys, cgroup string, gpus []string) (types.CPUTopology, error) {
	var t types.CPUTopology
	if cgroup == "" || len(gpus) == 0 {
		return t, fmt.Errorf("CPU placement requires a container cgroup and GPUs")
	}
	allowed, err := readCPUs(filepath.Join(cgroup, "cpuset.cpus.effective"))
	if err != nil {
		return t, err
	}
	t.Allowed = allowed.List()
	t.Local = make(map[int][]int)
	buses, err := cuda.HostBusIDs(proc)
	if err != nil {
		return t, err
	}
	for _, gpu := range gpus {
		bus := buses[gpu]
		if bus == "" {
			return t, fmt.Errorf("missing PCI address for GPU %s", gpu)
		}
		b, err := os.ReadFile(filepath.Join(sys, "bus/pci/devices", bus, "numa_node"))
		if err != nil {
			return t, err
		}
		node, err := strconv.Atoi(strings.TrimSpace(string(b)))
		if err == nil && node == -1 {
			// PCI reports unknown locality even on some single-node hosts.
			// Only infer proximity if there is exactly one CPU node.
			nodes, readErr := readCPUs(filepath.Join(sys, "devices/system/node/has_cpu"))
			if readErr == nil && nodes.Size() == 1 {
				node = nodes.List()[0]
			}
		}
		if err != nil || node < 0 {
			return t, fmt.Errorf("unknown NUMA node for GPU %s", gpu)
		}
		t.GPUNodes = append(t.GPUNodes, node)
		if _, ok := t.Local[node]; ok {
			continue
		}
		cpus, err := readCPUs(filepath.Join(sys, "devices/system/node", fmt.Sprintf("node%d", node), "cpulist"))
		if err != nil {
			return t, err
		}
		t.Local[node] = cpus.Intersection(allowed).List()
	}
	return t, nil
}

func readCPUs(path string) (cpuset.CPUSet, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return cpuset.CPUSet{}, err
	}
	cpus, err := cpuset.Parse(strings.TrimSpace(string(data)))
	if err != nil || cpus.IsEmpty() {
		return cpuset.CPUSet{}, fmt.Errorf("invalid or empty CPU list in %s", path)
	}
	return cpus, nil
}

type thread struct {
	tid  int
	cpus cpuset.CPUSet
}

// The agent sees host IDs at dump. nsrestore sees IDs in the placeholder
// namespace. Only the inner ID is stable across the two calls.
func threads(proc string, pids []int) (map[int]thread, error) {
	out := make(map[int]thread)
	for _, pid := range pids {
		dir := filepath.Join(proc, strconv.Itoa(pid), "task")
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			path := filepath.Join(dir, e.Name(), "status")
			t, inner, err := readThread(path)
			if err != nil {
				return nil, err
			}
			if _, exists := out[inner]; exists || strconv.Itoa(t.tid) != e.Name() {
				return nil, fmt.Errorf("ambiguous thread identity in %s", path)
			}
			out[inner] = t
		}
	}
	return out, nil
}

func readThread(path string) (thread, int, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return thread{}, 0, err
	}
	var t thread
	var inner int
	for line := range strings.SplitSeq(string(data), "\n") {
		if ids, ok := strings.CutPrefix(line, "NSpid:"); ok {
			f := strings.Fields(ids)
			if len(f) != 2 {
				return thread{}, 0, fmt.Errorf("expected two PID namespaces in %s", path)
			}
			t.tid, _ = strconv.Atoi(f[0])
			inner, _ = strconv.Atoi(f[1])
		}
		if mask, ok := strings.CutPrefix(line, "Cpus_allowed_list:"); ok {
			t.cpus, err = cpuset.Parse(strings.TrimSpace(mask))
			if err != nil {
				return thread{}, 0, err
			}
		}
	}
	if t.tid <= 0 || inner <= 0 || t.cpus.IsEmpty() {
		return thread{}, 0, fmt.Errorf("missing thread identity or affinity in %s", path)
	}
	return t, inner, nil
}

// Capture is called while CRIU holds the source tree stopped. Store a
// repeated mask once even when hundreds of helper threads inherit it.
func Capture(proc string, pids []int, saved *types.CPUAffinity) error {
	tasks, err := threads(proc, pids)
	if err != nil {
		return err
	}
	groups := map[string]int{}
	for _, tid := range slices.Sorted(maps.Keys(tasks)) {
		cpus := tasks[tid].cpus
		key := cpus.String()
		i, ok := groups[key]
		if !ok {
			i = len(saved.Masks)
			groups[key] = i
			saved.Masks = append(saved.Masks, types.ThreadMask{CPUs: cpus.List()})
		}
		saved.Masks[i].TIDs = append(saved.Masks[i].TIDs, tid)
	}
	_, err = Resolve(saved, saved.Source)
	return err
}

// Apply only addresses live threads enumerated under the restored root.
// A saved ID is never passed directly to a scheduler syscall.
func (p Plan) Apply(root int, pids []int) error {
	processes, err := snapshotruntime.ReadProcessTable("/proc")
	if err != nil {
		return err
	}
	observed, err := snapshotruntime.ResolveManifestPIDsToObservedPIDs(processes, root, pids)
	if err != nil {
		return err
	}
	tasks, err := threads("/proc", observed)
	if err != nil {
		return err
	}
	if len(tasks) != len(p) {
		return fmt.Errorf("restored %d CUDA threads, expected %d", len(tasks), len(p))
	}
	for tid := range tasks {
		if _, ok := p[tid]; !ok {
			return fmt.Errorf("unexpected restored thread %d", tid)
		}
	}
	for tid, task := range tasks {
		mask := p[tid]
		if !task.cpus.Equals(mask) {
			if err := setMask(task.tid, mask); err != nil {
				return fmt.Errorf("thread %d: %w", tid, err)
			}
		}
	}
	return nil
}

func getMask(tid int) (cpuset.CPUSet, error) {
	for size := 1024; size <= 1<<20; size *= 2 {
		bits := unix.NewCPUSet(size)
		if err := unix.SchedGetaffinityDynamic(tid, bits); err != nil {
			if err == unix.EINVAL {
				continue
			}
			return cpuset.CPUSet{}, err
		}
		ids := make([]int, 0, bits.Count())
		for i := range size {
			if bits.IsSet(i) {
				ids = append(ids, i)
			}
		}
		return cpuset.New(ids...), nil
	}
	return cpuset.CPUSet{}, fmt.Errorf("kernel CPU mask too large")
}

func setMask(tid int, cpus cpuset.CPUSet) error {
	ids := cpus.List()
	mask := unix.NewCPUSet(ids[len(ids)-1] + 1)
	for _, id := range ids {
		mask.Set(id)
	}
	if err := unix.SchedSetaffinityDynamic(tid, mask); err != nil {
		return err
	}
	// Linux can accept a request but silently drop bits outside the cpuset.
	actual, err := getMask(tid)
	if err != nil {
		return err
	}
	if !actual.Equals(cpus) {
		return fmt.Errorf("effective CPU mask %s, requested %s", actual, cpus)
	}
	return nil
}
