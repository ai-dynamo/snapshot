// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package affinity

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
	"gopkg.in/yaml.v3"
	"k8s.io/utils/cpuset"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

func example() (*types.CPUAffinity, types.CPUTopology) {
	return &types.CPUAffinity{
		Source: types.CPUTopology{Allowed: []int{2, 3, 4, 5}, GPUNodes: []int{0, 0, 1}, Local: map[int][]int{0: {2, 3}, 1: {4, 5}}},
		Masks:  []types.ThreadMask{{CPUs: []int{2}, TIDs: []int{31, 32}}, {CPUs: []int{2, 3}, TIDs: []int{33}}, {CPUs: []int{4}, TIDs: []int{34}}, {CPUs: []int{2, 3, 4, 5}, TIDs: []int{35}}},
	}, types.CPUTopology{Allowed: []int{2, 3, 8, 9}, GPUNodes: []int{1, 1, 0}, Local: map[int][]int{0: {2, 3}, 1: {8, 9}}}
}

func TestResolve(t *testing.T) {
	s, d := example()
	got, err := Resolve(s, d)
	require.NoError(t, err)
	require.Equal(t, Plan{31: cpuset.New(8), 32: cpuset.New(8), 33: cpuset.New(8, 9), 34: cpuset.New(2), 35: cpuset.New(2, 3, 8, 9)}, got)
	got, err = Resolve(s, s.Source)
	require.NoError(t, err)
	require.Equal(t, cpuset.New(2), got[31])
	got, err = Resolve(nil, d)
	require.NoError(t, err)
	require.Nil(t, got)
}

func TestRejectIncompletePlan(t *testing.T) {
	for name, edit := range map[string]func(*types.CPUAffinity, *types.CPUTopology){
		"split":            func(_ *types.CPUAffinity, d *types.CPUTopology) { d.GPUNodes[1] = 0 },
		"merged":           func(_ *types.CPUAffinity, d *types.CPUTopology) { d.GPUNodes[2] = 1 },
		"restricted":       func(_ *types.CPUAffinity, d *types.CPUTopology) { d.Local[1] = []int{8} },
		"absent":           func(_ *types.CPUAffinity, d *types.CPUTopology) { d.GPUNodes = nil },
		"ambiguous thread": func(s *types.CPUAffinity, _ *types.CPUTopology) { s.Masks[1].TIDs = []int{31} },
		"unknown cpu":      func(s *types.CPUAffinity, _ *types.CPUTopology) { s.Masks[1].CPUs = []int{88} },
		"no threads":       func(s *types.CPUAffinity, _ *types.CPUTopology) { s.Masks = nil },
		"pinned":           func(s *types.CPUAffinity, _ *types.CPUTopology) { s.CoLocate = true },
	} {
		t.Run(name, func(t *testing.T) {
			s, d := example()
			edit(s, &d)
			got, err := Resolve(s, d)
			require.Error(t, err)
			require.Nil(t, got)
		})
	}
}

func TestCoLocate(t *testing.T) {
	s, d := example()
	s.Masks = s.Masks[3:]
	s.CoLocate = true
	got, err := Resolve(s, d)
	require.NoError(t, err)
	require.Equal(t, cpuset.New(8, 9), got[35])
	delete(d.Local, 1)
	got, err = Resolve(s, d)
	require.NoError(t, err)
	require.Equal(t, cpuset.New(2, 3), got[35])
	delete(d.Local, 0)
	_, err = Resolve(s, d)
	require.Error(t, err)
}

func TestCapture(t *testing.T) {
	root := t.TempDir()
	write := func(name, value string) {
		path := filepath.Join(root, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0700))
		require.NoError(t, os.WriteFile(path, []byte(value), 0600))
	}
	write("driver/nvidia/gpus/0000:01:00.0/information", "GPU UUID: GPU-a\n")
	write("bus/pci/devices/0000:01:00.0/numa_node", "0\n")
	write("devices/system/node/node0/cpulist", "0-7\n")
	write("cpuset.cpus.effective", "2-5,8\n")
	source, err := Topology(root, root, root, []string{"GPU-a"})
	require.NoError(t, err)
	require.Equal(t, []int{2, 3, 4, 5}, source.Local[0])
	for _, tid := range []int{71, 72} {
		write(fmt.Sprintf("71/task/%d/status", tid), fmt.Sprintf("NSpid:\t%d\t%d\nCpus_allowed_list:\t2-3\n", tid, tid-70))
	}
	s := &types.CPUAffinity{Source: source}
	require.NoError(t, Capture(root, []int{71}, s))
	require.Equal(t, []types.ThreadMask{{CPUs: []int{2, 3}, TIDs: []int{1, 2}}}, s.Masks)
	data, err := yaml.Marshal(s)
	require.NoError(t, err)
	var roundtrip types.CPUAffinity
	require.NoError(t, yaml.Unmarshal(data, &roundtrip))
	require.Equal(t, *s, roundtrip)
	write("71/task/72/status", "NSpid: 72 1\nCpus_allowed_list: 2\n")
	require.Error(t, Capture(root, []int{71}, s))
	write("71/task/72/status", "NSpid: 72 2 1\nCpus_allowed_list: 2\n")
	require.Error(t, Capture(root, []int{71}, s))
	write("bus/pci/devices/0000:01:00.0/numa_node", "-1\n")
	write("devices/system/node/has_cpu", "0-1\n")
	_, err = Topology(root, root, root, []string{"GPU-a"})
	require.Error(t, err)
	write("devices/system/node/has_cpu", "0\n")
	inferred, err := Topology(root, root, root, []string{"GPU-a"})
	require.NoError(t, err)
	require.Equal(t, source, inferred)
}

func TestSetMaskReadback(t *testing.T) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	tid := unix.Gettid()
	orig, err := getMask(tid)
	require.NoError(t, err)
	defer func() { require.NoError(t, setMask(tid, orig)) }()
	single := cpuset.New(orig.List()[0])
	require.NoError(t, setMask(tid, single))
	got, err := getMask(tid)
	require.NoError(t, err)
	require.Equal(t, single, got)
	// The kernel silently discards the nonexistent bit.
	require.ErrorContains(t, setMask(tid, single.Union(cpuset.New(1<<18))), "effective CPU mask")
}
