// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/checkpoint-restore/go-criu/v8/crit/images/cgroup"
	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
)

func readCgroupImage(dir string) (*cgroup.CgroupEntry, error) {
	img, err := decodeImage(dir, "cgroup.img", &cgroup.CgroupEntry{})
	if err != nil {
		return nil, err
	}
	if img.Magic != "CGROUP" {
		return nil, fmt.Errorf("unexpected cgroup.img image type %q", img.Magic)
	}
	if len(img.Entries) != 1 {
		return nil, fmt.Errorf("expected one entry in cgroup.img, got %d", len(img.Entries))
	}
	entry, ok := img.Entries[0].Message.(*cgroup.CgroupEntry)
	if !ok || len(entry.GetSets()) == 0 {
		return nil, errors.New("missing cgroup memberships in cgroup.img")
	}
	return entry, nil
}

// VerifyDumpControllers checks each task set before the agent publishes a
// filtered checkpoint. A CRIU build can accept an option without applying it.
func VerifyDumpControllers(dir string, want []string) error {
	entry, err := readCgroupImage(dir)
	if err != nil {
		return err
	}
	want = slices.Sorted(slices.Values(want))
	for _, set := range entry.GetSets() {
		got := make([]string, 0, len(set.GetCtls()))
		for _, ctl := range set.GetCtls() {
			got = append(got, ctl.GetName())
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			return fmt.Errorf("cgroup.img contains controllers %q, requested %q", got, want)
		}
	}
	return nil
}

// VerifyRestoreControllers prevents CRIU from keeping a source path when
// there is no destination mapping. Check both task memberships and the
// controller trees, including those in checkpoints made by older agents.
func VerifyRestoreControllers(dir string, roots []*criurpc.CgroupRoot) error {
	entry, err := readCgroupImage(dir)
	if err != nil {
		return err
	}
	// Order can differ between kernels. Keep each co-mount as one hierarchy.
	key := func(names []string) string { return strings.Join(slices.Sorted(slices.Values(names)), ",") }
	target := make(map[string]bool, len(roots))
	for _, root := range roots {
		target[key(strings.Split(root.GetCtrl(), ","))] = true
	}
	for _, set := range entry.GetSets() {
		if len(set.GetCtls()) == 0 {
			return errors.New("empty cgroup membership in cgroup.img")
		}
		for _, ctl := range set.GetCtls() {
			if !target[key(strings.Split(ctl.GetName(), ","))] {
				return fmt.Errorf("destination lacks cgroup hierarchy %q from cgroup.img", ctl.GetName())
			}
		}
	}
	for _, ctl := range entry.GetControllers() {
		names := ctl.GetCnames()
		if len(names) == 0 || !target[key(names)] {
			return fmt.Errorf("destination lacks cgroup hierarchy %q from cgroup.img", names)
		}
	}
	return nil
}
