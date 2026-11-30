// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/labels"

	"github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const (
	podGroupRestoreDeadlineFlag  = "pod-group-restore-deadline"
	podGroupFormationTimeoutFlag = "pod-group-formation-timeout"
)

// podGroupConfig turns on the PodGroupSnapshot and PodGroupRestore controllers
// and tells them how to find the node agent Pods, whose readiness and group
// protocols admission checks on each member's node.
type podGroupConfig struct {
	enabled          bool
	agentNamespace   string
	agentSelector    string
	restoreDeadline  time.Duration
	formationTimeout time.Duration
}

// bindPodGroupFlags binds the pod group settings and restore bounds.
func bindPodGroupFlags(flags *flag.FlagSet) *podGroupConfig {
	cfg := &podGroupConfig{}
	flags.BoolVar(&cfg.enabled, "enable-pod-groups", false,
		"Run the PodGroupSnapshot and PodGroupRestore controllers (alpha); requires --agent-namespace and --agent-selector")
	flags.StringVar(&cfg.agentNamespace, "agent-namespace", "",
		"Namespace of the node agent Pods that pod-group admission checks")
	flags.StringVar(&cfg.agentSelector, "agent-selector", "",
		"Label selector of the node agent Pods that pod-group admission checks")
	flags.DurationVar(&cfg.restoreDeadline, podGroupRestoreDeadlineFlag, time.Hour,
		"Time allowed for a PodGroupRestore after its group forms")
	flags.DurationVar(&cfg.formationTimeout, podGroupFormationTimeoutFlag, 30*time.Minute,
		"Time allowed for a PodGroupRestore to form once the operator sees a member scheduled")
	return cfg
}

// validateRestoreBounds checks that both durations fit the restore spec's
// limits in whole seconds.
func (c *podGroupConfig) validateRestoreBounds() error {
	max := time.Duration(v1alpha1.PodGroupMaxDeadlineSeconds) * time.Second
	for _, bound := range []struct {
		name  string
		value time.Duration
	}{
		{podGroupRestoreDeadlineFlag, c.restoreDeadline},
		{podGroupFormationTimeoutFlag, c.formationTimeout},
	} {
		if bound.value < time.Second || bound.value > max || bound.value%time.Second != 0 {
			return fmt.Errorf("--%s must be a whole number of seconds from 1 to %d",
				bound.name, v1alpha1.PodGroupMaxDeadlineSeconds)
		}
	}
	return nil
}

// selector returns the agent Pods' label selector. It refuses an empty one,
// which would take every Pod in the namespace for an agent.
func (c *podGroupConfig) selector() (labels.Selector, error) {
	if c.agentNamespace == "" {
		return nil, errors.New("--agent-namespace is required with --enable-pod-groups")
	}
	selector, err := labels.Parse(c.agentSelector)
	if err != nil {
		return nil, fmt.Errorf("parse --agent-selector: %w", err)
	}
	if selector.Empty() {
		return nil, errors.New("--agent-selector is required with --enable-pod-groups")
	}
	return selector, nil
}
