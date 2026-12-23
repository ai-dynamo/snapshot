// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/ai-dynamo/snapshot/operator/internal/controller"
	ctrl "sigs.k8s.io/controller-runtime"
)

type nodeCacheConfig struct{ maxStoreFills int }

func bindNodeCacheFlags(flags *flag.FlagSet) *nodeCacheConfig {
	cfg := &nodeCacheConfig{}
	flags.Func("node-cache-max-store-fills", "Maximum concurrent node-cache fills; omission disables the node cache coordinator", func(value string) error {
		limit, err := strconv.Atoi(value)
		if err != nil || limit <= 0 {
			return fmt.Errorf("--node-cache-max-store-fills must be a positive integer")
		}
		cfg.maxStoreFills = limit
		return nil
	})
	return cfg
}

func setupNodeCacheController(mgr ctrl.Manager, cfg *nodeCacheConfig) error {
	if cfg.maxStoreFills == 0 {
		return nil
	}
	reconciler := &controller.SnapshotNodeCacheReconciler{Client: mgr.GetClient(), NonCacheReadClient: mgr.GetAPIReader(), MaxStoreFills: cfg.maxStoreFills, Now: time.Now}
	return reconciler.SetupWithManager(mgr)
}

func mustSetupNodeCacheController(mgr ctrl.Manager, cfg *nodeCacheConfig) {
	if err := setupNodeCacheController(mgr, cfg); err != nil {
		ctrl.Log.Error(err, "unable to set up node cache controller")
		os.Exit(1)
	}
}
