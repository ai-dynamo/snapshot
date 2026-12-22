// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"os"

	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	"github.com/ai-dynamo/snapshot/api/storage"
	"github.com/ai-dynamo/snapshot/operator/internal/controller"
)

// managerCacheOptions trims the cached Pods and limits the cached Secrets and
// ConfigMaps to the given namespace.
func managerCacheOptions(namespace string) cache.Options {
	options := operatorCacheOptions()
	if namespace != "" {
		namespaced := map[string]cache.Config{namespace: {}}
		options.ByObject[&corev1.Secret{}] = cache.ByObject{Namespaces: namespaced}
		options.ByObject[&corev1.ConfigMap{}] = cache.ByObject{Namespaces: namespaced}
	}
	return options
}

// mustSetupSnapshotStoreController adds the SnapshotStore controller to the
// manager and exits on an error. It fills the clients, the recorder and the
// cluster ID of the reconciler, and returns the cluster ID. Without a
// namespace the controller is off and the cluster ID is empty.
func mustSetupSnapshotStoreController(mgr ctrl.Manager, reconciler *controller.SnapshotStoreReconciler) string {
	if reconciler.Namespace == "" {
		ctrl.Log.Info("SnapshotStore controller is disabled, and the orphan sweep deletes nothing: POD_NAMESPACE is not set")
		return ""
	}
	clusterID, err := kubeSystemUID(context.Background(), mgr.GetAPIReader())
	if err != nil {
		ctrl.Log.Error(err, "unable to identify the cluster")
		os.Exit(1)
	}
	reconciler.Client = mgr.GetClient()
	reconciler.APIReader = mgr.GetAPIReader()
	reconciler.Recorder = mgr.GetEventRecorderFor("snapshotstore-controller")
	reconciler.ClusterID = clusterID
	if err := reconciler.SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to set up SnapshotStore controller")
		os.Exit(1)
	}
	return clusterID
}

// mustAddDefaultSnapshotStoreCreator adds the creator of the default
// SnapshotStore to the manager and exits on an error.
func mustAddDefaultSnapshotStoreCreator(mgr ctrl.Manager, name string, cfg storage.Config) {
	if err := mgr.Add(&controller.DefaultSnapshotStoreCreator{
		Client:   mgr.GetClient(),
		Reader:   mgr.GetAPIReader(),
		Name:     name,
		Config:   cfg,
		Recorder: mgr.GetEventRecorderFor("default-snapshotstore"),
	}); err != nil {
		ctrl.Log.Error(err, "unable to set up the default SnapshotStore")
		os.Exit(1)
	}
}

// mustSetupSharedSnapshotController adds the SharedSnapshot controller to the
// manager and exits on an error. It fills the clients of the reconciler.
func mustSetupSharedSnapshotController(mgr ctrl.Manager, reconciler *controller.SharedSnapshotReconciler) {
	reconciler.Client = mgr.GetClient()
	reconciler.APIReader = mgr.GetAPIReader()
	if err := reconciler.SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to set up SharedSnapshot controller")
		os.Exit(1)
	}
}
