// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/controller"
	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	"github.com/ai-dynamo/snapshot/agent/internal/nodecache"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/snapshotstore"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const storeResyncInterval = 10 * time.Second
const storeSyncTimeout = 10 * time.Second

func newKubernetesClients(config *rest.Config) (controller.Clients, error) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return controller.Clients{}, fmt.Errorf("register core API: %w", err)
	}
	if err := snapshotv1alpha1.AddToScheme(scheme); err != nil {
		return controller.Clients{}, fmt.Errorf("register Snapshot API: %w", err)
	}
	clients := controller.Clients{}
	var err error
	if clients.Kubernetes, err = kubernetes.NewForConfig(config); err != nil {
		return clients, fmt.Errorf("construct Kubernetes client: %w", err)
	}
	if clients.API, err = client.New(config, client.Options{Scheme: scheme}); err != nil {
		return clients, fmt.Errorf("construct Snapshot client: %w", err)
	}
	if clients.Dynamic, err = dynamic.NewForConfig(config); err != nil {
		return clients, fmt.Errorf("construct dynamic client: %w", err)
	}
	return clients, nil
}

// startStoreSource owns the one shared informer; a late CRD keeps retrying after
// the bounded startup wait. Each consumer sees the same synchronization state.
func startStoreSource(ctx context.Context, dynamicClient dynamic.Interface) (snapshotstore.InformerSource, func()) {
	factory := dynamicinformer.NewDynamicSharedInformerFactory(dynamicClient, storeResyncInterval)
	source := snapshotstore.InformerSource{Informer: factory.ForResource(snapshotstore.GVR).Informer()}
	factory.Start(ctx.Done())
	return source, factory.Shutdown
}

func newStoreResolver(cfg *types.AgentConfig, clients controller.Clients, source snapshotstore.Source) *snapshotstore.Resolver {
	return &snapshotstore.Resolver{Source: source,
		Claims: snapshotstore.Claims{BasePath: cfg.Storage.BasePath, ListedDirectory: types.ListedClaimsDirectory, DefaultClaim: cfg.Storage.ClaimName, Listed: cfg.Storage.ClaimNames, MountPoints: func() (map[string]bool, error) { return snapshotstore.ReadMountPoints("/proc/self/mountinfo") }},
		S3:     snapshotstore.S3Reader{Clientset: clients.Kubernetes, Namespace: os.Getenv("POD_NAMESPACE")}}
}

// newNodeControllers installs the managed view before capture, restore or group
// workers can copy the artifact resolver. A real nil Access keeps manual mode.
func newNodeControllers(cfg *types.AgentConfig, rt snapshotruntime.Runtime, clients controller.Clients, stores snapshotstore.Source, resolver *snapshotstore.Resolver, logger logr.Logger) (*controller.NodeController, *nodecache.Controller) {
	var cacheController *nodecache.Controller
	var access localcopy.Access
	if cfg.Storage.NodeCacheEnabled && cfg.Storage.NodeCacheSize != nil {
		broker := &nodecache.PageBroker{Client: pagebroker.Client{ControlSocketPath: cfg.PageBroker.ControlSocketPath}, Resolver: resolver, Namespace: os.Getenv("POD_NAMESPACE")}
		cacheController = nodecache.New(nodecache.Config{NodeName: cfg.NodeName, BasePath: types.NodeCacheBasePath, MaxSize: *cfg.Storage.NodeCacheSize, AttemptTimeout: cfg.Storage.NodeCacheTimeout}, clock.RealClock{}, clients.API, clients.Dynamic, clients.Kubernetes, broker)
		access = cacheController.RestoreAccess()
	}
	return controller.NewNodeController(cfg, rt, clients, stores, resolver, access, logger.WithName("controller")), cacheController
}
