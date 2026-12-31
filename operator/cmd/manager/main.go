// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/controller"
	storemetrics "github.com/ai-dynamo/snapshot/operator/internal/metrics"
	"github.com/ai-dynamo/snapshot/operator/internal/storageprobe"
)

// version is overridable at build time via -ldflags "-X main.version=<tag>".
var version = "dev"

func main() {
	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))

	storageConfigPath := flag.String("snapshot-storage-config", "", "Path to resolved storage configuration shared with PageBroker")
	s3AccessSettingsPath := flag.String("snapshot-s3-access-settings", "",
		"Path to the access settings of the configured S3 store (credentials Secret, addressing, HTTP permission, CA bundle ConfigMap)")
	artifactCleanupConfig := bindArtifactCleanupFlags(flag.CommandLine)
	cuInterposeConfig := bindCuInterposeFlags(flag.CommandLine)
	coordinatorTLS := bindCoordinatorTLSFlags(flag.CommandLine)
	testFailureAnnotation, err := bindTestHookFlags(flag.CommandLine)
	if err != nil {
		ctrl.Log.Error(err, "invalid E2E test hook configuration")
		os.Exit(1)
	}
	bindNewContents := flag.Bool("bind-new-contents", false,
		"Bind new content to the configured store after all agents support artifact addressing")
	podGroups := bindPodGroupFlags(flag.CommandLine)
	nodeCache := bindNodeCacheFlags(flag.CommandLine)
	defaultSnapshotStore := flag.String("default-snapshot-store", "default",
		"Name of the SnapshotStore that is reconciled while new contents are not bound to a store")
	agentStoreAccessRole := flag.String("agent-store-access-role", "",
		"Role in the Snapshot namespace that lets the agent read the Secrets and ConfigMaps that stores name. The operator keeps its rules. Empty leaves the Role alone.")
	pvcClaimNames := flag.String("pvc-claim-names", "",
		"Comma-separated claims mounted below the storage base path, each in a directory of its name")
	pageBrokerS3ConfigNamespace := flag.String("pagebroker-s3-config-namespace", "",
		"Namespace of the ConfigMap PageBroker reads its S3 configuration from; defaults to POD_NAMESPACE")
	pageBrokerS3ConfigName := flag.String("pagebroker-s3-config-name", DefaultPageBrokerS3ConfigName,
		"Name of the ConfigMap PageBroker reads its S3 configuration from")
	releaseName := flag.String("release-name", "",
		"Helm release name, used to label the PageBroker S3 configuration ConfigMap this binary writes outside Helm's own apply step")
	pageBrokerS3SettingsPath := flag.String("pagebroker-s3-settings", "",
		"Path to the PageBroker-only S3 settings (addressing, CA file, HTTP permission, limits) merged into the configuration ConfigMap")
	sourcePodSeccompProfile := flag.String("source-pod-seccomp-profile", podcontract.DefaultSeccompLocalhostProfile,
		"Kubelet-local seccomp profile set on SnapshotJob source Pods; empty leaves the Pod template's seccomp settings unchanged")
	flag.Parse()
	if err := podGroups.validateRestoreBounds(); err != nil {
		ctrl.Log.Error(err, "invalid pod group configuration")
		os.Exit(1)
	}
	storageCfg, storeID := mustStorageConfig(*storageConfigPath, *s3AccessSettingsPath)
	if err := validateContentBinding(storeID, *bindNewContents); err != nil {
		ctrl.Log.Error(err, "invalid content binding configuration")
		os.Exit(1)
	}
	if err := validateSnapshotNamespace(os.Getenv("POD_NAMESPACE"), *bindNewContents); err != nil {
		ctrl.Log.Error(err, "invalid content binding configuration")
		os.Exit(1)
	}
	if *pageBrokerS3ConfigNamespace == "" {
		*pageBrokerS3ConfigNamespace = os.Getenv("POD_NAMESPACE")
	}
	if err := validatePodNamespace(storageCfg.S3 != nil, os.Getenv("POD_NAMESPACE")); err != nil {
		ctrl.Log.Error(err, "invalid operator environment")
		os.Exit(1)
	}
	// PageBroker applies its S3 settings to every S3 store, whatever the
	// storage type of the default store.
	pageBrokerS3 := mustPageBrokerS3Settings(*pageBrokerS3SettingsPath)
	startupCABundle := startupCABundleReader(pageBrokerS3.CAFile)
	mustReadStartupCABundle(startupCABundle, pageBrokerS3.CAFile)
	if storageCfg.S3 != nil {
		if *pageBrokerS3ConfigNamespace == "" {
			ctrl.Log.Error(fmt.Errorf("missing namespace"),
				"pagebroker-s3-config-namespace is required with an S3 storage configuration "+
					"when POD_NAMESPACE is not set")
			os.Exit(1)
		}
	}
	artifactCleanupConfig.StoreID = storeID
	if err := artifactCleanupConfig.Validate(); err != nil {
		ctrl.Log.Error(err, "invalid artifact cleanup configuration")
		os.Exit(1)
	}
	if err := cuInterposeConfig.Validate(); err != nil {
		ctrl.Log.Error(err, "invalid cuinterpose configuration")
		os.Exit(1)
	}
	var agentSelector labels.Selector
	if podGroups.enabled {
		if agentSelector, err = podGroups.selector(); err != nil {
			ctrl.Log.Error(err, "invalid pod group configuration")
			os.Exit(1)
		}
	}

	ctrl.Log.Info("starting snapshot operator", "version", version)
	if storeID != "" {
		ctrl.Log.Info("configured storage store", "storeID", storeID)
	}

	scheme, err := newScheme()
	if err != nil {
		ctrl.Log.Error(err, "unable to register the API types")
		os.Exit(1)
	}

	snapshotNamespace := os.Getenv("POD_NAMESPACE")

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                        scheme,
		HealthProbeBindAddress:        ":8081",
		LeaderElection:                true,
		LeaderElectionID:              "snapshot-operator.nvidia.com",
		LeaderElectionReleaseOnCancel: true,
		Cache:                         managerCacheOptions(snapshotNamespace),
	})
	if err != nil {
		ctrl.Log.Error(err, "unable to start manager")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		ctrl.Log.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		ctrl.Log.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	if err := addCoordinatorTLSIssuer(mgr, coordinatorTLS); err != nil {
		ctrl.Log.Error(err, "unable to set up the coordinator TLS issuer")
		os.Exit(1)
	}

	if storageCfg.S3 != nil {
		if err := validateCoordinatorCABundle(coordinatorTLS, *pageBrokerS3ConfigNamespace, *pageBrokerS3ConfigName); err != nil {
			ctrl.Log.Error(err, "invalid coordinator CA bundle configuration")
			os.Exit(1)
		}
		// A direct (non-cached) client: this runs once at startup, before the
		// manager's cache is started, and writes rather than watches.
		directClient, err := client.New(mgr.GetConfig(), client.Options{Scheme: scheme})
		if err != nil {
			ctrl.Log.Error(err, "unable to construct client for PageBroker S3 configuration")
			os.Exit(1)
		}
		if err := ensurePageBrokerS3Config(context.Background(), directClient,
			*pageBrokerS3ConfigNamespace, *pageBrokerS3ConfigName, *releaseName, *storageCfg.S3, storeID, pageBrokerS3); err != nil {
			ctrl.Log.Error(err, "unable to write PageBroker S3 configuration")
			os.Exit(1)
		}
	}

	podSnapshotReconciler := &controller.PodSnapshotReconciler{
		Client:                mgr.GetClient(),
		NonCacheReadClient:    mgr.GetAPIReader(),
		Recorder:              mgr.GetEventRecorderFor("podsnapshot-controller"),
		TestFailureAnnotation: *testFailureAnnotation,
		BindNewContents:       *bindNewContents,
		DefaultStoreName:      *defaultSnapshotStore,
	}
	if err := podSnapshotReconciler.SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to set up PodSnapshot controller")
		os.Exit(1)
	}

	mustSetupNodeCacheController(mgr, nodeCache)
	mustAddDefaultSnapshotStoreCreator(mgr, *defaultSnapshotStore, storageCfg)
	clusterID := mustSetupSnapshotStoreController(mgr, &controller.SnapshotStoreReconciler{
		Prober:           storageprobe.Default{},
		Namespace:        snapshotNamespace,
		DefaultStoreName: *defaultSnapshotStore,
		BindingEnabled:   *bindNewContents,
		MountPath:        mountedClaims(storageCfg, artifactCleanupConfig.BasePath, mustClaimNames(*pvcClaimNames)),
		StartupCABundle:  startupCABundle,
		AgentAccess: &controller.AgentStoreAccess{
			Client:    mgr.GetClient(),
			Reader:    mgr.GetAPIReader(),
			Namespace: snapshotNamespace,
			RoleName:  *agentStoreAccessRole,
		},
	})

	artifactCleanupConfig.ClusterID = clusterID
	maintenanceQueue, err := newMaintenanceQueue(mgr, artifactCleanupConfig, snapshotNamespace,
		mountedClaims(storageCfg, artifactCleanupConfig.BasePath, mustClaimNames(*pvcClaimNames)))
	if err != nil {
		ctrl.Log.Error(err, "unable to construct maintenance workqueue")
		os.Exit(1)
	}
	ctrlmetrics.Registry.MustRegister(&storemetrics.StoreCollector{Reader: mgr.GetClient()})
	if err := mgr.Add(maintenanceQueue); err != nil {
		ctrl.Log.Error(err, "unable to set up maintenance workqueue")
		os.Exit(1)
	}

	if err := controller.SetupSnapshotContentReconciler(mgr, maintenanceQueue); err != nil {
		ctrl.Log.Error(err, "unable to set up PodSnapshotContent artifact cleanup controller")
		os.Exit(1)
	}

	// The maintenance queue reaches the stores, so it also checks the
	// artifact of an imported snapshot.
	mustSetupSharedSnapshotController(mgr, &controller.SharedSnapshotReconciler{
		Artifacts:        maintenanceQueue,
		DefaultStoreName: *defaultSnapshotStore,
		BindingEnabled:   *bindNewContents,
	})

	snapshotJobReconciler := &controller.SnapshotJobReconciler{
		Client:                  mgr.GetClient(),
		NonCacheReadClient:      mgr.GetAPIReader(),
		Recorder:                mgr.GetEventRecorderFor("snapshotjob-controller"),
		CuInterposeContainer:    *cuInterposeConfig,
		SourcePodSeccompProfile: *sourcePodSeccompProfile,
		BindNewContents:         *bindNewContents,
		DefaultStoreName:        *defaultSnapshotStore,
	}
	if err := snapshotJobReconciler.SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to set up SnapshotJob controller")
		os.Exit(1)
	}

	// Delete group resources before disabling pod groups so the controllers can
	// remove their finalizers.
	if err := setupPodGroupControllers(mgr, podGroups, agentSelector); err != nil {
		ctrl.Log.Error(err, "unable to set up pod group controllers")
		os.Exit(1)
	}

	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		ctrl.Log.Error(err, "unable to start manager")
		os.Exit(1)
	}
}

// operatorCacheOptions keeps only the Pod and Node fields the controllers read.
func operatorCacheOptions() cache.Options {
	return cache.Options{ByObject: map[client.Object]cache.ByObject{
		&corev1.Pod{}:  {Transform: controller.TrimPodForCache},
		&corev1.Node{}: {Transform: controller.TrimNodeForCache},
	}}
}

// setupPodGroupControllers registers shared indexes before the pod group controllers.
// newScheme returns the scheme with the client-go types and the Snapshot API types.
func newScheme() (*runtime.Scheme, error) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("register client-go scheme: %w", err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("register API types: %w", err)
	}
	return scheme, nil
}

func setupPodGroupControllers(mgr ctrl.Manager, podGroups *podGroupConfig, agentSelector labels.Selector) error {
	if !podGroups.enabled {
		return nil
	}
	if err := controller.IndexPodGroups(context.Background(), mgr.GetFieldIndexer()); err != nil {
		return fmt.Errorf("index pod groups: %w", err)
	}
	podGroupSnapshotReconciler := &controller.PodGroupSnapshotReconciler{
		Client:             mgr.GetClient(),
		NonCacheReadClient: mgr.GetAPIReader(),
		Recorder:           mgr.GetEventRecorderFor("podgroupsnapshot-controller"),
		AgentNamespace:     podGroups.agentNamespace,
		AgentSelector:      agentSelector,
	}
	if err := podGroupSnapshotReconciler.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("set up PodGroupSnapshot controller: %w", err)
	}
	restoreCreator := &controller.PodGroupRestoreCreator{
		Client:           mgr.GetClient(),
		Recorder:         mgr.GetEventRecorderFor("podgrouprestore-creator"),
		RestoreDeadline:  podGroups.restoreDeadline,
		FormationTimeout: podGroups.formationTimeout,
	}
	if err := restoreCreator.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("set up PodGroupRestore creator: %w", err)
	}
	restoreReconciler := &controller.PodGroupRestoreReconciler{
		Client:             mgr.GetClient(),
		NonCacheReadClient: mgr.GetAPIReader(),
		Recorder:           mgr.GetEventRecorderFor("podgrouprestore-controller"),
		AgentNamespace:     podGroups.agentNamespace,
		AgentSelector:      agentSelector,
	}
	if err := restoreReconciler.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("set up PodGroupRestore controller: %w", err)
	}
	return nil
}
