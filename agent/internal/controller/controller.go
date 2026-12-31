// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package controller implements the node-local control loop inside snapshot-agent.
// It does not own CRDs or replace the operator. Instead it watches pod and work
// order state on the current node and delegates CRIU/CUDA execution to the
// snapshot executor workflows.
package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	ktypes "k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	corev1apply "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/agent/internal/coldstartstatus"
	"github.com/ai-dynamo/snapshot/agent/internal/cuda"
	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/lifecyclehooks"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/restorelogs"
	"github.com/ai-dynamo/snapshot/agent/internal/retrystatus"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/snapshotstore"
	"github.com/ai-dynamo/snapshot/agent/internal/targetstatus"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// NodeController watches local-node pods with checkpoint metadata and reconciles
// snapshot execution for checkpoint and restore requests. Both paths are workqueue
// driven, with typed reads/writes via an uncached controller-runtime client.
type NodeController struct {
	config                  *types.AgentConfig
	clientset               kubernetes.Interface
	client                  client.Client
	dynClient               dynamic.Interface
	runtime                 snapshotruntime.Runtime
	injector                executor.RestoreMounter
	log                     logr.Logger
	checkpointFn            func(ctx context.Context, params CheckpointParams) (*pagebroker.PublishedArtifact, error)
	restoreFn               func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error)
	writeRestoreSentinelFn  func(int, string, []byte) error
	restoreSentinelExistsFn func(int, string) (bool, error)
	controlSentinelExistsFn func(int, string) (bool, error)
	sendSignalFn            func(logr.Logger, int, syscall.Signal, string) error
	// hostProcPath is where the agent reads the node's processes; tests point it elsewhere.
	hostProcPath string
	// restoreLogs keeps a copy of each restore log. Nil when off.
	restoreLogs *restorelogs.Store
	// events writes queued events off the path that produced them, once
	// QueueEvents has asked for it.
	events      *eventWriter
	queueEvents bool

	reviveGPUProcessesFn func(context.Context, []int, string, logr.Logger) error
	restoreQueue         workqueue.TypedRateLimitingInterface[client.ObjectKey]
	restorePodLister     corev1listers.PodLister
	withoutProxy         bool

	// captureQueue holds PodSnapshotContent names. Its per-key exclusion keeps one reconcile per
	// work order, which is enough across agents because exactly one agent runs per node.
	captureQueue workqueue.TypedRateLimitingInterface[string]

	// capturingContainers maps "<pod UID>/<container>" to the work order that is checkpointing it.
	capturingContainers sync.Map

	// checkpointGates holds a *checkpointGate per work order, while the agent waits for its
	// source container to be ready for the checkpoint.
	checkpointGates sync.Map

	// startedCaptures maps a work order's name to a startedCapture once this agent process
	// recorded that its checkpoint started. It is empty after a restart, which tells a checkpoint
	// another process left interrupted from one this process is still retrying.
	startedCaptures sync.Map
	// hookExec runs a lifecycle hook's file action in its container, and
	// hookHTTP sends its HTTP requests. Tests replace them.
	hookExec lifecyclehooks.Execer
	hookHTTP *http.Client
	// nowFn and requeueCaptureFn are time.Now and captureQueue.AddAfter. Tests
	// replace them.
	nowFn            func() time.Time
	requeueCaptureFn func(name string, after time.Duration)

	// snapshotBoundFn reports whether the PodSnapshot of a content is bound
	// to it: snapshotBoundToContent. Tests replace it.
	snapshotBoundFn func(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) (bool, error)

	// postRestoreWaitFn waits between post-restore attempts: waitOrDone.
	// Tests replace it.
	postRestoreWaitFn func(ctx context.Context, d time.Duration) error

	// handledRestores holds, per Pod UID, the record of a restore that ended.
	// See keepRestoreRecord.
	handledRestores sync.Map

	// restoreCompletions holds a restoreCompletion per UID until its status lands.
	restoreCompletions sync.Map

	// restoresWithoutStore holds a restoreStoreWait per UID of a pod whose
	// restore is in progress and cannot use its store.
	restoresWithoutStore sync.Map

	// startedRestoreContainers holds, per restoreContainerKey, the ID of a
	// restore destination container the NRI plugin saw start, so a restore
	// begins before kubelet publishes the container in the Pod status.
	startedRestoreContainers sync.Map

	// finishedRestoreDestinations holds, per restoreContainerKey, the result of
	// a destination whose restore ended in an earlier pass, so a pass that
	// waits on a sibling neither restores nor notifies it again.
	finishedRestoreDestinations sync.Map

	// runningAttempts holds, per container ID, the context.CancelCauseFunc of
	// a restore attempt running in that container.
	runningAttempts sync.Map

	// restoreAttemptRecords holds, per restoreContainerKey, the
	// types.ContainerRetryStatus that records the attempts of a
	// destination whose restore allows retries, and attemptSeeds, per Pod UID,
	// the *attemptSeed that copied the Pod's stored retry status in. A record
	// goes with the Pod, so a new Pod starts a new restore.
	restoreAttemptRecords sync.Map
	attemptSeeds          sync.Map
	// retryStatusQueue holds the Pods whose stored retry status lags their
	// records, and retryStatusStore keeps that status.
	retryStatusQueue workqueue.TypedRateLimitingInterface[retrystatus.PodRef]
	retryStatusStore retryStatusStore
	// coldStartStatus keeps on each restore Pod which destinations the agent held
	// for a cold start, where a restarted agent reads it back.
	coldStartStatus *coldstartstatus.AnnotationStore

	// stores reads the SnapshotStore informer initialized in Run.
	stores  snapshotstore.Source
	storage storeAccess

	// contentIndexer is the PodSnapshotContent informer's indexer, indexed by source pod
	// (podRefIndex). The source-pod informer uses it to map a pod event back to its work order.
	contentIndexer cache.Indexer

	artifacts     restoreArtifacts
	compatibility restoreCompatibility
	manifests     artifactManifestReader
	staging       stagingGuard
	captureStatus contentStatus
	readiness     checkpointReadiness
	podVolumes    podControlVolumes

	// podGroups is the agent's part in pod groups, or nil when they are off.
	podGroups          *podGroups
	groupStatus        targetstatus.Writer
	groupRestore       *groupRestorer
	memberCapture      *memberCapture
	checkpointMemberFn func(context.Context, CheckpointParams) (executor.CheckpointResult, error)
	captureLimiter     workqueue.TypedRateLimiter[string]
}

// restoreModeDirect is the pageBroker.restoreMode that reads a checkpoint in place.
const restoreModeDirect = "direct"

type restoreArtifact struct {
	SnapshotName        string
	ContentUID          string
	SourceContainerName string
	Path                string
	// PublishedArtifact is set only for bound content, read from status.
	PublishedArtifact *pagebroker.PublishedArtifact
	// NodeCache is set when Path is a checkpoint copy in the node cache.
	NodeCache bool
	// NodeCacheMiss says why a node with the cache enabled restores from the
	// snapshot store instead. Empty when NodeCache is set or the cache is off.
	NodeCacheMiss string
	// BasePath and RestoreMode are chosen with the source: the node cache is
	// read in place, the snapshot store as configured.
	BasePath    string
	RestoreMode string
	// Manifest is the parsed manifest of a node cache copy, kept for preflight.
	Manifest *types.CheckpointManifest
}

type restoreTarget struct {
	SnapshotName string
	// ContentUID is the UID of the content that took the checkpoint. It names
	// the artifact in the snapshot store, in the node cache and in the
	// checkpoint manifest. Imported content did not take the checkpoint, so
	// for it this UID comes from the artifact handle.
	ContentUID          string
	SourceContainerName string
}

type restorePlan struct {
	artifact *restoreArtifact
	mappings []podcontract.ContainerMapping
	// Read once in preflight, so both gates reach the same answer.
	skipCompatCheck bool
	// postRestore runs the checkpoint's lifecycle.postRestore action, every
	// postRestorePeriod until it succeeds; nil without an action. The
	// preflight already checked it against the destination containers.
	postRestore       postRestoreHandler
	postRestorePeriod time.Duration
	// postRestoreAction is the checkpoint's lifecycle.postRestore action, or
	// nil.
	postRestoreAction *snapshotv1alpha1.PostRestoreAction
}

type restoreResultState int

const (
	restoreResultPending restoreResultState = iota
	restoreResultSucceeded
	restoreResultFailed
	restoreResultIncompatible
)

type restoreResult struct {
	destination string
	state       restoreResultState
	// reason explains a failed or incompatible outcome.
	reason string
	// containerID is the container the restore ran in, empty when the
	// destination had none.
	containerID string
	// coldStart is the destination's cold start. The zero value means none.
	coldStart coldStartTask
}

type restorePendingError struct {
	reason             string
	message            string
	waitingForSnapshot bool
}

func (e *restorePendingError) Error() string {
	return e.message
}

type restoreOperation struct {
	controller        *NodeController
	pod               *corev1.Pod
	artifact          *restoreArtifact
	postRestore       postRestoreHandler
	postRestorePeriod time.Duration
	skipCompatCheck   bool
	destination       string
	containerID       string
	startedAt         time.Time
	log               logr.Logger
	restoreLog        *restorelogs.Attempt
}

const (
	containerResolveAttemptTimeout     = 1 * time.Second
	restoreContainerResolveInterval    = 50 * time.Millisecond
	restoreContainerResolveTimeout     = 30 * time.Second
	restorePreflightManifestTimeout    = 30 * time.Second
	restoreAlreadyCompletedReason      = "RestoreAlreadyCompleted"
	restoreAlreadyPartialReason        = "RestoreAlreadyPartiallySucceeded"
	restoreAlreadyFailedReason         = "RestoreAlreadyFailed"
	restoreFinalizerUpdateFailedReason = "RestoreFinalizerUpdateFailed"
	restoreStatusUpdateFailedReason    = "RestoreStatusUpdateFailed"
	restoreRequestedReason             = "RestoreRequested"
	restoreRepeatedReason              = "RestoreRepeated"
	restoreSourceSelectedReason        = "RestoreSourceSelected"
	restoreCompatUncheckedReason       = "RestoreCompatibilityUnchecked"
	controlVolumeOnDiskReason          = "ControlVolumeOnDisk"
	restorePodFinalizer                = "snapshot/restore-protection"
	restoreStatusFieldManager          = targetstatus.RestoreFieldManager
	// coldStartStatusFieldManager owns the cold start status annotation. It is not
	// restoreStatusFieldManager, which owns the retry status annotation: an apply
	// that leaves out an annotation of the same manager removes it.
	coldStartStatusFieldManager  = "snapshot-agent-restore-cold-start"
	snapshotEventComponent       = "snapshot"
	restoreSafetyRequeueInterval = 30 * time.Second
	// restoreStoreWaitTimeout is how long a restore in progress is retried
	// while its store cannot be used.
	restoreStoreWaitTimeout = 5 * time.Minute

	// snapshotContentResyncInterval re-drives every PodSnapshotContent work order so a
	// not-yet-Ready source pod is re-checked for quiesce without a busy loop.
	snapshotContentResyncInterval = 10 * time.Second
	// storeSyncTimeout is how long the start waits for the SnapshotStore objects.
	storeSyncTimeout = 10 * time.Second

	// waitingForCheckpointReadinessReason is the Event on the source Pod when
	// the agent starts waiting for its checkpoint readiness probe.
	waitingForCheckpointReadinessReason = "WaitingForCheckpointReadiness"

	// postRestoreActionFailedReason is the Event on the restore Pod when the
	// first attempt of its post-restore action fails and the agent retries it.
	postRestoreActionFailedReason = "PostRestoreActionFailed"
)

// podSnapshotContentGVR is the cluster-scoped resource the capture informer watches.
var podSnapshotContentGVR = snapshotv1alpha1.GroupVersion.WithResource("podsnapshotcontents")

// restoreFailedSentinelContents is informational: readers of restore-failed
// act on its existence only.
var restoreFailedSentinelContents = []byte("failed\n")

// NewNodeController creates the node-local controller that runs inside snapshot-agent.
func NewNodeController(
	cfg *types.AgentConfig,
	rt snapshotruntime.Runtime,
	log logr.Logger,
) (*NodeController, error) {
	restConfig, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to get in-cluster config: %w", err)
	}

	clientset, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create kubernetes client: %w", err)
	}

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(snapshotv1alpha1.AddToScheme(scheme))

	typedClient, err := client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("failed to create typed client: %w", err)
	}

	dynClient, err := dynamic.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create dynamic client: %w", err)
	}

	nsm := nsmount.New(log)
	return newDefaultController(cfg, clientset, typedClient, dynClient, rt, nsm, log), nil
}

func newDefaultController(
	cfg *types.AgentConfig,
	clientset kubernetes.Interface,
	typedClient client.Client,
	dynClient dynamic.Interface,
	rt snapshotruntime.Runtime,
	injector executor.RestoreMounter,
	log logr.Logger,
) *NodeController {
	captureLimiter := workqueue.DefaultTypedControllerRateLimiter[string]()
	w := &NodeController{
		config:    cfg,
		clientset: clientset,
		client:    typedClient,
		dynClient: dynClient,
		runtime:   rt,
		injector:  injector,
		log:       log,
		restoreQueue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.NewTypedWithMaxWaitRateLimiter(workqueue.DefaultTypedControllerRateLimiter[client.ObjectKey](), 5*time.Second),
			workqueue.TypedRateLimitingQueueConfig[client.ObjectKey]{Name: "restore-pods"},
		),
		captureQueue: workqueue.NewTypedRateLimitingQueueWithConfig(
			captureLimiter,
			workqueue.TypedRateLimitingQueueConfig[string]{Name: "capture-contents"},
		),
		retryStatusQueue: newRetryStatusQueue(retryStatusRetryDelay),
		retryStatusStore: retrystatus.NewAnnotationStore(clientset, restoreStatusFieldManager),
		coldStartStatus:  coldstartstatus.NewAnnotationStore(clientset, coldStartStatusFieldManager),

		restoreFn:               executor.Restore,
		writeRestoreSentinelFn:  snapshotruntime.WriteRestoreSentinel,
		restoreSentinelExistsFn: snapshotruntime.RestoreSentinelExists,
		controlSentinelExistsFn: snapshotruntime.ControlSentinelExists,
		sendSignalFn:            snapshotruntime.SendSignalToPID,
		hostProcPath:            snapshotruntime.HostProcPath,
		reviveGPUProcessesFn:    cuda.ReviveProcessTree,
		hookExec:                rt,
		hookHTTP:                lifecyclehooks.NewHTTPClient(),
		nowFn:                   time.Now,
		postRestoreWaitFn:       waitOrDone,
		groupStatus:             targetstatus.NewWriter(clientset),
		podVolumes:              snapshotruntime.PodControlVolumes{PodsDir: snapshotruntime.KubeletPodsDir},
	}
	w.events = newEventWriter(clientset)
	w.artifacts = restoreArtifacts{config: cfg, log: log, storage: &w.storage}
	w.compatibility = restoreCompatibility{config: cfg, clientset: clientset, events: w.events, log: log, compare: compat.Compare, manifests: &w.manifests}
	w.staging = stagingGuard{path: cfg.PageBroker.StagingPath, capacity: snapshotruntime.StagingCapacity, minimumSize: snapshotruntime.MinimumImageSize}
	if cfg.Storage.NodeCacheEnabled {
		w.artifacts.nodeCacheBasePath = types.NodeCacheBasePath
	}
	w.captureLimiter = captureLimiter
	if logs := cfg.Restore.PreserveLogs; logs.Enabled {
		w.restoreLogs = restorelogs.New(types.RestoreLogsBasePath, logs.MaxTotalBytes, logs.MaxFiles)
	}
	w.requeueCaptureFn = w.captureQueue.AddAfter
	w.snapshotBoundFn = w.snapshotBoundToContent
	w.storage.resolveStoreFn = func(binding *snapshotv1alpha1.CheckpointStorageBinding) (*snapshotv1alpha1.SnapshotStore, error) {
		return snapshotstore.Resolve(w.stores, binding)
	}
	w.storage.clusterIDFn = (&snapshotstore.ClusterIDReader{Clientset: clientset}).Get
	w.storage.readS3Fn = snapshotstore.S3Reader{Clientset: clientset, Namespace: os.Getenv("POD_NAMESPACE")}.Read
	w.storage.claims = snapshotstore.Claims{
		BasePath:        cfg.Storage.BasePath,
		ListedDirectory: types.ListedClaimsDirectory,
		DefaultClaim:    cfg.Storage.ClaimName,
		Listed:          cfg.Storage.ClaimNames,
		MountPoints: func() (map[string]bool, error) {
			return snapshotstore.ReadMountPoints("/proc/self/mountinfo")
		},
	}
	runner := checkpointRunner{config: cfg, runtime: rt, clientset: clientset}
	w.checkpointFn = w.executorCheckpoint
	w.checkpointMemberFn = runner.CheckpointMember
	w.manifests.fetch = func(ctx context.Context, artifact *pagebroker.PublishedArtifact) (*types.CheckpointManifest, error) {
		return executor.FetchArtifactManifest(ctx, cfg.PageBroker.ControlSocketPath, artifact)
	}
	w.captureStatus = contentStatus{client: typedClient, manifests: &w.manifests}
	w.readiness = checkpointReadiness{
		checkpointGates: &w.checkpointGates, clientset: clientset, events: w.events, status: w.captureStatus,
	}
	return w
}

// RestoreWithoutProxy makes restores run without the restore proxy, on a node
// whose runtime cannot run it. Call it before Run.
func (w *NodeController) RestoreWithoutProxy() {
	w.withoutProxy = true
}

// QueueEvents writes Normal events off the path that produces them; see
// [eventWriter]. Call it before Run. Without it every event is written where
// it is emitted, which is what the controller's own tests rely on to see an
// event as soon as the call that emits it returns.
func (w *NodeController) QueueEvents() {
	w.queueEvents = true
}

// Run starts the local pod informers and processes checkpoint/restore events.
func (w *NodeController) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer w.restoreQueue.ShutDown()
	defer w.captureQueue.ShutDown()
	defer w.retryStatusQueue.ShutDown()
	// Seed the agent logger onto ctx so the capture path resolves it via log.FromContext.
	ctx = logr.NewContext(ctx, w.log)
	w.log.Info("Starting snapshot node controller",
		"node", w.config.NodeName,
		"restore_from_annotation", podcontract.RestoreFromAnnotation,
	)

	// The drains at shutdown share one deadline, set when ctx ends.
	var deadline time.Time
	drainDeadline := func() time.Time {
		if deadline.IsZero() {
			deadline = time.Now().Add(restoreShutdownDrainBudget)
		}
		return deadline
	}
	if w.restoreLogs != nil {
		go w.restoreLogs.Run(w.log)
		// Runs after the pod groups' drain, whose restores can still add logs.
		defer func() { w.drainRestoreLogs(ctx, drainDeadline()) }()
	}

	if w.queueEvents {
		w.events.Start()
		// Runs after the pod groups' drain, whose restores still queue events.
		defer func() { w.drainEvents(ctx, drainDeadline()) }()
	}

	w.log.Info("Watching pods cluster-wide (all namespaces)")

	var syncFuncs []cache.InformerSynced

	restoreFactoryOpts := []informers.SharedInformerOption{
		informers.WithTweakListOptions(tweakNodePodListOptions(w.config.NodeName)),
	}

	restoreFactory := informers.NewSharedInformerFactoryWithOptions(
		w.clientset, 30*time.Second, restoreFactoryOpts...,
	)

	restorePods := restoreFactory.Core().V1().Pods()
	restoreInformer := restorePods.Informer()
	w.restorePodLister = restorePods.Lister()
	if _, err := restoreInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: w.enqueueRestorePod,
		UpdateFunc: func(_, newObj interface{}) {
			w.enqueueRestorePod(newObj)
		},
		DeleteFunc: w.forgetRestorePod,
	}); err != nil {
		return fmt.Errorf("failed to add restore informer handler: %w", err)
	}
	syncFuncs = append(syncFuncs, restoreInformer.HasSynced)

	// Capture path: a dynamic informer over PodSnapshotContent work orders, filtered at
	// the list/watch level to this node's mirror label. The node-label filter is the
	// node scoping; reconcileCapture keeps a defensive nodeName check.
	nodeContentSelector := labels.SelectorFromSet(labels.Set{snapshotv1alpha1.SnapshotNodeLabel: w.config.NodeName}).String()
	dynFactory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(
		w.dynClient, snapshotContentResyncInterval, metav1.NamespaceAll,
		func(opts *metav1.ListOptions) {
			opts.LabelSelector = nodeContentSelector
		},
	)
	contentInformer := dynFactory.ForResource(podSnapshotContentGVR).Informer()
	// Index work orders by their source pod so a source-pod event maps back to its
	// PodSnapshotContent in O(1). Must be registered before the informer starts.
	if err := contentInformer.AddIndexers(cache.Indexers{podRefIndex: podRefIndexFunc}); err != nil {
		return fmt.Errorf("failed to add snapshot-content podRef indexer: %w", err)
	}
	w.contentIndexer = contentInformer.GetIndexer()
	// Handlers only enqueue: reconciling inline would block delivery for the length of a dump.
	// The resync re-enqueues everything, which is the backstop for a not-yet-quiesced source.
	if _, err := contentInformer.AddEventHandler(w.contentEventHandler()); err != nil {
		return fmt.Errorf("failed to add snapshot-content informer handler: %w", err)
	}
	w.memberCapture = w.newMemberCapture()
	syncFuncs = append(syncFuncs, contentInformer.HasSynced)

	// The stores are not in syncFuncs: during an upgrade the agent can start
	// before the SnapshotStore CRD exists. The wait for them is bounded.
	storeFactory := dynamicinformer.NewDynamicSharedInformerFactory(w.dynClient, snapshotContentResyncInterval)
	w.stores = snapshotstore.InformerSource{Informer: storeFactory.ForResource(snapshotstore.GVR).Informer()}

	// Source-pod informer: keyed on CaptureEligibleLabel, the promotion label reconcileCapture adds
	// only after a source pod passes validation, so only validated pods feed the queue.
	// A pod status change (a checkpoint container crashing, or the target becoming ready) does
	// not touch the PodSnapshotContent, so without this trigger it would only be acted on at the
	// content informer's resync. It needs its own factory: its selector is disjoint from the restore
	// informer's.
	sourceSelector := labels.SelectorFromSet(labels.Set{snapshotv1alpha1.CaptureEligibleLabel: "true"}).String()
	sourceFactoryOpts := []informers.SharedInformerOption{
		informers.WithTweakListOptions(tweakLabeledNodePodListOptions(sourceSelector, w.config.NodeName)),
	}
	sourceFactory := informers.NewSharedInformerFactoryWithOptions(
		w.clientset, 30*time.Second, sourceFactoryOpts...,
	)
	sourceInformer := sourceFactory.Core().V1().Pods().Informer()
	if _, err := sourceInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: w.enqueueCaptureForSourcePod,
		UpdateFunc: func(_, newObj interface{}) {
			w.enqueueCaptureForSourcePod(newObj)
		},
	}); err != nil {
		return fmt.Errorf("failed to add source-pod informer handler: %w", err)
	}
	syncFuncs = append(syncFuncs, sourceInformer.HasSynced)

	// Register every handler before a factory can deliver a Pod event.
	var groupFactory dynamicinformer.DynamicSharedInformerFactory
	if w.podGroups != nil {
		groupFactory = dynamicinformer.NewDynamicSharedInformerFactory(w.dynClient, podGroupRestoreResync)
		informer := groupFactory.ForResource(podGroupRestoreGVR).Informer()
		if err := informer.AddIndexers(cache.Indexers{uidIndex: groupRestoreUIDIndex}); err != nil {
			return fmt.Errorf("index PodGroupRestores by UID: %w", err)
		}
		drain := newRestoreDrain(ctx)
		defer func() { drain.close(drainDeadline()) }()
		w.groupRestore = w.newGroupRestorer(informer.GetIndexer(), informer.HasSynced, drain)
		enqueue := w.groupRestore.enqueueGroupTargets
		if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc:    enqueue,
			UpdateFunc: func(_, obj any) { enqueue(obj) },
			DeleteFunc: enqueue,
		}); err != nil {
			return fmt.Errorf("add PodGroupRestore informer handler: %w", err)
		}
	}

	// Pod groups share cancellation but never block standalone cache sync.
	restoreFactory.Start(ctx.Done())
	dynFactory.Start(ctx.Done())
	storeFactory.Start(ctx.Done())
	sourceFactory.Start(ctx.Done())
	if groupFactory != nil {
		groupFactory.Start(ctx.Done())
		go w.podGroups.discovery.Run(ctx)
	}

	if !cache.WaitForCacheSync(ctx.Done(), syncFuncs...) {
		return fmt.Errorf("failed to sync informer caches")
	}
	if !snapshotstore.WaitSynced(ctx, w.stores, storeSyncTimeout) {
		w.log.Info("SnapshotStore objects are not read; bound content fails with StoreUnavailable until they are",
			"waited", storeSyncTimeout)
	}

	go w.runRestoreQueue(ctx)
	go w.runCaptureQueue(ctx)
	go w.runRetryStatusQueue(ctx)
	w.log.Info("PodSnapshot node controller started and caches synced")
	<-ctx.Done()
	drainDeadline()
	w.restoreQueue.ShutDown()
	w.captureQueue.ShutDown()
	w.retryStatusQueue.ShutDown()
	return nil
}

// drainRestoreLogs gives the restores that still run at shutdown time to end,
// and their logs time to be copied. The container a log comes from can be gone
// before the next agent starts. The pod groups' drain, which runs before it,
// has the same deadline.
func (w *NodeController) drainRestoreLogs(ctx context.Context, deadline time.Time) {
	ctx, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	defer cancel()
	if err := w.restoreLogs.Drain(ctx); err != nil {
		w.log.Error(err, "Stopping before every restore log was kept")
	}
}

func groupRestoreUIDIndex(obj any) ([]string, error) {
	accessor, err := meta.Accessor(obj)
	if err != nil {
		return nil, nil
	}
	return []string{string(accessor.GetUID())}, nil
}

func tweakNodePodListOptions(nodeName string) func(*metav1.ListOptions) {
	return func(opts *metav1.ListOptions) {
		opts.FieldSelector = fields.OneTermEqualSelector("spec.nodeName", nodeName).String()
	}
}

func tweakLabeledNodePodListOptions(labelSelector, nodeName string) func(*metav1.ListOptions) {
	return func(opts *metav1.ListOptions) {
		tweakNodePodListOptions(nodeName)(opts)
		opts.LabelSelector = labelSelector
	}
}

func (w *NodeController) enqueueRestorePod(obj interface{}) {
	pod, ok := podFromInformerObj(obj)
	if !ok || !w.restorePodRelevant(pod) {
		return
	}
	w.restoreQueue.Add(client.ObjectKeyFromObject(pod))
}

func (w *NodeController) forgetRestorePod(obj interface{}) {
	pod, ok := podFromInformerObj(obj)
	if !ok {
		return
	}
	w.handledRestores.Delete(string(pod.UID))
	w.restoreCompletions.Delete(pod.UID)
	if w.groupRestore != nil {
		w.groupRestore.forgetGroupTarget(pod.UID)
	}
	w.restoresWithoutStore.Delete(string(pod.UID))
	forgetPodContainers(&w.startedRestoreContainers, pod.UID)
	forgetPodContainers(&w.finishedRestoreDestinations, pod.UID)
	forgetPodContainers(&w.restoreAttemptRecords, pod.UID)
	w.attemptSeeds.Delete(pod.UID)
	w.retryStatusStore.Forget(pod.UID)
	w.coldStartStatus.Forget(pod.UID)
}

// forgetPodContainers deletes every restoreContainerKey of one Pod.
func forgetPodContainers(containers *sync.Map, uid ktypes.UID) {
	prefix := string(uid) + "/"
	containers.Range(func(key, _ any) bool {
		if strings.HasPrefix(key.(string), prefix) {
			containers.Delete(key)
		}
		return true
	})
}

// RestoreContainerStarted records a restore destination's container that the
// NRI plugin saw start, and requeues its Pod so the restore begins without
// waiting for kubelet to publish the container in the Pod status. In a
// vCluster tenant that status is also the only other way to find the
// container: the runtime labels it with the host Pod's name.
func (w *NodeController) RestoreContainerStarted(pod ktypes.NamespacedName, uid ktypes.UID, container, containerID string) {
	w.startedRestoreContainers.Store(restoreContainerKey(uid, container), containerID)
	w.restoreQueue.Add(pod)
}

// RestoreContainerStopped forgets a reported destination container that has
// stopped, unless a later container already replaced the report. A restore
// into it would fail the Pod's restore instead of waiting for the container
// kubelet starts next. An attempt running in the container ends.
func (w *NodeController) RestoreContainerStopped(uid ktypes.UID, container, containerID string) {
	w.startedRestoreContainers.CompareAndDelete(restoreContainerKey(uid, container), containerID)
	if cancel, ok := w.runningAttempts.Load(containerID); ok {
		w.log.Info("Ending the restore attempt, since its container stopped", "container", container, "container_id", containerID)
		cancel.(context.CancelCauseFunc)(errContainerStopped)
	}
}

func restoreContainerKey(uid ktypes.UID, container string) string {
	return string(uid) + "/" + container
}

func (w *NodeController) restorePodRequested(pod *corev1.Pod) bool {
	if pod.Spec.NodeName != w.config.NodeName {
		return false
	}
	_, requested := pod.Annotations[podcontract.RestoreFromAnnotation]
	return requested
}

func (w *NodeController) groupTargetRelevant(pod *corev1.Pod) bool {
	return w.podGroups != nil && pod.Spec.NodeName == w.config.NodeName && isGroupRestorePod(pod)
}

func (w *NodeController) restorePodRelevant(pod *corev1.Pod) bool {
	return pod.Spec.NodeName == w.config.NodeName &&
		(hasFinalizer(pod, restorePodFinalizer) || w.restorePodRequested(pod) || w.groupTargetRelevant(pod))
}

// runRestoreQueue gives each pod its own goroutine. A CRIU run holds it for minutes and must not
// head-of-line block unrelated pods, and there is no fixed worker count to bound it: the node's
// GPUs and pod capacity already cap how many restores can exist, and a count low enough to matter
// would instead leave deleted pods Terminating behind the queue, since the restore finalizer comes
// off in processRestoreQueueItem.
func (w *NodeController) runRestoreQueue(ctx context.Context) {
	for {
		key, shutdown := w.restoreQueue.Get()
		if shutdown {
			return
		}
		go w.processRestoreQueueItem(ctx, key)
	}
}

func (w *NodeController) processRestoreQueueItem(ctx context.Context, key client.ObjectKey) {
	requeue, group := false, false
	defer func() {
		if group {
			if requeue && ctx.Err() == nil {
				w.restoreQueue.AddRateLimited(key)
			} else {
				w.restoreQueue.Forget(key)
			}
			w.restoreQueue.Done(key)
			return
		}
		if w.restoreQueue.NumRequeues(key) > 0 {
			w.restoreQueue.Forget(key)
		}
		w.restoreQueue.Done(key)
		if requeue && ctx.Err() == nil {
			w.restoreQueue.AddAfter(key, restoreSafetyRequeueInterval)
		}
	}()
	// A panic handling one pod must not kill every restore (and the agent) on this node.
	var panicked *corev1.Pod
	defer recoverPanic(w.log, "restore work order", func(err error) {
		if group {
			requeue = true
		} else {
			w.failRestoreAfterPanic(ctx, key, panicked, err)
		}
	}, "pod", key.String())

	pod, err := w.restorePodLister.Pods(key.Namespace).Get(key.Name)
	if apierrors.IsNotFound(err) {
		return
	}
	if err != nil {
		w.log.Error(err, "Failed to read restore pod from informer cache", "pod", key.String())
		requeue = true
		return
	}
	// A queued name can now refer to a Pod that has no restore work.
	if !w.restorePodRelevant(pod) {
		w.restoreCompletions.Delete(pod.UID)
		return
	}
	pod = pod.DeepCopy()
	panicked = pod
	group = w.groupTargetRelevant(pod)

	// A terminal verdict awaiting publication takes precedence over another restore.
	if held, found := w.restoreCompletions.Load(pod.UID); found {
		completion := held.(restoreCompletion)
		if completion.request.matches(pod) && pod.DeletionTimestamp == nil {
			requeue = w.retryRestoreCompletion(ctx, pod, completion) != nil
			return
		}
		w.restoreCompletions.Delete(pod.UID)
	}
	if group {
		if ctx.Err() != nil {
			return
		}
		if !w.groupRestore.drain.begin() {
			return
		}
		defer w.groupRestore.drain.end()
		requeue = w.groupRestore.Reconcile(ctx, pod)
		return
	}
	if _, standalone := pod.Annotations[podcontract.RestoreFromAnnotation]; !standalone && isGroupRestorePod(pod) {
		claim := ktypes.UID(pod.Annotations[podcontract.RestoreGroupUIDAnnotation])
		_, err := w.groupStatus.SetFinalizer(ctx, pod, targetstatus.Fence{UID: pod.UID, Attempt: claim}, restorePodFinalizer, false)
		if err != nil && !apierrors.IsNotFound(err) && !errors.Is(err, targetstatus.ErrReplaced) {
			w.log.Error(err, "Cannot remove group restore protection")
			requeue = true
		}
		return
	}
	// A Pod that cold started is out of the restore flow: its container runs its
	// own command, or soon will. Finish its paperwork and stop, before the skip
	// request, so that a skip request on it changes nothing.
	if podColdStarted(pod) {
		requeue = w.finishColdStartedPod(ctx, pod)
		return
	}
	// Read before containerRestarted, which can keep the annotation's record in memory.
	handled := w.restoreHandled(pod)
	if w.skipRequestedAfterRefusal(pod) {
		// The skip request is the way back for a pod the gates turned down, so
		// it has to clear the in-process marker as well as the condition below.
		w.handledRestores.Delete(string(pod.UID))
		forgetPodContainers(&w.finishedRestoreDestinations, pod.UID)
	} else if w.containerRestarted(pod) {
		requeue = w.setRestoreInProgress(ctx, pod) != nil
		return
	} else if handled {
		requeue = w.removeRestoreFinalizerWithEvent(ctx, pod)
		requeue = w.failLegacyRestoredPod(ctx, pod) || requeue
		return
	} else if isRestoreTerminal(pod) {
		requeue = w.handleTerminalRestorePod(ctx, pod)
		requeue = w.failLegacyRestoredPod(ctx, pod) || requeue
		return
	}
	if pod.DeletionTimestamp != nil {
		requeue = w.removeRestoreFinalizerWithEvent(ctx, pod)
		return
	}
	if !isRestorePodActive(pod) {
		requeue = w.failRestorePod(ctx, pod, fmt.Errorf("Pod %s/%s is not eligible for restore in phase %s; expected Pending or Running", pod.Namespace, pod.Name, pod.Status.Phase))
		return
	}
	requeue = w.reconcileRestorePod(ctx, pod)
}

// handleTerminalRestorePod reports the previously recorded terminal outcome
// and removes restore protection without replaying any worker.
func (w *NodeController) handleTerminalRestorePod(ctx context.Context, pod *corev1.Pod) bool {
	condition := findRestoredCondition(pod)
	eventType := corev1.EventTypeWarning
	reason := restoreAlreadyFailedReason
	message := condition.Message

	switch {
	case isRestoreSucceeded(pod):
		eventType = corev1.EventTypeNormal
		reason = restoreAlreadyCompletedReason
		message = "Pod restore already completed; no further action is required"
	case isRestorePartiallySucceeded(pod):
		reason = restoreAlreadyPartialReason
		if message == "" {
			message = "Pod restore partially succeeded; create a new restore Pod to retry failed destinations"
		}
	case message == "":
		message = "Pod restore previously failed; create a new restore Pod to retry"
	}

	// finishRestore's record is kept in memory, so an agent restart sends every
	// terminal restore pod here; without keeping it again the resync reports it
	// once per interval for as long as the pod exists.
	record, _ := podcontract.RestoreContainerIDsFromAnnotations(pod.Annotations)
	w.keepRestoreRecord(pod, record)
	w.events.emit(ctx, w.log, pod, eventType, reason, message)
	return w.removeRestoreFinalizerWithEvent(ctx, pod)
}

func (w *NodeController) reconcileRestorePod(ctx context.Context, pod *corev1.Pod) bool {
	podKey := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	plan, err := w.preflightRestore(ctx, pod)
	if err != nil {
		return w.handleRestorePreflightError(ctx, pod, err)
	}
	w.restoresWithoutStore.Delete(string(pod.UID))

	// Protect the Pod version used for preflight before publishing progress.
	protected, err := w.addRestoreFinalizer(ctx, pod)
	switch {
	case apierrors.IsNotFound(err):
		return false
	case isLostRestoreFence(err):
		return true
	case err != nil:
		w.log.Error(err, "Failed to protect restore Pod", "pod", podKey)
		w.events.emit(ctx, w.log, pod, corev1.EventTypeWarning, restoreFinalizerUpdateFailedReason, err.Error())
		return true
	}

	// Admission can change the request or remove protection in the write itself.
	if !restoreRequestOf(pod).matches(protected) ||
		!checkRestoreProtection(ctx, protected, "finalizer patch") {
		return true
	}
	return w.restorePodContainers(ctx, protected, plan, podKey)
}

// preflightRestore validates the restore Pod, its referenced PodSnapshot and
// bound PodSnapshotContent, and the node-local artifact. Restore execution is
// entered only when this method returns a complete artifact.
func (w *NodeController) preflightRestore(ctx context.Context, pod *corev1.Pod) (*restorePlan, error) {
	snapshot, err := w.getPodSnapshotFromPod(ctx, pod)
	if err != nil {
		return nil, err
	}
	if membership := snapshot.Spec.PodGroup; membership != nil {
		return nil, &standaloneGroupMemberError{membership: membership}
	}
	if err := validatePodSnapshotForRestore(snapshot); err != nil {
		return nil, err
	}
	content, err := w.getPodSnapshotContentFromSnapshot(ctx, pod, snapshot)
	if err != nil {
		return nil, err
	}
	if membership := content.Spec.PodGroup; membership != nil {
		return nil, &standaloneGroupMemberError{membership: membership}
	}
	if err := validatePodSnapshotContentForRestore(content); err != nil {
		return nil, err
	}
	target, mappings, err := validateRestoreTarget(pod, snapshot, content)
	if err != nil {
		return nil, err
	}
	artifact, err := w.artifacts.resolveRestoreArtifact(ctx, fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), target, content)
	if err != nil {
		return nil, err
	}
	// Gate A: the earliest point the checkpoint's own record of what it was
	// captured on is readable, and still before any of the restore is attempted.
	skipCompatCheck := w.compatibility.skipCompatCheckRequested(pod)
	if err := w.compatibility.preflightCompatibility(ctx, pod, artifact, mappings, skipCompatCheck); err != nil {
		var incompatible *compat.IncompatibleError
		if errors.As(err, &incompatible) {
			// The refusal keeps the plan, for a cold start.
			return nil, &preflightRefusalError{incompatible: incompatible, plan: &restorePlan{artifact: artifact, mappings: mappings}}
		}
		return nil, err
	}
	if w.config.CRIU.TcpEstablished && pod.Status.PodIP == "" {
		return nil, newRestorePendingError("PodIPPending", fmt.Sprintf("Waiting for restore Pod %s/%s to receive an IP address", pod.Namespace, pod.Name))
	}
	// The post-restore action is checked against the Pod spec here, so an
	// action that can never run restores nothing.
	action := postRestoreAction(content, target.SourceContainerName)
	postRestore, postRestorePeriod, err := planPostRestore(pod, mappings, action, w.hookExec, w.hookHTTP)
	if err != nil {
		return nil, err
	}
	return &restorePlan{
		artifact:          artifact,
		mappings:          mappings,
		skipCompatCheck:   skipCompatCheck,
		postRestore:       postRestore,
		postRestorePeriod: postRestorePeriod,
		postRestoreAction: action,
	}, nil
}

func (w *NodeController) getPodSnapshotFromPod(ctx context.Context, pod *corev1.Pod) (*snapshotv1alpha1.PodSnapshot, error) {
	snapshotName, err := podcontract.GetRestoreFromSnapshotName(pod.Annotations)
	if err != nil {
		return nil, err
	}
	snapshot := &snapshotv1alpha1.PodSnapshot{}
	key := client.ObjectKey{Namespace: pod.Namespace, Name: snapshotName}
	if err := w.client.Get(ctx, key, snapshot); err != nil {
		if apierrors.IsNotFound(err) {
			if restoreInProgress(pod) {
				canWait, waitErr := w.canWaitForMissingSnapshot(ctx, pod, nil)
				if waitErr != nil {
					w.log.Error(waitErr, "Failed to verify whether any destination is restored while PodSnapshot is missing",
						"pod", client.ObjectKeyFromObject(pod).String(), "snapshot", key.String())
					return nil, newRestorePendingError("SnapshotPending", fmt.Sprintf("Waiting for PodSnapshot %s", key.String()))
				}
				if !canWait {
					return nil, fmt.Errorf("PodSnapshot %s disappeared while restore was in progress", key.String())
				}
			}
			return nil, newSnapshotWaitPendingError("SnapshotPending", fmt.Sprintf("Waiting for PodSnapshot %s", key.String()))
		}
		w.log.Error(err, "Failed to read PodSnapshot during restore preflight", "pod", client.ObjectKeyFromObject(pod).String(), "snapshot", key.String())
		return nil, newRestorePendingError("SnapshotPending", fmt.Sprintf("Unable to read PodSnapshot %s; retrying", key.String()))
	}
	return snapshot, nil
}

func validatePodSnapshotForRestore(snapshot *snapshotv1alpha1.PodSnapshot) error {
	key := client.ObjectKeyFromObject(snapshot)
	if snapshot.DeletionTimestamp != nil {
		return fmt.Errorf("PodSnapshot %s is deleting", key.String())
	}
	if snapshotv1alpha1.IsPodSnapshotFailed(snapshot) {
		cond := meta.FindStatusCondition(snapshot.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
		message := fmt.Sprintf("PodSnapshot %s failed", key.String())
		if cond != nil && cond.Message != "" {
			message += ": " + cond.Message
		}
		return errors.New(message)
	}
	if !snapshotv1alpha1.IsPodSnapshotSucceeded(snapshot) || snapshot.Status.BoundPodSnapshotContentName == nil ||
		strings.TrimSpace(*snapshot.Status.BoundPodSnapshotContentName) == "" {
		return newSnapshotWaitPendingError("SnapshotPending", fmt.Sprintf("Waiting for PodSnapshot %s to become Ready", key.String()))
	}
	return nil
}

func (w *NodeController) getPodSnapshotContentFromSnapshot(ctx context.Context, pod *corev1.Pod, snapshot *snapshotv1alpha1.PodSnapshot) (*snapshotv1alpha1.PodSnapshotContent, error) {
	contentName := strings.TrimSpace(ptr.Deref(snapshot.Status.BoundPodSnapshotContentName, ""))
	content := &snapshotv1alpha1.PodSnapshotContent{}
	if err := w.client.Get(ctx, client.ObjectKey{Name: contentName}, content); err != nil {
		if apierrors.IsNotFound(err) {
			if restoreInProgress(pod) {
				canWait, waitErr := w.canWaitForMissingSnapshot(ctx, pod, snapshot)
				if waitErr != nil {
					w.log.Error(waitErr, "Failed to verify whether any destination is restored while PodSnapshotContent is missing",
						"pod", client.ObjectKeyFromObject(pod).String(), "content", contentName)
					return nil, newRestorePendingError("ContentPending", fmt.Sprintf("Waiting for bound PodSnapshotContent %s", contentName))
				}
				if !canWait {
					return nil, fmt.Errorf("bound PodSnapshotContent %s disappeared while restore was in progress", contentName)
				}
			}
			return nil, newSnapshotWaitPendingError("ContentPending", fmt.Sprintf("Waiting for bound PodSnapshotContent %s", contentName))
		}
		w.log.Error(err, "Failed to read PodSnapshotContent during restore preflight", "snapshot", client.ObjectKeyFromObject(snapshot).String(), "content", contentName)
		return nil, newRestorePendingError("ContentPending", fmt.Sprintf("Unable to read bound PodSnapshotContent %s; retrying", contentName))
	}
	// status.boundPodSnapshots of the content decides who can restore from it.
	// The status of the PodSnapshot, which names the content, is not proof.
	if !content.AdmitsPodSnapshot(snapshot) {
		return nil, fmt.Errorf("PodSnapshotContent %s does not list PodSnapshot %s/%s uid %q as bound",
			content.Name, snapshot.Namespace, snapshot.Name, snapshot.UID)
	}
	return content, nil
}

func validatePodSnapshotContentForRestore(content *snapshotv1alpha1.PodSnapshotContent) error {
	if content.DeletionTimestamp != nil {
		return fmt.Errorf("PodSnapshotContent %s is deleting", content.Name)
	}
	if snapshotv1alpha1.IsPodSnapshotContentFailed(content) {
		cond := meta.FindStatusCondition(content.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
		message := fmt.Sprintf("PodSnapshotContent %s failed", content.Name)
		if cond != nil && cond.Message != "" {
			message += ": " + cond.Message
		}
		return errors.New(message)
	}
	if !snapshotv1alpha1.IsPodSnapshotContentSucceeded(content) {
		return newSnapshotWaitPendingError("ContentPending", fmt.Sprintf("Waiting for PodSnapshotContent %s to become Ready", content.Name))
	}
	return nil
}

// RestoreDestinations returns the names of the containers a restore Pod
// restores into. When the Pod carries no container map, the destination is the
// captured container, which the PodSnapshot's spec names. That spec is set at
// creation and immutable, so this works while the snapshot is still being
// taken. A PodSnapshot with no source pod names no container, so the bound
// PodSnapshotContent is read for it. It checks nothing else: the restore
// itself still runs the full preflight, including the bound
// PodSnapshotContent.
func (w *NodeController) RestoreDestinations(ctx context.Context, pod *corev1.Pod) ([]string, error) {
	if _, declared := pod.Annotations[podcontract.RestoreFromGroupAnnotation]; declared {
		if w.podGroups == nil {
			return nil, errors.New("cannot restore a pod group member: pod groups are disabled on this agent")
		}
		mapping, err := (groupRestoreReader{client: w.client}).resolveDeclaredGroupMapping(ctx, pod)
		if err != nil {
			return nil, err
		}
		return []string{mapping.Destination}, nil
	}
	source := ""
	if _, mapped := pod.Annotations[podcontract.RestoreContainerMapAnnotation]; !mapped {
		snapshot, err := w.getPodSnapshotFromPod(ctx, pod)
		if err != nil {
			return nil, err
		}
		if source, err = w.snapshotCapturedContainer(ctx, snapshot); err != nil {
			return nil, err
		}
	}
	mappings, err := podcontract.ContainerMappingsFromAnnotations(pod.Annotations, source)
	if err != nil {
		return nil, err
	}
	destinations := make([]string, 0, len(mappings))
	for _, mapping := range mappings {
		destinations = append(destinations, mapping.Destination)
	}
	return destinations, nil
}

// snapshotCapturedContainer returns the name of the container that the
// checkpoint of a PodSnapshot holds. A PodSnapshot that took the checkpoint
// names it in its spec. One that refers to a SharedSnapshot has no source pod,
// so the name comes from the PodSnapshotContent it is bound to.
func (w *NodeController) snapshotCapturedContainer(ctx context.Context, snapshot *snapshotv1alpha1.PodSnapshot) (string, error) {
	if ref := snapshot.Spec.Source.PodRef; ref != nil {
		return singleTargetContainer(ref.Containers)
	}
	key := client.ObjectKeyFromObject(snapshot)
	contentName := strings.TrimSpace(ptr.Deref(snapshot.Status.BoundPodSnapshotContentName, ""))
	if contentName == "" {
		return "", fmt.Errorf("PodSnapshot %s has no source pod and is not bound to a PodSnapshotContent yet", key.String())
	}
	content := &snapshotv1alpha1.PodSnapshotContent{}
	if err := w.client.Get(ctx, client.ObjectKey{Name: contentName}, content); err != nil {
		return "", fmt.Errorf("get PodSnapshotContent %s of PodSnapshot %s: %w", contentName, key.String(), err)
	}
	return capturedContainer(content)
}

// validateRestoreTarget resolves the captured source and validates every
// requested destination against the restore Pod.
func validateRestoreTarget(pod *corev1.Pod, snapshot *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent) (*restoreTarget, []podcontract.ContainerMapping, error) {
	containerName, err := capturedContainer(content)
	if err != nil {
		return nil, nil, err
	}
	artifactUID, err := restoreArtifactUID(content)
	if err != nil {
		return nil, nil, err
	}
	mappings, err := podcontract.ContainerMappingsFromAnnotations(pod.Annotations, containerName)
	if err != nil {
		return nil, nil, err
	}
	if err := podcontract.Validate(pod, podcontract.Request{
		SnapshotName:    snapshot.Name,
		SourceContainer: containerName,
		Mappings:        mappings,
	}); err != nil {
		return nil, nil, err
	}
	return &restoreTarget{SnapshotName: snapshot.Name, ContentUID: artifactUID, SourceContainerName: containerName}, mappings, nil
}

// restoreSourceMessage names the source a restore reads, for the Pod event.
// Empty when the node cache is off, so such a node emits what it always did.
func restoreSourceMessage(artifact *restoreArtifact) string {
	switch {
	case artifact.NodeCache:
		return "Restoring from the node cache"
	case artifact.NodeCacheMiss != "":
		return fmt.Sprintf("Restoring from the snapshot store: %s", artifact.NodeCacheMiss)
	default:
		return ""
	}
}

// restorePodContainers owns one restore pass for the Pod. Workers never write
// Pod status; they report one result each and this coordinator publishes the
// aggregate outcome.
func (w *NodeController) restorePodContainers(ctx context.Context, pod *corev1.Pod, plan *restorePlan, podKey string) bool {
	// Read the incoming state before persisting this pass. RestoreInProgress
	// means an earlier pass started the restore: the agent restarted during it,
	// or a retry is due. Each worker then checks its completion sentinel before
	// considering a CRIU replay.
	restoreStarted := restoreInProgress(pod)
	message := fmt.Sprintf("Restoring %d destination container(s) from PodSnapshot %s", len(plan.mappings), plan.artifact.SnapshotName)
	// Every Pod update starts a pass, so a pass that only waits must leave the
	// condition as the last one wrote it. Rewriting it unchanged still fences
	// the dispatch below.
	if restoreStarted {
		message = findRestoredCondition(pod).Message
	}
	written, err := w.applyFencedRestoredCondition(ctx, pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress, message)
	switch {
	case apierrors.IsNotFound(err):
		return false
	case isLostRestoreFence(err):
		return true
	case err != nil:
		w.events.emit(ctx, w.log, pod, corev1.EventTypeWarning, restoreStatusUpdateFailedReason, err.Error())
		return true
	}

	// Dispatch only while the original request still has restore protection.
	if !restoreRequestOf(pod).matches(written) ||
		!checkRestoreProtection(ctx, written, "progress write") {
		return true
	}
	pod = written
	if !restoreStarted {
		warnControlVolumeOnDisk(ctx, w.events, w.log, pod)
	}

	results := make([]restoreResult, len(plan.mappings))
	var workers sync.WaitGroup
	for i, mapping := range plan.mappings {
		i, destination := i, mapping.Destination
		workers.Go(func() {
			// sync.WaitGroup.Go recovers only to re-panic, so a panic here
			// would kill the agent. Report it as a failed destination instead.
			results[i] = restoreResult{destination: destination, state: restoreResultFailed,
				reason: "agent panicked restoring this container"}
			defer recoverPanic(w.log, "restore destination", nil, "pod", podKey, "destination", destination)
			results[i] = w.restoreDestination(ctx, pod, plan, destination, podKey, restoreStarted)
		})
	}
	workers.Wait()

	w.startPassColdStarts(ctx, pod, results)
	return w.recordRestoreResults(ctx, pod, plan.artifact, results)
}

// warnControlVolumeOnDisk warns when the refresh environment is stored on disk.
func warnControlVolumeOnDisk(ctx context.Context, events *eventWriter, log logr.Logger, pod *corev1.Pod) {
	if !controlVolumeOnDisk(pod) {
		return
	}
	events.emit(ctx, log, pod, corev1.EventTypeWarning, controlVolumeOnDiskReason,
		fmt.Sprintf("The %s volume is not in memory, so %s, which can hold Secret values, is stored on the node's disk. Set medium: Memory on the volume.",
			podcontract.SnapshotControlVolumeName, podcontract.RefreshEnvironmentFile))
}

func controlVolumeOnDisk(pod *corev1.Pod) bool {
	for _, volume := range pod.Spec.Volumes {
		if volume.Name == podcontract.SnapshotControlVolumeName {
			return volume.EmptyDir != nil && volume.EmptyDir.Medium != corev1.StorageMediumMemory
		}
	}
	return false
}

type restoreTally struct {
	total                  int
	succeeded              []string
	failed                 []string
	incompatible           []string
	pending                []string
	incompatibilityReasons []string
	// failureReasons holds "<destination>: <cause>" for each failed destination.
	failureReasons []string
	// coldStarted are the destinations held for a cold start.
	coldStarted []string
	// coldStartFailures are those whose cold start could not start.
	coldStartFailures []coldStartFailure
}

type restoreVerdict struct {
	status  corev1.ConditionStatus
	reason  string
	message string
}

// recordRestoreResults publishes the aggregate Pod outcome after every worker
// in the current pass has returned.
func (w *NodeController) recordRestoreResults(ctx context.Context, pod *corev1.Pod, artifact *restoreArtifact, results []restoreResult) bool {
	tally := tallyRestoreResults(results)
	verdict := tally.verdict(artifact.SnapshotName)
	if len(tally.pending) != 0 {
		// Kubelet updates can race a long restore. The aggregate only updates
		// the progress message; the next pass computes it again if this write fails.
		_, err := w.applyFencedRestoredCondition(ctx, pod, verdict.status, verdict.reason, verdict.message)
		if apierrors.IsNotFound(err) {
			return false
		}
		if err != nil && !isLostRestoreFence(err) {
			w.events.emit(ctx, w.log, pod, corev1.EventTypeWarning, restoreStatusUpdateFailedReason, err.Error())
		}
		return true
	}
	return w.finishRestore(ctx, pod, restoreRecordOf(results), verdict.status, verdict.reason, verdict.message) != nil
}

func tallyRestoreResults(results []restoreResult) restoreTally {
	tally := restoreTally{total: len(results)}
	for _, result := range results {
		switch result.state {
		case restoreResultSucceeded:
			tally.succeeded = append(tally.succeeded, result.destination)
		case restoreResultFailed:
			tally.failed = append(tally.failed, result.destination)
			tally.tallyColdStart(result)
			reason := result.destination
			if result.reason != "" {
				reason = fmt.Sprintf("%s: %s", result.destination, result.reason)
			}
			tally.failureReasons = append(tally.failureReasons, reason)
		case restoreResultPending:
			tally.pending = append(tally.pending, result.destination)
		case restoreResultIncompatible:
			tally.incompatible = append(tally.incompatible, result.destination)
			tally.tallyColdStart(result)
			reason := result.reason
			if len(results) > 1 {
				reason = fmt.Sprintf("%s: %s", result.destination, reason)
			}
			tally.incompatibilityReasons = append(tally.incompatibilityReasons, reason)
		}
	}
	return tally
}

// logWithStep adds the failing step as a structured key when the error names one.
func logWithStep(log logr.Logger, err error) logr.Logger {
	if step := executor.StepOf(err); step != "" {
		return log.WithValues("step", string(step))
	}
	return log
}

// tallyColdStart lists a result that is held to cold start, or whose cold start
// failed. Most results are neither, and are not listed.
func (t *restoreTally) tallyColdStart(result restoreResult) {
	if result.coldStart.held() {
		t.coldStarted = append(t.coldStarted, result.destination)
	}
	if result.coldStart.failure != "" {
		t.coldStartFailures = append(t.coldStartFailures, coldStartFailure{destination: result.destination, cause: result.coldStart.failure})
	}
}

// verdict concludes a pass from the counts. A terminal message ends with the
// cold-start sentences.
func (t restoreTally) verdict(snapshotName string) restoreVerdict {
	return t.withColdStart(t.outcomeVerdict(snapshotName))
}

// withColdStart adds the cold-start sentences to a terminal verdict.
func (t restoreTally) withColdStart(verdict restoreVerdict) restoreVerdict {
	if len(t.pending) != 0 {
		return verdict
	}
	if len(t.coldStarted) != 0 {
		verdict.message = withFallbackSentence(verdict.message, t.coldStarted, t.total)
	}
	if len(t.coldStartFailures) != 0 {
		verdict.message = withFallbackFailedSentence(verdict.message, t.coldStartFailures, t.total)
	}
	return verdict
}

func (t restoreTally) outcomeVerdict(snapshotName string) restoreVerdict {
	switch {
	case len(t.pending) != 0:
		return restoreVerdict{
			status:  corev1.ConditionFalse,
			reason:  podcontract.RestoreReasonInProgress,
			message: t.progressMessage(snapshotName),
		}
	case len(t.failed) == 0 && len(t.incompatible) == 0:
		return restoreVerdict{
			status: corev1.ConditionTrue,
			reason: podcontract.RestoreReasonSucceeded,
			message: fmt.Sprintf("Restored %d destination container(s) from PodSnapshot %s: %s",
				len(t.succeeded), snapshotName, strings.Join(t.succeeded, ", ")),
		}
	case len(t.succeeded) != 0:
		// Causes can contain commas, so entries are separated by semicolons.
		notRestored := append(append([]string{}, t.failureReasons...), t.incompatible...)
		return restoreVerdict{
			status: corev1.ConditionFalse,
			reason: podcontract.RestoreReasonPartiallySucceeded,
			message: fmt.Sprintf("Restored %d of %d destination containers from PodSnapshot %s; not restored: %s",
				len(t.succeeded), t.total, snapshotName, strings.Join(notRestored, "; ")),
		}
	case len(t.failed) == 0:
		return restoreVerdict{
			status:  corev1.ConditionFalse,
			reason:  podcontract.RestoreReasonIncompatible,
			message: refusalMessage(strings.Join(t.incompatibilityReasons, "; ")),
		}
	case len(t.incompatible) != 0:
		return restoreVerdict{
			status: corev1.ConditionFalse,
			reason: podcontract.RestoreReasonFailed,
			message: fmt.Sprintf("Restore failed for %d destination container(s) and refused %d incompatible destination(s) from PodSnapshot %s: %s",
				len(t.failed), len(t.incompatible), snapshotName, strings.Join(t.failureReasons, "; ")),
		}
	default:
		return restoreVerdict{
			status: corev1.ConditionFalse,
			reason: podcontract.RestoreReasonFailed,
			message: fmt.Sprintf("Restore failed for all %d destination container(s) from PodSnapshot %s: %s",
				len(t.failed), snapshotName, strings.Join(t.failureReasons, "; ")),
		}
	}
}

func (t restoreTally) progressMessage(snapshotName string) string {
	counts := []string{
		fmt.Sprintf("%d succeeded", len(t.succeeded)),
		fmt.Sprintf("%d failed", len(t.failed)),
	}
	if len(t.incompatible) != 0 {
		counts = append(counts, fmt.Sprintf("%d incompatible", len(t.incompatible)))
	}
	counts = append(counts, fmt.Sprintf("%d pending", len(t.pending)))

	return fmt.Sprintf("Restore from PodSnapshot %s remains in progress: %s (%s)",
		snapshotName,
		strings.Join(counts, ", "),
		strings.Join(t.pending, ", "),
	)
}

// restoreDestination resolves and restores one destination independently of
// its siblings, returning only its worker-local outcome to the coordinator.
// A destination that ended in an earlier pass reports the same outcome.
func (w *NodeController) restoreDestination(
	ctx context.Context,
	pod *corev1.Pod,
	plan *restorePlan,
	destination, podKey string,
	restoreStarted bool,
) restoreResult {
	key := restoreContainerKey(pod.UID, destination)
	if finished, ok := w.finishedRestoreDestinations.Load(key); ok {
		return finished.(restoreResult)
	}
	result := w.restoreDestinationOnce(ctx, pod, plan, destination, podKey, restoreStarted)
	if result.state != restoreResultPending {
		w.finishedRestoreDestinations.Store(key, result)
	}
	return result
}

func (w *NodeController) restoreDestinationOnce(
	ctx context.Context,
	pod *corev1.Pod,
	plan *restorePlan,
	destination, podKey string,
	restoreStarted bool,
) restoreResult {
	artifact := plan.artifact
	result := restoreResult{destination: destination, state: restoreResultPending}
	containerID, _ := w.resolveRestoreContainerID(ctx, pod, destination, podKey)
	if containerID == "" {
		return result
	}
	result.containerID = containerID
	record, _ := podcontract.RestoreContainerIDsFromAnnotations(pod.Annotations)
	reason, skip, err := w.notRestoredAgain(ctx, plan.postRestoreAction, record[destination], containerID)
	if err == nil && !skip {
		// The agent writes restore-complete here itself before it records the container.
		reason, skip, err = w.earlierRestoreResult(ctx, record[destination], containerID, podcontract.RestoreFailedFile)
	}
	if err != nil {
		// Restoring a container that may hold the file could resume its process early.
		reason, skip = "not restored again: "+err.Error(), true
	}
	if skip {
		return w.endDestinationNotRestoredAgain(ctx, pod, destination, record[destination], containerID, reason)
	}
	if recorded := record[destination]; recorded != "" && recorded != snapshotruntime.StripCRIScheme(containerID) {
		w.forgetEarlierAttempts(pod, destination, containerID)
	}

	startedAt := time.Now()
	log := w.log.WithValues("pod", podKey, "snapshot", artifact.SnapshotName, "destination", destination)

	if err := w.runRestore(ctx, pod, plan, destination, containerID, startedAt, restoreStarted); err != nil {
		if errors.Is(err, errRestoreInterrupted) || errors.Is(err, errRetryScheduled) {
			// Not an outcome: a later pass, or the next agent, carries it on.
			return result
		}
		result.coldStart = coldStartTaskOf(err)
		var incompatible *compat.IncompatibleError
		if errors.As(err, &incompatible) {
			result.state = restoreResultIncompatible
			result.reason = compat.Reasons(incompatible.Mismatches)
			w.compatibility.logRestoreRefusal(pod, incompatible, result.reason)
			return result
		}
		result.state = restoreResultFailed
		result.reason = err.Error()
		logWithStep(log, err).Error(err, "Restore controller worker failed")
		w.events.emit(ctx, log, pod, corev1.EventTypeWarning, "RestoreWorkerFailed", err.Error())
		return result
	}
	result.state = restoreResultSucceeded
	return result
}

// resolveRestoreContainerID uses the kubelet-published status fast path, then
// polls inline while this Pod's queue key remains in progress: first for the
// container the NRI plugin saw start, then the node runtime.
func (w *NodeController) resolveRestoreContainerID(ctx context.Context, pod *corev1.Pod, destination, podKey string) (string, bool) {
	if containerID := restoreContainerIDFromStatus(pod, destination); containerID != "" {
		return containerID, false
	}

	w.log.V(1).Info("Restore pod has no running container in Kubernetes status yet; polling node runtime",
		"pod", podKey,
		"container", destination,
	)
	deadlineAt := time.Now().Add(restoreContainerResolveTimeout)
	deadline := time.NewTimer(time.Until(deadlineAt))
	defer deadline.Stop()
	tick := time.NewTicker(restoreContainerResolveInterval)
	defer tick.Stop()
	for {
		// Taken, not read: a restore consumes it, and a container started
		// later is reported again.
		if started, ok := w.startedRestoreContainers.LoadAndDelete(restoreContainerKey(pod.UID, destination)); ok {
			w.log.V(1).Info("Resolved restore container started under NRI",
				"pod", podKey,
				"container", destination,
				"container_id", started,
			)
			return started.(string), false
		}

		resolveCtx, cancel := restoreContainerResolveAttemptContext(ctx, deadlineAt)
		containerID, err := w.runtime.ResolveContainerIDByPod(resolveCtx, pod.Name, pod.Namespace, destination)
		cancel()
		if err == nil && containerID != "" {
			w.log.V(1).Info("Resolved restore container via node runtime",
				"pod", podKey,
				"container", destination,
				"container_id", containerID,
			)
			return containerID, false
		}

		select {
		case <-deadline.C:
			w.log.V(1).Info("Timed out polling node runtime for restore container",
				"pod", podKey,
				"container", destination,
			)
			return "", true
		case <-ctx.Done():
			return "", false
		case <-tick.C:
		}
	}
}

// runRestore runs the full restore workflow for one destination container:
//  1. Call executor.Restore (inspect placeholder → nsrestore inside namespace).
//  2. Write a restore-complete sentinel holding the restored PID: the
//     CRIU-restored process resumes inside the polling loop that waits on
//     this file, exits quiescence, and resumes the engine. On failure, write
//     restore-failed and kill the placeholder instead.
//  3. With a lifecycle.postRestore action, notify the application within the
//     same deadline. The restore preflight already checked its settings;
//     nothing checks its file before step 2, so the release is not delayed.
//     A failure here also fails the restore and kills the container.
func (w *NodeController) runRestore(ctx context.Context, pod *corev1.Pod, plan *restorePlan, destination, containerID string, startedAt time.Time, restoreStarted bool) (retErr error) {
	op := w.newRestoreOperation(pod, plan, destination, containerID, startedAt)
	// Without this the placeholder keeps waiting for a restore that panicked.
	defer recoverPanic(op.log, "restore", func(err error) {
		retErr = op.failRestore(ctx, err)
	}, "destination", destination)
	if restoreStarted {
		completed, err := op.recoverCompletedRestore(ctx)
		if err != nil {
			return err
		}
		if completed {
			return op.recoverPostRestore(ctx)
		}
	}

	record, err := op.startAttempt(ctx)
	if errors.Is(err, errRetryScheduled) {
		return err
	}
	if err != nil {
		return op.failOrHold(ctx, err)
	}
	op.announceAttempt(ctx, record)

	// Emitted only here, so a recovered restore that never reruns stays silent.
	if source := restoreSourceMessage(plan.artifact); source != "" {
		op.log.Info("Restore source selected", "source", source)
		w.events.emit(ctx, op.log, pod, corev1.EventTypeNormal, restoreSourceSelectedReason, source)
	}

	// One deadline covers every attempt and the post-restore action.
	restoreCtx := ctx
	if !record.Deadline.IsZero() {
		var cancel context.CancelFunc
		restoreCtx, cancel = context.WithDeadline(ctx, record.Deadline)
		defer cancel()
	}

	attemptCtx, endAttempt := op.watchContainer(restoreCtx, record)
	op.restoreLog = w.restoreLogs.Begin(op.log, restorelogs.Source{
		ContentUID: op.artifact.ContentUID, PodNamespace: pod.Namespace, PodName: pod.Name, Container: destination,
	})
	defer op.restoreLog.End(false)
	restored, err := op.executeRestore(attemptCtx)
	containerStopped := endAttempt()
	if err != nil {
		var incompatible *compat.IncompatibleError
		if errors.As(err, &incompatible) {
			// The placeholder is left running: killing it restarts the container
			// straight back into the same refusal.
			if record.RetryLimit > 0 {
				op.forgetAttempts()
			}
			// A refused destination keeps its placeholder: nothing to release.
			if held := op.holdForColdStart(ctx, incompatible, false); held != nil {
				return held
			}
			return incompatible
		}

		var cleanupErr *executor.RestoreCleanupError
		if !errors.As(err, &cleanupErr) {
			return op.attemptFailed(ctx, restoreCtx, record, err, containerStopped)
		}
		logWithStep(op.log, err).Error(cleanupErr, "Restore completed with cleanup errors")
		w.events.emit(ctx, op.log, pod, corev1.EventTypeWarning, "RestoreCleanupFailed", cleanupErr.Error())
	}
	if err := op.completeRestore(ctx, restored); err != nil {
		return err
	}
	op.restoreLog.End(true)
	if err := op.notifyPostRestore(restoreCtx); err != nil {
		return op.failPostRestore(ctx, err)
	}
	return nil
}

// recoverPostRestore finishes a restore that an agent restart interrupted
// after restore-complete: only the post-restore action can be left, and CRIU
// must never run again. This pass's preflight already checked its settings.
//
// The interrupted run's deadline is gone with it, so the action gets a full
// config.restore.timeoutSeconds again: a restart can extend it by one timeout.
func (op *restoreOperation) recoverPostRestore(ctx context.Context) error {
	postCtx := ctx
	if timeout := op.controller.config.Restore.RestoreTimeout(); timeout > 0 {
		var cancel context.CancelFunc
		postCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	if err := op.notifyPostRestore(postCtx); err != nil {
		return op.failPostRestore(ctx, err)
	}
	return nil
}

// recoverCompletedRestore avoids replaying CRIU when the destination-scoped
// completion sentinel proves the operation already finished.
func (op *restoreOperation) recoverCompletedRestore(ctx context.Context) (bool, error) {
	condition := findRestoredCondition(op.pod)
	if condition == nil || condition.Status != corev1.ConditionFalse || condition.Reason != podcontract.RestoreReasonInProgress {
		return false, nil
	}

	hostPID, _, err := op.controller.runtime.ResolveContainer(ctx, op.containerID)
	if err != nil {
		return false, fmt.Errorf("resolve restore container before checking completion sentinel: %w", err)
	}
	exists, err := op.controller.restoreSentinelExistsFn(hostPID, podcontract.RestoreCompleteFile)
	if err != nil {
		return false, fmt.Errorf("check restore completion sentinel: %w", err)
	}
	if exists {
		return true, nil
	}
	if _, recorded := op.pod.Annotations[podcontract.RestoreContainerIDsAnnotation]; recorded {
		return false, nil
	}
	// An agent older than this change wrote it on the control volume. To be removed in a later release.
	exists, err = op.controller.controlSentinelExistsFn(hostPID, podcontract.RestoreCompleteFile)
	if err != nil {
		return false, fmt.Errorf("check restore completion sentinel on the control volume: %w", err)
	}
	return exists, nil
}

func (w *NodeController) newRestoreOperation(
	pod *corev1.Pod,
	plan *restorePlan,
	destination string,
	containerID string,
	startedAt time.Time,
) *restoreOperation {
	podKey := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	artifact := plan.artifact
	return &restoreOperation{
		controller:        w,
		pod:               pod,
		artifact:          artifact,
		postRestore:       plan.postRestore,
		postRestorePeriod: plan.postRestorePeriod,
		skipCompatCheck:   plan.skipCompatCheck,
		destination:       destination,
		containerID:       containerID,
		startedAt:         startedAt,
		log:               w.log.WithValues("pod", podKey, "snapshot", artifact.SnapshotName, "content_uid", artifact.ContentUID, "source_container", artifact.SourceContainerName, "destination_container", destination, "container_id", containerID),
	}
}

func (op *restoreOperation) executeRestore(ctx context.Context) (executor.RestoreResult, error) {
	w := op.controller
	req := executor.RestoreRequest{
		ContentUID:                  op.artifact.ContentUID,
		BasePath:                    op.artifact.BasePath,
		ContainerID:                 op.containerID,
		StartedAt:                   op.startedAt,
		PodName:                     op.pod.Name,
		PodNamespace:                op.pod.Namespace,
		TargetPodIP:                 op.pod.Status.PodIP,
		ArtifactContainerName:       op.artifact.SourceContainerName,
		DestinationContainerName:    op.destination,
		SkipCompatCheck:             op.skipCompatCheck,
		WithoutProxy:                w.withoutProxy,
		Clientset:                   w.clientset,
		CustomStorageAvailable:      w.config.CustomStorageAvailable,
		PageBrokerControlSocketPath: w.config.PageBroker.ControlSocketPath,
		PageBrokerRestoreMode:       op.artifact.RestoreMode,
		PublishedArtifact:           op.artifact.PublishedArtifact,
		RestoreLog:                  op.restoreLog.Socket(),
	}
	return w.restoreFn(ctx, w.runtime, op.log, req, w.injector)
}

func (op *restoreOperation) failRestore(ctx context.Context, restoreErr error) error {
	w := op.controller
	logWithStep(op.log, restoreErr).Error(restoreErr, "External restore failed")
	// Re-resolve because restore may fail before discovering the placeholder PID.
	placeholderHostPID, _, err := w.runtime.ResolveContainer(ctx, op.containerID)
	if err != nil {
		// With no process in the container, there is no root filesystem to
		// write restore-failed into, and nothing to kill.
		return errors.Join(restoreErr, fmt.Errorf("placeholder PID could not be resolved after restore failure: %w", err))
	}
	op.markRestoreFailed(placeholderHostPID)
	if err := op.killPlaceholder(placeholderHostPID, "restore failed"); err != nil {
		return errors.Join(restoreErr, fmt.Errorf("placeholder could not be killed after restore failure: %w", err))
	}
	return restoreErr
}

func (op *restoreOperation) completeRestore(ctx context.Context, restored executor.RestoreResult) error {
	w := op.controller
	placeholderHostPID := restored.PlaceholderHostPID
	// Any PID inside the container mount namespace reaches the container's
	// own root filesystem through /host/proc/<pid>/root.
	contents := podcontract.FormatRestoreComplete(podcontract.RestoreComplete{PID: restored.RestoredPID})
	if err := w.writeRestoreSentinelFn(placeholderHostPID, podcontract.RestoreCompleteFile, contents); err != nil {
		op.log.Error(err, "Failed to write restore-complete sentinel")
		op.markRestoreFailed(placeholderHostPID)
		if killErr := op.killPlaceholder(placeholderHostPID, "restore sentinel failed"); killErr != nil {
			return errors.Join(fmt.Errorf("failed to write restore-complete sentinel: %w", err), fmt.Errorf("placeholder could not be killed: %w", killErr))
		}
		return fmt.Errorf("failed to write restore-complete sentinel: %w", err)
	}
	return nil
}

// markRestoreFailed writes the restore-failed sentinel before the caller kills
// the placeholder, so the restore proxy stops waiting for a restore that will
// not come even when the kill does not land. It is best effort: the kill must
// happen whether or not the marker was written.
func (w *NodeController) markRestoreFailed(log logr.Logger, placeholderHostPID int) error {
	if err := w.writeRestoreSentinelFn(placeholderHostPID, podcontract.RestoreFailedFile, restoreFailedSentinelContents); err != nil {
		log.Error(err, "Failed to write restore-failed sentinel")
		return err
	}
	return nil
}

// killPlaceholder kills the destination container's init process after
// markRestoreFailed. The restore proxy exits by itself once it sees
// restore-failed, so it may already be gone: that is the goal of the kill,
// not an error.
func (w *NodeController) killPlaceholder(log logr.Logger, placeholderHostPID int, reason string) error {
	err := w.sendSignalFn(log, placeholderHostPID, syscall.SIGKILL, reason)
	if errors.Is(err, syscall.ESRCH) {
		log.V(1).Info("Placeholder already exited", "pid", placeholderHostPID)
		return nil
	}
	return err
}

func (op *restoreOperation) markRestoreFailed(placeholderHostPID int) {
	_ = op.controller.markRestoreFailed(op.log, placeholderHostPID)
}

func (op *restoreOperation) killPlaceholder(placeholderHostPID int, reason string) error {
	return op.controller.killPlaceholder(op.log, placeholderHostPID, reason)
}

// applyRestoredCondition uses server-side apply against the status subresource.
// Pod conditions are an associative list keyed by type, so this field manager
// owns only nvidia.com/Restored and does not replace kubelet-owned conditions.
func (w *NodeController) applyRestoredCondition(ctx context.Context, pod *corev1.Pod, status corev1.ConditionStatus, reason, message string) (*corev1.Pod, error) {
	configuration := restoredConditionApply(pod, status, reason, message)
	return w.clientset.CoreV1().Pods(pod.Namespace).ApplyStatus(ctx, configuration, metav1.ApplyOptions{
		FieldManager: restoreStatusFieldManager,
		Force:        true,
	})
}

func restoredConditionApply(pod *corev1.Pod, status corev1.ConditionStatus, reason, message string) *corev1apply.PodApplyConfiguration {
	setPodCondition(&pod.Status, corev1.PodCondition{
		Type:    corev1.PodConditionType(podcontract.RestoredCondition),
		Status:  status,
		Reason:  reason,
		Message: message,
	})
	restored := findRestoredCondition(pod)
	condition := corev1apply.PodCondition().
		WithType(restored.Type).
		WithStatus(restored.Status).
		WithReason(restored.Reason).
		WithMessage(restored.Message).
		WithLastTransitionTime(restored.LastTransitionTime)
	return corev1apply.Pod(pod.Name, pod.Namespace).
		WithStatus(corev1apply.PodStatus().WithConditions(condition))
}

// isLostRestoreFence reports that the observed Pod cannot be used for the write.
func isLostRestoreFence(err error) bool {
	if apierrors.IsConflict(err) {
		return true
	}

	// An old UID may be reported as an immutable-field validation failure.
	var status apierrors.APIStatus
	if !apierrors.IsInvalid(err) || !errors.As(err, &status) {
		return false
	}
	details := status.Status().Details
	if details == nil {
		return false
	}
	for _, cause := range details.Causes {
		if cause.Field == "metadata.uid" && cause.Type == metav1.CauseTypeFieldValueInvalid {
			return true
		}
	}
	return false
}

// checkRestoreProtection verifies that the API kept the finalizer before the restore starts.
func checkRestoreProtection(ctx context.Context, pod *corev1.Pod, write string) bool {
	if hasFinalizer(pod, restorePodFinalizer) {
		return true
	}

	logr.FromContextOrDiscard(ctx).Error(errors.New("restore protection finalizer missing from write response"),
		"Cannot start restore on an unprotected Pod", "pod", client.ObjectKeyFromObject(pod).String(),
		"write", write, "finalizer", restorePodFinalizer, "hint", "an admission policy may have removed the finalizer")
	return false
}

// addRestoreFinalizer returns the protected Pod without mutating the observed one.
func (w *NodeController) addRestoreFinalizer(ctx context.Context, pod *corev1.Pod) (*corev1.Pod, error) {
	if hasFinalizer(pod, restorePodFinalizer) {
		return pod, nil
	}
	finalizers := append(append([]string{}, pod.Finalizers...), restorePodFinalizer)
	written, err := w.patchRestoreFinalizers(ctx, pod, finalizers)
	if err != nil {
		return nil, fmt.Errorf("add restore protection finalizer: %w", err)
	}
	return written, nil
}

func (w *NodeController) removeRestoreFinalizer(ctx context.Context, pod *corev1.Pod) error {
	if !hasFinalizer(pod, restorePodFinalizer) {
		return nil
	}
	finalizers := make([]string, 0, len(pod.Finalizers)-1)
	for _, finalizer := range pod.Finalizers {
		if finalizer != restorePodFinalizer {
			finalizers = append(finalizers, finalizer)
		}
	}
	if _, err := w.patchRestoreFinalizers(ctx, pod, finalizers); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("remove restore protection finalizer: %w", err)
	}
	pod.Finalizers = finalizers
	return nil
}

// patchRestoreFinalizers fences the full list on the observed Pod version.
func (w *NodeController) patchRestoreFinalizers(ctx context.Context, pod *corev1.Pod, finalizers []string) (*corev1.Pod, error) {
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"uid": pod.UID, "resourceVersion": pod.ResourceVersion, "finalizers": finalizers,
	}})
	if err != nil {
		return nil, err
	}
	return w.clientset.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, ktypes.MergePatchType, patch, metav1.PatchOptions{})
}

func (w *NodeController) restoreHandled(pod *corev1.Pod) bool {
	_, handled := w.restoreRecord(pod)
	return handled
}

func (w *NodeController) removeRestoreFinalizerWithEvent(ctx context.Context, pod *corev1.Pod) bool {
	if err := w.removeRestoreFinalizer(ctx, pod); err != nil {
		if apierrors.IsConflict(err) {
			return true
		}
		w.log.Error(err, "Failed to remove restore protection finalizer", "pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name))
		w.events.emit(ctx, w.log, pod, corev1.EventTypeWarning, restoreFinalizerUpdateFailedReason, err.Error())
		return true
	}
	return false
}

// standaloneRestoreRequest identifies the restore that produced a verdict.
type standaloneRestoreRequest struct {
	uid               ktypes.UID
	snapshot, mapping string
	skipCompatibility bool
}

func restoreRequestOf(pod *corev1.Pod) standaloneRestoreRequest {
	return standaloneRestoreRequest{
		uid:               pod.UID,
		snapshot:          pod.Annotations[podcontract.RestoreFromAnnotation],
		mapping:           pod.Annotations[podcontract.RestoreContainerMapAnnotation],
		skipCompatibility: podcontract.SkipCompatCheckFromAnnotations(pod.Annotations),
	}
}

func (r standaloneRestoreRequest) matches(pod *corev1.Pod) bool {
	return !isGroupRestorePod(pod) && r == restoreRequestOf(pod)
}

type restoreCompletion struct {
	request standaloneRestoreRequest
	verdict restoreVerdict
	record  map[string]string
}

const restoreCompletionConflictLimit = 4

// finishRestore ends the Pod's restore. record maps each destination the
// restore reached to its container, and is written before the condition so a
// Pod whose restore reads as ended always carries it.
func (w *NodeController) finishRestore(
	ctx context.Context,
	pod *corev1.Pod,
	record map[string]string,
	status corev1.ConditionStatus,
	reason, message string,
) error {
	completion := restoreCompletion{request: restoreRequestOf(pod), verdict: restoreVerdict{status: status, reason: reason, message: message}, record: record}
	if !completion.request.matches(pod) {
		return nil
	}

	// Remember the result before the write can fail or lose its acknowledgement.
	w.restoreCompletions.Store(pod.UID, completion)
	return w.writeRestoreCompletion(ctx, pod, completion)
}

// retryRestoreCompletion confirms the state after an ambiguous or failed write.
func (w *NodeController) retryRestoreCompletion(ctx context.Context, pod *corev1.Pod, completion restoreCompletion) error {
	current, err := w.readRestoreCompletionPod(ctx, pod, completion.request)
	if err != nil || current == nil {
		return err
	}
	return w.writeRestoreCompletion(ctx, current, completion)
}

// readRestoreCompletionPod reads the API directly to disambiguate a write or
// obtain a new version after a conflict while preserving the original request.
func (w *NodeController) readRestoreCompletionPod(ctx context.Context, pod *corev1.Pod, request standaloneRestoreRequest) (*corev1.Pod, error) {
	current, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) || err == nil && !request.matches(current) {
		w.restoreCompletions.Delete(request.uid)
		return nil, nil
	}
	return current, err
}

// applyFencedRestoredCondition applies the condition to the observed Pod version.
func (w *NodeController) applyFencedRestoredCondition(ctx context.Context, pod *corev1.Pod, status corev1.ConditionStatus, reason, message string) (*corev1.Pod, error) {
	config := restoredConditionApply(pod.DeepCopy(), status, reason, message).
		WithUID(pod.UID).WithResourceVersion(pod.ResourceVersion)
	return w.clientset.CoreV1().Pods(pod.Namespace).ApplyStatus(ctx, config, metav1.ApplyOptions{
		FieldManager: restoreStatusFieldManager, Force: true,
	})
}

// writeRestoreCompletion retries only the status write for a completed restore.
func (w *NodeController) writeRestoreCompletion(ctx context.Context, current *corev1.Pod, completion restoreCompletion) error {
	verdict := completion.verdict
	var conflict error
	for range restoreCompletionConflictLimit {
		// The desired condition can already be in the API: a lost reply left it
		// there. The completion event was not emitted yet, because it follows
		// the write that this pass did not make.
		condition := findRestoredCondition(current)
		if condition != nil && condition.Status == verdict.status && condition.Reason == verdict.reason && condition.Message == verdict.message {
			w.restoreCompletions.Delete(completion.request.uid)
			w.keepRestoreRecord(current, completion.record)
			return w.finishRestoreReport(ctx, current, verdict.status, verdict.reason, verdict.message, nil)
		}

		// Use the returned Pod for finalizer cleanup only after the fenced write.
		written := current
		var err error
		if !hasRestoreRecord(current, completion.record) {
			// Writing the same record again still changes the Pod, and a vCluster
			// syncer answers each change with a status write that conflicts with ours.
			written, err = w.writeRestoreRecord(ctx, current, completion.record)
		}
		if err == nil {
			written, err = w.applyFencedRestoredCondition(ctx, written, verdict.status, verdict.reason, verdict.message)
		}
		switch {
		case err == nil:
			// Keep the Pod used by the current pass in sync with the recorded condition.
			current.Status.Conditions = written.Status.Conditions
			w.restoreCompletions.Delete(completion.request.uid)
			w.keepRestoreRecord(written, completion.record)
			return w.finishRestoreReport(ctx, written, verdict.status, verdict.reason, verdict.message, nil)
		case apierrors.IsNotFound(err):
			w.restoreCompletions.Delete(completion.request.uid)
			return nil
		case !apierrors.IsConflict(err) && !apierrors.IsInvalid(err):
			return w.finishRestoreReport(ctx, current, verdict.status, verdict.reason, verdict.message, err)
		}

		// Kubernetes can reject a UID mismatch as Invalid rather than Conflict.
		latest, readErr := w.readRestoreCompletionPod(ctx, current, completion.request)
		if readErr != nil || latest == nil {
			return readErr
		}
		if !apierrors.IsConflict(err) {
			return w.finishRestoreReport(ctx, latest, verdict.status, verdict.reason, verdict.message, err)
		}
		current, conflict = latest, err
	}
	return conflict
}

func (w *NodeController) finishRestoreReport(
	ctx context.Context,
	pod *corev1.Pod,
	status corev1.ConditionStatus,
	reason, message string,
	err error,
) error {
	if err != nil {
		w.events.emit(ctx, w.log, pod, corev1.EventTypeWarning, restoreStatusUpdateFailedReason, fmt.Sprintf("Failed to record %s restore status: %v", reason, err))
		return err
	}
	// Only a recorded status transition produces a completion event.
	eventType := corev1.EventTypeWarning
	if status == corev1.ConditionTrue {
		eventType = corev1.EventTypeNormal
	}
	w.events.emit(ctx, w.log, pod, eventType, reason, message)
	return w.finishRestoreFinalizer(ctx, pod)
}

// finishRestoreFinalizer completes a Pod whose terminal status is already stored.
func (w *NodeController) finishRestoreFinalizer(ctx context.Context, pod *corev1.Pod) error {
	finalizerErr := w.removeRestoreFinalizer(ctx, pod)
	if finalizerErr != nil && !apierrors.IsConflict(finalizerErr) {
		w.log.Error(finalizerErr, "Failed to remove restore protection finalizer", "pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name))
		w.events.emit(ctx, w.log, pod, corev1.EventTypeWarning, restoreFinalizerUpdateFailedReason, finalizerErr.Error())
	}
	return finalizerErr
}

func (w *NodeController) failRestorePod(ctx context.Context, pod *corev1.Pod, cause error) bool {
	podKey := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	w.log.Error(cause, "Restore request failed", "pod", podKey)
	err := w.finishRestore(
		ctx,
		pod,
		nil,
		corev1.ConditionFalse,
		podcontract.RestoreReasonFailed,
		cause.Error(),
	)
	return err != nil
}

// standaloneGroupMemberError refuses a restore requested through the
// standalone path for an immutable group member.
type standaloneGroupMemberError struct {
	membership *snapshotv1alpha1.PodGroupSnapshotMembership
}

func (e *standaloneGroupMemberError) Error() string {
	return fmt.Sprintf("Member %s of PodGroupSnapshotContent %s restores only with its group",
		e.membership.MemberID, e.membership.Name)
}

// restoreWithoutStore records that a restore in progress cannot use its store.
// It returns the time of the first record for the pod, and whether the message
// is the one of the previous record.
func (w *NodeController) restoreWithoutStore(pod *corev1.Pod, message string) (time.Time, bool) {
	wait := restoreStoreWait{since: w.nowFn(), message: message}
	previous, loaded := w.restoresWithoutStore.Load(string(pod.UID))
	if loaded {
		wait.since = previous.(restoreStoreWait).since
	}
	w.restoresWithoutStore.Store(string(pod.UID), wait)
	return wait.since, loaded && previous.(restoreStoreWait).message == message
}

func (w *NodeController) handleRestorePreflightError(ctx context.Context, pod *corev1.Pod, cause error) bool {
	var groupMember *standaloneGroupMemberError
	if errors.As(cause, &groupMember) {
		message := groupMember.Error()
		if condition := findRestoredCondition(pod); restoreRefused(pod) && condition.Message == message {
			return w.removeRestoreFinalizerWithEvent(ctx, pod)
		}
		return w.finishRestore(ctx, pod, nil, corev1.ConditionFalse, podcontract.RestoreReasonIncompatible, message) != nil
	}
	// The compatibility check is the only preflight step that refuses a restore as
	// incompatible, and it always returns the refusal with the plan.
	if refusal := preflightRefusalOf(cause); refusal != nil {
		if requeue, handled := w.coldStartAfterRefusal(ctx, pod, refusal); handled {
			return requeue
		}
		return w.refuseRestore(ctx, pod, refusal.incompatible)
	}

	var unavailable *snapshotstore.UnavailableError
	if errors.As(cause, &unavailable) {
		message := unavailable.Message
		// This restore has started: its store lookup passed then, so the
		// failure is likely temporary. The restore is not failed at once,
		// because it can be complete with only the post-restore action left.
		// It is retried for restoreStoreWaitTimeout.
		if restoreInProgress(pod) {
			since, reported := w.restoreWithoutStore(pod, message)
			if w.nowFn().Sub(since) < restoreStoreWaitTimeout {
				if !reported {
					w.log.Info("Restore remains in progress while its store cannot be used", "pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "message", message)
					w.events.emit(ctx, w.log, pod, corev1.EventTypeWarning, snapshotstore.ReasonStoreUnavailable, message)
				}
				return true
			}
			message = fmt.Sprintf("%s for %s while the restore was in progress", message, restoreStoreWaitTimeout)
		}
		w.log.Error(cause, "Restore request failed", "pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name))
		err := w.finishRestore(ctx, pod, nil, corev1.ConditionFalse, snapshotstore.ReasonStoreUnavailable, message)
		if err == nil {
			w.restoresWithoutStore.Delete(string(pod.UID))
		}
		return err != nil
	}

	var pending *restorePendingError
	if !errors.As(cause, &pending) {
		return w.failRestorePod(ctx, pod, cause)
	}
	if pending.reason == artifactPendingReason {
		// The store lookup passed before the artifact was missing, so the wait for the store ends here
		// and a later outage starts a new one.
		w.restoresWithoutStore.Delete(string(pod.UID))
	}
	if pending.waitingForSnapshot {
		if requeue, handled := w.checkSnapshotWaitTimeout(ctx, pod, pending); handled {
			return requeue
		}
	}

	podKey := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	if restoreInProgress(pod) {
		w.log.V(1).Info("Restore remains in progress while a dependency is pending", "pod", podKey, "reason", pending.reason, "message", pending.message)
		w.events.emit(ctx, w.log, pod, corev1.EventTypeNormal, pending.reason, pending.message)
		return true
	}
	// Report a pending transition only when the observed condition changes.
	if condition := findRestoredCondition(pod); condition != nil &&
		condition.Status == corev1.ConditionFalse && condition.Reason == pending.reason && condition.Message == pending.message {
		return true
	}
	_, err := w.applyFencedRestoredCondition(ctx, pod, corev1.ConditionFalse, pending.reason, pending.message)
	switch {
	case apierrors.IsNotFound(err):
		return false
	case isLostRestoreFence(err):
		return true
	case err != nil:
		w.log.Error(err, "Failed to apply pending restore condition", "pod", podKey)
		w.events.emit(ctx, w.log, pod, corev1.EventTypeWarning, restoreStatusUpdateFailedReason, fmt.Sprintf("Failed to record pending restore status: %v", err))
		return true
	}
	w.log.V(1).Info("Restore preflight is pending", "pod", podKey, "reason", pending.reason, "message", pending.message)
	w.events.emit(ctx, w.log, pod, corev1.EventTypeNormal, pending.reason, pending.message)
	return true
}

func (w *NodeController) contentEventHandler() cache.ResourceEventHandlerFuncs {
	return cache.ResourceEventHandlerFuncs{
		AddFunc:    w.enqueueContent,
		UpdateFunc: w.enqueueContentUpdate,
		DeleteFunc: w.forgetContent,
	}
}

func (w *NodeController) enqueueContent(obj interface{}) {
	// PodSnapshotContent is cluster-scoped, so the informer key is its name.
	if key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj); err == nil {
		w.captureQueue.Add(key)
	}
}

// enqueueContentUpdate also wakes successors when a work order loses
// eligibility or releases its durable source protection.
func (w *NodeController) enqueueContentUpdate(oldObj, newObj any) {
	w.enqueueContent(newObj)
	old, oldOK := contentFromInformerObj(oldObj)
	current, currentOK := contentFromInformerObj(newObj)
	if oldOK && currentOK && old.UID == current.UID {
		stoppedOwning := captureEligibleContent(old) && !captureEligibleContent(current)
		settled := sourceCleanupRequired(old) && !sourceCleanupRequired(current)
		if (stoppedOwning || settled) && hasCaptureSource(current) {
			w.enqueueCaptureForPod(current.Spec.PodSnapshotRef.Namespace, current.Spec.Source.PodRef.Name)
		}
	}
}

// forgetContent releases an unstarted member's source and discards its
// retained result. Cleanup uses the membership carried by the content.
func (w *NodeController) forgetContent(obj any) {
	if content, ok := contentFromInformerObj(obj); ok && content.Spec.PodGroup != nil && hasCaptureSource(content) {
		w.checkpointGates.Delete(content.Name)
		w.memberCapture.enqueueDeleted(content)
		// Deletion may be the only event that wakes the next capture.
		w.enqueueCaptureForPod(content.Spec.PodSnapshotRef.Namespace, content.Spec.Source.PodRef.Name)
		return
	}
	w.enqueueContent(obj)
}

// enqueueCaptureForSourcePod maps a source-pod event back to every work order naming that pod.
// The index can hold several — contents are named after their PodSnapshot's UID, so each snapshot
// of a pod adds one. Which may dump is decided during reconcile.
func (w *NodeController) enqueueCaptureForSourcePod(obj interface{}) {
	pod, ok := podFromInformerObj(obj)
	if !ok {
		return
	}
	w.enqueueCaptureForPod(pod.Namespace, pod.Name)
}

func (w *NodeController) enqueueCaptureForPod(namespace, name string) {
	key := namespace + "/" + name
	objs, err := w.contentIndexer.ByIndex(podRefIndex, key)
	if err != nil {
		w.log.Error(err, "Failed to look up PodSnapshotContent by source pod", "pod", key)
		return
	}
	for _, obj := range objs {
		if content, ok := contentFromInformerObj(obj); ok {
			w.captureQueue.Add(content.Name)
		}
	}
}

// runCaptureQueue gives each work order its own goroutine, for the same reasons as the restore
// queue. Per-key exclusion still comes from the queue itself.
func (w *NodeController) runCaptureQueue(ctx context.Context) {
	for {
		name, shutdown := w.captureQueue.Get()
		if shutdown {
			return
		}
		go w.processCaptureQueueItem(ctx, name)
	}
}

// processCaptureQueueItem holds the key for the whole reconcile, dump included; Adds arriving
// meanwhile collapse into one redelivery after Done.
func (w *NodeController) processCaptureQueueItem(ctx context.Context, name string) {
	defer w.captureQueue.Done(name)
	// A panic here would otherwise kill every other capture and restore on
	// this node.
	defer recoverPanic(w.log, "capture work order", func(err error) {
		w.failCaptureAfterPanic(ctx, name, err)
	}, "content", name)

	if err := w.reconcileCapture(ctx, name); err != nil {
		w.log.Error(err, "Failed to reconcile capture work order", "content", name)
		if ctx.Err() == nil {
			content, _ := w.cachedContent(name)
			if w.memberCapture.hasWork(name, content) {
				w.captureQueue.AddAfter(name, min(w.captureLimiter.When(name), 5*time.Second))
			} else {
				w.captureQueue.AddRateLimited(name)
			}
		}
		return
	}
	w.captureQueue.Forget(name)
}

// podRefIndex is the PodSnapshotContent informer index keyed by source pod ("<namespace>/<name>").
const podRefIndex = "byPodRef"

// podRefIndexFunc indexes a PodSnapshotContent by its source pod ("<snapshotRef.namespace>/<source.podRef.name>").
// It runs against the dynamic informer's *unstructured.Unstructured objects; an unexpected type or a
// missing field yields no index entry (nil) rather than an error, so it never poisons the index.
func podRefIndexFunc(obj interface{}) ([]string, error) {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil, nil
	}
	ns, _, _ := unstructured.NestedString(u.Object, "spec", "snapshotRef", "namespace")
	name, _, _ := unstructured.NestedString(u.Object, "spec", "source", "podRef", "name")
	if ns == "" || name == "" {
		return nil, nil
	}
	return []string{ns + "/" + name}, nil
}

// contentFromInformerObj converts a dynamic informer object (or its DeletedFinalStateUnknown
// tombstone) to a typed PodSnapshotContent. It returns false on an unexpected type.
func contentFromInformerObj(obj interface{}) (*snapshotv1alpha1.PodSnapshotContent, bool) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil, false
	}
	content := &snapshotv1alpha1.PodSnapshotContent{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, content); err != nil {
		return nil, false
	}
	return content, true
}

func captureEligibleContent(content *snapshotv1alpha1.PodSnapshotContent) bool {
	return content.DeletionTimestamp.IsZero() && !isContentTerminal(content)
}

// chooseActiveContent returns the name of the oldest non-terminal PodSnapshotContent among the indexed
// objects (oldest first by CreationTimestamp, ties broken by Name), or "" when none are active.
// Driving the oldest until it finishes gives deterministic, stable selection across pod events.
func chooseActiveContent(objs []interface{}) string {
	var chosen *snapshotv1alpha1.PodSnapshotContent
	for _, obj := range objs {
		content, ok := contentFromInformerObj(obj)
		if !ok || !captureEligibleContent(content) {
			continue
		}
		if chosen == nil ||
			content.CreationTimestamp.Before(&chosen.CreationTimestamp) ||
			(content.CreationTimestamp.Equal(&chosen.CreationTimestamp) && content.Name < chosen.Name) {
			chosen = content
		}
	}
	if chosen == nil {
		return ""
	}
	return chosen.Name
}

// restoreContainerIDFromStatus is the fast path when kubelet has already
// published the target container ID. The restore controller polls the node
// runtime when status publication lags container creation.
func restoreContainerIDFromStatus(pod *corev1.Pod, containerName string) string {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == containerName && status.ContainerID != "" && status.State.Running != nil {
			return snapshotruntime.StripCRIScheme(status.ContainerID)
		}
	}
	return ""
}

func restoreContainerResolveAttemptContext(ctx context.Context, deadlineAt time.Time) (context.Context, context.CancelFunc) {
	attemptDeadline := time.Now().Add(containerResolveAttemptTimeout)
	if deadlineAt.Before(attemptDeadline) {
		attemptDeadline = deadlineAt
	}
	return context.WithDeadline(ctx, attemptDeadline)
}

func findRestoredCondition(pod *corev1.Pod) *corev1.PodCondition {
	for i := range pod.Status.Conditions {
		condition := &pod.Status.Conditions[i]
		if condition.Type == corev1.PodConditionType(podcontract.RestoredCondition) {
			return condition
		}
	}
	return nil
}

// restoreStoreWait is since when a restore has been without its store, and
// the message of the last event about it.
type restoreStoreWait struct {
	since   time.Time
	message string
}

func restoreInProgress(pod *corev1.Pod) bool {
	condition := findRestoredCondition(pod)
	return condition != nil && condition.Status == corev1.ConditionFalse && condition.Reason == podcontract.RestoreReasonInProgress
}

func isRestoreSucceeded(pod *corev1.Pod) bool {
	return podcontract.ClassifyRestoreOutcome(pod.Status.Conditions) == podcontract.RestoreOutcomeSucceeded
}

// isRestorePartiallySucceeded reports the terminal mixed worker outcome.
func isRestorePartiallySucceeded(pod *corev1.Pod) bool {
	return podcontract.ClassifyRestoreOutcome(pod.Status.Conditions) == podcontract.RestoreOutcomePartiallySucceeded
}

func isRestoreTerminal(pod *corev1.Pod) bool {
	return podcontract.ClassifyRestoreOutcome(pod.Status.Conditions).Terminal()
}

func isRestorePodActive(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodPending || pod.Status.Phase == corev1.PodRunning
}

func hasFinalizer(pod *corev1.Pod, finalizer string) bool {
	for _, item := range pod.Finalizers {
		if item == finalizer {
			return true
		}
	}
	return false
}

// artifactPendingReason is the reason of a restore that waits for its artifact. The store lookup
// comes first, so a restore that reaches it has found its store.
const artifactPendingReason = "ArtifactPending"

func newRestorePendingError(reason, message string) error {
	return &restorePendingError{reason: reason, message: message}
}

func newSnapshotWaitPendingError(reason, message string) error {
	return &restorePendingError{reason: reason, message: message, waitingForSnapshot: true}
}
