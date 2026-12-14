// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package maintenance

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/ai-dynamo/snapshot/api/storage/coordination"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/maintenance/backends"
	operatortypes "github.com/ai-dynamo/snapshot/operator/internal/types"
	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// maxKeyRetries bounds retries before a failing work item is dropped; the
// next sweep or reconcile picks it back up rather than retrying forever.
const maxKeyRetries = 15

// Queue runs PodSnapshotContent artifact cleanup as a bounded pool of
// worker goroutines draining a rate-limiting workqueue. It implements
// manager.Runnable and defaults to leader-elected.
type Queue struct {
	client    client.Client
	apiReader client.Reader
	recorder  record.EventRecorder
	config    operatortypes.ArtifactCleanupConfig

	registry          BackendRegistry
	configuredBackend string

	locker *coordination.Locker

	// stores resolves the SnapshotStore of a content. It is nil until UseStores
	// is called; maintenance then serves only the configured store.
	stores *storeBackends
	// originEnsured holds the UIDs of the contents whose `.origin` is known to
	// exist, so a content that reconciles often costs one read.
	originEnsured sync.Map

	queue workqueue.TypedRateLimitingInterface[WorkItemKey]
	// Sweeps use one coalesced work-queue key, so this cursor is advanced by
	// only one worker at a time. It lets a bounded scan reach blocked attempts.
	nonTargetCursor types.UID
	// A metadata scan may span work items; keep its consistent-list continuation
	// until all pages have been read before considering any deletion.
	nonTargetScan *nonTargetJobScan
	// A sweep key is processed by one worker at a time. Avoid repeating the
	// same permanent-retention warning on every scan.
	nonTargetRetentionWarned map[types.UID]struct{}
}

// NewQueue constructs a Queue; register it with the manager (mgr.Add) to run
// it. It fails if the configured backend has no registered implementation,
// so an unsupported --artifact-cleanup-backend-type cannot reach readiness.
func NewQueue(ctx context.Context, kubeClient client.Client, apiReader client.Reader, recorder record.EventRecorder, cfg operatortypes.ArtifactCleanupConfig) (*Queue, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	configuredBackend := cfg.BackendType
	if configuredBackend == "" {
		configuredBackend = backends.NamePVC
	}
	q := &Queue{
		client:            kubeClient,
		apiReader:         apiReader,
		recorder:          recorder,
		config:            cfg,
		configuredBackend: configuredBackend,
		locker:            coordination.NewLocker(),
		queue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[WorkItemKey](),
			workqueue.TypedRateLimitingQueueConfig[WorkItemKey]{Name: "podsnapshotcontent-maintenance"},
		),
	}
	if err := q.registry.Init(ctx, cfg); err != nil {
		return nil, err
	}
	if !strings.EqualFold(configuredBackend, backends.NameS3) {
		if _, err := q.backend(); err != nil {
			return nil, err
		}
	}
	return q, nil
}

// UseStores makes maintenance serve every SnapshotStore, not only the
// configured one. Call it before the queue starts.
func (q *Queue) UseStores(factory StoreBackendFactory) {
	q.stores = newStoreBackends(q.apiReader, factory)
}

// PublicationExists reports whether the store holds a complete publication at
// the artifact handle. It reaches the store as cleanup does, with the Backend
// of that store. The caller decides whether the store can be used; this
// method only reads its location. Pass the store as it was just read: an old
// copy builds the Backend again, from the location in that copy. It fails
// when the operator does not serve SnapshotStores.
func (q *Queue) PublicationExists(ctx context.Context, store *snapshotv1alpha1.SnapshotStore, handle string) (bool, error) {
	if q.stores == nil {
		return false, errors.New("the operator does not serve SnapshotStores")
	}
	backend, err := q.stores.backend(ctx, store)
	if err != nil {
		return false, err
	}
	return backend.PublicationExists(ctx, handle)
}

// backend returns the installation's one configured Backend.
func (q *Queue) backend() (Backend, error) {
	backend, ok := q.registry.Get(q.configuredBackend)
	if !ok {
		return nil, fmt.Errorf("no maintenance backend implementation registered for configured store %q", q.configuredBackend)
	}
	return backend, nil
}

// backendForContent prevents a missing artifact on another PVC from counting as completed cleanup.
// Content bound to a SnapshotStore resolves to that store; other content
// resolves to the configured store.
func (q *Queue) backendForContent(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) (Backend, error) {
	if q.stores != nil {
		backend, _, err := q.stores.forContent(ctx, content)
		if err != nil || backend != nil {
			return backend, err
		}
		if content.Spec.Storage != nil {
			return nil, fmt.Errorf("%w: no store has the store ID of content %s", errStoreInactive, content.Name)
		}
	}
	if content.Spec.Storage != nil {
		if err := coordination.RequireStoreMatch(content.Spec.Storage.StoreID, q.config.StoreID); err != nil {
			return nil, fmt.Errorf("maintenance for content %s: %w", content.Name, err)
		}
	}
	return q.backend()
}

// EnqueueDeleteContent schedules cleanup for one content. Repeated calls for
// the same key coalesce while it is queued or being processed.
func (q *Queue) EnqueueDeleteContent(name string, uid types.UID) {
	q.queue.Add(newDeleteContentKey(name, uid))
}

// EnqueueEnsureOrigin schedules the `.origin` record of one content. A content
// whose record was confirmed is not scheduled again.
func (q *Queue) EnqueueEnsureOrigin(name string, uid types.UID) {
	if q.config.ClusterID == "" {
		return
	}
	if _, done := q.originEnsured.Load(uid); done {
		return
	}
	q.queue.Add(newEnsureOriginKey(name, uid))
}

// EnqueueSweep schedules the independent content and failed-attempt sweeps.
// Each gets its own work-item deadline, and repeated calls coalesce.
func (q *Queue) EnqueueSweep() {
	q.queue.Add(newSweepKey())
	q.queue.Add(newNonTargetSweepKey())
}

// Start implements manager.Runnable: an immediate sweep, then one per
// config.ScanInterval tick, and a drain on shutdown before returning.
func (q *Queue) Start(ctx context.Context) error {
	logger := log.FromContext(ctx).WithName("podsnapshotcontent-maintenance")

	var wg sync.WaitGroup
	for i := 0; i < q.config.Workers; i++ {
		wg.Go(func() {
			q.runWorker(ctx, logger)
		})
	}

	q.EnqueueSweep()
	ticker := time.NewTicker(q.config.ScanInterval)
	defer ticker.Stop()
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-ticker.C:
			q.EnqueueSweep()
		}
	}

	q.queue.ShutDownWithDrain()
	wg.Wait()
	return nil
}

func (q *Queue) runWorker(ctx context.Context, logger logr.Logger) {
	for q.processNextItem(ctx, logger) {
	}
}

// processNextItem reports whether the worker should keep calling it (false
// once the queue is shut down and drained).
func (q *Queue) processNextItem(ctx context.Context, logger logr.Logger) bool {
	key, shutdown := q.queue.Get()
	if shutdown {
		return false
	}
	defer q.queue.Done(key)

	if ctx.Err() != nil {
		q.queue.Forget(key)
		return true
	}

	if err := q.processWithDeadline(ctx, key, logger); err != nil {
		switch {
		case ctx.Err() != nil:
		case key.Mode == ModeSweep || key.Mode == ModeNonTargetSweep:
			logger.Error(err, "Maintenance sweep failed; retrying at the next scan interval")
		case q.queue.NumRequeues(key) < maxKeyRetries:
			logger.Error(err, "Maintenance work item failed; requeuing with backoff",
				"mode", key.Mode, "name", key.Name, "attempt", q.queue.NumRequeues(key)+1)
			q.queue.AddRateLimited(key)
			return true
		default:
			logger.Error(err, "Maintenance work item exhausted retries; dropping",
				"mode", key.Mode, "name", key.Name)
			return true
		}
	}
	q.queue.Forget(key)
	return true
}

// processWithDeadline turns a panic or an overrun into an ordinary failure of
// this one work item, so it is retried instead of stopping the operator or
// holding a worker indefinitely.
func (q *Queue) processWithDeadline(ctx context.Context, key WorkItemKey, logger logr.Logger) (err error) {
	taskCtx, cancel := context.WithTimeout(ctx, q.config.TaskTimeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("maintenance work item panicked: %v", r)
			logger.Error(err, "Recovered from a panic in a maintenance work item",
				"mode", key.Mode, "name", key.Name, "stack", string(debug.Stack()))
		}
	}()
	return q.process(taskCtx, key, logger)
}

func (q *Queue) process(ctx context.Context, key WorkItemKey, logger logr.Logger) error {
	switch key.Mode {
	case ModeDeleteContent:
		return q.processDeleteContent(ctx, key)
	case ModeEnsureOrigin:
		return q.processEnsureOrigin(ctx, key)
	case ModeSweep:
		return q.processSweep(ctx, logger)
	case ModeNonTargetSweep:
		// An S3 store has no base path, so there is no backend and nothing to sweep.
		backend, registered := q.registry.Get(q.configuredBackend)
		if !registered {
			return nil
		}
		return q.processNonTargetArtifactSweep(ctx, backend, logger)
	default:
		return fmt.Errorf("unknown maintenance mode %q", key.Mode)
	}
}
