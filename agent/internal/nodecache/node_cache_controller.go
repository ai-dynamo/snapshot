// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"maps"
	"slices"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// cacheHeartbeat bounds silence during a fill, recovery or retry delay.
	cacheHeartbeat = time.Minute
	// cacheContactWindow is how long a fill continues without a read of the node cache object.
	cacheContactWindow = 5 * time.Minute
	// cacheReadTimeout bounds one API read or status write.
	cacheReadTimeout = 5 * time.Second
	// cacheBrokerCallTimeout bounds a PageBroker call other than a fill.
	cacheBrokerCallTimeout = 5 * time.Second
	// cacheShutdownTimeout is how long Run waits for running operations to stop.
	cacheShutdownTimeout = 5 * time.Second
	// cacheRetryInterval is the delay after a failed API read or status write.
	cacheRetryInterval = time.Second
	// Failed local work shares one retry time across the node.
	cacheLocalRetryInterval = time.Minute
	// cacheCleanKey names startup cleanup where the other keys are content UIDs.
	cacheCleanKey = "/clean"
)

type localFailure struct {
	purpose inspectionPurpose
	kind    opKind
}

// Run owns the state for one node. One fill can run alongside a local operation.
// Status records progress across restarts. Workers only report results.
type Controller struct {
	node           string
	maxSize        resource.Quantity
	attemptTimeout time.Duration
	clock          clock.WithTicker
	client         client.Client
	dynamic        dynamic.Interface
	events         kubernetes.Interface
	eventQueue     chan corev1.Event
	broker         Broker

	// wake reports a change of the object or a missing copy.
	wake chan struct{}
	// done carries the results of the running operations.
	done chan outcome
	// view is what restores read.
	view *restoreView

	// cacheUID is the node cache object that the fields below belong to.
	cacheUID ktypes.UID
	// lastRead is the last successful read of the object.
	lastRead time.Time
	// Cleanup must finish at startup and after an unconfirmed Abort.
	cleaned bool
	// fill and local are the running fill and the running short operation.
	fill, local *operation
	// finished holds completion actions for the next pass.
	finished []action
	// A failed Commit can still have published. Keep its cause until inspection.
	commitFailure *commitFailure
	// Local failures share a retry time.
	failures map[string]localFailure
	retryAt  time.Time
	// API reads and writes retry independently of local work.
	readError, writeError string
}

// Config holds the settings of the node cache controller.
type Config struct {
	NodeName       string
	MaxSize        resource.Quantity
	AttemptTimeout time.Duration
}

// New returns a controller that does nothing until Run.
func New(cfg Config, clk clock.WithTicker, live client.Client, dynamicClient dynamic.Interface, eventClient kubernetes.Interface, broker Broker) *Controller {
	c := &Controller{
		node:           cfg.NodeName,
		maxSize:        cfg.MaxSize.DeepCopy(),
		attemptTimeout: cfg.AttemptTimeout,
		clock:          clk,
		client:         live,
		dynamic:        dynamicClient,
		events:         eventClient,
		broker:         broker,
		wake:           make(chan struct{}, 1),
		done:           make(chan outcome, 2),
		failures:       make(map[string]localFailure),
	}
	c.view = &restoreView{notify: c.wakeController}
	return c
}

// One wake covers all changes before the next read.
func (c *Controller) wakeController() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *Controller) onNodeCacheChange(obj any) {
	key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	if err == nil && key == c.node {
		c.wakeController()
	}
}

// Run watches this node's cache. Several changes can share one wake.
// Each reconciliation reads the latest object to decide what to do.
func (c *Controller) Run(ctx context.Context) error {
	stopWatch, err := c.startWatch(ctx)
	if err != nil {
		return err
	}
	defer stopWatch()
	if c.events != nil {
		c.eventQueue = make(chan corev1.Event, snapshotv1alpha1.NodeCacheMaxSnapshots)
		go c.sendEvents(ctx)
	}
	for {
		wait := c.reconcile(ctx)
		var timer clock.Timer
		var deadline <-chan time.Time
		if wait > 0 {
			timer = c.clock.NewTimer(wait)
			deadline = timer.C()
		}
		select {
		case <-ctx.Done(): // Stop after releasing the timer.
		case <-c.wake: // The node cache changed.
		case result := <-c.done: // A worker finished.
			c.onOperationCompleted(ctx, result)
		case <-deadline: // A retry or heartbeat is due.
		}
		if timer != nil {
			timer.Stop()
		}
		if ctx.Err() != nil {
			c.stop()
			return nil
		}
	}
}

func (c *Controller) startWatch(ctx context.Context) (func(), error) {
	factory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(c.dynamic, 0, metav1.NamespaceAll, func(opts *metav1.ListOptions) {
		opts.FieldSelector = fields.OneTermEqualSelector("metadata.name", c.node).String()
	})
	informer := factory.ForResource(snapshotv1alpha1.GroupVersion.WithResource("snapshotnodecaches")).Informer()
	_, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.onNodeCacheChange,
		UpdateFunc: func(_, obj any) { c.onNodeCacheChange(obj) },
		DeleteFunc: c.onNodeCacheChange,
	})
	if err != nil {
		return nil, err
	}
	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
		factory.Shutdown()
		return nil, ctx.Err()
	}
	return factory.Shutdown, nil
}

// stop gives the running operations a short time to end. The next start counts
// an interrupted fill once.
func (c *Controller) stop() {
	limit := time.After(cacheShutdownTimeout)
	for _, op := range []*operation{c.fill, c.local} {
		if op == nil {
			continue
		}
		op.cancel(errCacheShutdown)
		select {
		case <-c.done:
		case <-limit:
			return
		}
	}
}

// Read once per wake. Reuse each successful status response for the next pass.
func (c *Controller) reconcile(ctx context.Context) time.Duration {
	// The read below serves every wake-up that arrived before it.
	select {
	case <-c.wake:
	default:
	}
	obj, err := c.read(ctx)
	report(ctx, "read", err, &c.readError)
	if err != nil {
		return cacheRetryInterval
	}
	c.lastRead = c.clock.Now()
	if c.fill != nil {
		if c.fill.contactRemaining(c.lastRead) <= 0 {
			c.fill.cancel(errCacheWithdrawn)
		} else {
			c.fill.contact.Store(c.lastRead.UnixNano())
		}
	}
	c.updateCacheView(ctx, obj)
	for obj != nil && ctx.Err() == nil {
		now := c.clock.Now()
		next := obj.DeepCopy()
		var work plannedWork
		for _, a := range c.evaluate(obj) {
			c.handleAction(ctx, next, &work, a, now)
		}
		if obj.Status.Initialized && c.cleaned {
			c.planCopies(next, &work)
		}

		// A failed patch must not start new work.
		changed, err := c.write(ctx, obj, next, now)
		report(ctx, "write", err, &c.writeError)
		if err != nil {
			c.keepResultsForRetry(work.fill)
			return cacheRetryInterval
		}
		if c.cleaned {
			c.finished = nil
		}
		if changed {
			c.updateCacheView(ctx, next)
		}
		c.startPlannedWork(ctx, next, work.local, work.fill)
		if !changed {
			// Give untried copies a turn before repeating slow checks.
			if c.local == nil && !c.retryAt.IsZero() && !now.Before(c.retryAt) {
				c.retryAt = time.Time{}
				clear(c.failures)
				continue
			}
			return c.nextWakeDelay(obj, now, work.waitForStore)
		}
		// Reuse the accepted patch response for the next pass.
		obj = next
	}
	return 0
}

// No worker started after a failed write. If the next read shows Filling,
// apply a cancellation before planning again. A fresh grant can start immediately.
func (c *Controller) keepResultsForRetry(fill *operation) {
	c.finished = slices.DeleteFunc(c.finished, func(a action) bool {
		if a.kind != actionFillFinished || fill == nil {
			return a.kind == actionCopyChecked
		}
		// Repeated write failures need only one cancellation for this copy.
		return a.result.fill == fillCancelled && a.result.op.grantUID == fill.grantUID
	})
	if fill != nil {
		c.finished = append(c.finished, action{kind: actionFillFinished, result: &outcome{op: fill, fill: fillCancelled}})
	}
}

// Workers can start once the status confirms the plan.
func (c *Controller) startPlannedWork(ctx context.Context, next *snapshotv1alpha1.SnapshotNodeCache, local, fill *operation) {
	if local != nil && local.kind == opRemove {
		// Use the confirmed row, including the transition time assigned during the write.
		row := cacheRow(next, local.row.ContentUID)
		if row == nil || row.State != snapshotv1alpha1.NodeCacheCopyRemoving {
			local = nil
		} else {
			local.row = *row.DeepCopy()
		}
	}
	if local != nil {
		c.startOperation(ctx, local)
	}
	if fill != nil {
		c.startOperation(ctx, fill)
	}
}

// read returns nil when the node has no node cache object.
func (c *Controller) read(ctx context.Context) (*snapshotv1alpha1.SnapshotNodeCache, error) {
	readCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	obj := &snapshotv1alpha1.SnapshotNodeCache{}
	err := c.client.Get(readCtx, client.ObjectKey{Name: c.node}, obj)
	if apierrors.IsNotFound(err) || err == nil && !obj.DeletionTimestamp.IsZero() {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return obj, nil
}

// Publish the latest object to restores and discard state for copies that are gone.
func (c *Controller) updateCacheView(ctx context.Context, obj *snapshotv1alpha1.SnapshotNodeCache) {
	previous := c.view.object.Swap(obj)
	var uid ktypes.UID
	if obj != nil {
		uid = obj.UID
	}
	if failed := c.commitFailure; failed != nil && (obj == nil || fillingRow(obj, failed.contentUID, failed.artifactUID, failed.grantUID) == nil) {
		c.commitFailure = nil
	}
	if uid != c.cacheUID {
		c.onNodeCacheReplaced(uid)
	} else if previous != nil && obj != nil {
		c.emitTransitions(ctx, previous, obj)
	}
	if obj == nil {
		c.view.drainMissing()
		return
	}
	c.forgetOldChecks(previous, obj)
}

// A replacement or deletion cancels the old grant. Only cleanup for the current UID can unlock work.
func (c *Controller) onNodeCacheReplaced(uid ktypes.UID) {
	c.cleaned = false
	if c.local != nil && (c.local.kind == opInspect || c.local.kind == opClean) {
		c.local.cancel(errCacheReplaced)
	}
	if c.fill != nil {
		c.fill.cancel(errCacheWithdrawn)
	}
	c.cacheUID, c.finished, c.commitFailure = uid, nil, nil
	c.writeError = ""
	c.retryAt = time.Time{}
	clear(c.failures)
}

func (c *Controller) forgetOldChecks(previous, obj *snapshotv1alpha1.SnapshotNodeCache) {
	maps.DeleteFunc(c.failures, func(key string, _ localFailure) bool {
		if key == cacheCleanKey {
			return false
		}
		selected := cacheSelection(obj, key)
		if cacheRow(obj, key) == nil {
			return true
		}
		old := cacheSelection(previous, key)
		return old != nil && selected != nil && !sameSelection(old, selected)
	})
}

// A status change moves the heartbeat, but never postpones local retries.
func (c *Controller) nextWakeDelay(obj *snapshotv1alpha1.SnapshotNodeCache, now time.Time, waitForStore bool) time.Duration {
	var wait time.Duration
	if c.local == nil {
		if !waitForStore && len(c.failures) == 0 {
			c.retryAt = time.Time{}
		} else if waitForStore && c.retryAt.IsZero() {
			c.retryAt = now.Add(cacheLocalRetryInterval)
		}
		if !c.retryAt.IsZero() {
			wait = c.retryAt.Sub(now)
		}
	}
	if obj.Status.Initialized && heartbeatAllowed(obj) && obj.Status.UpdatedAt != nil {
		heartbeat := obj.Status.UpdatedAt.Add(cacheHeartbeat).Sub(now)
		if wait == 0 || heartbeat < wait {
			return heartbeat
		}
	}
	return wait
}
