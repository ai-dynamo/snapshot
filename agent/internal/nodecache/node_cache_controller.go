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
	// cacheHeartbeat is the longest silence of a node that holds a source.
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
	// cacheProbeRetryInterval is the delay before an inspection that got no
	// answer from the disk runs again.
	cacheProbeRetryInterval = 5 * time.Second
	// cacheCleanRetryMax caps the delay between failed startup cleanups.
	cacheCleanRetryMax = time.Minute
	// cacheRemovalRetryMaxSteps caps the delay between failed removals, in
	// steps of cacheRetryInterval.
	cacheRemovalRetryMaxSteps = 30
	// cacheFirstRetryDelay and cacheLaterRetryDelay are the waits after the
	// first and the second failed fill.
	cacheFirstRetryDelay = time.Minute
	cacheLaterRetryDelay = 5 * time.Minute
	// cacheCleanKey names startup cleanup where the other keys are content UIDs.
	cacheCleanKey = "/clean"
)

// Run owns the state for one node. One fill can run alongside a local operation.
// Status records progress across restarts. Workers only report results.
type Controller struct {
	node, basePath string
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
	// cleaned is true when PageBroker holds no fill of an earlier run.
	cleaned bool
	// fill and local are the running fill and the running short operation.
	fill, local *operation
	// finished holds the results that the status does not show yet.
	finished []outcome
	// unconfirmed is a fill whose Filling row was written without a reply.
	unconfirmed *operation
	// absent holds the selected copies that the disk does not hold, so that a
	// pass does not inspect them again. A fill always inspects its copy first.
	absent map[string]bool
	// missing holds the container that a restore did not find, by content UID.
	missing map[string]string
	// failures and notBefore delay local work on a copy after it failed.
	failures  map[string]int
	notBefore map[string]time.Time
	// lastRemoved makes removals take turns.
	lastRemoved string
	// reported holds the last logged failure of each kind of work.
	reported map[string]string
}

// Config holds the settings of the node cache controller.
type Config struct {
	NodeName, BasePath string
	MaxSize            resource.Quantity
	AttemptTimeout     time.Duration
}

// New returns a controller that does nothing until Run.
func New(cfg Config, clk clock.WithTicker, live client.Client, dynamicClient dynamic.Interface, eventClient kubernetes.Interface, broker Broker) *Controller {
	c := &Controller{
		node:           cfg.NodeName,
		basePath:       cfg.BasePath,
		maxSize:        cfg.MaxSize.DeepCopy(),
		attemptTimeout: cfg.AttemptTimeout,
		clock:          clk,
		client:         live,
		dynamic:        dynamicClient,
		events:         eventClient,
		broker:         broker,
		wake:           make(chan struct{}, 1),
		done:           make(chan outcome, 2),
		absent:         make(map[string]bool),
		missing:        make(map[string]string),
		failures:       make(map[string]int),
		notBefore:      make(map[string]time.Time),
		reported:       make(map[string]string),
	}
	c.view = &restoreView{missing: make(chan missingReport, 16), notify: c.notify}
	return c
}

func (c *Controller) notify() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *Controller) enqueue(obj any) {
	key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	if err == nil && key == c.node {
		c.notify()
	}
}

// Run watches the node cache object of this node until ctx ends.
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
		case <-ctx.Done():
		case <-c.wake:
		case result := <-c.done:
			c.receive(ctx, result)
		case <-deadline:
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
		AddFunc:    c.enqueue,
		UpdateFunc: func(_, obj any) { c.enqueue(obj) },
		DeleteFunc: c.enqueue,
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
	c.report(ctx, "read", err)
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
	c.observe(ctx, obj)
	for ctx.Err() == nil {
		// A status write returns the object that the next pass starts from.
		written, wait := c.pass(ctx, obj)
		if written == nil {
			return wait
		}
		obj = written
	}
	return 0
}

// pass runs one pass on obj. It returns the object after a status write, or
// nil and the time to the next pass.
func (c *Controller) pass(ctx context.Context, obj *snapshotv1alpha1.SnapshotNodeCache) (*snapshotv1alpha1.SnapshotNodeCache, time.Duration) {
	now := c.clock.Now()
	if obj == nil {
		return nil, 0
	}
	if c.fill != nil && !cacheGrantMatches(obj, c.fill.snapshot) {
		c.fill.cancel(errCacheWithdrawn)
	}
	c.confirmStart(ctx, obj)

	next := obj.DeepCopy()
	if c.cleaned {
		// No removal starts before the cleanup of an earlier run ends.
		c.withdraw(next)
	}
	for i := range c.finished {
		c.applyResult(next, &c.finished[i], now)
	}
	local, fill := c.planWork(next, now)
	changed, err := c.write(ctx, obj, next, now)
	c.report(ctx, "write", err)
	if err != nil {
		// Recheck the disk on retry. A lost start reply needs confirmation.
		c.finished = slices.DeleteFunc(c.finished, func(result outcome) bool { return result.op.kind == opInspect })
		c.unconfirmed = fill
		return nil, cacheRetryInterval
	}
	c.finished = nil
	if changed {
		c.observe(ctx, next)
	}
	if local != nil {
		if local.kind == opRemove {
			local.row = *cacheRow(next, local.row.ContentUID).DeepCopy()
		}
		c.start(ctx, local)
	}
	if fill != nil {
		c.start(ctx, fill)
	}
	if changed {
		return next, 0
	}
	return nil, c.nextWake(obj, now)
}

// Finish all inspections that can add bytes before calculating the fill allowance.
func (c *Controller) planWork(next *snapshotv1alpha1.SnapshotNodeCache, now time.Time) (local, fill *operation) {
	if c.local == nil {
		local = c.planLocal(next, now)
	}
	if (c.local == nil || c.local.kind == opRemove) && (local == nil || local.kind == opRemove) {
		fill = c.admitFill(next, now)
	}
	return local, fill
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

// observe shows obj to restores, reports the changes since the object that
// the controller saw last, and drops what belongs to copies that are gone.
func (c *Controller) observe(ctx context.Context, obj *snapshotv1alpha1.SnapshotNodeCache) {
	previous := c.view.object.Load()
	c.view.publish(obj)
	var uid ktypes.UID
	if obj != nil {
		uid = obj.UID
	}
	if uid != c.cacheUID {
		// Another node cache object, or none. Its fill is no longer authorized.
		if c.fill != nil {
			c.fill.cancel(errCacheWithdrawn)
		}
		c.cacheUID, c.finished, c.unconfirmed = uid, nil, nil
		clear(c.reported)
		clear(c.absent)
		clear(c.missing)
		for key := range c.notBefore {
			if key != cacheCleanKey {
				delete(c.notBefore, key)
				delete(c.failures, key)
			}
		}
	} else if previous != nil && obj != nil {
		c.emitTransitions(ctx, previous, obj)
	}
	if obj == nil {
		return
	}
	c.collectMisses(obj)
	c.forgetOldChecks(previous, obj)
}

func (c *Controller) forgetOldChecks(previous, obj *snapshotv1alpha1.SnapshotNodeCache) {
	maps.DeleteFunc(c.absent, func(uid string, _ bool) bool {
		return cacheSelection(obj, uid) == nil || selectionChanged(previous, obj, uid)
	})
	maps.DeleteFunc(c.notBefore, func(key string, _ time.Time) bool {
		gone := key != cacheCleanKey && cacheRow(obj, key) == nil && (cacheSelection(obj, key) == nil || selectionChanged(previous, obj, key))
		if gone {
			delete(c.failures, key)
			delete(c.reported, "delete/"+key)
			delete(c.reported, "probe/"+key)
		}
		return gone
	})
}

func selectionChanged(previous, current *snapshotv1alpha1.SnapshotNodeCache, uid string) bool {
	if previous == nil {
		return false
	}
	a, b := cacheSelection(previous, uid), cacheSelection(current, uid)
	return a != nil && b != nil && (a.ArtifactUID != b.ArtifactUID || a.ContentName != b.ContentName)
}

// planLocal chooses the next short operation. Nothing else starts before the
// cleanup of an earlier run ends.
func (c *Controller) planLocal(next *snapshotv1alpha1.SnapshotNodeCache, now time.Time) *operation {
	if !c.cleaned {
		if c.fill != nil || !c.due(cacheCleanKey, now) {
			return nil
		}
		return &operation{kind: opClean}
	}
	if targets := c.inspections(next, now); len(targets) > 0 {
		return &operation{kind: opInspect, targets: targets}
	}
	if row := c.nextRemoval(next, now); row != nil {
		c.lastRemoved = row.ContentUID
		return &operation{kind: opRemove, row: *row.DeepCopy()}
	}
	return nil
}

// nextWake returns the time to the earliest deadline, or zero.
func (c *Controller) nextWake(obj *snapshotv1alpha1.SnapshotNodeCache, now time.Time) time.Duration {
	var next time.Time
	by := func(at time.Time) {
		if at.After(now) && (next.IsZero() || at.Before(next)) {
			next = at
		}
	}
	for uid, at := range c.notBefore {
		if uid != cacheCleanKey && len(obj.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots && cacheRow(obj, uid) == nil {
			continue
		}
		by(at)
	}
	if grant := cacheGrant(obj); grant != nil {
		row := cacheRow(obj, grant.ContentUID)
		if !c.broker.StoreReady() {
			by(now.Add(cacheProbeRetryInterval))
		} else if row != nil && row.State == snapshotv1alpha1.NodeCacheCopyPending {
			by(cacheRetryAt(row))
		}
		if c.heartbeatAllowed(obj) {
			last := now
			if obj.Status.UpdatedAt != nil {
				last = obj.Status.UpdatedAt.Time
			}
			by(last.Add(cacheHeartbeat))
		}
	}
	if next.IsZero() {
		return 0
	}
	return next.Sub(now)
}
