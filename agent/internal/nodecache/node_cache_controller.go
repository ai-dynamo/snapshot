// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/google/uuid"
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
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	// cacheHeartbeat sets the interval for grant heartbeats and API reads during a fill.
	cacheHeartbeat = time.Minute
	// cacheContactWindow bounds a fill's time without API contact.
	cacheContactWindow = 5 * time.Minute
	// cacheReadTimeout bounds API reads and status writes.
	cacheReadTimeout = 5 * time.Second
	// cacheBrokerCallTimeout bounds broker cleanup calls.
	cacheBrokerCallTimeout = 5 * time.Second
	// cacheShutdownTimeout bounds shutdown draining and status settlement.
	cacheShutdownTimeout = 5 * time.Second
	// cacheRetryInterval bounds the delay between active work retries.
	cacheRetryInterval = time.Second
	// cacheProbeRetryInterval bounds the delay before inconclusive inspections retry.
	cacheProbeRetryInterval = 5 * time.Second
	// cacheCleanRetryMax caps the delay between failed startup cleanup attempts.
	cacheCleanRetryMax = time.Minute
	// cacheFirstRetryDelay delays the retry after the first failed fill.
	cacheFirstRetryDelay = time.Minute
	// cacheLaterRetryDelay delays retries after later failed fills.
	cacheLaterRetryDelay = 5 * time.Minute
)

// Controller manages one node's cache. Run owns scheduling and accepted
// status. Workers report results to the loop.
type Controller struct {
	node, basePath string
	maxSize        resource.Quantity
	attemptTimeout time.Duration
	clock          clock.WithTicker
	client         client.Client
	dynamic        dynamic.Interface
	events         kubernetes.Interface
	broker         Broker

	wake             chan struct{}
	reads            chan cacheReadResult
	results          chan cacheWorkResult
	capacityRequests chan chan cacheCapacity
	statusSlot       chan struct{}

	// Only accepted API state can authorize work.
	object        *snapshotv1alpha1.SnapshotNodeCache
	identity      ktypes.UID
	changes       map[string]*cacheStatusChange
	statusPatched bool
	lastLogged    map[string]string

	reading bool
	// An event arrived while the current GET was in flight.
	readAgain          bool
	lastRead, nextRead time.Time

	cleaned    bool
	cleaning   bool
	cleanRetry time.Time
	cleanDelay time.Duration

	probe  *cacheProbe
	probes map[string]cacheProbeResult
	fill   *cacheFill
	// Hold the fill slot until inspection settles an uncertain outcome.
	unresolved *cacheWorkResult

	removals      map[string]*cacheRemoval
	activeRemoval *cacheRemoval
	// Restore callers share this view under its own lock.
	restore *cacheRestoreState
}

type Config struct {
	NodeName, BasePath string
	MaxSize            resource.Quantity
	AttemptTimeout     time.Duration
}

// New constructs an idle controller. Run owns its workers and shutdown.
func New(cfg Config, clk clock.WithTicker, live client.Client, dynamicClient dynamic.Interface, eventClient kubernetes.Interface, broker Broker) *Controller {
	// Four slots cover the bounded fill, probe, clean and downstream removal
	// workers, so completed workers can report while the owner drains shutdown.
	agent := &Controller{
		node:             cfg.NodeName,
		basePath:         cfg.BasePath,
		maxSize:          cfg.MaxSize.DeepCopy(),
		attemptTimeout:   cfg.AttemptTimeout,
		clock:            clk,
		client:           live,
		dynamic:          dynamicClient,
		events:           eventClient,
		broker:           broker,
		capacityRequests: make(chan chan cacheCapacity),
		statusSlot:       make(chan struct{}, 1),
		wake:             make(chan struct{}, 1),
		results:          make(chan cacheWorkResult, 4),
		reads:            make(chan cacheReadResult, 1),
		probes:           make(map[string]cacheProbeResult),
		changes:          make(map[string]*cacheStatusChange),
		removals:         make(map[string]*cacheRemoval),
	}
	agent.restore = &cacheRestoreState{entries: make(map[string]localcopy.Decision), misses: make(map[string]cacheMiss), notify: agent.notify}
	return agent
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

// Run watches this node and starts work after reading its current assignment.
func (c *Controller) Run(ctx context.Context) error {
	workerCtx, cancel := context.WithCancel(ctx)
	stopWatch, err := c.startWatch(workerCtx)
	if err != nil {
		cancel()
		return err
	}
	defer func() {
		cancel()
		stopWatch()
	}()
	timer := c.clock.NewTicker(cacheRetryInterval)
	defer timer.Stop()
	// The initial GET covers notifications delivered before cache synchronization.
	select {
	case <-c.wake:
	default:
	}
	c.nextRead = c.clock.Now()
	c.startRead(workerCtx)
	for {
		var deadline <-chan time.Time
		var readTimer clock.Timer
		if !c.reading && !c.nextRead.IsZero() {
			readTimer = c.clock.NewTimer(max(0, c.nextRead.Sub(c.clock.Now())))
			deadline = readTimer.C()
		}
		select {
		case <-ctx.Done():
			if readTimer != nil {
				readTimer.Stop()
			}
			c.shutdown(ctx)
			return nil
		case <-c.wake:
			c.readNow()
		case result := <-c.reads:
			c.reading = false
			c.acceptRead(workerCtx, result)
			// A watch received during this GET still needs a fresh read.
			if c.readAgain {
				c.readAgain = false
				c.nextRead = c.clock.Now()
			}
		case reply := <-c.capacityRequests:
			c.replyCapacity(reply)
		case result := <-c.results:
			c.acceptWork(workerCtx, result)
			c.readNow()
		case <-deadline:
		case <-timer.C():
		}
		if readTimer != nil {
			readTimer.Stop()
		}
		now := c.clock.Now()
		c.cancelFillWithoutContact(now)
		if !c.reading && !c.nextRead.IsZero() && !now.Before(c.nextRead) {
			c.startRead(workerCtx)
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

func (c *Controller) shutdown(ctx context.Context) {
	if c.fill != nil {
		c.fill.cancel(errCacheShutdown)
	}
	if c.probe != nil {
		c.probe.cancel()
	}
	c.drainShutdown(ctx)
}

func (c *Controller) replyCapacity(reply chan cacheCapacity) {
	if c.object == nil {
		reply <- cacheCapacity{err: errCacheWithdrawn}
		return
	}
	free, err := cacheFreeBytes(c.object, c.maxSize)
	reply <- cacheCapacity{free: free, err: err}
}

// A stuck GET must not extend a fill beyond the contact window.
func (c *Controller) cancelFillWithoutContact(now time.Time) {
	if c.fill != nil && now.Sub(c.lastRead) >= cacheContactWindow {
		c.fill.cancel(errCacheWithdrawn)
	}
}

type cacheReadResult struct {
	object *snapshotv1alpha1.SnapshotNodeCache
	err    error
	at     time.Time
}

func (c *Controller) startRead(ctx context.Context) {
	c.reading = true
	timeout := cacheReadTimeout
	if c.fill != nil {
		timeout = min(timeout, max(time.Nanosecond, cacheContactWindow-c.clock.Now().Sub(c.lastRead)))
	}
	readCtx, cancel := context.WithTimeout(ctx, timeout)
	go func() {
		defer cancel()
		obj := &snapshotv1alpha1.SnapshotNodeCache{}
		err := c.client.Get(readCtx, client.ObjectKey{Name: c.node}, obj)
		select {
		case c.reads <- cacheReadResult{object: obj, err: err, at: c.clock.Now()}:
		case <-ctx.Done():
		}
	}()
}

func (c *Controller) acceptRead(ctx context.Context, r cacheReadResult) {
	now := c.clock.Now()
	c.nextRead = now.Add(cacheRetryInterval)
	if !apierrors.IsNotFound(r.err) {
		c.logFailure(ctx, "read", r.err, "node", c.node)
	} else {
		c.logFailure(ctx, "read", nil, "node", c.node)
	}
	if r.err != nil {
		if apierrors.IsNotFound(r.err) {
			c.lastRead = r.at
			c.installObject(nil)
			c.nextRead = c.nextReadTime(now)
		}
		return
	}
	c.lastRead = r.at
	if !r.object.DeletionTimestamp.IsZero() {
		c.installObject(nil)
		c.nextRead = c.nextReadTime(now)
		return
	}
	c.installObject(r.object)
	c.reconcile(ctx)
}

// installObject publishes accepted API state before status or broker I/O.
// Patch candidates remain private until the write is confirmed.
func (c *Controller) installObject(obj *snapshotv1alpha1.SnapshotNodeCache) {
	if obj != nil && !obj.DeletionTimestamp.IsZero() {
		obj = nil
	}
	if obj == nil || c.identity != obj.UID {
		c.resetObject(obj)
	}
	c.object = obj
	if obj != nil {
		if c.fill != nil && !cacheGrantMatches(obj, c.fill.snapshot) {
			c.fill.cancel(errCacheWithdrawn)
		}
		for uid, probe := range c.probes {
			selected := cacheSelection(obj, uid)
			row := cacheRow(obj, uid)
			if selected == nil || selected.ContentName != probe.contentName || row != nil && row.State != snapshotv1alpha1.NodeCacheCopyPending {
				delete(c.probes, uid)
			}
		}
	}
	if obj != nil {
		for uid, removal := range c.removals {
			if !cacheRowsEqual(cacheRow(obj, uid), removal.before) {
				delete(c.removals, uid)
			}
		}
	}
	c.publishRestoreView()
}

func (c *Controller) resetObject(obj *snapshotv1alpha1.SnapshotNodeCache) {
	c.retireFailures(true)
	if c.fill != nil {
		c.fill.cancel(errCacheWithdrawn)
	}
	if c.probe != nil {
		c.probe.cancel()
	}
	c.object = obj
	c.identity = ""
	if obj != nil {
		c.identity = obj.UID
	}
	c.probes = make(map[string]cacheProbeResult)
	c.changes = make(map[string]*cacheStatusChange)

	c.removals = make(map[string]*cacheRemoval)
}

type passResult uint8

const (
	passContinue passResult = iota
	passReadNow
	passRetryStatus
)

// Repeat an in-flight read because it can predate the event.
func (c *Controller) readNow() {
	if c.reading {
		c.readAgain = true
	}
	c.nextRead = c.clock.Now()
}

func (c *Controller) readBy(t time.Time) {
	if !t.IsZero() && (c.nextRead.IsZero() || t.Before(c.nextRead)) {
		c.nextRead = t
	}
}

func (c *Controller) reconcile(ctx context.Context) {
	defer c.publishRestoreView()
	c.statusPatched = false
	c.retireFailures(false)
	defer c.retireFailures(false)
	obj := c.object
	if obj == nil {
		return
	}
	now := c.clock.Now()
	c.nextRead = time.Time{}
	result := c.runPass(ctx, obj, now)
	switch {
	case c.object == nil || c.object.UID != obj.UID:
		c.nextRead = now
		return
	case result == passRetryStatus:
		c.nextRead = now.Add(cacheRetryInterval)
		return
	case result == passReadNow:
		c.nextRead = now
	}
	c.readBy(c.nextReadTime(now))
}

func (c *Controller) runPass(ctx context.Context, obj *snapshotv1alpha1.SnapshotNodeCache, now time.Time) passResult {
	if result := c.persistChanges(ctx, obj); result != passContinue {
		return result
	}
	if err := c.refreshStatus(ctx); err != nil {
		return passRetryStatus
	}
	if c.object == nil || c.object.UID != obj.UID {
		return passReadNow
	}
	c.startClean(ctx, now)
	if !c.cleaned {
		return passContinue
	}
	c.reconcileRemovals(ctx)
	if c.prepareCacheFill(ctx, now) {
		return passContinue
	}
	c.reconcileMisses(ctx)
	c.inspectSelectedCopy(ctx, now)
	return passContinue
}

func (c *Controller) persistChanges(ctx context.Context, obj *snapshotv1alpha1.SnapshotNodeCache) passResult {
	// Retry a settled result before admitting another operation. No transfer is
	// replayed when its status patch conflicts or loses its response.
	for uid, change := range c.changes {
		done, accepted := c.persistChange(ctx, uid, change)
		if c.object == nil || c.object.UID != obj.UID {
			return passReadNow
		}
		if !done {
			return passRetryStatus
		}
		delete(c.changes, uid)
		if change.after == nil {
			delete(c.probes, uid)
		}
		if change.missing != nil {
			if change.missingRetry && !accepted {
				c.restore.deferMiss(*change.missing, c.clock.Now().Add(cacheProbeRetryInterval))
			} else {
				c.restore.forgetMiss(*change.missing)
			}
		}
		if accepted && change.start != nil && c.fill == nil && cacheGrantMatches(c.object, change.start.snapshot) {
			change.start.started = cacheRow(c.object, uid).DeepCopy()
			c.startFill(ctx, change.start)
		}
		if c.statusPatched {
			return passReadNow
		}
	}
	return passContinue
}

func (c *Controller) startClean(ctx context.Context, now time.Time) {
	if c.cleaning || c.cleaned || now.Before(c.cleanRetry) {
		return
	}
	c.cleaning = true
	go func() {
		cleanCtx, cancel := context.WithTimeout(ctx, cacheBrokerCallTimeout)
		defer cancel()
		err := c.broker.Clean(cleanCtx, uuid.NewString())
		select {
		case c.results <- cacheWorkResult{kind: cacheWorkClean, err: err}:
		case <-ctx.Done():
		}
	}()
}

// prepareCacheFill gives publication recovery and an eligible grant priority
// over optional inspection retries. It never admits a second transfer.
func (c *Controller) prepareCacheFill(ctx context.Context, now time.Time) bool {
	if c.unresolved != nil {
		if c.probe == nil && !now.Before(c.unresolved.inspection.retryAt) {
			c.startRecoveryProbe(ctx, c.unresolved)
			return true
		}
		return false
	}
	granted := cacheGrant(c.object)
	if granted == nil || c.changes[granted.ContentUID] != nil || !c.attemptEligible(*granted, now) {
		return false
	}
	if probe, ok := c.probes[granted.ContentUID]; ok && now.Before(probe.attemptRetryAt) {
		return false
	}
	if c.probe != nil {
		return false
	}
	c.startProbe(ctx, *granted, cacheRow(c.object, granted.ContentUID), true)
	return true
}

// Schedule a retry only if the selected copy can be inspected.
func (c *Controller) inspectable(uid string) bool {
	row := cacheRow(c.object, uid)
	if row != nil && row.State != snapshotv1alpha1.NodeCacheCopyPending {
		return false
	}
	if row == nil && len(c.object.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
		return false
	}
	if c.removalExcluded(uid) {
		return false
	}
	return (c.unresolved == nil || c.unresolved.fill.snapshot.ContentUID != uid) &&
		(c.fill == nil || c.fill.snapshot.ContentUID != uid)
}

// First inspections precede optional retries. Due retries use the oldest
// eligibility time, with content UID as a stable tie-breaker.
func (c *Controller) inspectSelectedCopy(ctx context.Context, now time.Time) {
	if c.probe != nil {
		return
	}
	if c.fill == nil && c.unresolved == nil {
		for i := range c.object.Status.Snapshots {
			row := &c.object.Status.Snapshots[i]
			if c.removalExcluded(row.ContentUID) {
				continue
			}
			recoverable := row.State == snapshotv1alpha1.NodeCacheCopyFilling ||
				row.Reason == snapshotv1alpha1.NodeCacheCopyMissing && cacheSelection(c.object, row.ContentUID) == nil
			if !recoverable || c.changes[row.ContentUID] != nil {
				continue
			}
			snapshot := snapshotv1alpha1.NodeCacheSnapshot{ContentUID: row.ContentUID, Namespace: row.Namespace, Name: row.Name}
			if selected := cacheSelection(c.object, row.ContentUID); selected != nil {
				snapshot = *selected.DeepCopy()
			}
			fill := &cacheFill{cacheUID: c.identity, snapshot: snapshot, started: row.DeepCopy(), artifactUID: row.ArtifactUID}
			c.unresolved = &cacheWorkResult{fill: fill, err: errCacheInterrupted}
			c.startRecoveryProbe(ctx, c.unresolved)
			return
		}
	}
	var retry *snapshotv1alpha1.NodeCacheSnapshot
	var retryAt time.Time
	for i := range c.object.Spec.Snapshots {
		snapshot := &c.object.Spec.Snapshots[i]
		if !c.inspectable(snapshot.ContentUID) {
			continue
		}
		result, ok := c.probes[snapshot.ContentUID]
		if !ok {
			c.startProbe(ctx, *snapshot, cacheRow(c.object, snapshot.ContentUID), false)
			return
		}
		if !cacheProbeInconclusive(result) || now.Before(result.retryAt) {
			continue
		}
		if retry == nil || result.retryAt.Before(retryAt) ||
			result.retryAt.Equal(retryAt) && snapshot.ContentUID < retry.ContentUID {
			retry = snapshot
			retryAt = result.retryAt
		}
	}
	if retry != nil {
		c.startProbe(ctx, *retry, cacheRow(c.object, retry.ContentUID), false)
	}
}

func cacheSelection(obj *snapshotv1alpha1.SnapshotNodeCache, uid string) *snapshotv1alpha1.NodeCacheSnapshot {
	for i := range obj.Spec.Snapshots {
		if obj.Spec.Snapshots[i].ContentUID == uid {
			return &obj.Spec.Snapshots[i]
		}
	}
	return nil
}

// cacheGrant returns the selected copy covered by the Store grant, if any.
func cacheGrant(obj *snapshotv1alpha1.SnapshotNodeCache) *snapshotv1alpha1.NodeCacheSnapshot {
	if obj == nil || !obj.DeletionTimestamp.IsZero() {
		return nil
	}
	source := obj.Spec.Source
	if source == nil || source.From != snapshotv1alpha1.NodeCacheSourceFromStore {
		return nil
	}
	return cacheSelection(obj, source.ContentUID)
}

func cacheGrantMatches(obj *snapshotv1alpha1.SnapshotNodeCache, s snapshotv1alpha1.NodeCacheSnapshot) bool {
	grant := cacheGrant(obj)
	return grant != nil && grant.ContentUID == s.ContentUID && grant.ContentName == s.ContentName
}

var (
	errCacheWithdrawn   = errors.New("copy is no longer authorized")
	errCacheShutdown    = errors.New("cache controller stopped")
	errCacheInterrupted = errors.New("fill interrupted by restart")
	errCacheSizeLimit   = errors.New("copy exceeds the node cache size limit")
	errCacheConflict    = errors.New("copy publication outcome is uncertain")
	errCacheUnavailable = errors.New("copy transfer unavailable")
	errCacheDiskFull    = errors.New("not enough local disk space")
	errCacheStorageRead = errors.New("snapshot storage read failed")
	errCacheAccounting  = errors.New("node cache byte accounting is invalid")
	errCacheInvalidCopy = localcopy.ErrInvalidCopy
	errCacheLegacy      = errors.New("remote fill requires published artifacts")
)

// Reachable broker results are settled during bounded shutdown. A blocked disk
// operation may outlive this method; its slot is never reused in this process.
func (c *Controller) drainShutdown(ctx context.Context) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), cacheShutdownTimeout)
	defer cancel()
	for c.fill != nil {
		select {
		case result := <-c.results:
			c.acceptWork(cleanup, result)
		case <-cleanup.Done():
			return
		}
	}
	live, err := c.readStatusObject(cleanup)
	if err != nil || live.UID != c.identity || !live.DeletionTimestamp.IsZero() {
		return
	}
	c.installObject(live)
	for uid, change := range c.changes {
		if change.start != nil {
			change.before = change.after
			change.after = c.transitionRow(change.after, cachePending(change.start.snapshot, change.after))
			change.start = nil
		}
		if done, _ := c.persistChange(cleanup, uid, change); done {
			delete(c.changes, uid)
		} else {
			return
		}
	}
}

// nextReadTime returns zero when only a watch or worker result can make progress.
func (c *Controller) nextReadTime(now time.Time) time.Time {
	var next time.Time
	earlier := func(at time.Time) {
		if next.IsZero() || at.Before(next) {
			next = at
		}
	}
	if c.fill != nil {
		earlier(c.lastRead.Add(cacheHeartbeat))
	}
	if c.object == nil {
		return next
	}
	if len(c.changes) > 0 {
		earlier(now.Add(cacheRetryInterval))
	}
	if c.heartbeatAllowed(c.object) {
		at := now
		if updated := c.object.Status.UpdatedAt; updated != nil {
			at = updated.Add(cacheHeartbeat)
		}
		earlier(at)
	}
	if !c.cleaned {
		if !c.cleaning {
			earlier(c.cleanRetry)
		}
		return next
	}
	if grant := cacheGrant(c.object); grant != nil {
		if !c.broker.StoreReady() {
			earlier(now.Add(cacheProbeRetryInterval))
		} else if row := cacheRow(c.object, grant.ContentUID); row != nil && row.State == snapshotv1alpha1.NodeCacheCopyPending && cacheRetryAt(row).After(now) {
			earlier(cacheRetryAt(row))
		}
	}
	if c.probe == nil {
		if c.unresolved != nil {
			earlier(c.unresolved.inspection.retryAt)
		}
		for uid, probe := range c.probes {
			if cacheProbeInconclusive(probe) && c.inspectable(uid) {
				earlier(probe.retryAt)
			}
		}
	}
	if c.activeRemoval == nil {
		for _, removal := range c.removals {
			earlier(maxTime(now, removal.next))
		}
	}
	if c.probe == nil {
		if at, ok := c.restore.nextMissTime(); ok {
			earlier(maxTime(now, at))
		}
	}
	return next
}

func maxTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return b
	}
	return a
}

// attemptEligible separates transfer admission from optional local recovery.
func (c *Controller) attemptEligible(s snapshotv1alpha1.NodeCacheSnapshot, now time.Time) bool {
	if !c.cleaned || !c.broker.StoreReady() || c.removalExcluded(s.ContentUID) || c.fill != nil || c.unresolved != nil || !cacheGrantMatches(c.object, s) {
		return false
	}
	for _, row := range c.object.Status.Snapshots {
		if row.State == snapshotv1alpha1.NodeCacheCopyFilling {
			return false
		}
	}
	row := cacheRow(c.object, s.ContentUID)
	if row == nil {
		return len(c.object.Status.Snapshots) < snapshotv1alpha1.NodeCacheMaxSnapshots
	}
	return row.State == snapshotv1alpha1.NodeCacheCopyPending && !now.Before(cacheRetryAt(row))
}

// Only the owner calls logFailure. Repeated failures are logged on transitions.
func (c *Controller) logFailure(ctx context.Context, place string, err error, fields ...any) {
	if c.lastLogged == nil {
		c.lastLogged = make(map[string]string)
	}
	message := ""
	if err != nil {
		message = err.Error()
	}
	previous := c.lastLogged[place]
	if err == nil {
		delete(c.lastLogged, place)
	}
	if previous == message {
		return
	}
	if err != nil {
		c.lastLogged[place] = message
	}
	logger := log.FromContext(ctx)
	if err != nil {
		logger.Error(err, "Node cache operation failed", append([]any{"operation", place}, fields...)...)
	} else if previous != "" {
		logger.Info("Node cache operation recovered", append([]any{"operation", place}, fields...)...)
	}
}
func logCacheBackendFailure(ctx context.Context, message string, err error, fields ...any) {
	log.FromContext(ctx).Error(cacheSafeFailure(err), message, append(fields, "errorType", fmt.Sprintf("%T", err))...)
}

// Retain UID errors only while their work belongs to the accepted object.
// Shared operation errors survive selection and identity changes.
func (c *Controller) retireFailures(reset bool) {
	for key := range c.lastLogged {
		kind, uid, keyed := strings.Cut(key, "/")
		if !keyed || (kind != "probe" && kind != "patch" && kind != "delete") {
			continue
		}
		current := c.object != nil && (cacheSelection(c.object, uid) != nil || cacheRow(c.object, uid) != nil)
		deletion := (kind == "delete" || kind == "probe") && c.activeRemoval != nil && c.activeRemoval.uid == uid
		if !deletion && (reset || !current && c.changes[uid] == nil && c.removals[uid] == nil) {
			delete(c.lastLogged, key)
		}
	}
}
