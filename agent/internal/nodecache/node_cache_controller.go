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
	// cacheHeartbeat bounds the interval between idle reads and pending heartbeats.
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
	// cacheProbeMaxAge bounds reuse of conclusive grant inspections.
	cacheProbeMaxAge = time.Minute
	// cacheProbeRetryInterval bounds the delay before inconclusive inspections retry.
	cacheProbeRetryInterval = 5 * time.Second
	// cacheFirstRetryDelay delays the retry after the first failed fill.
	cacheFirstRetryDelay = time.Minute
	// cacheLaterRetryDelay delays retries after later failed fills.
	cacheLaterRetryDelay = 5 * time.Minute
)

// Controller manages this node's cache copies. Construction starts no work.
type Controller struct {
	restore            *cacheRestoreState
	removals           map[string]*cacheRemoval
	activeRemoval      *cacheRemoval
	unresolvedDeletes  map[string]string
	detachedChecks     map[string]cacheProbeResult
	unselectedChecks   map[string]cacheProbeResult
	lastLogged         map[string]string
	statusSlot         chan struct{}
	unresolved         *cacheWorkResult
	node, basePath     string
	maxSize            resource.Quantity
	attemptTimeout     time.Duration
	clock              clock.WithTicker
	client             client.Client
	dynamic            dynamic.Interface
	events             kubernetes.Interface
	broker             Broker
	wake               chan struct{}
	results            chan cacheWorkResult
	capacityRequests   chan chan cacheCapacity
	reads              chan cacheReadResult
	object             *snapshotv1alpha1.SnapshotNodeCache
	identity           ktypes.UID
	lastRead, nextRead time.Time
	readAgain          bool
	reading            bool
	cleaned            bool
	cleaning           bool
	cleanRetry         time.Time
	fill               *cacheFill
	probe              *cacheProbe
	probes             map[string]cacheProbeResult
	changes            map[string]*cacheStatusChange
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
		unselectedChecks: make(map[string]cacheProbeResult),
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

// Run has one owner of mutable controller state. There is at most one live GET,
// one disk probe and one fill/cleanup worker, including when a syscall is stuck.
func (c *Controller) Run(ctx context.Context) error {
	factory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(c.dynamic, 0, metav1.NamespaceAll, func(opts *metav1.ListOptions) {
		opts.FieldSelector = fields.OneTermEqualSelector("metadata.name", c.node).String()
	})
	informer := factory.ForResource(snapshotv1alpha1.GroupVersion.WithResource("snapshotnodecaches")).Informer()
	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{AddFunc: c.enqueue, UpdateFunc: func(_, obj any) { c.enqueue(obj) }, DeleteFunc: c.enqueue}); err != nil {
		return err
	}
	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	factory.Start(workerCtx.Done())
	defer factory.Shutdown()
	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
		return ctx.Err()
	}
	timer := c.clock.NewTicker(cacheRetryInterval)
	defer timer.Stop()
	c.nextRead = c.clock.Now()
	c.startRead(workerCtx)
	for {
		select {
		case <-ctx.Done():
			if c.fill != nil {
				c.fill.cancel(errCacheShutdown)
			}
			if c.probe != nil {
				c.probe.cancel()
			}
			c.drainShutdown(ctx)
			return nil
		case <-c.wake:
			if c.reading {
				c.readAgain = true
			}
			c.nextRead = c.clock.Now()
		case result := <-c.reads:
			c.reading = false
			c.acceptRead(workerCtx, result)
			// A watch received during this GET still needs a fresh read.
			if c.readAgain {
				c.readAgain = false
				c.nextRead = c.clock.Now()
			}
		case reply := <-c.capacityRequests:
			if c.object == nil {
				reply <- cacheCapacity{err: errCacheWithdrawn}
			} else {
				free, err := cacheFreeBytes(c.object, c.maxSize)
				reply <- cacheCapacity{free: free, err: err}
			}
		case result := <-c.results:
			c.acceptWork(workerCtx, result)
			c.nextRead = c.clock.Now()
		case <-timer.C():
		}
		now := c.clock.Now()
		if c.fill != nil {
			if now.Sub(c.lastRead) >= cacheContactWindow {
				c.fill.cancel(errCacheWithdrawn)
			}
		}
		// A GET that ignores cancellation retains its slot, but cannot keep a fill
		// alive beyond the independent contact window.
		if !c.reading && !now.Before(c.nextRead) {
			c.startRead(workerCtx)
		}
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
			c.installObject(nil)
			c.nextRead = now.Add(cacheHeartbeat)
		}
		return
	}
	c.lastRead = r.at
	if !r.object.DeletionTimestamp.IsZero() {
		c.installObject(nil)
		c.nextRead = now.Add(cacheHeartbeat)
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
		for uid := range c.unselectedChecks {
			if cacheSelection(obj, uid) != nil || cacheRow(obj, uid) == nil {
				delete(c.unselectedChecks, uid)
			}
		}
		for uid := range c.probes {
			if cacheSelection(obj, uid) == nil || c.removalExcluded(uid) {
				delete(c.probes, uid)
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
	for uid, removal := range c.removals {
		if removal.uncertain && !removal.done {
			if c.unresolvedDeletes == nil {
				c.unresolvedDeletes = make(map[string]string)
			}
			c.unresolvedDeletes[uid] = cacheRowArtifactUID(removal.before)
		}
	}
	c.removals = make(map[string]*cacheRemoval)
	c.unselectedChecks = make(map[string]cacheProbeResult)
	c.detachedChecks = make(map[string]cacheProbeResult)
}

func (c *Controller) reconcile(ctx context.Context) {
	defer c.publishRestoreView()
	c.retireFailures(false)
	defer c.retireFailures(false)
	obj := c.object
	if obj == nil {
		return
	}
	now := c.clock.Now()
	c.nextRead = now.Add(cacheHeartbeat)
	defer func() {
		if c.object == nil || c.object.UID != obj.UID {
			c.nextRead = now
			return
		}
		if next := c.nextReadTime(now); next.Before(c.nextRead) {
			c.nextRead = next
		}
	}()
	// Retry a settled result before admitting another operation. No transfer is
	// replayed when its status patch conflicts or loses its response.
	for uid, change := range c.changes {
		done, accepted := c.persistChange(ctx, uid, change)
		if c.object == nil || c.object.UID != obj.UID {
			return
		}
		if !done {
			return
		}
		delete(c.changes, uid)
		if change.removal != nil {
			delete(c.removals, uid)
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
	}
	if err := c.refreshStatus(ctx); err != nil {
		c.nextRead = now.Add(cacheRetryInterval)
		return
	}
	if c.object == nil || c.object.UID != obj.UID {
		return
	}
	if !c.cleaning && !c.cleaned && !now.Before(c.cleanRetry) {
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
	if !c.cleaned {
		return
	}
	c.reconcileRemovals(ctx)
	if c.prepareCacheFill(ctx, now) {
		return
	}
	c.inspectUnresolvedDeletes(ctx, now)
	c.reconcileMisses(ctx)
	c.inspectUnselectedCopy(ctx, now)
	c.inspectSelectedCopy(ctx, now)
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
	if c.fill != nil {
		return false
	}
	for _, row := range c.object.Status.Snapshots {
		if row.State == snapshotv1alpha1.NodeCacheCopyFilling {
			return false
		}
	}
	granted := cacheGrant(c.object)
	if granted != nil && c.removalExcluded(granted.ContentUID) {
		return false
	}
	if granted == nil {
		return false
	}
	row := cacheRow(c.object, granted.ContentUID)
	if row != nil && (row.State != snapshotv1alpha1.NodeCacheCopyPending || now.Before(cacheRetryAt(row))) {
		return false
	}
	if row == nil && len(c.object.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
		return false
	}
	probe, ok := c.probes[granted.ContentUID]
	// Only a fresh inspection for this eligible attempt may turn local access
	// denial into a failed fill. Optional/backoff probes cannot spend an attempt,
	// and a started attempt must retain its possible publication ownership.
	deniedAttempt := probe.permissionDenied && probe.attemptChecked && now.Sub(probe.at) < cacheProbeMaxAge && (row == nil || !probe.at.Before(cacheRetryAt(row)))
	var needsProbe bool
	switch {
	case !ok:
		needsProbe = true
	case probe.permissionDenied:
		needsProbe = !deniedAttempt
	case cacheProbeInconclusive(probe):
		needsProbe = !now.Before(probe.retryAt)
	default:
		needsProbe = now.Sub(probe.at) >= cacheProbeMaxAge
	}
	if needsProbe {
		if c.probe == nil {
			c.startProbe(ctx, *granted, row, true)
			return true
		}
		return false
	}
	if cacheProbeInconclusive(probe) && !deniedAttempt {
		return false
	}
	// Local adoption and recovery need no store. A transfer waits for the shared
	// source to synchronize without writing a durable attempt start.
	if !c.broker.StoreReady() {
		return false
	}
	free, err := cacheFreeBytes(c.object, c.maxSize)
	c.logFailure(ctx, "accounting", err)
	if err != nil {
		return false
	}
	if deniedAttempt {
		// A size refusal can clear as soon as another copy is removed.
		// Recheck permissions before charging the next attempt.
		delete(c.probes, granted.ContentUID)
	}
	if free == 0 {
		c.queueSizeRefusal(*granted, row, row, free)
		return true
	}
	started := cachePending(*granted, row)
	started.State = snapshotv1alpha1.NodeCacheCopyFilling
	started.ArtifactUID = probe.artifactUID
	fill := &cacheFill{cacheUID: c.identity, snapshot: *granted.DeepCopy(), transactionID: uuid.NewString(), freeBytes: free, invalid: probe.err != nil, artifactUID: probe.artifactUID}
	c.queueChange(granted.ContentUID, &cacheStatusChange{cacheUID: c.identity, before: row.DeepCopy(), after: started, start: fill})
	c.nextRead = now
	return true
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
			if row.State != snapshotv1alpha1.NodeCacheCopyFilling || c.changes[row.ContentUID] != nil {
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
		row := cacheRow(c.object, snapshot.ContentUID)
		if row != nil && row.State != snapshotv1alpha1.NodeCacheCopyPending {
			continue
		}
		if row == nil && len(c.object.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
			continue
		}
		if c.removalExcluded(snapshot.ContentUID) || c.unresolved != nil && c.unresolved.fill.snapshot.ContentUID == snapshot.ContentUID || c.fill != nil && c.fill.snapshot.ContentUID == snapshot.ContentUID {
			continue
		}
		result, ok := c.probes[snapshot.ContentUID]
		if !ok {
			c.startProbe(ctx, *snapshot, row, false)
			return
		}
		if cacheProbeInconclusive(result) && !now.Before(result.retryAt) && (retry == nil || result.retryAt.Before(retryAt) || result.retryAt.Equal(retryAt) && snapshot.ContentUID < retry.ContentUID) {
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

// cacheGrant validates the single store grant on the object just read.
func cacheGrant(obj *snapshotv1alpha1.SnapshotNodeCache) *snapshotv1alpha1.NodeCacheSnapshot {
	if obj == nil || !obj.DeletionTimestamp.IsZero() {
		return nil
	}
	var granted *snapshotv1alpha1.NodeCacheSnapshot
	for i := range obj.Spec.Snapshots {
		entry := &obj.Spec.Snapshots[i]
		if entry.Source == nil {
			continue
		}
		if granted != nil || entry.Source.From != snapshotv1alpha1.NodeCacheSourceFromStore {
			return nil
		}
		granted = entry
	}
	return granted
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
	for uid, change := range c.changes {
		if change.start != nil {
			change.before = change.after
			change.after = c.transitionRow(change.after, cachePending(change.start.snapshot, change.after))
			change.start = nil
		}
		if done, _ := c.persistChange(cleanup, uid, change); done {
			delete(c.changes, uid)
		}
	}
}

// nextReadTime keeps active work responsive without polling idle selections.
func (c *Controller) nextReadTime(now time.Time) time.Time {
	next := now.Add(cacheHeartbeat)
	earlier := func(at time.Time) {
		if at.After(now) && at.Before(next) {
			next = at
		}
	}
	if c.probe != nil || !c.cleaned || len(c.changes) > 0 || c.unresolved != nil {
		return now.Add(cacheRetryInterval)
	}
	for _, selected := range c.object.Spec.Snapshots {
		row := cacheRow(c.object, selected.ContentUID)
		if row == nil || row.State == snapshotv1alpha1.NodeCacheCopyPending || row.State == snapshotv1alpha1.NodeCacheCopyFilling {
			if c.object.Status.UpdatedAt != nil {
				earlier(c.object.Status.UpdatedAt.Add(cacheHeartbeat))
			}
		}
	}
	if grant := cacheGrant(c.object); grant != nil {
		// No event reports that the stores finished syncing. Only a node
		// with a source waits for them, so only it reads again soon.
		if !c.broker.StoreReady() {
			earlier(now.Add(cacheProbeRetryInterval))
		}
		row := cacheRow(c.object, grant.ContentUID)
		if row != nil && row.State == snapshotv1alpha1.NodeCacheCopyPending {
			earlier(cacheRetryAt(row))
		}
		if probe, ok := c.probes[grant.ContentUID]; ok && !cacheProbeInconclusive(probe) {
			earlier(probe.at.Add(cacheProbeMaxAge))
		}
	}
	for _, probe := range c.probes {
		if cacheProbeInconclusive(probe) {
			earlier(probe.retryAt)
		}
	}
	if c.activeRemoval != nil {
		earlier(now.Add(cacheRetryInterval))
	}
	for _, removal := range c.removals {
		if !removal.done {
			if !now.Before(removal.next) {
				earlier(now.Add(cacheRetryInterval))
			} else {
				earlier(removal.next)
			}
		}
	}
	if at, ok := c.restore.nextMissTime(); ok {
		if !at.After(now) {
			earlier(now.Add(cacheRetryInterval))
		} else {
			earlier(at)
		}
	}

	for _, probe := range c.detachedChecks {
		earlier(probe.retryAt)
	}
	for _, probe := range c.unselectedChecks {
		if cacheProbeInconclusive(probe) {
			earlier(probe.retryAt)
		}
	}

	return next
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
		_, pendingDelete := c.unresolvedDeletes[uid]
		deletion := (kind == "delete" || kind == "probe") && (pendingDelete || c.activeRemoval != nil && c.activeRemoval.uid == uid)
		if !deletion && (reset || !current && c.changes[uid] == nil && c.removals[uid] == nil) {
			delete(c.lastLogged, key)
		}
	}
}
