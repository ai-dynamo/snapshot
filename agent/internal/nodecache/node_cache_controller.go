// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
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
)

const (
	cacheHeartbeat          = time.Minute
	cacheContactWindow      = 5 * time.Minute
	cacheReadTimeout        = 5 * time.Second
	cacheRetryInterval      = time.Second
	cacheProbeMaxAge        = time.Minute
	cacheProbeRetryInterval = 5 * time.Second
)

// Controller manages this node's cache copies. Construction starts no work;
// production startup and the real broker adapter belong to the integration PR.
type Controller struct {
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
	reads              chan cacheReadResult
	object             *snapshotv1alpha1.SnapshotNodeCache
	identity           ktypes.UID
	lastRead, nextRead time.Time
	reading            bool
	readCancel         context.CancelFunc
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
	return &Controller{node: cfg.NodeName, basePath: cfg.BasePath, maxSize: cfg.MaxSize.DeepCopy(), attemptTimeout: cfg.AttemptTimeout, clock: clk, client: live, dynamic: dynamicClient, events: eventClient, broker: broker,
		statusSlot: make(chan struct{}, 1), wake: make(chan struct{}, 1), results: make(chan cacheWorkResult, 4), reads: make(chan cacheReadResult, 1), probes: make(map[string]cacheProbeResult), changes: make(map[string]*cacheStatusChange)}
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
			if c.readCancel != nil {
				c.readCancel()
			}
			c.drainShutdown(ctx)
			return nil
		case <-c.wake:
			c.nextRead = c.clock.Now()
		case result := <-c.reads:
			c.reading = false
			if c.readCancel != nil {
				c.readCancel()
				c.readCancel = nil
			}
			c.acceptRead(workerCtx, result)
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
			if !now.Before(c.fill.deadline) {
				c.fill.cancel(context.DeadlineExceeded)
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
	c.readCancel = cancel
	go func() {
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
	if r.err != nil {
		if apierrors.IsNotFound(r.err) {
			c.resetObject(nil)
			c.nextRead = now.Add(cacheHeartbeat)
		}
		return
	}
	c.lastRead = r.at
	if !r.object.DeletionTimestamp.IsZero() {
		c.resetObject(nil)
		c.nextRead = now.Add(cacheHeartbeat)
		return
	}
	if c.identity != r.object.UID {
		c.resetObject(r.object)
	}
	c.object = r.object
	if c.fill != nil && !cacheGrantMatches(r.object, c.fill.snapshot) {
		c.fill.cancel(errCacheWithdrawn)
	}
	for uid := range c.probes {
		if cacheSelection(r.object, uid) == nil {
			delete(c.probes, uid)
		}
	}
	c.reconcile(ctx)
}

func (c *Controller) resetObject(obj *snapshotv1alpha1.SnapshotNodeCache) {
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
	c.unresolved = nil
}

func (c *Controller) reconcile(ctx context.Context) {
	obj := c.object
	if obj == nil {
		return
	}
	now := c.clock.Now()
	// Retry a settled result before admitting another operation. No transfer is
	// replayed when its status patch conflicts or loses its response.
	for uid, change := range c.changes {
		done, accepted := c.persistChange(ctx, change)
		if !done {
			return
		}
		delete(c.changes, uid)
		if accepted && change.start != nil && c.fill == nil && cacheGrantMatches(c.object, change.start.snapshot) {
			c.startFill(ctx, change.start)
		}
	}
	if err := c.refreshStatus(ctx); err != nil {
		return
	}
	if !c.cleaning && !c.cleaned && !now.Before(c.cleanRetry) {
		c.cleaning = true
		go func() {
			cleanCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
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
	if c.prepareCacheFill(ctx, now) {
		return
	}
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
	var granted *snapshotv1alpha1.NodeCacheSnapshot
	for i := range c.object.Spec.Snapshots {
		s := &c.object.Spec.Snapshots[i]
		if s.Source != nil {
			if granted != nil || s.Source.From != snapshotv1alpha1.NodeCacheSourceFromStore {
				return false
			}
			granted = s
		}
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
	ordinaryAttempt := row == nil || row.LastFailureTime != nil
	// Only a fresh inspection for this eligible attempt may turn local access
	// denial into a failed fill. Optional/backoff probes cannot spend an attempt,
	// and a started attempt must retain its possible publication ownership.
	deniedAttempt := ordinaryAttempt && probe.permissionDenied && probe.attemptChecked && now.Sub(probe.at) < cacheProbeMaxAge && (row == nil || !probe.at.Before(cacheRetryAt(row)))
	needsProbe := !ok || cacheProbeInconclusive(probe) && !now.Before(probe.retryAt) || !cacheProbeInconclusive(probe) && now.Sub(probe.at) >= cacheProbeMaxAge
	if ordinaryAttempt && probe.permissionDenied {
		needsProbe = !deniedAttempt
	}
	if needsProbe {
		if c.probe == nil {
			c.startProbe(ctx, *granted, row, ordinaryAttempt)
			return true
		}
		return false
	}
	if cacheProbeInconclusive(probe) && !deniedAttempt {
		return false
	}
	if row != nil && row.LastFailureTime == nil {
		c.queueFailure(*granted, row, errCacheInterrupted, false)
		return true
	}
	free, err := cacheFreeBytes(c.object, c.maxSize)
	if err != nil {
		return false
	}
	if deniedAttempt {
		// A size refusal can clear as soon as another copy is removed.
		// Recheck permissions before charging the next attempt.
		delete(c.probes, granted.ContentUID)
	}
	if free == 0 {
		c.queueFailure(*granted, row, errCacheSizeLimit, true)
		return true
	}
	started := cachePending(*granted, row)
	fill := &cacheFill{cacheUID: c.identity, snapshot: *granted.DeepCopy(), previous: row.DeepCopy(), started: started, transactionID: uuid.NewString(), freeBytes: free, invalid: probe.err != nil}
	c.changes[granted.ContentUID] = &cacheStatusChange{cacheUID: c.identity, uid: granted.ContentUID, before: row.DeepCopy(), after: started, start: fill}
	c.nextRead = now
	return true
}

// First inspections precede optional retries. Due retries use the oldest
// eligibility time, with content UID as a stable tie-breaker.
func (c *Controller) inspectSelectedCopy(ctx context.Context, now time.Time) {
	if c.probe != nil {
		return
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
		if c.unresolved != nil && c.unresolved.fill.snapshot.ContentUID == snapshot.ContentUID || c.fill != nil && c.fill.snapshot.ContentUID == snapshot.ContentUID {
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

func cacheGrantMatches(obj *snapshotv1alpha1.SnapshotNodeCache, s snapshotv1alpha1.NodeCacheSnapshot) bool {
	if obj == nil || !obj.DeletionTimestamp.IsZero() {
		return false
	}
	selected := cacheSelection(obj, s.ContentUID)
	if selected == nil || selected.ContentName != s.ContentName || selected.Source == nil || selected.Source.From != snapshotv1alpha1.NodeCacheSourceFromStore {
		return false
	}
	grants := 0
	for _, entry := range obj.Spec.Snapshots {
		if entry.Source != nil {
			grants++
		}
	}
	return grants == 1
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
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), cacheReadTimeout)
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
			change.after = change.start.previous
			change.start = nil
		}
		if done, _ := c.persistChange(cleanup, change); done {
			delete(c.changes, uid)
		}
	}
}
