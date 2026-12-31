// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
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
)

// Run owns the state for one node.
// Status records progress across restarts. Workers only report results.
type Controller struct {
	node    string
	maxSize resource.Quantity
	clock   clock.WithTicker
	client  client.Client
	dynamic dynamic.Interface
	broker  Broker

	// wake reports a change of the object.
	wake chan struct{}
	// done carries the results of the running operations.
	done     chan outcome
	cacheUID ktypes.UID
	cleaned  bool
	local    *operation
	retryAt  time.Time
	// API reads and writes retry independently of local work.
	readError, writeError string
}

// Config holds the settings of the node cache controller.
type Config struct {
	NodeName string
	MaxSize  resource.Quantity
}

// New returns a controller that does nothing until Run.
func New(cfg Config, clk clock.WithTicker, live client.Client, dynamicClient dynamic.Interface, broker Broker) *Controller {
	c := &Controller{
		node:    cfg.NodeName,
		maxSize: cfg.MaxSize.DeepCopy(),
		clock:   clk,
		client:  live,
		dynamic: dynamicClient,
		broker:  broker,
		wake:    make(chan struct{}, 1),
		done:    make(chan outcome, 2),
	}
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
			c.local = nil
			if result.op.cacheUID == c.cacheUID {
				c.cleaned = result.err == nil
				if result.err != nil {
					log.FromContext(ctx).Error(result.err, "Node cache cleanup failed", "uid", c.cacheUID)
					c.retryAt = c.clock.Now().Add(cacheLocalRetryInterval)
				}
			}
		case <-deadline: // A retry is due.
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

// stop gives the running operation a short time to end.
func (c *Controller) stop() {
	limit := time.After(cacheShutdownTimeout)
	if op := c.local; op != nil {
		op.cancel(errCacheShutdown)
		select {
		case <-c.done:
		case <-limit:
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
	var uid ktypes.UID
	if obj != nil {
		uid = obj.UID
	}
	if uid != c.cacheUID {
		if c.local != nil {
			c.local.cancel(errCacheReplaced)
		}
		c.cacheUID, c.cleaned, c.retryAt = uid, false, time.Time{}
		c.writeError = ""
	}
	if obj == nil || c.local != nil {
		return 0
	}
	if !c.cleaned {
		if delay := c.retryAt.Sub(c.clock.Now()); delay > 0 {
			return delay
		}
		c.startOperation(ctx, &operation{reset: !obj.Status.Initialized})
		return 0
	}
	if !obj.Status.Initialized {
		err := c.initialize(ctx, obj)
		report(ctx, "initialize", err, &c.writeError)
		if err != nil {
			return cacheRetryInterval
		}
	}
	return 0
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
