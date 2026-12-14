// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package group

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	coreinformers "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/ai-dynamo/snapshot/coordinator"
)

// What the chart gives every agent for reaching a coordinator, at fixed paths.
const (
	// CAFile is the trust bundle that verifies the coordinators' serving
	// certificate.
	CAFile = "/etc/snapshot-coordinator/ca/ca.crt"

	// TokenFile is the agent's projected ServiceAccount token, for the
	// audience the coordinators admit.
	TokenFile = "/var/run/secrets/snapshot-coordinator/token"

	// DefaultPort is the coordinators' client port.
	DefaultPort = 4224
)

// locateInterval spaces the reads of Discovery that waits for the
// coordinator's Pod on the session's node.
const locateInterval = 2 * time.Second

// DiscoveryConfig configures the agent's connection to a coordinator Pod.
type DiscoveryConfig struct {
	// Namespace and Selector select the coordinator Pods, one on each node.
	Namespace string
	Selector  labels.Selector

	// Port is the coordinators' client port.
	Port int

	// ServerName is the name the coordinators' serving certificate carries.
	ServerName string

	// CAFile and TokenFile are read on every connect, so a replaced CA or a
	// rotated token is used from the next connect on. Empty means CAFile and
	// TokenFile.
	CAFile, TokenFile string

	// Interval spaces the reads while the coordinator's node or Ready Pod is not known yet. Zero means two seconds.
	Interval time.Duration

	// Log receives the waits. It is handed to the connection too, which
	// never logs a key, a value, a barrier name or a token.
	Log logr.Logger
}

// Discovery connects a member to the coordinator on rank 0's node.
type Discovery struct {
	DiscoveryConfig
	pods cache.SharedIndexInformer
}

// NewDiscovery constructs the coordinator Pod informer for this release.
func NewDiscovery(client kubernetes.Interface, config DiscoveryConfig) *Discovery {
	selector := config.Selector.String()
	pods := coreinformers.NewFilteredPodInformer(client, config.Namespace, 0,
		cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc},
		func(opts *metav1.ListOptions) { opts.LabelSelector = selector })
	return &Discovery{DiscoveryConfig: config, pods: pods}
}

// Run starts the informer that serves coordinator Pod lookups.
func (d *Discovery) Run(ctx context.Context) { d.pods.RunWithContext(ctx) }

// SessionNode reads the node of rank 0. ErrNoAttempt means the attempt ended.
type SessionNode interface {
	Node(context.Context) (string, error)
}

// Join connects a member using the current coordinator address.
func (d *Discovery) Join(ctx context.Context, attempt, member string, node SessionNode) (*Member, error) {
	cfg, err := d.Config(ctx, attempt, member, node)
	if err != nil {
		return nil, err
	}
	return Join(ctx, cfg)
}

// ErrNoAttempt reports that an attempt's group resource is gone, or another
// resource holds its name: no coordinator will ever hold its session.
var ErrNoAttempt = errors.New("the attempt's group resource is gone")

// Config returns the Config that connects member to the attempt, the UID of
// its group resource. It waits for the node, the initial Pod cache sync, and
// a Ready coordinator Pod with an IP. ErrNoAttempt or ctx ends the wait.
func (d *Discovery) Config(ctx context.Context, attempt, member string, sessionNode SessionNode) (coordinator.Config, error) {
	log := d.Log.WithValues("attempt", attempt, "member", member)
	interval := d.Interval
	if interval <= 0 {
		interval = locateInterval
	}
	pods := corelisters.NewPodLister(d.pods.GetIndexer()).Pods(d.Namespace)
	var waiting string
	for {
		node, err := sessionNode.Node(ctx)
		var reason string
		switch {
		case errors.Is(err, ErrNoAttempt):
			return coordinator.Config{}, err
		case err != nil:
			reason = fmt.Sprintf("reading the node of the rank-0 member failed: %v", err)
		case node == "":
			reason = "the rank-0 member has no node yet"
		case !d.pods.HasSynced():
			reason = "the coordinator Pod cache has not synced"
		default:
			locator := coordinatorPodLocator{pods: pods, node: node, port: d.Port}
			_, err := locator.Locate(ctx)
			if err == nil {
				return d.config(attempt, member, locator), nil
			}
			reason = err.Error()
		}
		if reason != waiting {
			log.Info("Waiting for the pod group's coordinator", "reason", reason)
			waiting = reason
		}
		select {
		case <-ctx.Done():
			return coordinator.Config{}, fmt.Errorf("find the coordinator of attempt %s: %s: %w", attempt, reason, ctx.Err())
		case <-time.After(interval):
		}
	}
}

// coordinatorPodLocator uses the node pinned when discovery succeeds.
type coordinatorPodLocator struct {
	pods corelisters.PodNamespaceLister
	node string
	port int
}

// Locate finds a Ready coordinator Pod on the pinned node in the cache.
func (p coordinatorPodLocator) Locate(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	pods, err := p.pods.List(labels.Everything())
	if err != nil {
		return "", fmt.Errorf("reading the coordinator Pod cache failed: %w", err)
	}
	for _, pod := range pods {
		if pod.Spec.NodeName == p.node && pod.DeletionTimestamp == nil && pod.Status.PodIP != "" &&
			slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
				return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
			}) {
			return net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(p.port)), nil
		}
	}
	return "", fmt.Errorf("node %s has no Ready coordinator Pod with an IP", p.node)
}

func (d *Discovery) config(attempt, member string, locator coordinator.Locator) coordinator.Config {
	caFile, tokenFile := d.CAFile, d.TokenFile
	if caFile == "" {
		caFile = CAFile
	}
	if tokenFile == "" {
		tokenFile = TokenFile
	}
	return coordinator.Config{
		Locator:    locator,
		RootCAs:    ReadCAs(caFile),
		ServerName: d.ServerName,
		Attempt:    attempt,
		Member:     member,
		Token:      ReadToken(tokenFile),
		Log:        d.Log,
	}
}

// ReadCAs returns a source of the CAs in the PEM bundle at path, which reads
// the file on every call.
func ReadCAs(path string) func() (*x509.CertPool, error) {
	return func() (*x509.CertPool, error) {
		bundle, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read the coordinator's CA bundle: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(bundle) {
			return nil, fmt.Errorf("the coordinator's CA bundle %s holds no certificate", path)
		}
		return pool, nil
	}
}

// ReadToken returns a source of the token at path, which reads the file on
// every call. The error never holds the token.
func ReadToken(path string) func() (string, error) {
	return func() (string, error) {
		token, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("read the coordinator token: %w", err)
		}
		token = bytes.TrimSpace(token)
		if len(token) == 0 {
			return "", errors.New("the coordinator token is empty")
		}
		return string(token), nil
	}
}
