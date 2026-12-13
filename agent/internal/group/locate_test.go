// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package group

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
)

const releaseNamespace = "snapshot-system"

var coordinatorLabels = map[string]string{"app.kubernetes.io/component": "snapshot-coordinator"}

func coordinatorPod(name, node, ip string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: releaseNamespace, Labels: coordinatorLabels},
		Spec:       corev1.PodSpec{NodeName: node},
		Status: corev1.PodStatus{PodIP: ip, Conditions: []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
		}},
	}
}

func testDiscovery(t *testing.T, objects ...runtime.Object) (*Discovery, *fake.Clientset) {
	t.Helper()
	d, client := newTestDiscovery(t, objects...)
	go d.pods.RunWithContext(t.Context())
	require.True(t, cache.WaitForCacheSync(within(t).Done(), d.pods.HasSynced))
	// The fake watch must be registered before a test deletes a cached Pod.
	require.Eventually(t, func() bool {
		return slices.ContainsFunc(client.Actions(), func(action clienttesting.Action) bool {
			return action.Matches("watch", "pods")
		})
	}, time.Second, time.Millisecond)
	return d, client
}

// newTestDiscovery builds the informer without starting it.
func newTestDiscovery(t *testing.T, objects ...runtime.Object) (*Discovery, *fake.Clientset) {
	t.Helper()
	client := fake.NewClientset(objects...)
	d := NewDiscovery(client, DiscoveryConfig{
		Namespace:  releaseNamespace,
		Selector:   labels.SelectorFromSet(coordinatorLabels),
		Port:       DefaultPort,
		ServerName: "snapshot-coordinator.snapshot-system",
		CAFile:     filepath.Join(t.TempDir(), "ca.crt"),
		TokenFile:  filepath.Join(t.TempDir(), "token"),
		Interval:   time.Millisecond,
		Log:        testr.New(t),
	})
	return d, client
}

// awaitCoordinatorPod waits for an update to reach discovery's cache.
func awaitCoordinatorPod(t *testing.T, d *Discovery, want *corev1.Pod) {
	t.Helper()
	require.Eventually(t, func() bool {
		item, found, err := d.pods.GetStore().GetByKey(want.Namespace + "/" + want.Name)
		if err != nil || !found {
			return false
		}
		pod := item.(*corev1.Pod)
		return pod.Status.PodIP == want.Status.PodIP && slices.Equal(pod.Status.Conditions, want.Status.Conditions)
	}, time.Second, time.Millisecond)
}

func assertNoPodReads(t *testing.T, client *fake.Clientset) {
	t.Helper()
	for _, action := range client.Actions() {
		assert.False(t, action.Matches("get", "pods") || action.Matches("list", "pods"),
			"discovery must use the cache, saw %s %s", action.GetVerb(), action.GetResource().Resource)
	}
}

func TestDiscoveryWaitsForTheRankZeroNode(t *testing.T) {
	agent := coordinatorPod("agent-a", "node-a", "10.0.0.4")
	agent.Labels = map[string]string{"app.kubernetes.io/component": "snapshot-agent"}
	foreign := coordinatorPod("coordinator-foreign", "node-a", "10.0.0.7")
	foreign.Namespace = "other"
	l, client := testDiscovery(t, agent, foreign, coordinatorPod("coordinator-a", "node-a", "10.0.0.5"))
	require.Len(t, l.pods.GetStore().List(), 1, "the informer selects the release's coordinator Pods")
	client.ClearActions()
	var reads atomic.Int32
	sessionNode := func(context.Context) (string, error) {
		if reads.Add(1) < 3 {
			return "", nil
		}
		return "node-a", nil
	}

	cfg, err := l.Config(within(t), "attempt-1", "member-0", testSessionNode(sessionNode))
	require.NoError(t, err)
	assert.EqualValues(t, 3, reads.Load(), "a node the status does not record yet is waited for")
	assert.Equal(t, "snapshot-coordinator.snapshot-system", cfg.ServerName)
	assert.Equal(t, "attempt-1", cfg.Attempt)
	assert.Equal(t, "member-0", cfg.Member)

	assertCoordinatorAddress(t, cfg.Locator, "10.0.0.5:4224")
	assertNoPodReads(t, client)
}

func assertCoordinatorAddress(t *testing.T, locator coordinator.Locator, want string) {
	t.Helper()
	address, err := locator.Locate(within(t))
	require.NoError(t, err)
	assert.Equal(t, want, address)
}

// TestDiscoveryFindsAReplacementPod uses the pinned node after the resource
// that supplied it has gone.
func TestDiscoveryFindsAReplacementPod(t *testing.T) {
	old := coordinatorPod("coordinator-old", "node-a", "10.0.0.5")
	l, client := testDiscovery(t, old)
	contentGone := false
	calls := 0
	sessionNode := func(context.Context) (string, error) {
		calls++
		if contentGone {
			return "", ErrNoAttempt
		}
		return "node-a", nil
	}

	ctx := within(t)
	cfg, err := l.Config(ctx, "attempt-1", "member-0", testSessionNode(sessionNode))
	require.NoError(t, err)
	assertCoordinatorAddress(t, cfg.Locator, "10.0.0.5:4224")
	contentGone = true
	pods := client.CoreV1().Pods(releaseNamespace)
	require.NoError(t, pods.Delete(ctx, old.Name, metav1.DeleteOptions{}))
	replacement := coordinatorPod("coordinator-new", "node-a", "10.0.0.6")
	_, err = pods.Create(ctx, replacement, metav1.CreateOptions{})
	require.NoError(t, err)
	awaitCoordinatorPod(t, l, replacement)
	require.Eventually(t, func() bool {
		_, found, err := l.pods.GetStore().GetByKey(releaseNamespace + "/" + old.Name)
		return err == nil && !found
	}, time.Second, time.Millisecond)

	client.ClearActions()
	assertCoordinatorAddress(t, cfg.Locator, "10.0.0.6:4224")
	assertNoPodReads(t, client)
	assert.Equal(t, 1, calls, "a dial uses the pinned node")
}

func TestDiscoveryWaitsForTheCoordinatorPodsIP(t *testing.T) {
	l, client := testDiscovery(t, coordinatorPod("coordinator-a", "node-a", ""))
	var reads atomic.Int32
	sessionNode := func(ctx context.Context) (string, error) {
		if reads.Add(1) == 3 {
			pod := coordinatorPod("coordinator-a", "node-a", "10.0.0.5")
			if _, err := client.CoreV1().Pods(releaseNamespace).UpdateStatus(ctx, pod, metav1.UpdateOptions{}); err != nil {
				return "", err
			}
			awaitCoordinatorPod(t, l, pod)
		}
		return "node-a", nil
	}

	cfg, err := l.Config(within(t), "attempt-1", "member-0", testSessionNode(sessionNode))
	require.NoError(t, err)
	assert.EqualValues(t, 3, reads.Load())
	assertCoordinatorAddress(t, cfg.Locator, "10.0.0.5:4224")
}

func TestDiscoveryFormatsAnIPv6Address(t *testing.T) {
	l, _ := testDiscovery(t, coordinatorPod("coordinator-a", "node-a", "fd00::5"))
	cfg, err := l.Config(within(t), "attempt-1", "member-0", testSessionNode(func(context.Context) (string, error) { return "node-a", nil }))
	require.NoError(t, err)
	assertCoordinatorAddress(t, cfg.Locator, "[fd00::5]:4224")
}

func TestDiscoveryWaitsForAReadyCoordinatorDuringRollout(t *testing.T) {
	for name, oldPresent := range map[string]bool{"without an old Pod": false, "with an old terminating Pod": true} {
		t.Run(name, func(t *testing.T) {
			next := coordinatorPod("coordinator-new", "node-a", "10.0.0.5")
			next.Status.Conditions[0].Status = corev1.ConditionFalse
			objects := []runtime.Object{next}
			if oldPresent {
				old := coordinatorPod("coordinator-old", "node-a", "10.0.0.4")
				old.DeletionTimestamp = &metav1.Time{Time: time.Now()}
				objects = append(objects, old)
			}
			l, client := testDiscovery(t, objects...)
			var reads int
			node := func(ctx context.Context) (string, error) {
				reads++
				if reads == 3 {
					ready := next.DeepCopy()
					ready.Status.Conditions[0].Status = corev1.ConditionTrue
					if _, err := client.CoreV1().Pods(releaseNamespace).UpdateStatus(ctx, ready, metav1.UpdateOptions{}); err != nil {
						return "", err
					}
					awaitCoordinatorPod(t, l, ready)
				}
				return "node-a", nil
			}
			cfg, err := l.Config(within(t), "attempt-1", "member-0", testSessionNode(node))
			require.NoError(t, err)
			assert.Equal(t, 3, reads)
			assertCoordinatorAddress(t, cfg.Locator, "10.0.0.5:4224")
		})
	}
}

func TestDiscoveryStopsWaiting(t *testing.T) {
	t.Run("when the context ends", func(t *testing.T) {
		l, _ := testDiscovery(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		_, err := l.Config(ctx, "attempt-1", "member-0", testSessionNode(func(context.Context) (string, error) { return "", nil }))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "the rank-0 member has no node yet")
	})
	t.Run("when the group resource is gone", func(t *testing.T) {
		l, _ := testDiscovery(t)
		gone := fmt.Errorf("PodGroupSnapshot inference/pair: %w", ErrNoAttempt)
		_, err := l.Config(within(t), "attempt-1", "member-0", testSessionNode(func(context.Context) (string, error) { return "", gone }))
		require.ErrorIs(t, err, ErrNoAttempt)
	})
	t.Run("when the attempt ends after the node is known", func(t *testing.T) {
		unready := coordinatorPod("coordinator", "node-a", "10.0.0.5")
		unready.Status.Conditions[0].Status = corev1.ConditionFalse
		l, _ := testDiscovery(t, unready)
		calls := 0
		_, err := l.Config(within(t), "attempt-1", "member-0", testSessionNode(func(context.Context) (string, error) {
			calls++
			if calls == 1 {
				return "node-a", nil
			}
			return "", ErrNoAttempt
		}))
		require.ErrorIs(t, err, ErrNoAttempt)
		assert.Equal(t, 2, calls)
	})
	t.Run("when only another node has a ready coordinator", func(t *testing.T) {
		l, _ := testDiscovery(t, coordinatorPod("other", "node-b", "10.0.0.5"))
		calls := 0
		_, err := l.Config(within(t), "attempt-1", "member-0", testSessionNode(func(context.Context) (string, error) {
			calls++
			if calls == 1 {
				return "node-a", nil
			}
			return "", ErrNoAttempt
		}))
		require.ErrorIs(t, err, ErrNoAttempt)
		assert.Equal(t, 2, calls)
	})
	t.Run("when the attempt ends before the cache syncs", func(t *testing.T) {
		l, _ := newTestDiscovery(t)
		ready := coordinatorPod("coordinator", "node-a", "10.0.0.5")
		require.NoError(t, l.pods.GetStore().Add(ready))
		require.False(t, l.pods.HasSynced())
		calls := 0
		_, err := l.Config(within(t), "attempt-1", "member-0", testSessionNode(func(context.Context) (string, error) {
			calls++
			if calls == 1 {
				return "node-a", nil
			}
			return "", ErrNoAttempt
		}))
		require.ErrorIs(t, err, ErrNoAttempt)
		assert.Equal(t, 2, calls)
	})

	t.Run("not while a read of the group resource fails", func(t *testing.T) {
		l, _ := testDiscovery(t, coordinatorPod("coordinator-a", "node-a", "10.0.0.5"))
		var reads atomic.Int32
		cfg, err := l.Config(within(t), "attempt-1", "member-0", testSessionNode(func(context.Context) (string, error) {
			if reads.Add(1) < 3 {
				return "", errors.New("the API server is unavailable")
			}
			return "node-a", nil
		}))
		require.NoError(t, err)
		assertCoordinatorAddress(t, cfg.Locator, "10.0.0.5:4224")
	})
}

func TestDiscoveryReadsTheCAAndTheTokenOnEveryConnect(t *testing.T) {
	l, _ := testDiscovery(t, coordinatorPod("coordinator-a", "node-a", "10.0.0.5"))
	cfg, err := l.Config(within(t), "attempt-1", "member-0", testSessionNode(func(context.Context) (string, error) { return "node-a", nil }))
	require.NoError(t, err)

	_, err = cfg.RootCAs()
	require.ErrorIs(t, err, os.ErrNotExist, "a missing bundle fails only the handshake that needs it")
	_, err = cfg.Token()
	require.ErrorIs(t, err, os.ErrNotExist)

	first, second := testCertificate(t, "first"), testCertificate(t, "second")
	require.NoError(t, os.WriteFile(l.CAFile, first, 0o600))
	require.NoError(t, os.WriteFile(l.TokenFile, []byte("token-1\n"), 0o600))
	pool, err := cfg.RootCAs()
	require.NoError(t, err)
	assert.True(t, pool.Equal(certPool(t, first)))
	token, err := cfg.Token()
	require.NoError(t, err)
	assert.Equal(t, "token-1", token)

	require.NoError(t, os.WriteFile(l.CAFile, second, 0o600))
	require.NoError(t, os.WriteFile(l.TokenFile, []byte("token-2"), 0o600))
	pool, err = cfg.RootCAs()
	require.NoError(t, err)
	assert.True(t, pool.Equal(certPool(t, second)), "a replaced CA is trusted from the next connect on")
	token, err = cfg.Token()
	require.NoError(t, err)
	assert.Equal(t, "token-2", token, "a rotated token is presented from the next connect on")

	require.NoError(t, os.WriteFile(l.CAFile, []byte("not a certificate"), 0o600))
	require.NoError(t, os.WriteFile(l.TokenFile, []byte(" \n"), 0o600))
	_, err = cfg.RootCAs()
	require.ErrorContains(t, err, "holds no certificate")
	_, err = cfg.Token()
	require.EqualError(t, err, "the coordinator token is empty")
}

func TestDiscoveryDefaultsToTheChartsPaths(t *testing.T) {
	l, _ := testDiscovery(t)
	l.CAFile, l.TokenFile = "", ""
	cfg := l.config("attempt-1", "member-0", coordinatorPodLocator{})
	_, err := cfg.RootCAs()
	require.ErrorContains(t, err, CAFile)
	_, err = cfg.Token()
	require.ErrorContains(t, err, TokenFile)
}

func testCertificate(t *testing.T, name string) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func certPool(t *testing.T, bundle []byte) *x509.CertPool {
	t.Helper()
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(bundle))
	return pool
}

type testSessionNode func(context.Context) (string, error)

func (f testSessionNode) Node(ctx context.Context) (string, error) { return f(ctx) }
