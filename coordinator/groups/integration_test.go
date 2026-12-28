//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package groups

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/agentauth"
	"github.com/ai-dynamo/snapshot/coordinator/coordinatortest"
	"github.com/ai-dynamo/snapshot/coordinator/internal/testcert"
	"github.com/ai-dynamo/snapshot/coordinator/server"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// The tests run each node's coordinator, from coordinatortest, and a manager
// running Setup for it, against one envtest API server, which no operator
// runs against: each test writes the group resources' status itself. Every
// test names its own nodes, so no host serves another test's attempts.

var (
	restConfig *rest.Config
	scheme     = runtime.NewScheme()
	k8s        client.Client
)

// timeout bounds every wait for the hosts to act. A final attempt's session is
// looked at again every few seconds, which the longest waits cover.
const timeout = 20 * time.Second

func TestMain(m *testing.M) {
	ctrllog.SetLogger(logr.Discard())
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "api", "v1alpha1", "crds")},
		ErrorIfCRDPathMissing: true,
	}
	var err error
	if restConfig, err = env.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "start envtest: %v\n", err)
		os.Exit(1)
	}
	if k8s, err = client.New(restConfig, client.Options{Scheme: scheme}); err != nil {
		fmt.Fprintf(os.Stderr, "create the test client: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	if err := env.Stop(); err != nil {
		fmt.Fprintf(os.Stderr, "stop envtest: %v\n", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

// host is one node's test coordinator and its cache.
type host struct {
	node     string
	coord    *coordinatortest.Coordinator
	clock    *clocktesting.FakePassiveClock
	cache    client.Reader
	attempts *Attempts
}

// startHost runs NewAttempts and Setup for coord, the coordinator of node, in
// a manager of its own, configured by modify, with a fake clock that starts
// now, and stops the manager when the test ends.
func startHost(t *testing.T, node string, coord *coordinatortest.Coordinator,
	modify ...func(*manager.Options)) *host {
	t.Helper()
	mgr := newManager(t, modify...)
	h := newHost(t, mgr, node, coord)
	require.NoError(t, Setup(mgr, h.attempts, Config{Server: coord.Server, Node: node, Clock: h.clock}))
	run(t, mgr)
	require.Eventually(t, coord.Ready, timeout, 10*time.Millisecond)
	return h
}

// newHost registers the cache indexes without starting any workers.
func newHost(t *testing.T, mgr manager.Manager, node string, coord *coordinatortest.Coordinator) *host {
	t.Helper()
	attempts, err := NewAttempts(within(t), mgr)
	require.NoError(t, err)
	return &host{
		node: node, coord: coord, clock: clocktesting.NewFakePassiveClock(time.Now()),
		cache: mgr.GetCache(), attempts: attempts,
	}
}

// newManager returns a manager of the test's own, configured by modify.
func newManager(t *testing.T, modify ...func(*manager.Options)) manager.Manager {
	t.Helper()
	opts := manager.Options{
		Scheme:  scheme,
		Logger:  logr.Discard(),
		Cache:   cache.Options{ReaderFailOnMissingInformer: true},
		Metrics: metricsserver.Options{BindAddress: "0"},
		// Every host runs the same controller in one process.
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	}
	for _, m := range modify {
		m(&opts)
	}
	mgr, err := manager.New(restConfig, opts)
	require.NoError(t, err)
	return mgr
}

// run starts mgr, and stops it when the test ends.
func run(t *testing.T, mgr manager.Manager) {
	t.Helper()
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		stop()
		require.NoError(t, <-done)
	})
}

// TestNewAttemptsRegistersGroupInformers checks that strict cache reads
// work with NewAttempts alone, before Setup registers the controller's watches.
func TestNewAttemptsRegistersGroupInformers(t *testing.T) {
	ctx := within(t)
	mgr := newManager(t)
	_, err := NewAttempts(ctx, mgr)
	require.NoError(t, err)

	run(t, mgr)
	groupCache := mgr.GetCache()
	require.True(t, groupCache.WaitForCacheSync(ctx))

	for _, tt := range []struct {
		object    client.Object
		namespace string
	}{
		{&v1alpha1.PodGroupSnapshot{}, "default"},
		{&v1alpha1.PodGroupRestore{}, "default"},
		{&v1alpha1.PodGroupSnapshotContent{}, ""},
	} {
		key := client.ObjectKey{Namespace: tt.namespace, Name: "absent"}
		err := groupCache.Get(ctx, key, tt.object)
		require.True(t, err == nil || apierrors.IsNotFound(err), "read %T: %v", tt.object, err)
	}
}

// nodes returns n node names of the test's own.
func nodes(t *testing.T, n int) []string {
	name := strings.ToLower(regexp.MustCompile(`[^A-Za-z0-9]+`).ReplaceAllString(t.Name(), "-"))
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s-%d", name, i)
	}
	return out
}

// member is one member of a test's group: its ID and its node.
type member struct{ id, node string }

// createCapture creates a PodGroupSnapshot of members, in rank order, whose
// member PodSnapshots are pinned, so its attempt has member work, unless
// pinned is false. With finalizer, deleting it leaves it until the test
// removes the in-use finalizer.
func createCapture(t *testing.T, members []member, pinned, finalizer bool) *v1alpha1.PodGroupSnapshot {
	t.Helper()
	ctx := within(t)
	g := &v1alpha1.PodGroupSnapshot{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", GenerateName: "group-"},
		Spec:       v1alpha1.PodGroupSnapshotSpec{DeadlineSeconds: 600},
	}
	if finalizer {
		g.Finalizers = []string{v1alpha1.PodGroupInUseFinalizer}
	}
	for _, m := range members {
		g.Spec.Members = append(g.Spec.Members, v1alpha1.PodGroupSnapshotMember{ID: m.id,
			Source: v1alpha1.PodSnapshotSource{PodRef: &v1alpha1.PodReference{Name: "pod-" + m.id,
				UID: types.UID("pod-uid-" + m.id), Containers: []string{"main"}}}})
	}
	require.NoError(t, k8s.Create(ctx, g))
	for rank, m := range members {
		status := v1alpha1.PodGroupSnapshotMemberStatus{ID: m.id, Rank: int32(rank), SourcePod: newSourcePod(m.id, m.node),
			Phase: v1alpha1.CheckpointPhaseCheckpointing}
		if pinned {
			status.PodSnapshot = &v1alpha1.ObjectIdentity{Name: g.Name + "-" + m.id,
				UID: types.UID("podsnapshot-uid-" + m.id)}
		}
		g.Status.Members = append(g.Status.Members, status)
	}
	require.NoError(t, k8s.Status().Update(ctx, g))
	return g
}

// checkpointed makes every member of g Checkpointed, which makes its attempt
// final.
func checkpointed(t *testing.T, g *v1alpha1.PodGroupSnapshot) {
	t.Helper()
	for i := range g.Status.Members {
		g.Status.Members[i].Phase = v1alpha1.CheckpointPhaseCheckpointed
	}
	require.NoError(t, k8s.Status().Update(within(t), g))
}

// readySnapshot creates a Ready PodGroupSnapshot and its bound group content.
// The content lists ids in rank order. No node serves the capture attempt.
func readySnapshot(t *testing.T, ids []string) *v1alpha1.PodGroupSnapshot {
	t.Helper()
	members := make([]member, len(ids))
	for i, id := range ids {
		members[i] = member{id: id}
	}
	g := createCapture(t, members, true, false)
	content := newGroupContent("", ids...)
	content.Name = "podgroupsnapshotcontent-" + string(g.UID)
	ctx := within(t)
	require.NoError(t, k8s.Create(ctx, content))
	g.Status.BoundGroupContentRef = &v1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID}
	for i := range g.Status.Members {
		g.Status.Members[i].Phase = v1alpha1.CheckpointPhaseCheckpointed
	}
	meta.SetStatusCondition(&g.Status.Conditions, metav1.Condition{Type: v1alpha1.PodGroupConditionReady,
		Status: metav1.ConditionTrue, Reason: string(v1alpha1.CheckpointPhaseCheckpointed)})
	require.NoError(t, k8s.Status().Update(within(t), g))
	return g
}

// createRestore creates and forms a PodGroupRestore of snapshot. Its status
// lists the members in the given order and pins those with a known node.
func createRestore(t *testing.T, snapshot *v1alpha1.PodGroupSnapshot, members []member,
	opts ...func(*v1alpha1.PodGroupRestore)) *v1alpha1.PodGroupRestore {
	t.Helper()
	ctx := within(t)
	r := &v1alpha1.PodGroupRestore{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", GenerateName: "restore-"},
		Spec: v1alpha1.PodGroupRestoreSpec{
			SnapshotRef:             v1alpha1.ObjectIdentity{Name: snapshot.Name, UID: snapshot.UID},
			Selector:                metav1.LabelSelector{MatchLabels: map[string]string{"restore-group": "test"}},
			FormationTimeoutSeconds: 600,
			DeadlineSeconds:         600,
		},
	}
	for _, opt := range opts {
		opt(r)
	}
	require.NoError(t, k8s.Create(ctx, r))
	formed := metav1.Now()
	r.Status.FormedTime = &formed
	r.Status.GroupContentRef = snapshot.Status.BoundGroupContentRef.DeepCopy()
	meta.SetStatusCondition(&r.Status.Conditions, metav1.Condition{Type: v1alpha1.PodGroupConditionFormed,
		Status: metav1.ConditionTrue, Reason: v1alpha1.PodGroupReasonGroupFormed})
	for _, m := range members {
		status := restoreMember(m.id)
		if m.node != "" {
			status.NodeName = m.node
			status.Containers = []v1alpha1.PodGroupRestoreContainerStatus{{
				Name: "main", ContainerID: "containerd://" + m.id,
			}}
			status.TargetPodIP = "10.0.0.1"
			status.Phase = v1alpha1.RestorePhaseAdmitted
		}
		r.Status.Members = append(r.Status.Members, status)
	}
	require.NoError(t, k8s.Status().Update(ctx, r))
	return r
}

// withFinalizer gives a restore that createRestore creates the in-use
// finalizer, so deleting it leaves it until the test removes the finalizer.
func withFinalizer(r *v1alpha1.PodGroupRestore) {
	r.Finalizers = []string{v1alpha1.PodGroupInUseFinalizer}
}

// release removes the in-use finalizer from obj, so a deleted resource goes.
func release(t *testing.T, obj client.Object) {
	t.Helper()
	ctx := within(t)
	require.NoError(t, k8s.Get(ctx, client.ObjectKeyFromObject(obj), obj))
	patch := client.MergeFrom(obj.DeepCopyObject().(client.Object))
	obj.SetFinalizers(nil)
	require.NoError(t, k8s.Patch(ctx, obj, patch))
}

// awaitHeld waits until h's coordinator holds the session of uid, or no
// longer does.
func (h *host) awaitHeld(t *testing.T, uid types.UID, want bool) {
	t.Helper()
	require.Eventually(t, func() bool {
		holds := h.coord.State(uid) != server.SessionAbsent
		return holds == want
	}, timeout, 10*time.Millisecond, "the coordinator of %s holding the session of %s: want %t", h.node, uid, want)
}

// awaitSeen waits until h's cache shows the expected state of the attempt.
func (h *host) awaitSeen(t *testing.T, uid types.UID, seen func(*attempt) bool) {
	t.Helper()
	require.Eventually(t, func() bool {
		a, err := h.attempts.get(context.Background(), uid)
		return err == nil && seen(a)
	}, timeout, 10*time.Millisecond)
}

// reconcile runs one pass against the host's cache before a negative assertion.
func (h *host) reconcile(t *testing.T, req request) {
	t.Helper()
	r := &reconciler{attempts: h.attempts, server: h.coord.Server, node: h.node, clock: h.clock}
	_, err := r.Reconcile(within(t), req)
	require.NoError(t, err)
}

// requireNotHeld checks that h's coordinator holds no session for uid.
func (h *host) requireNotHeld(t *testing.T, uid types.UID) {
	t.Helper()
	require.Equal(t, server.SessionAbsent, h.coord.State(uid), "the coordinator of %s must not hold the session of %s",
		h.node, uid)
}

// connect connects member id of the attempt uid to h's coordinator, and closes
// it when the test ends.
func (h *host) connect(t *testing.T, uid types.UID, id string) coordinator.Session {
	t.Helper()
	s, err := coordinator.Connect(within(t), h.coord.Config(uid, id))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// awaitArrival waits until member of the attempt uid has arrived at the
// admitted barrier, as another member, peer, reads it over a plain NATS
// connection made the way package session defines. The connection closes when
// the test ends.
func (h *host) awaitArrival(t *testing.T, uid types.UID, member, peer string) {
	t.Helper()
	ctx := within(t)
	nc, err := nats.Connect("tls://"+h.coord.Addr().String(),
		nats.Secure(&tls.Config{RootCAs: h.coord.RootCAs, ServerName: "localhost", MinVersion: tls.VersionTLS12}),
		nats.TLSHandshakeFirst(),
		nats.UserInfo(session.UserName(string(uid), peer), ""),
		nats.Token(coordinatortest.Token),
		nats.CustomInboxPrefix(session.InboxPrefix(string(uid), peer)),
		nats.NoReconnect())
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	control, err := js.KeyValue(ctx, session.ControlBucket(string(uid)))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, err := control.Get(ctx, session.BarrierKey(session.BarrierAdmitted, member))
		return err == nil
	}, timeout, 10*time.Millisecond, "member %s arriving at the admitted barrier", member)
}

// awaitEnd waits until s's session has ended, and returns how.
func awaitEnd(t *testing.T, s coordinator.Session) error {
	t.Helper()
	select {
	case <-s.Done():
		return s.Err()
	case <-time.After(timeout):
		t.Fatal("the session did not end")
		return nil
	}
}

// within returns a context the test bounds its calls with.
func within(t *testing.T) context.Context {
	ctx, stop := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(stop)
	return ctx
}

// TestSessionNode covers where a session lives: on the coordinator of the
// node of its attempt's rank-0 member, once member work exists, and nowhere
// else. A capture takes its ranks from its spec, a restore from its content.
func TestSessionNode(t *testing.T) {
	names := nodes(t, 2)
	hosts := []*host{startHost(t, names[0], coordinatortest.StartUnready(t)), startHost(t, names[1], coordinatortest.StartUnready(t))}

	t.Run("a capture", func(t *testing.T) {
		g := createCapture(t, []member{{"a", names[1]}, {"b", names[0]}}, true, false)
		hosts[1].awaitHeld(t, g.UID, true)
		hosts[0].awaitSeen(t, g.UID, func(a *attempt) bool { return a.memberWork })
		hosts[0].reconcile(t, requestFor(snapshotKind, g))
		hosts[0].requireNotHeld(t, g.UID)
		assert.Equal(t, 1, hosts[1].connect(t, g.UID, "b").Rank())
	})

	t.Run("a restore", func(t *testing.T) {
		r := createRestore(t, readySnapshot(t, []string{"a", "b"}), []member{{"b", names[1]}, {"a", names[0]}})
		hosts[0].awaitHeld(t, r.UID, true)
		hosts[1].awaitSeen(t, r.UID, func(a *attempt) bool { return a.memberWork })
		hosts[1].reconcile(t, requestFor(restoreKind, r))
		hosts[1].requireNotHeld(t, r.UID)
		assert.Equal(t, 1, hosts[0].connect(t, r.UID, "b").Rank())
	})

	t.Run("no session before member work exists", func(t *testing.T) {
		g := createCapture(t, []member{{"a", names[0]}}, false, false)
		hosts[0].awaitSeen(t, g.UID, func(a *attempt) bool { return a.sessionNode == names[0] })
		hosts[0].reconcile(t, requestFor(snapshotKind, g))
		hosts[0].requireNotHeld(t, g.UID)
	})

	t.Run("member work before the rank-0 member's node is recorded", func(t *testing.T) {
		g := createCapture(t, []member{{"a", ""}, {"b", names[1]}}, true, false)
		hosts[0].awaitSeen(t, g.UID, func(a *attempt) bool { return a.memberWork })
		hosts[0].reconcile(t, requestFor(snapshotKind, g))
		hosts[0].requireNotHeld(t, g.UID)
		g.Status.Members[0].SourcePod = newSourcePod("a", names[0])
		require.NoError(t, k8s.Status().Update(within(t), g))
		hosts[0].awaitHeld(t, g.UID, true)
		hosts[1].awaitSeen(t, g.UID, func(a *attempt) bool { return a.sessionNode == names[0] })
		hosts[1].reconcile(t, requestFor(snapshotKind, g))
		hosts[1].requireNotHeld(t, g.UID)
	})
}

// TestHostOrder builds a host in the order the package doc gives, with the
// real agentauth.Authorizer reading the attempts as its Placement: an agent's
// Pod-bound token admits it for a member on its node, and only for one. Once
// the group is gone and its session removed, the member that reconnects with
// its epoch is admitted all the same, and learns that its session was lost.
func TestHostOrder(t *testing.T) {
	ctx := within(t)
	names := nodes(t, 2)
	node := names[0]
	const audience = "snapshot-coordinator"
	admin, err := kubernetes.NewForConfig(restConfig)
	require.NoError(t, err)
	ns, err := admin.CoreV1().Namespaces().Create(ctx,
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "snapshot-agents-"}}, metav1.CreateOptions{})
	require.NoError(t, err)
	agents := types.NamespacedName{Namespace: ns.Name, Name: "snapshot-agent"}
	_, err = admin.CoreV1().ServiceAccounts(agents.Namespace).Create(ctx,
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: agents.Name}}, metav1.CreateOptions{})
	require.NoError(t, err)
	agent, err := admin.CoreV1().Pods(agents.Namespace).Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "snapshot-agent-0"},
		Spec: corev1.PodSpec{ServiceAccountName: agents.Name, NodeName: node,
			Containers: []corev1.Container{{Name: "agent", Image: "agent"}}},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	token, err := admin.CoreV1().ServiceAccounts(agents.Namespace).CreateToken(ctx, agents.Name,
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{
			Audiences:         []string{audience},
			ExpirationSeconds: ptr.To[int64](600),
			BoundObjectRef: &authenticationv1.BoundObjectReference{
				Kind: "Pod", APIVersion: "v1", Name: agent.Name, UID: agent.UID,
			},
		}}, metav1.CreateOptions{})
	require.NoError(t, err)

	mgr := newManager(t)
	attempts, err := NewAttempts(ctx, mgr)
	require.NoError(t, err)
	auth, err := agentauth.New(ctx, agentauth.Config{
		Placement:      attempts,
		TokenReviews:   admin.AuthenticationV1().TokenReviews(),
		RESTConfig:     restConfig,
		Audience:       audience,
		ServiceAccount: agents,
	})
	require.NoError(t, err)
	roots, cert := testcert.New(t)
	srv, err := server.New(server.Config{
		Host:       "127.0.0.1",
		Port:       natsserver.RANDOM_PORT,
		TLS:        &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12},
		Authorizer: auth,
	})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, srv.Shutdown(context.Background())) })
	require.NoError(t, Setup(mgr, attempts, Config{Server: srv, Node: node}))
	run(t, mgr)
	require.Eventually(t, srv.Ready, timeout, 10*time.Millisecond)

	g := createCapture(t, []member{{"a", node}, {"b", names[1]}}, true, false)
	require.Eventually(t, func() bool {
		holds := srv.State(g.UID) != server.SessionAbsent
		return holds && srv.Ready()
	}, timeout, 10*time.Millisecond)
	link := newRelay(t, srv.Addr().String())
	cfg := coordinator.Config{
		Locator:    link,
		RootCAs:    func() (*x509.CertPool, error) { return roots, nil },
		ServerName: "localhost",
		Attempt:    string(g.UID),
		Member:     "a",
		Token:      func() (string, error) { return token.Status.Token, nil },
	}
	s, err := coordinator.Connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	assert.Equal(t, 0, s.Rank())

	cfg.Member = "b"
	refused, cancelRefused := context.WithTimeout(ctx, 2*time.Second)
	defer cancelRefused()
	_, err = coordinator.Connect(refused, cfg)
	require.ErrorIs(t, err, session.ErrForbidden, "the agent's token must not admit it for a member on another node")

	link.hold()
	require.NoError(t, k8s.Delete(ctx, g))
	require.Eventually(t, func() bool {
		holds := srv.State(g.UID) != server.SessionAbsent
		return !holds
	}, timeout, 10*time.Millisecond, "the session of a deleted group must be removed")
	link.release()
	require.ErrorIs(t, awaitEnd(t, s), session.ErrCoordinatorLost)
}

// relay forwards TCP connections to a coordinator, so a test can cut a
// member's connection and refuse its reconnects for a while, as a network
// fault would.
type relay struct {
	ln     net.Listener
	target atomic.Pointer[string]

	mu    sync.Mutex
	held  bool
	conns []net.Conn
}

// newRelay starts a relay to target, which stops when the test ends.
func newRelay(t *testing.T, target string) *relay {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	r := &relay{ln: ln}
	r.target.Store(&target)
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", *r.target.Load())
			if err != nil {
				_ = in.Close()
				continue
			}
			if !r.add(in, out) {
				_, _ = in.Close(), out.Close()
				continue
			}
			wg.Go(func() { _, _ = io.Copy(out, in); _ = out.Close() })
			wg.Go(func() { _, _ = io.Copy(in, out); _ = in.Close() })
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		r.hold()
		wg.Wait()
	})
	return r
}

// addr returns the address the relay listens on.
func (r *relay) Locate(context.Context) (string, error) { return r.addr(), nil }

func (r *relay) addr() string { return r.ln.Addr().String() }

// add records a forwarded connection's two ends, unless the relay is held.
func (r *relay) add(in, out net.Conn) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.held {
		return false
	}
	r.conns = append(r.conns, in, out)
	return true
}

// hold closes every connection the relay forwards, and refuses new ones until
// release.
func (r *relay) hold() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.held = true
	for _, c := range r.conns {
		_ = c.Close()
	}
	r.conns = nil
}

// release forwards new connections again.
func (r *relay) release() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.held = false
}

// visibleLabel marks a group content that hideGroupContents lets into the cache.
const visibleLabel = "groups.coordinator.test/visible"

// hideGroupContents hides group content from cache reads and watches until
// the test marks it visible.
func hideGroupContents(opts *manager.Options) {
	opts.Cache.ByObject = map[client.Object]cache.ByObject{
		&v1alpha1.PodGroupSnapshotContent{}: {Label: labels.SelectorFromSet(labels.Set{visibleLabel: "true"})},
	}
}

// TestRestoreAndGroupContentOrder covers independent informer ordering. A
// group-content event wakes a formed, pinned restore without a restore update.
func TestRestoreAndGroupContentOrder(t *testing.T) {
	names := nodes(t, 2)
	members := func(node string) []member { return []member{{"a", node}, {"b", node}} }

	t.Run("the content shows first", func(t *testing.T) {
		snapshot := readySnapshot(t, []string{"a", "b"})
		h := startHost(t, names[0], coordinatortest.StartUnready(t))
		key := client.ObjectKey{Name: snapshot.Status.BoundGroupContentRef.Name}
		ctx := within(t)
		require.Eventually(t, func() bool {
			return h.cache.Get(ctx, key, &v1alpha1.PodGroupSnapshotContent{}) == nil
		}, timeout, 10*time.Millisecond, "content must be cached before the restore is created")
		r := createRestore(t, snapshot, members(names[0]))
		t.Cleanup(func() { assert.NoError(t, client.IgnoreNotFound(k8s.Delete(context.Background(), r))) })
		h.awaitHeld(t, r.UID, true)
	})

	t.Run("the restore shows first", func(t *testing.T) {
		snapshot := readySnapshot(t, []string{"a", "b"})
		key := client.ObjectKey{Name: snapshot.Status.BoundGroupContentRef.Name}
		probe := &contentReadProbe{key: key}
		h := startHost(t, names[1], coordinatortest.StartUnready(t), hideGroupContents, probe.wrap)
		r := createRestore(t, snapshot, members(names[1]))
		t.Cleanup(func() { assert.NoError(t, client.IgnoreNotFound(k8s.Delete(context.Background(), r))) })
		ctx := within(t)
		require.Eventually(t, func() bool { return probe.worker.missing.Load() > 0 },
			timeout, 10*time.Millisecond, "no restore reconcile observed the missing content")
		require.Equal(t, server.SessionAbsent, h.coord.State(r.UID))
		content := &v1alpha1.PodGroupSnapshotContent{}

		require.NoError(t, k8s.Get(ctx, key, content))
		patch := client.MergeFrom(content.DeepCopy())
		content.Labels = map[string]string{visibleLabel: "true"}
		require.NoError(t, k8s.Patch(ctx, content, patch))
		h.awaitHeld(t, r.UID, true)
	})
}

// TestDeletion covers a group resource of either kind whose deletion starts:
// its session is cancelled before every member has arrived at the admitted
// barrier, kept open afterwards, and removed once the resource is gone.
func TestDeletion(t *testing.T) {
	names := nodes(t, 1)
	h := startHost(t, names[0], coordinatortest.StartUnready(t))
	deleting := func(a *attempt) bool { return a.deleting }

	t.Run("before the admitted barrier completes, the session is cancelled", func(t *testing.T) {
		ctx := within(t)
		g := createCapture(t, []member{{"a", names[0]}, {"b", names[0]}}, true, true)
		h.awaitHeld(t, g.UID, true)
		a, b := h.connect(t, g.UID, "a"), h.connect(t, g.UID, "b")
		arrived := make(chan error, 1)
		go func() { arrived <- a.Barrier(ctx, session.BarrierAdmitted) }()
		require.NoError(t, k8s.Delete(ctx, g))
		require.ErrorIs(t, <-arrived, &session.AbortError{Reason: session.ReasonCancelled})
		require.ErrorIs(t, awaitEnd(t, b), &session.AbortError{Reason: session.ReasonCancelled})

		release(t, g)
		h.awaitHeld(t, g.UID, false)
	})

	t.Run("once it has completed, the session stays open", func(t *testing.T) {
		ctx := within(t)
		g := createCapture(t, []member{{"a", names[0]}, {"b", names[0]}}, true, true)
		h.awaitHeld(t, g.UID, true)
		a, b := h.connect(t, g.UID, "a"), h.connect(t, g.UID, "b")
		arrived := make(chan error, 1)
		go func() { arrived <- a.Barrier(ctx, session.BarrierAdmitted) }()
		require.NoError(t, b.Barrier(ctx, session.BarrierAdmitted))
		require.NoError(t, <-arrived)
		require.NoError(t, k8s.Delete(ctx, g))
		h.awaitSeen(t, g.UID, deleting)
		h.reconcile(t, requestFor(snapshotKind, g))
		h.requireOpen(t, g.UID)

		release(t, g)
		h.awaitHeld(t, g.UID, false)
		require.Error(t, awaitEnd(t, a), "a member learns that its session is gone")
	})

	t.Run("a restore, before the admitted barrier completes", func(t *testing.T) {
		ctx := within(t)
		r := createRestore(t, readySnapshot(t, []string{"a", "b"}), []member{{"a", names[0]}, {"b", names[0]}}, withFinalizer)
		h.awaitHeld(t, r.UID, true)
		a, b := h.connect(t, r.UID, "a"), h.connect(t, r.UID, "b")
		arrived := make(chan error, 1)
		go func() { arrived <- a.Barrier(ctx, session.BarrierAdmitted) }()
		require.NoError(t, k8s.Delete(ctx, r))
		require.ErrorIs(t, <-arrived, &session.AbortError{Reason: session.ReasonCancelled})
		require.ErrorIs(t, awaitEnd(t, b), &session.AbortError{Reason: session.ReasonCancelled})
		h.awaitSeen(t, r.UID, deleting)
		holds := h.coord.State(r.UID) != server.SessionAbsent
		require.True(t, holds, "the session of a restore still being deleted is kept")

		release(t, r)
		h.awaitHeld(t, r.UID, false)
	})
}

func startupEndsDeletingWork(t *testing.T) {
	for _, tt := range []struct {
		name   string
		create func(*testing.T, []member) client.Object
	}{
		{"snapshot", func(t *testing.T, pair []member) client.Object {
			return createCapture(t, pair, true, true)
		}},
		{"restore", func(t *testing.T, pair []member) client.Object {
			return createRestore(t, readySnapshot(t, []string{"a", "b"}), pair, withFinalizer)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			node := nodes(t, 1)[0]
			pair := []member{{"a", node}, {"b", node}}
			group := tt.create(t, pair)
			require.NoError(t, k8s.Delete(within(t), group))
			h := startHost(t, node, coordinatortest.StartUnready(t))
			h.awaitHeld(t, group.GetUID(), true)
			for _, m := range pair {
				err := awaitEnd(t, h.connect(t, group.GetUID(), m.id))
				require.ErrorIs(t, err, &session.AbortError{Reason: session.ReasonCancelled})
			}
			release(t, group)
			h.awaitHeld(t, group.GetUID(), false)
		})
	}
}

// TestMemberFailed covers a group resource of either kind whose status shows
// a Failed member: before every member has arrived at the admitted barrier,
// its session preserves attempt-wide reasons and reports other failures as
// Refused. Peers learn the reason at once; after the barrier it stays open.
func TestMemberFailed(t *testing.T) {
	names := nodes(t, 1)
	h := startHost(t, names[0], coordinatortest.StartUnready(t))
	pair := []member{{"a", names[0]}, {"b", names[0]}}
	// admit makes member a of the attempt uid wait at the admitted barrier,
	// and returns once its arrival is recorded.
	admit := func(t *testing.T, uid types.UID) <-chan error {
		a := h.connect(t, uid, "a")
		arrived := make(chan error, 1)
		go func() { arrived <- a.Barrier(within(t), session.BarrierAdmitted) }()
		h.awaitArrival(t, uid, "a", "b")
		return arrived
	}

	t.Run("a capture, before the admitted barrier completes", func(t *testing.T) {
		g := createCapture(t, pair, true, false)
		h.awaitHeld(t, g.UID, true)
		arrived := admit(t, g.UID)
		g.Status.Members[1].Phase = v1alpha1.CheckpointPhaseFailed
		g.Status.Members[1].Reason = v1alpha1.ReasonPodSnapshotDeleted
		require.NoError(t, k8s.Status().Update(within(t), g))
		require.ErrorIs(t, <-arrived, &session.AbortError{Reason: session.ReasonRefused})
	})

	t.Run("a restore, before the admitted barrier completes", func(t *testing.T) {
		r := createRestore(t, readySnapshot(t, []string{"a", "b"}), pair)
		h.awaitHeld(t, r.UID, true)
		arrived := admit(t, r.UID)
		r.Status.Members[1].Phase = v1alpha1.RestorePhaseFailed
		r.Status.Members[1].Reason = v1alpha1.PodGroupReasonTargetPodDeleted
		require.NoError(t, k8s.Status().Update(within(t), r))
		require.ErrorIs(t, <-arrived, &session.AbortError{Reason: session.ReasonRefused})
	})

	for _, reason := range []string{
		session.ReasonDeadlineExceeded, session.ReasonCoordinatorLost, session.ReasonCancelled,
	} {
		t.Run("a capture with group reason "+reason, func(t *testing.T) {
			g := createCapture(t, pair, true, false)
			h.awaitHeld(t, g.UID, true)
			arrived := admit(t, g.UID)
			g.Status.Members[1].Phase = v1alpha1.CheckpointPhaseFailed
			g.Status.Members[1].Reason = reason
			require.NoError(t, k8s.Status().Update(within(t), g))
			require.ErrorIs(t, <-arrived, &session.AbortError{Reason: reason})
		})
		t.Run("a restore with group reason "+reason, func(t *testing.T) {
			r := createRestore(t, readySnapshot(t, []string{"a", "b"}), pair)
			h.awaitHeld(t, r.UID, true)
			arrived := admit(t, r.UID)
			r.Status.Members[1].Phase = v1alpha1.RestorePhaseFailed
			r.Status.Members[1].Reason = reason
			require.NoError(t, k8s.Status().Update(within(t), r))
			require.ErrorIs(t, <-arrived, &session.AbortError{Reason: reason})
		})
	}

	t.Run("once it has completed, the session stays open", func(t *testing.T) {
		g := createCapture(t, pair, true, false)
		h.awaitHeld(t, g.UID, true)
		arrived := admit(t, g.UID)
		require.NoError(t, h.connect(t, g.UID, "b").Barrier(within(t), session.BarrierAdmitted))
		require.NoError(t, <-arrived)
		g.Status.Members[1].Phase = v1alpha1.CheckpointPhaseFailed
		g.Status.Members[1].Reason = v1alpha1.ReasonPodSnapshotDeleted
		require.NoError(t, k8s.Status().Update(within(t), g))
		h.awaitSeen(t, g.UID, func(a *attempt) bool { return a.failureReason != "" })
		h.reconcile(t, requestFor(snapshotKind, g))
		h.requireOpen(t, g.UID)
	})
}

// TestRemoval covers removing the session of a deleted group resource.
func TestRemoval(t *testing.T) {
	names := nodes(t, 1)
	h := startHost(t, names[0], coordinatortest.StartUnready(t))
	g := createCapture(t, []member{{"a", names[0]}}, true, false)
	h.awaitHeld(t, g.UID, true)
	require.NoError(t, k8s.Delete(within(t), g))
	h.awaitHeld(t, g.UID, false)
}

// TestFinal covers a final attempt's session, which is removed once it has
// ended, or at the attempt's deadline, as the host's clock measures it. A
// restore is final once its members are released, and its session stays open
// until they leave.
func TestFinal(t *testing.T) {
	names := nodes(t, 1)
	h := startHost(t, names[0], coordinatortest.StartUnready(t))

	t.Run("once its session has ended", func(t *testing.T) {
		ctx := within(t)
		g := createCapture(t, []member{{"a", names[0]}, {"b", names[0]}}, true, false)
		h.awaitHeld(t, g.UID, true)
		members := []coordinator.Session{h.connect(t, g.UID, "a"), h.connect(t, g.UID, "b")}
		checkpointed(t, g)
		h.awaitSeen(t, g.UID, func(a *attempt) bool { return a.final })
		h.reconcile(t, requestFor(snapshotKind, g))
		h.requireOpen(t, g.UID)
		for _, s := range members {
			require.NoError(t, s.Leave(ctx))
		}
		h.awaitHeld(t, g.UID, false)
	})

	t.Run("at its deadline", func(t *testing.T) {
		names := nodes(t, 1)
		h := startHost(t, names[0], coordinatortest.StartUnready(t))
		g := createCapture(t, []member{{"a", names[0]}}, true, false)
		h.awaitHeld(t, g.UID, true)
		h.connect(t, g.UID, "a")
		checkpointed(t, g)
		h.awaitSeen(t, g.UID, func(a *attempt) bool { return a.final })
		h.reconcile(t, requestFor(snapshotKind, g))
		h.requireOpen(t, g.UID)
		h.clock.SetTime(g.CreationTimestamp.Add(time.Duration(g.Spec.DeadlineSeconds) * time.Second))
		h.awaitHeld(t, g.UID, false)
	})

	t.Run("a restore, once its session has ended", func(t *testing.T) {
		ctx := within(t)
		r := createRestore(t, readySnapshot(t, []string{"a", "b"}), []member{{"a", names[0]}, {"b", names[0]}})
		h.awaitHeld(t, r.UID, true)
		members := []coordinator.Session{h.connect(t, r.UID, "a"), h.connect(t, r.UID, "b")}
		for i := range r.Status.Members {
			r.Status.Members[i].Phase = v1alpha1.RestorePhaseReleased
		}
		require.NoError(t, k8s.Status().Update(ctx, r))
		h.awaitSeen(t, r.UID, func(a *attempt) bool { return a.final })
		h.reconcile(t, requestFor(restoreKind, r))
		h.requireOpen(t, r.UID)
		for _, s := range members {
			require.NoError(t, s.Leave(ctx))
		}
		h.awaitHeld(t, r.UID, false)
	})
}

// TestRestoreOutlivesSnapshotAndContent covers the members' post-release
// rendezvous after the snapshot and its group content are gone.
func TestRestoreOutlivesSnapshotAndContent(t *testing.T) {
	names := nodes(t, 1)
	h := startHost(t, names[0], coordinatortest.StartUnready(t))
	ctx := within(t)
	snapshot := readySnapshot(t, []string{"a", "b"})
	r := createRestore(t, snapshot, []member{{"a", names[0]}, {"b", names[0]}})
	h.awaitHeld(t, r.UID, true)
	a, b := h.connect(t, r.UID, "a"), h.connect(t, r.UID, "b")
	for i := range r.Status.Members {
		r.Status.Members[i].Phase = v1alpha1.RestorePhaseReleased
	}
	require.NoError(t, k8s.Status().Update(ctx, r))
	require.NoError(t, k8s.Delete(ctx, snapshot))
	key := client.ObjectKey{Name: r.Status.GroupContentRef.Name}
	content := &v1alpha1.PodGroupSnapshotContent{ObjectMeta: metav1.ObjectMeta{Name: key.Name}}
	require.NoError(t, k8s.Delete(ctx, content))
	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(h.cache.Get(ctx, key, &v1alpha1.PodGroupSnapshotContent{}))
	}, timeout, 10*time.Millisecond)
	h.awaitSeen(t, r.UID, func(a *attempt) bool { return a.final })
	h.reconcile(t, requestFor(restoreKind, r))
	h.requireOpen(t, r.UID)
	for _, member := range []string{"a", "b"} {
		node, found, err := h.attempts.MemberNode(ctx, r.UID, member)
		require.NoError(t, err)
		assert.True(t, found)
		assert.Equal(t, names[0], node)
	}

	require.NoError(t, a.Library().Insert(ctx, "nccl-id", []byte("id")))
	value, err := b.Library().Get(ctx, "nccl-id", time.Second)
	require.NoError(t, err)
	assert.Equal(t, []byte("id"), value, "the released members rendezvous through the session")
	for _, s := range []coordinator.Session{a, b} {
		require.NoError(t, s.Leave(ctx))
	}
	h.awaitHeld(t, r.UID, false)
}

// requireOpen checks that h's coordinator still holds a live session for uid.
func (h *host) requireOpen(t *testing.T, uid types.UID) {
	t.Helper()
	require.Equal(t, server.SessionLive, h.coord.State(uid), "the session of %s must stay open", uid)
}

// TestStartupSessionPlan exercises the startup contract using the same host
// fixture and API server as the regular reconciliation scenarios.
func TestStartupSessionPlan(t *testing.T) {
	for _, tt := range []struct {
		name string
		run  func(*testing.T)
	}{
		{"startup opens unfinished work before readiness", startupReopensWork},
		{"a joined member fences the reopened session", startupFencesJoinedMember},
		{"capacity retry opens the session", startupRetriesSession},
		{"content read retry opens the session", startupRetriesAfterContentRead},
		{"work that starts later opens a live session", workStartsAfterStartup},
		{"deleting work at startup gets Cancelled", startupEndsDeletingWork},
		{"new work with a failed member opens ended", memberFailsBeforeOpen},
	} {
		t.Run(tt.name, tt.run)
	}
}

// startupReopensWork checks that startup opens unfinished work on its
// rank-zero node before admission. No controller worker can open a session.
func startupReopensWork(t *testing.T) {
	names := nodes(t, 2)
	here := names[0]
	served := []types.UID{
		createCapture(t, []member{{"a", here}, {"b", names[1]}}, true, false).UID,
		createRestore(t, readySnapshot(t, []string{"a", "b"}), []member{{"b", names[1]}, {"a", here}}).UID,
	}
	final := createCapture(t, []member{{"a", here}}, true, false)
	checkpointed(t, final)
	others := []types.UID{
		final.UID,
		createCapture(t, []member{{"a", names[1]}, {"b", here}}, true, false).UID,
		createCapture(t, []member{{"a", here}}, false, false).UID,
	}

	logs := &logLines{}
	coord := coordinatortest.StartUnready(t, func(cfg *server.Config) { cfg.Log = logs.logger() })
	mgr := newManager(t)
	h := newHost(t, mgr, here, coord)
	s := &startup{
		cache:      mgr.GetCache(),
		reconciler: &reconciler{attempts: h.attempts, server: h.coord.Server, node: h.node, clock: h.clock},
		log:        logr.Discard(),
	}
	run(t, mgr)
	require.NoError(t, s.Start(within(t)))
	require.True(t, coord.Ready())
	for _, uid := range served {
		require.Equal(t, server.SessionLive, coord.State(uid))
		member := h.connect(t, uid, "a")
		require.NoError(t, member.Snapshot().Insert(within(t), "startup", []byte("joined")))
	}
	for _, uid := range others {
		h.requireNotHeld(t, uid)
	}
	lines := logs.all()
	ready := slices.IndexFunc(lines, func(l string) bool { return strings.Contains(l, "Coordinator ready") })
	require.GreaterOrEqual(t, ready, 0)
	for _, uid := range served {
		opened := slices.IndexFunc(lines, func(l string) bool {
			return strings.Contains(l, "Session opened") && strings.Contains(l, string(uid))
		})
		assert.True(t, opened >= 0 && opened < ready, "the session of %s must open before the coordinator is ready",
			uid)
	}
}

// startupFencesJoinedMember uses the real client to reconnect after the
// replacement has recreated the session but before anyone else joins it.
func startupFencesJoinedMember(t *testing.T) {
	ctx := within(t)
	node := nodes(t, 1)[0]
	group := createCapture(t, []member{{"a", node}}, true, false)
	previous := coordinatortest.Start(t)
	require.NoError(t, previous.Ensure(ctx, captureAttempt(group).spec))
	link := newRelay(t, previous.Addr().String())
	var roots atomic.Pointer[x509.CertPool]
	roots.Store(previous.RootCAs)
	cfg := previous.Config(group.UID, "a")
	cfg.Locator = link
	cfg.RootCAs = func() (*x509.CertPool, error) { return roots.Load(), nil }
	member, err := coordinator.Connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, member.Close()) })
	link.hold()
	require.NoError(t, previous.Shutdown(ctx))

	replacement := coordinatortest.StartUnready(t)
	h := startHost(t, node, replacement)
	require.Equal(t, server.SessionLive, replacement.State(group.UID))
	address := replacement.Addr().String()
	link.target.Store(&address)
	roots.Store(replacement.RootCAs)
	link.release()

	require.ErrorIs(t, awaitEnd(t, member), session.ErrCoordinatorLost)
	require.Equal(t, server.SessionEnded, replacement.State(group.UID))
	require.ErrorIs(t, awaitEnd(t, h.connect(t, group.UID, "a")), session.ErrCoordinatorLost)
}

// startupRetriesSession gives the file store room for only one control
// bucket, then deletes the first attempt so the second can be retried.
func startupRetriesSession(t *testing.T) {
	here := nodes(t, 1)[0]
	members := make([]member, session.MaxMembers)
	for i := range members {
		members[i] = member{id: fmt.Sprintf("m%d", i), node: here}
	}
	groups := make([]*v1alpha1.PodGroupSnapshot, 2)
	for i := range groups {
		g := createCapture(t, members, true, false)
		// Another run of the test serves the same node, and must not find it.
		t.Cleanup(func() { assert.NoError(t, client.IgnoreNotFound(k8s.Delete(context.Background(), g))) })
		groups[i] = g
	}

	// Both data reservations fit in memory. The file store fits one control bucket.
	coord := coordinatortest.StartUnready(t, func(cfg *server.Config) {
		cfg.MaxBytes, cfg.MaxValue = server.ControlBytes(session.MaxMembers), session.MaxLibraryValue
		cfg.MemberBytes, cfg.MaxLibraryKeys = 4<<10, 8
	})
	logs := &logLines{}
	h := startHost(t, here, coord, func(opts *manager.Options) { opts.Logger = logs.logger() })
	require.Eventually(t, coord.Ready, timeout, 10*time.Millisecond)
	held := slices.IndexFunc(groups, func(g *v1alpha1.PodGroupSnapshot) bool {
		holds := coord.State(g.UID) != server.SessionAbsent
		return holds
	})
	require.GreaterOrEqual(t, held, 0, "the coordinator must hold one of the sessions")
	require.Equal(t, server.SessionLive, coord.State(groups[held].UID))
	waiting := groups[1-held]
	// The file store has room for one control bucket only.
	holds := coord.State(waiting.UID) != server.SessionAbsent
	require.False(t, holds, "the coordinator must not hold the other session")

	// Wait for a controller reconcile, which carries reconcileID. Startup
	// can also log a capacity wait but the controller schedules the retry.
	attemptLog := fmt.Sprintf(`"attempt"=%q`, waiting.UID)
	require.Eventually(t, func() bool {
		return slices.ContainsFunc(logs.all(), func(line string) bool {
			return strings.Contains(line, "Waiting for room to open the session") &&
				strings.Contains(line, attemptLog) && strings.Contains(line, `"reconcileID"=`)
		})
	}, timeout, 10*time.Millisecond, "the controller must schedule a retry before room frees")

	require.NoError(t, k8s.Delete(within(t), groups[held]))
	h.awaitHeld(t, waiting.UID, true)
	require.NoError(t, h.connect(t, waiting.UID, members[0].id).Err())
}

// contentReadProbe records reads of one group content and can hold a
// failure until the worker has taken its retry path.
type contentReadProbe struct {
	cache.Cache
	key       client.ObjectKey
	fail      atomic.Bool
	nonWorker contentReadCounts
	worker    contentReadCounts
}

type contentReadCounts struct {
	reads, failures, missing atomic.Int32
}

func (p *contentReadProbe) wrap(opts *manager.Options) {
	opts.NewCache = func(cfg *rest.Config, options cache.Options) (cache.Cache, error) {
		c, err := cache.New(cfg, options)
		if err != nil {
			return nil, err
		}
		p.Cache = c
		return p, nil
	}
}

func (p *contentReadProbe) Get(
	ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption,
) error {
	if _, isContent := obj.(*v1alpha1.PodGroupSnapshotContent); !isContent || key != p.key {
		return p.Cache.Get(ctx, key, obj, opts...)
	}
	counts := &p.nonWorker
	if controller.ReconcileIDFromContext(ctx) != "" {
		counts = &p.worker
	}
	counts.reads.Add(1)
	if p.fail.Load() {
		counts.failures.Add(1)
		return errors.New("group content temporarily unavailable")
	}
	err := p.Cache.Get(ctx, key, obj, opts...)
	if apierrors.IsNotFound(err) {
		counts.missing.Add(1)
	}
	return err
}

func startupRetriesAfterContentRead(t *testing.T) {
	node := nodes(t, 1)[0]
	content := readySnapshot(t, []string{"a", "b"})
	restore := createRestore(t, content, []member{{"a", node}, {"b", node}})
	t.Cleanup(func() { assert.NoError(t, client.IgnoreNotFound(k8s.Delete(context.Background(), restore))) })
	probe := &contentReadProbe{key: client.ObjectKey{Name: restore.Status.GroupContentRef.Name}}
	probe.fail.Store(true)
	coord := coordinatortest.StartUnready(t)
	h := startHost(t, node, coord, probe.wrap)
	require.EqualValues(t, 1, probe.nonWorker.reads.Load(), "only the startup pass reads outside a reconcile")
	require.EqualValues(t, 1, probe.nonWorker.failures.Load(), "the startup read failed")
	require.Equal(t, server.SessionAbsent, coord.State(restore.UID))
	require.Eventually(t, func() bool { return probe.worker.failures.Load() > 0 },
		timeout, 10*time.Millisecond, "no worker reconcile retried the failed content read")
	probe.fail.Store(false)
	h.awaitHeld(t, restore.UID, true)
	peer := h.connect(t, restore.UID, "b")
	require.NoError(t, peer.Err())
	require.Equal(t, 1, peer.Rank())
}

func memberFailsBeforeOpen(t *testing.T) {
	node := nodes(t, 1)[0]
	h := startHost(t, node, coordinatortest.StartUnready(t))
	group := createCapture(t, []member{{"a", node}, {"b", node}}, false, false)
	for i := range group.Status.Members {
		id := group.Status.Members[i].ID
		group.Status.Members[i].PodSnapshot = &v1alpha1.ObjectIdentity{
			Name: group.Name + "-" + id, UID: types.UID("podsnapshot-uid-" + id),
		}
	}
	group.Status.Members[1].Phase = v1alpha1.CheckpointPhaseFailed
	group.Status.Members[1].Reason = v1alpha1.ReasonPodSnapshotDeleted
	require.NoError(t, k8s.Status().Update(within(t), group), "member work and failure in one change")
	h.awaitHeld(t, group.UID, true)
	require.ErrorIs(t, awaitEnd(t, h.connect(t, group.UID, "a")), &session.AbortError{Reason: session.ReasonRefused})
}

func workStartsAfterStartup(t *testing.T) {
	node := nodes(t, 1)[0]
	group := createCapture(t, []member{{"a", node}}, false, false)
	coord := coordinatortest.StartUnready(t)
	h := startHost(t, node, coord)
	assert.Equal(t, server.SessionAbsent, coord.State(group.UID))
	group.Status.Members[0].PodSnapshot = &v1alpha1.ObjectIdentity{Name: group.Name + "-a", UID: "work-a"}
	require.NoError(t, k8s.Status().Update(within(t), group))
	h.awaitHeld(t, group.UID, true)
	require.Equal(t, server.SessionLive, coord.State(group.UID))
	require.NoError(t, h.connect(t, group.UID, "a").Err())
}

// logLines records every log line.
type logLines struct {
	mu    sync.Mutex
	lines []string
}

func (l *logLines) logger() logr.Logger {
	return funcr.New(func(prefix, args string) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.lines = append(l.lines, prefix+" "+args)
	}, funcr.Options{})
}

func (l *logLines) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.lines)
}
