//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package host

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/internal/testcert"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/go-logr/logr"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// The test runs Run against an envtest API server, which no operator runs
// against: it writes the group resources' status itself. The coordinator acts
// as its own ServiceAccount, by impersonation. The test grants read access
// to pod group resources and permission to create TokenReviews, as in the
// chart's coordinator-rbac.yaml.

const (
	node      = "node-0"
	otherNode = "node-1"
	audience  = "snapshot-coordinator"

	// timeout bounds every wait for the coordinator to act. certwatcher also
	// reads the certificate every 10 s, should it miss a change.
	timeout = 30 * time.Second
)

var (
	agents             = types.NamespacedName{Namespace: "snapshot-system", Name: "snapshot-agent"}
	coordinatorAccount = types.NamespacedName{Namespace: agents.Namespace, Name: "snapshot-coordinator"}
)

type fixedCoordinatorAddress string

func (a fixedCoordinatorAddress) Locate(context.Context) (string, error) {
	return string(a), nil
}

// TestRun runs a coordinator on node-0 from its start to its end: readiness,
// the sessions' store in the temporary directory, a client limited to TLS 1.2
// refused, an agent admitted for the member on its node only, a session
// cancelled by its resource's deletion, a rotated certificate, and the
// shutdown, which removes the store.
func TestRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	k := startCluster(t)
	token := k.agentToken(t)
	served := k.createCapture(t, false, member{"a", node}, member{"b", otherNode})

	roots, cert := testcert.New(t)
	dir := t.TempDir()
	writeCert(t, dir, cert)
	port, healthPort := freePort(t), freePort(t)
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	health := net.JoinHostPort("127.0.0.1", strconv.Itoa(healthPort))
	holdMetricsPort(t)
	logs := &logLines{}
	r := start(t, Config{
		RESTConfig:     k.coordinatorConfig(),
		Node:           node,
		ServiceAccount: agents,
		Audience:       audience,
		Host:           "127.0.0.1",
		Port:           port,
		HealthPort:     healthPort,
		TLSDir:         dir,
		Log:            logs.logger(),
	})
	store := filepath.Join(os.TempDir(), "snapshot-coordinator")
	// connect connects an agent as member of the attempt uid, within timeout,
	// and closes the session when the test ends, not the step.
	connect := func(ctx context.Context, uid types.UID, member string) (coordinator.Session, error) {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		s, err := coordinator.Connect(ctx, coordinator.Config{
			Locator:    fixedCoordinatorAddress(addr),
			RootCAs:    func() (*x509.CertPool, error) { return roots, nil },
			ServerName: "localhost",
			Attempt:    string(uid),
			Member:     member,
			Token:      func() (string, error) { return token, nil },
		})
		if err == nil {
			t.Cleanup(func() { _ = s.Close() })
		}
		return s, err
	}
	// Each step needs the ones before it, so the first to fail ends the test.
	step := func(name string, f func(t *testing.T)) {
		t.Helper()
		if !t.Run(name, f) {
			t.FailNow()
		}
	}

	step("readiness waits for the startup to ensure the sessions", func(t *testing.T) {
		poll(t, "liveness", func() bool {
			r.requireRunning(t)
			return probe(health, "/healthz") == http.StatusOK
		})
		// Until the ServiceAccount may list the group resources, the cache
		// cannot sync, so the startup cannot ensure the sessions.
		for end := time.Now().Add(time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
			require.Equal(t, http.StatusOK, probe(health, "/healthz"), "liveness")
			require.NotEqual(t, http.StatusOK, probe(health, "/readyz"), "readiness")
		}
		k.grantRBAC(t)
		poll(t, "readiness", func() bool {
			r.requireRunning(t)
			require.Equal(t, http.StatusOK, probe(health, "/healthz"), "liveness")
			return probe(health, "/readyz") == http.StatusOK
		})
		isReadyLog := func(l string) bool { return strings.Contains(l, "Coordinator ready") }
		poll(t, "readiness log", func() bool { return slices.ContainsFunc(logs.all(), isReadyLog) })
		lines := logs.all()
		ready := slices.IndexFunc(lines, isReadyLog)
		opened := slices.IndexFunc(lines, func(l string) bool {
			return strings.Contains(l, "Session opened") && strings.Contains(l, string(served.UID))
		})
		require.True(t, opened >= 0 && opened < ready, "the session must open before the coordinator is ready")
	})

	step("the sessions' store is in the temporary directory", func(t *testing.T) {
		entries, err := os.ReadDir(store)
		require.NoError(t, err)
		assert.NotEmpty(t, entries)
	})

	step("no metrics port", func(t *testing.T) {
		// A manager that served metrics would have failed to start on the
		// default metrics address, which holdMetricsPort makes unavailable.
		r.requireRunning(t)
	})

	step("a client limited to TLS 1.2 is refused", func(t *testing.T) {
		nc, err := nats.Connect("tls://"+addr, nats.NoReconnect(), nats.Timeout(time.Second),
			nats.TLSHandshakeFirst(),
			nats.Secure(&tls.Config{RootCAs: roots, ServerName: "localhost", MaxVersion: tls.VersionTLS12}))
		if err == nil {
			nc.Close()
		}
		require.ErrorIs(t, err, nats.ErrTLS)
		assert.ErrorContains(t, err, "protocol version")
	})

	var joined coordinator.Session
	step("an agent joins as the member on its node", func(t *testing.T) {
		s, err := connect(ctx, served.UID, "a")
		require.NoError(t, err)
		assert.Equal(t, 0, s.Rank())
		joined = s
	})

	step("the agent's token is refused for a member on another node", func(t *testing.T) {
		refused, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_, err := connect(refused, served.UID, "b")
		require.ErrorIs(t, err, session.ErrForbidden)
	})

	step("deleting the resource before the admitted barrier cancels the session", func(t *testing.T) {
		g := k.createCapture(t, true, member{"a", node}, member{"b", otherNode})
		s, err := connect(ctx, g.UID, "a")
		require.NoError(t, err)
		arrived := make(chan error, 1)
		go func() { arrived <- s.Barrier(ctx, session.BarrierAdmitted) }()
		require.NoError(t, k.k8s.Delete(ctx, g))
		select {
		case err := <-arrived:
			require.ErrorIs(t, err, &session.AbortError{Reason: session.ReasonCancelled})
		case <-time.After(timeout):
			t.Fatal("the barrier did not end")
		}
		k.release(t, g)
	})

	step("a rotated certificate is served to new connections", func(t *testing.T) {
		require.Equal(t, cert.Certificate[0], servedCertificate(addr))
		_, rotated := testcert.New(t)
		writeCert(t, dir, rotated)
		poll(t, "the rotated certificate", func() bool {
			return bytes.Equal(servedCertificate(addr), rotated.Certificate[0])
		})
		r.requireRunning(t)
	})

	step("cancelling the context stops the coordinator", func(t *testing.T) {
		require.NoError(t, r.stop(t))
		require.NotNil(t, joined)
		select {
		case <-joined.Done():
			require.ErrorIs(t, joined.Err(), session.ErrCoordinatorLost)
		case <-time.After(timeout):
			t.Fatal("the member did not learn that its coordinator stopped")
		}
		for name, a := range map[string]string{"client": addr, "health": health} {
			require.True(t, closed(a), "the %s port is still open", name)
		}
		assert.NoDirExists(t, store)
	})
}

// TestRunWaitsForTheCertificate starts Run before its serving certificate's
// files exist. It waits for them, live but not ready, with no client port
// open, and then either stops when its context ends, or becomes ready once the
// files are written.
func TestRunWaitsForTheCertificate(t *testing.T) {
	k := startCluster(t)
	k.grantRBAC(t)
	// waiting is a Run that waits for its certificate.
	type waiting struct {
		*running
		addr, health, dir string
		logs              *logLines
	}
	// startWaiting starts Run with an empty TLS directory, and returns it once
	// it waits for the certificate.
	startWaiting := func(t *testing.T) *waiting {
		t.Helper()
		port, healthPort := freePort(t), freePort(t)
		w := &waiting{
			addr:   net.JoinHostPort("127.0.0.1", strconv.Itoa(port)),
			health: net.JoinHostPort("127.0.0.1", strconv.Itoa(healthPort)),
			dir:    t.TempDir(),
			logs:   &logLines{},
		}
		w.running = start(t, Config{
			RESTConfig:     k.coordinatorConfig(),
			Node:           node,
			ServiceAccount: agents,
			Audience:       audience,
			Host:           "127.0.0.1",
			Port:           port,
			HealthPort:     healthPort,
			TLSDir:         w.dir,
			Log:            w.logs.logger(),
		})
		poll(t, "the wait for the certificate", func() bool {
			w.requireRunning(t)
			return count(w.logs.all(), waitingLine) > 0
		})
		for end := time.Now().Add(time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
			require.Equal(t, http.StatusOK, probe(w.health, "/healthz"), "liveness")
			require.NotEqual(t, http.StatusOK, probe(w.health, "/readyz"), "readiness")
		}
		require.True(t, closed(w.addr), "the client port is open")
		return w
	}

	t.Run("its context ends", func(t *testing.T) {
		w := startWaiting(t)
		require.NoError(t, w.stop(t))
		require.True(t, closed(w.health), "the health port is still open")
	})

	t.Run("the files are written", func(t *testing.T) {
		w := startWaiting(t)
		_, cert := testcert.New(t)
		staged, err := os.MkdirTemp(w.dir, "tls-")
		require.NoError(t, err)
		writeCert(t, staged, cert)
		for _, name := range []string{corev1.TLSCertKey, corev1.TLSPrivateKeyKey} {
			require.NoError(t, os.Rename(filepath.Join(staged, name), filepath.Join(w.dir, name)))
		}
		poll(t, "readiness", func() bool {
			w.requireRunning(t)
			require.Equal(t, http.StatusOK, probe(w.health, "/healthz"), "liveness")
			return probe(w.health, "/readyz") == http.StatusOK
		})
		assert.Equal(t, cert.Certificate[0], servedCertificate(w.addr))
		lines := w.logs.all()
		assert.Positive(t, count(lines, waitingLine), "logged the wait")
		assert.Equal(t, 1, count(lines, foundLine), "logged once")
		require.NoError(t, w.stop(t))
	})
}

// TestRunFailureStopsCertificateWatcher fails Run after it has read its
// certificate, before the manager starts. The file watcher must stop too.
func TestRunFailureStopsCertificateWatcher(t *testing.T) {
	k := startCluster(t)
	_, err := k.admin.CoreV1().Namespaces().List(t.Context(), metav1.ListOptions{})
	require.NoError(t, err)
	existing := goleak.IgnoreCurrent()
	dir := t.TempDir()
	_, cert := testcert.New(t)
	writeCert(t, dir, cert)
	err = Run(t.Context(), Config{
		RESTConfig:     k.coordinatorConfig(),
		Node:           node,
		ServiceAccount: agents,
		Audience:       audience,
		Host:           "127.0.0.1",
		Port:           freePort(t),
		HealthPort:     freePort(t),
		TLSDir:         dir,
		MaxBytes:       -1,
		Log:            logr.Discard(),
	})
	require.ErrorContains(t, err, "limits cannot be negative")
	goleak.VerifyNone(t, existing)
}

// TestRunServesHealthFirst starts Run while the API server holds its read of
// the ServiceAccount issuer. Run is live but not ready meanwhile. Once the
// read fails, Run returns that error, with its health port closed.
func TestRunServesHealthFirst(t *testing.T) {
	k := startCluster(t)
	issuer := k.holdIssuer(t)
	healthPort := freePort(t)
	health := net.JoinHostPort("127.0.0.1", strconv.Itoa(healthPort))
	r := start(t, Config{
		RESTConfig:     issuer.config,
		Node:           node,
		ServiceAccount: agents,
		Audience:       audience,
		Host:           "127.0.0.1",
		Port:           freePort(t),
		HealthPort:     healthPort,
		TLSDir:         t.TempDir(),
		Log:            logr.Discard(),
	})
	select {
	case <-issuer.requested:
	case <-r.done:
		t.Fatalf("Run returned: %v", r.err)
	case <-time.After(timeout):
		t.Fatal("Run did not read the issuer")
	}
	require.Equal(t, http.StatusOK, probe(health, "/healthz"), "liveness")
	require.NotEqual(t, http.StatusOK, probe(health, "/readyz"), "readiness")

	issuer.fail()
	require.ErrorContains(t, r.wait(t), "read the ServiceAccount token issuer")
	require.True(t, closed(health), "the health port is still open")
}

// TestRunStoppedWhileReadingIssuer stops Run while the issuer request is
// pending. Stopping the coordinator is not a startup error.
func TestRunStoppedWhileReadingIssuer(t *testing.T) {
	k := startCluster(t)
	issuer := k.holdIssuer(t)
	r := start(t, Config{
		RESTConfig:     issuer.config,
		Node:           node,
		ServiceAccount: agents,
		Audience:       audience,
		Host:           "127.0.0.1",
		Port:           freePort(t),
		HealthPort:     freePort(t),
		TLSDir:         t.TempDir(),
		Log:            logr.Discard(),
	})
	select {
	case <-issuer.requested:
	case <-r.done:
		t.Fatalf("Run returned: %v", r.err)
	case <-time.After(timeout):
		t.Fatal("Run did not read the issuer")
	}
	require.NoError(t, r.stop(t))
}

// TestRunReportsIssuerTimeout holds the issuer request until the startup
// deadline elapses while Run's parent context remains live.
func TestRunReportsIssuerTimeout(t *testing.T) {
	k := startCluster(t)
	issuer := k.holdIssuer(t)
	ctx, cancel := context.WithTimeout(t.Context(), issuerTimeout+timeout)
	defer cancel()
	err := Run(ctx, Config{
		RESTConfig: issuer.config, Node: node, ServiceAccount: agents, Audience: audience,
		Host: "127.0.0.1", Port: freePort(t), HealthPort: freePort(t), TLSDir: t.TempDir(),
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "create the agents' Authorizer")
	require.NoError(t, ctx.Err(), "the authorizer's own timeout must have expired")
	select {
	case <-issuer.requested:
	default:
		t.Fatal("Run did not reach the held issuer")
	}
}

// cluster is the test's API server.
type cluster struct {
	cfg   *rest.Config
	admin *kubernetes.Clientset
	k8s   client.Client
}

// startCluster starts an API server with the group resources' CRDs, and stops
// it when the test ends.
func startCluster(t *testing.T) *cluster {
	t.Helper()
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "api", "v1alpha1", "crds")},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, env.Stop()) })
	scheme := runtime.NewScheme()
	require.NoError(t, v1alpha1.AddToScheme(scheme))
	k := &cluster{cfg: cfg}
	k.admin, err = kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	k.k8s, err = client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)

	ctx := t.Context()
	_, err = k.admin.CoreV1().Namespaces().Create(ctx,
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: coordinatorAccount.Namespace}}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = k.admin.CoreV1().ServiceAccounts(coordinatorAccount.Namespace).Create(ctx,
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: coordinatorAccount.Name}}, metav1.CreateOptions{})
	require.NoError(t, err)
	return k
}

// coordinatorConfig returns a REST config that acts as the coordinator's ServiceAccount.
func (k *cluster) coordinatorConfig() *rest.Config {
	cfg := rest.CopyConfig(k.cfg)
	cfg.Impersonate = rest.ImpersonationConfig{
		UserName: "system:serviceaccount:" + coordinatorAccount.Namespace + ":" + coordinatorAccount.Name,
		Groups:   []string{"system:serviceaccounts", "system:serviceaccounts:" + coordinatorAccount.Namespace, "system:authenticated"},
	}
	return cfg
}

// agentToken creates the agents' ServiceAccount and an agent Pod of it on
// node, and returns a token of the ServiceAccount for the audience, bound to
// that Pod, as the agent's projected token is.
func (k *cluster) agentToken(t *testing.T) string {
	t.Helper()
	ctx := t.Context()
	_, err := k.admin.CoreV1().ServiceAccounts(agents.Namespace).Create(ctx,
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: agents.Name}}, metav1.CreateOptions{})
	require.NoError(t, err)
	pod, err := k.admin.CoreV1().Pods(agents.Namespace).Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "snapshot-agent-0"},
		Spec: corev1.PodSpec{ServiceAccountName: agents.Name, NodeName: node,
			Containers: []corev1.Container{{Name: "agent", Image: "agent"}}},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	r, err := k.admin.CoreV1().ServiceAccounts(agents.Namespace).CreateToken(ctx, agents.Name,
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{
			Audiences:         []string{audience},
			ExpirationSeconds: ptr.To[int64](600),
			BoundObjectRef: &authenticationv1.BoundObjectReference{
				Kind: "Pod", APIVersion: "v1", Name: pod.Name, UID: pod.UID,
			},
		}}, metav1.CreateOptions{})
	require.NoError(t, err)
	return r.Status.Token
}

// grantRBAC binds the chart's coordinator-rbac.yaml ClusterRole rules to the
// test coordinator's ServiceAccount.
func (k *cluster) grantRBAC(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	_, err := k.admin.RbacV1().ClusterRoles().Create(ctx, &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: "snapshot-coordinator"},
		Rules: []rbacv1.PolicyRule{
			{
				APIGroups: []string{"nvidia.com"},
				Resources: []string{"podgroupsnapshots", "podgrouprestores", "podgroupsnapshotcontents"},
				Verbs:     []string{"get", "list", "watch"},
			},
			{APIGroups: []string{"authentication.k8s.io"}, Resources: []string{"tokenreviews"},
				Verbs: []string{"create"}},
		},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = k.admin.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "snapshot-coordinator"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "snapshot-coordinator"},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: coordinatorAccount.Namespace, Name: coordinatorAccount.Name}},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
}

// heldIssuer is a proxy of the test's API server that holds every read of
// the ServiceAccount issuer's discovery document until fail, and then answers
// it with 503 Service Unavailable.
type heldIssuer struct {
	// config acts as the coordinator's ServiceAccount through the proxy.
	config *rest.Config
	// requested is closed once the proxy holds a read of the issuer.
	requested chan struct{}
	fail      func()
}

// holdIssuer starts a heldIssuer, and stops it when the test ends.
func (k *cluster) holdIssuer(t *testing.T) *heldIssuer {
	t.Helper()
	target, _, err := rest.DefaultServerUrlFor(k.cfg)
	require.NoError(t, err)
	transport, err := rest.TransportFor(k.cfg)
	require.NoError(t, err)
	proxy := &httputil.ReverseProxy{
		Rewrite:   func(r *httputil.ProxyRequest) { r.SetURL(target) },
		Transport: transport,
	}
	h := &heldIssuer{requested: make(chan struct{})}
	var requested sync.Once
	released := make(chan struct{})
	h.fail = sync.OnceFunc(func() { close(released) })
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/.well-known/openid-configuration" {
			proxy.ServeHTTP(w, r)
			return
		}
		requested.Do(func() { close(h.requested) })
		select {
		case <-released:
			http.Error(w, "the issuer is held", http.StatusServiceUnavailable)
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() {
		h.fail()
		srv.Close()
	})
	h.config = &rest.Config{Host: srv.URL, Impersonate: k.coordinatorConfig().Impersonate}
	return h
}

// member is one member of a test's group: its ID and its node.
type member struct{ id, node string }

// createCapture creates a PodGroupSnapshot of members, in rank order, each on
// its node with its member PodSnapshot pinned, as the operator records them.
// With finalizer, deleting it leaves it until release.
func (k *cluster) createCapture(t *testing.T, finalizer bool, members ...member) *v1alpha1.PodGroupSnapshot {
	t.Helper()
	ctx := t.Context()
	g := &v1alpha1.PodGroupSnapshot{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", GenerateName: "group-"},
		Spec:       v1alpha1.PodGroupSnapshotSpec{DeadlineSeconds: 600},
	}
	if finalizer {
		g.Finalizers = []string{v1alpha1.PodGroupInUseFinalizer}
	}
	for _, m := range members {
		g.Spec.Members = append(g.Spec.Members, v1alpha1.PodGroupSnapshotMember{ID: m.id,
			Source: v1alpha1.PodSnapshotSource{PodRef: v1alpha1.PodReference{Name: "pod-" + m.id,
				UID: types.UID("pod-uid-" + m.id), Containers: []string{"main"}}}})
	}
	require.NoError(t, k.k8s.Create(ctx, g))
	for rank, m := range members {
		status := v1alpha1.PodGroupSnapshotMemberStatus{
			ID:    m.id,
			Rank:  int32(rank),
			Phase: v1alpha1.CheckpointPhaseCheckpointing,
			PodSnapshot: &v1alpha1.ObjectIdentity{Name: g.Name + "-" + m.id,
				UID: types.UID("podsnapshot-uid-" + m.id)},
		}
		if m.node != "" {
			source := g.Spec.Members[rank].Source.PodRef
			status.SourcePod = &v1alpha1.PodGroupMemberSourcePod{
				ObjectIdentity: v1alpha1.ObjectIdentity{Name: source.Name, UID: source.UID},
				NodeName:       m.node,
			}
		}
		g.Status.Members = append(g.Status.Members, status)
	}
	require.NoError(t, k.k8s.Status().Update(ctx, g))
	return g
}

// release removes the in-use finalizer from g, so its deletion completes.
func (k *cluster) release(t *testing.T, g *v1alpha1.PodGroupSnapshot) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, k.k8s.Get(ctx, client.ObjectKeyFromObject(g), g))
	patch := client.MergeFrom(g.DeepCopy())
	g.Finalizers = nil
	require.NoError(t, k.k8s.Patch(ctx, g, patch))
}

// running is a Run in progress.
type running struct {
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

// start runs Run with cfg until the test ends, in a temporary directory of
// its own, which holds the coordinator's store directory.
func start(t *testing.T, cfg Config) *running {
	t.Setenv("TMPDIR", t.TempDir())
	cfg.skipNameValidation = true
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(r.done)
		r.err = Run(ctx, cfg)
	}()
	t.Cleanup(func() {
		cancel()
		// controller-runtime's manager does not return from Start if its
		// context is cancelled before the cache has synced, as when a step
		// fails before the test grants the RBAC.
		select {
		case <-r.done:
		case <-time.After(timeout):
			t.Error("Run did not return")
		}
	})
	return r
}

// requireRunning fails the test if Run has returned.
func (r *running) requireRunning(t *testing.T) {
	t.Helper()
	select {
	case <-r.done:
		t.Fatalf("Run returned: %v", r.err)
	default:
	}
}

// stop cancels Run's context, and returns what Run returns.
func (r *running) stop(t *testing.T) error {
	t.Helper()
	r.cancel()
	return r.wait(t)
}

// wait returns what Run returns.
func (r *running) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-r.done:
		return r.err
	case <-time.After(timeout):
		t.Fatal("Run did not return")
		return nil
	}
}

// poll calls check until it returns true, and fails the test if it has not
// by timeout. Unlike require.Eventually, it calls check on the test's
// goroutine, so check may fail the test.
func poll(t *testing.T, what string, check func() bool) {
	t.Helper()
	for deadline := time.Now().Add(timeout); !check(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("waiting for %s timed out", what)
		}
	}
}

// closed reports whether nothing listens at addr.
func closed(addr string) bool {
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err == nil {
		_ = conn.Close()
	}
	return err != nil
}

// servedCertificate returns the certificate the client listener at addr
// serves a new connection, in DER, or nil if the handshake did not reach it.
// The connection presents no member, so the coordinator then refuses it.
func servedCertificate(addr string) []byte {
	var leaf []byte
	nc, err := nats.Connect("tls://"+addr, nats.NoReconnect(), nats.Timeout(time.Second),
		nats.TLSHandshakeFirst(),
		nats.Secure(&tls.Config{
			// The test reads the certificate; it does not trust it.
			InsecureSkipVerify: true,
			VerifyConnection: func(cs tls.ConnectionState) error {
				leaf = cs.PeerCertificates[0].Raw
				return nil
			},
		}))
	if err == nil {
		nc.Close()
	}
	return leaf
}

// holdMetricsPort makes controller-runtime's default metrics address, :8080,
// unavailable until the test ends: the test listens there, unless another
// process already does.
func holdMetricsPort(t *testing.T) {
	t.Helper()
	l, err := net.Listen("tcp", ":8080")
	if err != nil {
		return
	}
	t.Cleanup(func() { _ = l.Close() })
}
