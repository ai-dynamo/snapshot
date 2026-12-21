// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nri

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/containerd/nri/pkg/api"
	"github.com/go-logr/logr/funcr"
	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	ktypes "k8s.io/apimachinery/pkg/types"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

type started struct {
	pod         ktypes.NamespacedName
	uid         ktypes.UID
	container   string
	containerID string
}

type fakeRestorer struct {
	destinations []string
	err          error
	calls        int
	pod          *corev1.Pod
	started      []started
	stopped      []started
}

func (r *fakeRestorer) RestoreDestinations(_ context.Context, pod *corev1.Pod) ([]string, error) {
	r.calls++
	r.pod = pod
	return r.destinations, r.err
}

func (r *fakeRestorer) RestoreContainerStarted(pod ktypes.NamespacedName, uid ktypes.UID, container, containerID string) {
	r.started = append(r.started, started{pod, uid, container, containerID})
}

func (r *fakeRestorer) RestoreContainerStopped(uid ktypes.UID, container, containerID string) {
	r.stopped = append(r.stopped, started{uid: uid, container: container, containerID: containerID})
}

// testPlugin installs into a temporary directory instead of kubelet's.
func testPlugin(t *testing.T, restorer *fakeRestorer) (*Plugin, string) {
	t.Helper()
	root := t.TempDir()
	proxy := filepath.Join(root, "proxy-src")
	require.NoError(t, os.WriteFile(proxy, []byte("proxy binary"), 0o755))
	p := NewPlugin(restorer, testr.New(t), "")
	p.proxyPath = proxy
	p.openControlDir = func(podUID, containerName string) (*os.File, error) {
		dir := filepath.Join(root, podUID, containerName)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
		return os.Open(dir)
	}
	return p, root
}

func restoreSandbox(annotations map[string]string) *api.PodSandbox {
	return &api.PodSandbox{Name: "restore-worker", Namespace: "inference", Uid: "pod-uid", Annotations: annotations}
}

func TestCreateContainerScope(t *testing.T) {
	restoreFrom := map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"}
	for name, tc := range map[string]struct {
		annotations  map[string]string
		container    string
		destinations []string
		wantShaped   bool
		wantLookup   bool
	}{
		"not a restore Pod":       {annotations: map[string]string{"other": "x"}, container: "main", wantLookup: false},
		"destination container":   {annotations: restoreFrom, container: "main", destinations: []string{"main"}, wantShaped: true, wantLookup: true},
		"sidecar is left alone":   {annotations: restoreFrom, container: "sidecar", destinations: []string{"main"}, wantLookup: true},
		"one of two destinations": {annotations: restoreFrom, container: "engine-1", destinations: []string{"engine-0", "engine-1"}, wantShaped: true, wantLookup: true},
	} {
		t.Run(name, func(t *testing.T) {
			restorer := &fakeRestorer{destinations: tc.destinations}
			p, root := testPlugin(t, restorer)

			adjust, updates, err := p.CreateContainer(context.Background(), restoreSandbox(tc.annotations), &api.Container{Name: tc.container})

			require.NoError(t, err)
			assert.Nil(t, updates)
			assert.Equal(t, tc.wantLookup, restorer.calls > 0)
			installed := filepath.Join(root, "pod-uid", tc.container, podcontract.RestoreProxyBinaryName)
			if !tc.wantShaped {
				assert.Nil(t, adjust)
				assert.NoFileExists(t, installed)
				return
			}
			require.NotNil(t, adjust)
			assert.Equal(t, []string{"/snapshot-control/snapshot-restore-proxy", "--"}, adjust.GetArgs())
			data, err := os.ReadFile(installed)
			require.NoError(t, err)
			assert.Equal(t, "proxy binary", string(data))
			info, err := os.Stat(installed)
			require.NoError(t, err)
			assert.Equal(t, os.FileMode(0o755), info.Mode().Perm())
		})
	}
}

// The container's own command follows the proxy and a "--", so a cold start can
// run it and none of it is read as a proxy flag.
func TestCreateContainerKeepsContainerCommandAsProxyArguments(t *testing.T) {
	const proxy = "/snapshot-control/snapshot-restore-proxy"
	for name, tc := range map[string]struct {
		args []string
		want []string
	}{
		"no command":            {args: nil, want: []string{proxy, "--"}},
		"command only":          {args: []string{"/usr/bin/server"}, want: []string{proxy, "--", "/usr/bin/server"}},
		"command and arguments": {args: []string{"python", "-m", "server", "--port", "8000"}, want: []string{proxy, "--", "python", "-m", "server", "--port", "8000"}},
		"empty argument":        {args: []string{"sh", "-c", ""}, want: []string{proxy, "--", "sh", "-c", ""}},
	} {
		t.Run(name, func(t *testing.T) {
			restorer := &fakeRestorer{destinations: []string{"main"}}
			p, _ := testPlugin(t, restorer)
			annotations := map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"}
			ctr := &api.Container{Name: "main", Args: tc.args}

			adjust, _, err := p.CreateContainer(context.Background(), restoreSandbox(annotations), ctr)

			require.NoError(t, err)
			require.NotNil(t, adjust)
			assert.Equal(t, tc.want, adjust.GetArgs())
			// The adjustment is a copy: the runtime's own args are not reused.
			assert.Equal(t, tc.args, ctr.GetArgs())
		})
	}
}

func TestCreateContainerPassesPodIdentityToRestorer(t *testing.T) {
	t.Run("plain cluster", func(t *testing.T) {
		annotations := map[string]string{
			podcontract.RestoreFromAnnotation:         "snapshot-a",
			podcontract.RestoreContainerMapAnnotation: "main=engine-0",
		}
		restorer := &fakeRestorer{destinations: []string{"engine-0"}}
		p, _ := testPlugin(t, restorer)

		_, _, err := p.CreateContainer(context.Background(), restoreSandbox(annotations), &api.Container{Name: "engine-0"})

		require.NoError(t, err)
		assert.Equal(t, "restore-worker", restorer.pod.Name)
		assert.Equal(t, "inference", restorer.pod.Namespace)
		assert.Equal(t, "pod-uid", string(restorer.pod.UID))
		assert.Equal(t, annotations, restorer.pod.Annotations)
	})

	t.Run("vCluster", func(t *testing.T) {
		restorer := &fakeRestorer{destinations: []string{"main"}}
		p, root := testPlugin(t, restorer)
		sandbox := &api.PodSandbox{
			Name: "restore-worker-x-inference-x-tenant", Namespace: "tenant", Uid: "host-uid",
			Annotations: map[string]string{
				podcontract.RestoreFromAnnotation: "snapshot-a",
				vclusterNamespaceAnnotation:       "inference",
				vclusterNameAnnotation:            "restore-worker",
				vclusterUIDAnnotation:             "pod-uid",
			},
		}

		adjust, _, err := p.CreateContainer(context.Background(), sandbox, &api.Container{Name: "main"})

		require.NoError(t, err)
		require.NotNil(t, adjust)
		assert.Equal(t, "inference", restorer.pod.Namespace)
		assert.Equal(t, "restore-worker", restorer.pod.Name)
		assert.Equal(t, "pod-uid", string(restorer.pod.UID))
		assert.FileExists(t, filepath.Join(root, "host-uid", "main", podcontract.RestoreProxyBinaryName),
			"kubelet's directories use the host Pod's UID")
	})
}

// Tests share nodes with other clusters, and set a host namespace so the
// plugin leaves their restore Pods alone.
func TestCreateContainerHostNamespace(t *testing.T) {
	restoreFrom := map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"}
	for name, tc := range map[string]struct {
		hostNamespace string
		wantShaped    bool
	}{
		"not set":           {hostNamespace: "", wantShaped: true},
		"Pod's namespace":   {hostNamespace: "inference", wantShaped: true},
		"another namespace": {hostNamespace: "tenant", wantShaped: false},
	} {
		t.Run(name, func(t *testing.T) {
			restorer := &fakeRestorer{destinations: []string{"main"}}
			p, root := testPlugin(t, restorer)
			p.hostNamespace = tc.hostNamespace

			adjust, _, err := p.CreateContainer(context.Background(), restoreSandbox(restoreFrom), &api.Container{Name: "main"})

			require.NoError(t, err)
			installed := filepath.Join(root, "pod-uid", "main", podcontract.RestoreProxyBinaryName)
			if !tc.wantShaped {
				assert.Nil(t, adjust)
				assert.Zero(t, restorer.calls, "no API reads for another cluster's Pod")
				assert.NoFileExists(t, installed)
				return
			}
			require.NotNil(t, adjust)
			assert.FileExists(t, installed)
		})
	}
}

// Failing creation makes kubelet retry. Letting the container start would run
// the image's own command in a container the agent is about to restore into.
func TestCreateContainerFailsClosed(t *testing.T) {
	restoreFrom := map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"}

	t.Run("destination lookup fails", func(t *testing.T) {
		p, _ := testPlugin(t, &fakeRestorer{err: errors.New("PodSnapshot not found")})

		adjust, _, err := p.CreateContainer(context.Background(), restoreSandbox(restoreFrom), &api.Container{Name: "main"})

		require.Error(t, err)
		assert.Nil(t, adjust)
	})

	t.Run("proxy binary missing", func(t *testing.T) {
		p, _ := testPlugin(t, &fakeRestorer{destinations: []string{"main"}})
		p.proxyPath = filepath.Join(t.TempDir(), "missing")

		adjust, _, err := p.CreateContainer(context.Background(), restoreSandbox(restoreFrom), &api.Container{Name: "main"})

		require.Error(t, err)
		assert.Nil(t, adjust)
	})
}

// The controller restores as soon as the destination runs, by the identity it
// knows the Pod by, rather than waiting for kubelet's status.
func TestPostStartContainerReportsDestinations(t *testing.T) {
	vclusterSandbox := &api.PodSandbox{
		Name: "restore-worker-x-inference-x-tenant", Namespace: "tenant", Uid: "host-uid",
		Annotations: map[string]string{
			podcontract.RestoreFromAnnotation: "snapshot-a",
			vclusterNamespaceAnnotation:       "inference",
			vclusterNameAnnotation:            "restore-worker",
			vclusterUIDAnnotation:             "pod-uid",
		},
	}
	main := &api.Container{Id: "ctr-main", Name: "main"}
	sidecar := &api.Container{Id: "ctr-sidecar", Name: "sidecar"}

	t.Run("destination", func(t *testing.T) {
		restorer := &fakeRestorer{destinations: []string{"main"}}
		p, _ := testPlugin(t, restorer)
		_, _, err := p.CreateContainer(context.Background(), vclusterSandbox, main)
		require.NoError(t, err)
		assert.Empty(t, restorer.started, "not before the container runs")

		require.NoError(t, p.PostStartContainer(context.Background(), vclusterSandbox, main))
		require.NoError(t, p.PostStartContainer(context.Background(), vclusterSandbox, main))

		assert.Equal(t, []started{{
			pod:         ktypes.NamespacedName{Namespace: "inference", Name: "restore-worker"},
			uid:         "pod-uid",
			container:   "main",
			containerID: "ctr-main",
		}}, restorer.started, "reported once, by the tenant identity")
	})

	t.Run("other containers", func(t *testing.T) {
		restorer := &fakeRestorer{destinations: []string{"main"}}
		p, _ := testPlugin(t, restorer)
		_, _, err := p.CreateContainer(context.Background(), vclusterSandbox, sidecar)
		require.NoError(t, err)

		require.NoError(t, p.PostStartContainer(context.Background(), vclusterSandbox, sidecar))

		assert.Empty(t, restorer.started)
	})

	t.Run("removed before it started", func(t *testing.T) {
		restorer := &fakeRestorer{destinations: []string{"main"}}
		p, _ := testPlugin(t, restorer)
		_, _, err := p.CreateContainer(context.Background(), vclusterSandbox, main)
		require.NoError(t, err)

		require.NoError(t, p.RemoveContainer(context.Background(), vclusterSandbox, main))
		require.NoError(t, p.PostStartContainer(context.Background(), vclusterSandbox, main))

		assert.Empty(t, restorer.started)
	})

	t.Run("stopped after it started", func(t *testing.T) {
		restorer := &fakeRestorer{destinations: []string{"main"}}
		p, _ := testPlugin(t, restorer)
		_, _, err := p.CreateContainer(context.Background(), vclusterSandbox, main)
		require.NoError(t, err)
		require.NoError(t, p.PostStartContainer(context.Background(), vclusterSandbox, main))

		_, err = p.StopContainer(context.Background(), vclusterSandbox, main)
		require.NoError(t, err)
		_, err = p.StopContainer(context.Background(), vclusterSandbox, main)
		require.NoError(t, err)

		assert.Equal(t, []started{{uid: "pod-uid", container: "main", containerID: "ctr-main"}},
			restorer.stopped, "withdrawn once, by the tenant identity")
	})

	t.Run("stopped before it started", func(t *testing.T) {
		restorer := &fakeRestorer{destinations: []string{"main"}}
		p, _ := testPlugin(t, restorer)
		_, _, err := p.CreateContainer(context.Background(), vclusterSandbox, main)
		require.NoError(t, err)

		_, err = p.StopContainer(context.Background(), vclusterSandbox, main)
		require.NoError(t, err)
		require.NoError(t, p.PostStartContainer(context.Background(), vclusterSandbox, main))

		assert.Empty(t, restorer.stopped, "nothing was reported")
		assert.Empty(t, restorer.started, "a late post-start does not report the stopped container")
	})
}

func TestInstallProxyReplacesAnEarlierCopy(t *testing.T) {
	root := t.TempDir()
	src := filepath.Join(root, "src")
	dir := filepath.Join(root, "control", "main")
	require.NoError(t, os.WriteFile(src, []byte("new"), 0o755))
	require.NoError(t, os.MkdirAll(dir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, podcontract.RestoreProxyBinaryName), []byte("old"), 0o644))

	d, err := os.Open(dir)
	require.NoError(t, err)
	defer d.Close()

	require.NoError(t, installProxy(src, d))

	data, err := os.ReadFile(filepath.Join(dir, podcontract.RestoreProxyBinaryName))
	require.NoError(t, err)
	assert.Equal(t, "new", string(data))
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Len(t, entries, 1, "no temporary file may be left behind")
}

// Without NRI, Start fails at once, and the agent restores without the proxy.
func TestStartFailsWithoutNRI(t *testing.T) {
	p, _ := testPlugin(t, &fakeRestorer{})
	p.socketPath = filepath.Join(t.TempDir(), "nri.sock") // nothing listens here
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err := p.Start(ctx)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "could not register with the container runtime")
	assert.NoError(t, ctx.Err(), "fails at once, without waiting")
}

func TestWithin(t *testing.T) {
	failed := errors.New("failed")
	assert.ErrorIs(t, within(time.Second, func() error { return failed }), failed)

	block := make(chan struct{})
	defer close(block)
	err := within(10*time.Millisecond, func() error { <-block; return nil })
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no answer in 10ms")
}

func TestDropsArgs(t *testing.T) {
	for name, tc := range map[string]struct {
		nriVersion  string
		runtime     string
		version     string
		wantDrops   bool
		wantUnknown bool
	}{
		"nri v0.8.0 drops args":                   {nriVersion: "v0.8.0", runtime: "containerd", version: "v2.1.5", wantDrops: true},
		"nri v0.9.1 overrides newer containerd":   {nriVersion: "v0.9.1", runtime: "containerd", version: "2.2.0", wantDrops: true},
		"nri v0.10.0 overrides older containerd":  {nriVersion: "v0.10.0", runtime: "containerd", version: "2.1.8", wantDrops: false},
		"nri v0.11.0 applies args":                {nriVersion: "v0.11.0", runtime: "containerd", version: "v2.2.1", wantDrops: false},
		"invalid nri falls back to newer runtime": {nriVersion: "unknown", runtime: "containerd", version: "2.2.0", wantDrops: false},
		"bottlerocket containerd 2.1.8 drops":     {runtime: "containerd", version: "2.1.8+bottlerocket", wantDrops: true},
		"containerd v2.2.1 applies":               {runtime: "containerd", version: "v2.2.1", wantDrops: false},
		"containerd 2.2.0 without v applies":      {runtime: "containerd", version: "2.2.0", wantDrops: false},
		"containerd 2.1.5-k3s1 drops":             {runtime: "containerd", version: "v2.1.5-k3s1", wantDrops: true},
		"containerd 2.2.0-k3s1 applies":           {runtime: "containerd", version: "2.2.0-k3s1", wantDrops: false},
		"containerd ubuntu tilde 2.1 drops":       {runtime: "containerd", version: "2.1.4-0ubuntu1~24.04.1", wantDrops: true},
		"containerd ubuntu tilde 2.2 applies":     {runtime: "containerd", version: "2.2.0~ubuntu1", wantDrops: false},
		"cri-o 1.33 without v drops":              {runtime: "cri-o", version: "1.33.5", wantDrops: true},
		"cri-o 1.34.0 without v applies":          {runtime: "cri-o", version: "1.34.0", wantDrops: false},
		"cri-o v1.34.1 applies":                   {runtime: "cri-o", version: "v1.34.1", wantDrops: false},
		"cri-o 1.34.0~1 applies":                  {runtime: "cri-o", version: "1.34.0~1", wantDrops: false},
		"unknown runtime falls back":              {runtime: "other-runtime", version: "2.2.0", wantDrops: true, wantUnknown: true},
		"unparseable version falls back":          {runtime: "containerd", version: "unknown", wantDrops: true, wantUnknown: true},
		"empty runtime and version falls back":    {wantDrops: true, wantUnknown: true},
		"invalid nri and version falls back":      {nriVersion: "unknown", runtime: "containerd", version: "not-a-version", wantDrops: true, wantUnknown: true},
	} {
		t.Run(name, func(t *testing.T) {
			drops, unknown := dropsArgs(tc.nriVersion, tc.runtime, tc.version)
			assert.Equal(t, tc.wantDrops, drops)
			assert.Equal(t, tc.wantUnknown, unknown)
		})
	}
}

func TestConfigure(t *testing.T) {
	t.Run("a runtime that applies args keeps the default events", func(t *testing.T) {
		p, _ := testPlugin(t, &fakeRestorer{})
		p.runtimeNRIVersion = func() string { return "v0.11.0" }

		events, err := p.Configure(context.Background(), "", "containerd", "v2.2.1")

		require.NoError(t, err)
		assert.Zero(t, events, "zero keeps the events the plugin implements")
	})

	// Registration fails, as without NRI, and restores run without the proxy.
	t.Run("a runtime that drops args is refused", func(t *testing.T) {
		p, _ := testPlugin(t, &fakeRestorer{})
		p.runtimeNRIVersion = func() string { return "v0.8.0" }

		_, err := p.Configure(context.Background(), "", "containerd", "v2.1.5")

		require.Error(t, err)
		assert.Contains(t, err.Error(), "containerd 2.2 or CRI-O 1.34 or newer")
	})

	t.Run("bottlerocket containerd 2.1.8 without NRI version is refused", func(t *testing.T) {
		p, _ := testPlugin(t, &fakeRestorer{})
		p.runtimeNRIVersion = func() string { return "" }

		_, err := p.Configure(context.Background(), "", "containerd", "2.1.8+bottlerocket")

		require.Error(t, err)
		assert.Contains(t, err.Error(), "containerd/2.1.8+bottlerocket")
	})

	t.Run("bottlerocket containerd 2.1.8 with invalid NRI sentinel uses runtime diagnostic", func(t *testing.T) {
		p, _ := testPlugin(t, &fakeRestorer{})
		p.runtimeNRIVersion = func() string { return "unknown" }

		_, err := p.Configure(context.Background(), "", "containerd", "2.1.8+bottlerocket")

		require.Error(t, err)
		assert.Contains(t, err.Error(), "containerd/2.1.8+bottlerocket")
		assert.NotContains(t, err.Error(), "has NRI unknown")
	})

	t.Run("cri-o 1.34.0 without NRI version is accepted", func(t *testing.T) {
		p, _ := testPlugin(t, &fakeRestorer{})
		p.runtimeNRIVersion = func() string { return "" }

		events, err := p.Configure(context.Background(), "", "cri-o", "1.34.0")

		require.NoError(t, err)
		assert.Zero(t, events)
	})

	t.Run("unknown runtime logs a warning and falls back without the proxy", func(t *testing.T) {
		p, _ := testPlugin(t, &fakeRestorer{})
		var logs []string
		p.log = funcr.New(func(prefix, args string) {
			logs = append(logs, prefix+" "+args)
		}, funcr.Options{})
		p.runtimeNRIVersion = func() string { return "" }

		_, err := p.Configure(context.Background(), "", "custom-runtime", "1.0.0-custom")

		require.Error(t, err)
		require.Len(t, logs, 1)
		assert.Contains(t, logs[0], "Warning")
		assert.Contains(t, logs[0], "custom-runtime")
		assert.Contains(t, logs[0], "1.0.0-custom")
	})
}
