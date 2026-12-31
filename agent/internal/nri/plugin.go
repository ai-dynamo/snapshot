// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package nri shapes containers before they start, as an NRI plugin. It makes
// snapshot-restore-proxy PID 1 in restore destination containers, and starts
// opted-in checkpoint targets under the cuinterpose launcher. Each payload is
// copied into the container's control directory. The Pod object is not changed.
package nri

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/containerd/nri/pkg/api"
	"github.com/containerd/nri/pkg/stub"
	"github.com/go-logr/logr"
	"golang.org/x/mod/semver"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/restoreproxy"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

const (
	// PluginName and PluginIndex register the plugin with the runtime. The
	// index orders it among other NRI plugins on the node.
	PluginName  = "snapshot"
	PluginIndex = "50"

	// HostNamespaceEnv holds the agent's host namespace for NewPlugin.
	HostNamespaceEnv = "SNAPSHOT_NRI_HOST_NAMESPACE"

	// ProxyBinaryPath is where the agent image ships the proxy.
	ProxyBinaryPath = nsmount.SnapshotBinSrc + "/" + podcontract.RestoreProxyBinaryName

	// argsNRIVersion is the first NRI version whose runtimes apply a
	// container's args adjustment, containerd 2.2 and later. Older runtimes
	// accept it and drop it silently.
	argsNRIVersion = "v0.10.0"

	// registerTimeout bounds Start, with its retries: the NRI library gives
	// up on one registration call after 5 s. After registering, the stub
	// waits for the runtime's Configure call without a deadline, and a runtime
	// that drops the connection in between would hold the agent there forever.
	registerTimeout = 30 * time.Second

	// lookupTimeout bounds the API read for Pods without a container map. It
	// runs inside the runtime's CreateContainer call. NRI gives that whole call
	// 2 s by default, and drops a plugin that takes longer, so the read gets
	// 1 s and copying the proxy the rest.
	lookupTimeout = time.Second
)

// vCluster syncs a Pod to the host under another name, namespace and UID, and
// NRI reports the host Pod. vCluster records the Pod's own identity in these
// annotations on the host Pod.
const (
	vclusterNamespaceAnnotation = "vcluster.loft.sh/object-namespace"
	vclusterNameAnnotation      = "vcluster.loft.sh/object-name"
	vclusterUIDAnnotation       = "vcluster.loft.sh/object-uid"
)

// ErrNoAnswer is returned by Start when the runtime has NRI but did not finish
// the registration in time.
var ErrNoAnswer = errors.New("container runtime did not answer the NRI registration")

// Restorer is the agent's restore controller, as the plugin sees it.
type Restorer interface {
	// RestoreDestinations returns the containers a restore Pod restores into.
	RestoreDestinations(ctx context.Context, pod *corev1.Pod) ([]string, error)
	// RestoreContainerStarted reports a destination container that is now
	// running, so its restore starts without waiting for the Pod status.
	RestoreContainerStarted(pod ktypes.NamespacedName, uid ktypes.UID, container, containerID string)
	// RestoreContainerStopped withdraws that report once the container stops,
	// so a restore waits for its replacement instead.
	RestoreContainerStopped(uid ktypes.UID, container, containerID string)
}

// destination is a restore destination container the plugin shaped, by the
// identity its restore controller knows the Pod by.
type destination struct {
	pod       ktypes.NamespacedName
	uid       ktypes.UID
	container string
}

// Plugin is the NRI plugin.
type Plugin struct {
	restorer      Restorer
	log           logr.Logger
	hostNamespace string
	// openControlDir, proxyPath, socketPath and registerTimeout are replaced
	// in tests. An empty socketPath is NRI's default.
	openControlDir  func(podUID, containerName string) (*os.File, error)
	proxyPath       string
	socketPath      string
	registerTimeout time.Duration
	// cuInterposeLibDir and cuInterposeLauncher are the payload the plugin
	// delivers, and cuInterposeNodeDir is where it publishes a copy for the
	// runtime to bind from. cuInterposeMu guards cuInterposePublished and the
	// copy itself, so concurrent creations publish once.
	cuInterposeLibDir    string
	cuInterposeLauncher  string
	cuInterposeNodeDir   string
	cuInterposeMu        sync.Mutex
	cuInterposePublished bool
	// runtimeNRIVersion is the stub's, set in Start.
	runtimeNRIVersion func() string
	// stub and closed are set when Start registers.
	stub   stub.Stub
	closed chan struct{}
	// created maps the ID of each destination container the plugin shaped to
	// its destination, until the container starts or is removed.
	created sync.Map
	// started holds the same for each destination container reported as
	// running, until it stops or is removed.
	started sync.Map
}

// NewPlugin returns a plugin that resolves destinations through restorer. If
// hostNamespace is set, the plugin acts only on Pods in that namespace on the
// node. Set it when other clusters share the nodes, such as vCluster tenants:
// the runtime calls every plugin for every Pod on the node, and restore Pods of
// another cluster would fail here. One vCluster's Pods all run in one host
// namespace.
func NewPlugin(restorer Restorer, log logr.Logger, hostNamespace string) *Plugin {
	return &Plugin{
		restorer:            restorer,
		log:                 log,
		hostNamespace:       hostNamespace,
		openControlDir:      snapshotruntime.OpenPodControlDir,
		proxyPath:           ProxyBinaryPath,
		registerTimeout:     registerTimeout,
		cuInterposeLibDir:   nsmount.CuInterposeBundlePath,
		cuInterposeLauncher: CuInterposeLauncherSrc,
		cuInterposeNodeDir:  CuInterposeNodeDir,
	}
}

// Start registers with the runtime. It fails when the runtime has no NRI, or
// one too old for the restore proxy, and restores on the node then run without
// the proxy. A runtime that is only slow to answer is tried again until
// registerTimeout. Start then returns ErrNoAnswer, and the agent exits.
func (p *Plugin) Start(ctx context.Context) error {
	deadline := time.Now().Add(p.registerTimeout)
	for {
		err := p.register(ctx, time.Until(deadline))
		if err == nil {
			return nil
		}
		if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			return err
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("%w within %s: %w", ErrNoAnswer, p.registerTimeout, err)
		}
		p.log.Info("Container runtime did not answer the NRI registration, trying again", "error", err.Error())
	}
}

// register makes one attempt to register, on a new connection.
func (p *Plugin) register(ctx context.Context, timeout time.Duration) error {
	closed := make(chan struct{})
	var once sync.Once
	opts := []stub.Option{
		stub.WithPluginName(PluginName),
		stub.WithPluginIdx(PluginIndex),
		stub.WithOnClose(func() { once.Do(func() { close(closed) }) }),
	}
	if p.socketPath != "" {
		opts = append(opts, stub.WithSocketPath(p.socketPath))
	}
	s, err := stub.New(p, opts...)
	if err != nil {
		return fmt.Errorf("create NRI plugin: %w", err)
	}
	// Configure, called during Start, reads the runtime's NRI version.
	p.runtimeNRIVersion = s.RuntimeNRIVersion
	if err := within(timeout, func() error { return s.Start(ctx) }); err != nil {
		return fmt.Errorf("NRI plugin could not register with the container runtime: %w", err)
	}
	p.stub, p.closed = s, closed
	return nil
}

// within runs fn, and returns an error if it takes longer than timeout. fn
// keeps running after that, and its result is dropped.
func within(timeout time.Duration, fn func() error) error {
	errC := make(chan error, 1)
	go func() { errC <- fn() }()
	select {
	case err := <-errC:
		return err
	case <-time.After(timeout):
		return fmt.Errorf("no answer in %s: %w", timeout, context.DeadlineExceeded)
	}
}

// Wait serves a started plugin until ctx ends. It returns an error if the
// connection to the runtime drops, and the agent then exits: it registers
// again when it restarts, or restores without the proxy if it cannot.
func (p *Plugin) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		p.stub.Stop()
		return nil
	case <-p.closed:
		// Stopping the stub also closes the connection, so a shutdown can
		// land here too.
		p.stub.Stop()
		if ctx.Err() != nil {
			return nil
		}
		return errors.New("NRI connection to the container runtime closed")
	}
}

// Configure is called when the plugin registers. It refuses a runtime too old
// to apply the restore proxy command, which fails the registration, as a
// runtime without NRI does.
func (p *Plugin) Configure(_ context.Context, _, runtime, version string) (api.EventMask, error) {
	nriVersion := ""
	if p.runtimeNRIVersion != nil {
		nriVersion = p.runtimeNRIVersion()
	}
	if dropsArgs(nriVersion) {
		return 0, fmt.Errorf("container runtime %s/%s has NRI %s, which ignores the restore proxy command; "+
			"the restore proxy needs NRI %s or newer (containerd 2.2 or newer)", runtime, version, nriVersion, argsNRIVersion)
	}
	p.log.Info("Registered with the container runtime", "runtime", runtime+"/"+version, "nri_version", nriVersion)
	return 0, nil
}

// dropsArgs reports whether a runtime with this NRI version drops a
// container's args adjustment. An unknown version is not reported.
func dropsArgs(nriVersion string) bool {
	return semver.IsValid(nriVersion) && semver.Compare(nriVersion, argsNRIVersion) < 0
}

// CreateContainer shapes restore destination containers and opted-in
// cuinterpose capture containers, and leaves every other container alone. A
// restore Pod is never shaped for capture: its destinations run the proxy.
func (p *Plugin) CreateContainer(ctx context.Context, pod *api.PodSandbox, ctr *api.Container) (*api.ContainerAdjustment, []*api.ContainerUpdate, error) {
	if p.hostNamespace != "" && pod.GetNamespace() != p.hostNamespace {
		return nil, nil, nil
	}
	annotations := pod.GetAnnotations()
	_, standalone := annotations[podcontract.RestoreFromAnnotation]
	_, group := annotations[podcontract.RestoreFromGroupAnnotation]
	_, claimed := annotations[podcontract.RestoreGroupUIDAnnotation]
	if standalone || group || claimed {
		if claimed && !group {
			return nil, nil, fmt.Errorf("snapshot: a claimed Pod must declare %s", podcontract.RestoreFromGroupAnnotation)
		}
		return p.shapeRestoreDestination(ctx, pod, ctr, group)
	}
	adjust, err := p.shapeCuInterposeCapture(pod, ctr)
	return adjust, nil, err
}

// shapeRestoreDestination makes the restore proxy PID 1 in a destination
// container. An error fails the container's creation, and kubelet retries it.
// The image's own command would start the workload from scratch in a
// container the agent is about to restore into.
func (p *Plugin) shapeRestoreDestination(ctx context.Context, pod *api.PodSandbox, ctr *api.Container, group bool) (*api.ContainerAdjustment, []*api.ContainerUpdate, error) {
	annotations := pod.GetAnnotations()
	namespace, name, uid := podIdentity(pod)
	log := p.log.WithValues("pod", namespace+"/"+name, "container", ctr.GetName())

	lookupCtx, cancel := context.WithTimeout(ctx, lookupTimeout)
	defer cancel()
	destinations, err := p.restorer.RestoreDestinations(lookupCtx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: namespace, UID: ktypes.UID(uid),
		Annotations: annotations, Labels: pod.GetLabels(),
	}})
	if err != nil {
		log.Error(err, "Cannot resolve restore destinations")
		return nil, nil, fmt.Errorf("snapshot: resolve restore destinations: %w", err)
	}
	if !slices.Contains(destinations, ctr.GetName()) {
		return nil, nil, nil
	}

	// kubelet's directories use the UID of the Pod on the node.
	dir, err := p.openControlDir(pod.GetUid(), ctr.GetName())
	if err == nil {
		err = installProxy(p.proxyPath, dir)
		_ = dir.Close()
	}
	if err != nil {
		log.Error(err, "Cannot install restore proxy")
		return nil, nil, fmt.Errorf("snapshot: install restore proxy: %w", err)
	}

	adjust := &api.ContainerAdjustment{}
	// The container's own command follows the proxy, after a "--" used for in-place cold start.
	// ctr.GetArgs() contains the container's own command and arguments.
	args := []string{podcontract.RestoreProxyPath}
	if group {
		args = append(args, restoreproxy.ContainerIDArgPrefix+snapshotruntime.StripCRIScheme(ctr.GetId()))
	}
	adjust.SetArgs(append(append(args, "--"), ctr.GetArgs()...))
	p.created.Store(ctr.GetId(), destination{
		pod:       ktypes.NamespacedName{Namespace: namespace, Name: name},
		uid:       ktypes.UID(uid),
		container: ctr.GetName(),
	})
	log.Info("Restore proxy is PID 1", "control_dir", dir.Name())
	return adjust, nil, nil
}

// PostStartContainer tells the restore controller that a destination container
// it shaped is running. kubelet publishes that in the Pod status only later,
// and in a vCluster tenant the controller cannot find the container in the
// runtime by its Pod name, which the runtime knows by the host Pod's.
func (p *Plugin) PostStartContainer(_ context.Context, _ *api.PodSandbox, ctr *api.Container) error {
	if d, ok := p.created.LoadAndDelete(ctr.GetId()); ok {
		p.started.Store(ctr.GetId(), d)
		d := d.(destination)
		p.restorer.RestoreContainerStarted(d.pod, d.uid, d.container, ctr.GetId())
	}
	return nil
}

// StopContainer withdraws a started destination container's report. The
// runtime sends it when kubelet stops the container and when the container
// exits on its own, which can be before PostStartContainer: forgetting the
// container then keeps that from reporting it.
func (p *Plugin) StopContainer(_ context.Context, _ *api.PodSandbox, ctr *api.Container) ([]*api.ContainerUpdate, error) {
	p.created.Delete(ctr.GetId())
	if d, ok := p.started.LoadAndDelete(ctr.GetId()); ok {
		d := d.(destination)
		p.restorer.RestoreContainerStopped(d.uid, d.container, ctr.GetId())
	}
	return nil, nil
}

// RemoveContainer forgets a destination container.
func (p *Plugin) RemoveContainer(_ context.Context, _ *api.PodSandbox, ctr *api.Container) error {
	p.created.Delete(ctr.GetId())
	p.started.Delete(ctr.GetId())
	return nil
}

// podIdentity returns the Pod's namespace, name and UID in its own cluster.
func podIdentity(pod *api.PodSandbox) (namespace, name, uid string) {
	a := pod.GetAnnotations()
	namespace, name, uid = a[vclusterNamespaceAnnotation], a[vclusterNameAnnotation], a[vclusterUIDAnnotation]
	if namespace == "" || name == "" || uid == "" {
		return pod.GetNamespace(), pod.GetName(), pod.GetUid()
	}
	return namespace, name, uid
}

// installProxy copies the proxy binary into dir. It copies on every creation:
// the emptyDir is per Pod, and the binary is a few MB.
func installProxy(src string, dir *os.File) error {
	return copyFile(src, dir, podcontract.RestoreProxyBinaryName, 0o755)
}

// copyFile copies src into dir as name. The write replaces name atomically.
func copyFile(src string, dir *os.File, name string, perm os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	return snapshotruntime.WriteFileInDir(dir, name, perm, func(w io.Writer) error {
		_, err := io.Copy(w, in)
		return err
	})
}
