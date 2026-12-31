// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nri

import (
	"fmt"
	"os"
	"path"
	"path/filepath"

	"github.com/containerd/nri/pkg/api"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

const (
	// CuInterposeLauncherSrc is where the agent image ships the launcher.
	CuInterposeLauncherSrc = "/usr/local/bin/cuinterpose-launch"

	// CuInterposeNodeDir holds the payload the runtime bind-mounts into opted-in
	// containers. daemonset.yaml mounts this node path at the same path in the
	// agent, so the mount source needs no translation. It stays outside every
	// Pod's volumes: the runtime resolves the source on the node after
	// CreateContainer returns, so a workload able to rename a component of it
	// would choose what gets mounted.
	CuInterposeNodeDir = "/var/lib/snapshot/cuinterpose"
)

// shapeCuInterposeCapture starts an opted-in checkpoint target under the
// cuinterpose launcher, with the agent's libraries at the delivery path. The
// runtime has already resolved the image's entrypoint into the process args, and
// the launcher receives the container's environment, so both stay unchanged.
// An error fails the container's creation: starting without the launcher would
// run a workload that cannot be checkpointed as requested.
func (p *Plugin) shapeCuInterposeCapture(pod *api.PodSandbox, ctr *api.Container) (*api.ContainerAdjustment, error) {
	// Check the container first, so an invalid annotation logs only for targets.
	if !needsCuInterposeDelivery(ctr) {
		return nil, nil
	}
	log := p.log.WithValues("pod", pod.GetNamespace()+"/"+pod.GetName(), "container", ctr.GetName())
	requested, err := podcontract.ParseCuInterposeAnnotation(pod.GetAnnotations())
	if err != nil {
		// Failing here would keep the Pod from starting. Capture reports the
		// invalid value on the PodSnapshot instead.
		log.Info("Ignoring invalid multi-GPU annotation", "error", err.Error())
		return nil, nil
	}
	if !requested {
		return nil, nil
	}
	args := ctr.GetArgs()
	if len(args) == 0 {
		return nil, fmt.Errorf("snapshot: container %q has no process to start with multi-GPU support", ctr.GetName())
	}

	if err := p.publishCuInterpose(); err != nil {
		log.Error(err, "Cannot publish multi-GPU support")
		return nil, fmt.Errorf("snapshot: publish multi-GPU support: %w", err)
	}

	// CRIU reapplies these flags to the restore bind, so they match a
	// read-only volume mount rather than adding flags restore never saw.
	adjust := &api.ContainerAdjustment{}
	adjust.AddMount(&api.Mount{
		Destination: podcontract.CuInterposeMountPath,
		Type:        "bind",
		Source:      p.cuInterposeNodeDir,
		Options:     []string{"rbind", "rprivate", "ro"},
	})
	// A command that already starts the launcher, kept from a manifest that
	// once installed the libraries itself, needs only the mount.
	if !podcontract.HasCuInterposeLauncher(args) {
		adjust.SetArgs(append(podcontract.CuInterposeLauncherPrefix(), args...))
	}
	log.Info("Container starts with multi-GPU support", "source", p.cuInterposeNodeDir)
	return adjust, nil
}

// needsCuInterposeDelivery reports whether the plugin delivers cuinterpose to a
// container of an opted-in Pod. The snapshot-control mount marks a checkpoint
// target. A container that mounts the delivery path delivers cuinterpose
// itself, and mounting over it would break it.
func needsCuInterposeDelivery(ctr *api.Container) bool {
	control := false
	for _, mount := range ctr.GetMounts() {
		if podcontract.IsCuInterposeDeliveryPath(mount.GetDestination()) {
			return false
		}
		if path.Clean(mount.GetDestination()) == podcontract.SnapshotControlMountPath {
			control = true
		}
	}
	return control
}

// publishCuInterpose copies the agent's libraries and launcher into the node
// directory the runtime binds from, on the first opted-in container. The
// payload is the agent's own and identical for every container, and each
// container mounts it read-only, so one copy serves the node. Restore verifies
// a checkpoint's library hashes against the same agent bundle. A copy that
// fails is tried again for the next container, rather than held for the
// agent's lifetime.
func (p *Plugin) publishCuInterpose() error {
	p.cuInterposeMu.Lock()
	defer p.cuInterposeMu.Unlock()
	if p.cuInterposePublished {
		return nil
	}
	if err := p.copyCuInterposeBundle(); err != nil {
		return err
	}
	p.cuInterposePublished = true
	return nil
}

func (p *Plugin) copyCuInterposeBundle() error {
	if err := os.MkdirAll(p.cuInterposeNodeDir, 0o755); err != nil {
		return fmt.Errorf("create %s: %w", p.cuInterposeNodeDir, err)
	}
	dir, err := os.Open(p.cuInterposeNodeDir)
	if err != nil {
		return err
	}
	defer dir.Close()

	for _, name := range types.CuInterposeLibraries {
		if err := copyFile(filepath.Join(p.cuInterposeLibDir, name), dir, name, 0o644); err != nil {
			return fmt.Errorf("copy %s: %w", name, err)
		}
	}
	launcher := path.Base(podcontract.CuInterposeLauncherPath)
	if err := copyFile(p.cuInterposeLauncher, dir, launcher, 0o755); err != nil {
		return fmt.Errorf("copy %s: %w", launcher, err)
	}
	return nil
}
