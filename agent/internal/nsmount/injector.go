// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package nsmount bind-mounts directories into a foreign process's mount
// namespace via the ns-bind-mount C helper (cmd/ns-bind-mount).
package nsmount

import (
	"context"
	"fmt"
	"os"
	"runtime"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	"github.com/go-logr/logr"
)

const (
	// SnapshotBinSrc is the agent-side directory containing the binary bundle.
	SnapshotBinSrc = "/snapshot-binaries"
	// CuInterposeBundlePath holds the libraries restored at their capture-time paths.
	CuInterposeBundlePath = SnapshotBinSrc + "/snapshot-cuda"
	// SnapshotBinDst is the mount destination inside the placeholder namespace.
	SnapshotBinDst = "/tmp/snapshot-binaries"
	// CheckpointSrc is the fixed agent-side checkpoint mount.
	CheckpointSrc = types.CheckpointBasePath
	// NodeCacheArtifactsSrc is the only part of the node cache a restore may
	// mount: the published checkpoint copies, never the cache root itself.
	NodeCacheArtifactsSrc = types.NodeCacheBasePath + "/" + artifact.DirectoryName
	// CheckpointDst is the mount destination for checkpoint data inside the
	// placeholder namespace.
	CheckpointDst = "/tmp/checkpoint"
	// PageBrokerRestoreSrc is the agent-side PageBroker restore staging root.
	PageBrokerRestoreSrc = "/pagebroker/staging/restore"
	// PageBrokerDst is the mount destination for PageBroker staging inside the placeholder namespace.
	PageBrokerDst = "/tmp/pagebroker"
)

// Bundle layout. Three places have to agree on it: agent/Dockerfile builds it,
// useInjectedBundle points PATH at it, and LoaderCommand
// (used by runtime.restoreTarCmd and the nsrestore shims) invokes the binaries
// inside it.
//
// The kernel reads a binary's PT_INTERP before LD_LIBRARY_PATH applies, so a
// bundled binary exec'd directly runs under the placeholder's loader and glibc,
// which may be older than the agent's. So every bundled binary that runs inside
// the placeholder and needs the agent's glibc escapes PT_INTERP by naming the
// loader explicitly, with `--library-path libc:lib`: libc/ holds the loader and
// its glibc as a matched pair, lib/ the rest of the closure. Neither is on
// LD_LIBRARY_PATH. The placeholder's own binaries that criu and tar start (sh,
// gzip) inherit nsrestore's environment, and would load the bundle's libraries,
// built against the agent's glibc, in place of their own.
//
// criu (started by go-criu as `<path> swrk <fd>`) and the tar and ip it starts
// from PATH cannot take loader arguments. shim/ holds symlinks to the static
// nsrestore under their names: started under one of them, nsrestore execs
// LoaderCommand for the bundled binary and nothing else. criu's path and the
// front of PATH point at shim/.
//
// cuda-checkpoint-helper is not shimmed. nsrestore runs it after CRIU through a
// descriptor opened beforehand, because CRIU may remove the bundle mount, which
// would take the loader with it. It needs GLIBC_2.34, the same floor as
// libcuinterpose, which loads into the workload and cannot be wrapped at all.
//
// The bundled loader reads the placeholder's /etc/ld.so.preload, like any
// loader, so a placeholder that preloads a library needing a glibc newer than
// the bundle's can still break the binaries started through it.
const (
	// BundleLibDir holds the non-glibc shared-library closure for LoaderCommand.
	BundleLibDir = "lib"
	// BundleLibcDir holds the matched loader and glibc for LoaderCommand.
	BundleLibcDir = "libc"
	// BundleShimDir holds the nsrestore symlinks named after BundleShims.
	BundleShimDir = "shim"
	// BundleCRIU restores the checkpoint.
	BundleCRIU = "criu"
	// BundleTar extracts rootfs diffs during restore and tmpfs images for criu.
	BundleTar = "tar"
	// BundleIP restores links and routes for criu.
	BundleIP = "ip"
	// ArchARM64 is the GOARCH value for linux/arm64.
	ArchARM64 = "arm64"
	// LoaderAMD64 is the ELF interpreter name on linux/amd64.
	LoaderAMD64 = "ld-linux-x86-64.so.2"
	// LoaderARM64 is the ELF interpreter name on linux/arm64.
	LoaderARM64 = "ld-linux-aarch64.so.1"
)

// BundleShims are the bundled binaries started through shim/. agent/Dockerfile
// creates one symlink per entry.
var BundleShims = []string{BundleCRIU, BundleTar, BundleIP}

// BundleLoader is the ELF interpreter in BundleLibcDir for the architecture
// the agent was built for.
var BundleLoader = bundleLoader(runtime.GOARCH)

func bundleLoader(goarch string) string {
	if goarch == ArchARM64 {
		return LoaderARM64
	}
	return LoaderAMD64
}

// MountPoint represents an active bind-mount of a directory inside a foreign
// namespace. The caller must call Unmount or Release when done.
type MountPoint interface {
	// Unmount removes the bind-mount from the target namespace.
	// It is idempotent and bounds the supplied context with an internal timeout.
	Unmount(ctx context.Context) error

	// Release closes the namespace fd without unmounting. The mount remains
	// until the target namespace is destroyed. Subsequent cleanup is a no-op.
	Release() error

	// NsFd returns the pinned mount-namespace fd opened at Mount time.
	// Valid until Unmount or Release is called. Test mocks may return nil.
	NsFd() *os.File
}

// NSMounter installs the binary bundle, the cuinterpose libraries, and a selected
// checkpoint artifact at their fixed destinations in a placeholder container's
// mount namespace.
type NSMounter struct {
	mounter mounter
	log     logr.Logger
}

// New returns an NSMounter backed by the ns-bind-mount binary at its default
// location.
func New(log logr.Logger) *NSMounter {
	return newWithMounter(newExecMounter(defaultBinaryPath, log), log)
}

func newWithMounter(m mounter, log logr.Logger) *NSMounter {
	return &NSMounter{
		mounter: m,
		log:     log,
	}
}

// MountBundle exposes the agent binary bundle read-only and executable.
func (nsm *NSMounter) MountBundle(ctx context.Context, pid int) (MountPoint, error) {
	nsm.log.Info("mounting bundle into placeholder namespace", "pid", pid)
	ref, err := nsm.mounter.MountBundle(ctx, pid)
	if err != nil {
		return nil, err
	}
	return &mountPoint{mount: ref}, nil
}

// MountCuInterpose exposes the bundle's cuinterpose libraries read-only and
// executable at podcontract.CuInterposeMountPath, their capture-time path, in the
// namespace pinned by namespaceMount.
func (nsm *NSMounter) MountCuInterpose(ctx context.Context, namespaceMount MountPoint) (MountPoint, error) {
	nsm.log.Info("mounting cuinterpose libraries into placeholder namespace")
	ref, err := nsm.mounter.MountCuInterpose(ctx, namespaceMount.NsFd())
	if err != nil {
		return nil, err
	}
	return &mountPoint{mount: ref}, nil
}

// MountArtifact exposes one validated checkpoint artifact read-only and
// non-executable in the namespace pinned by namespaceMount.
func (nsm *NSMounter) MountArtifact(ctx context.Context, namespaceMount MountPoint, src string) (MountPoint, error) {
	if err := validateArtifactSource(src); err != nil {
		return nil, err
	}
	if namespaceMount == nil || namespaceMount.NsFd() == nil {
		return nil, fmt.Errorf("mount artifact: pinned mount namespace is required")
	}
	nsm.log.Info("mounting checkpoint into placeholder namespace", "src", src)
	ref, err := nsm.mounter.MountCheckpoint(ctx, namespaceMount.NsFd(), src)
	if err != nil {
		return nil, err
	}
	return &mountPoint{mount: ref}, nil
}

// MountPageBroker exposes a staged PageBroker restore using the namespace
// already pinned for the agent bundle.
func (nsm *NSMounter) MountPageBroker(ctx context.Context, namespaceMount MountPoint, src string) (MountPoint, error) {
	if err := validateWithin(PageBrokerRestoreSrc, src); err != nil {
		return nil, err
	}
	if namespaceMount == nil || namespaceMount.NsFd() == nil {
		return nil, fmt.Errorf("mount PageBroker: pinned mount namespace is required")
	}
	ref, err := nsm.mounter.MountPageBroker(ctx, namespaceMount.NsFd(), src)
	if err != nil {
		return nil, err
	}
	return &mountPoint{mount: ref}, nil
}

type mountPoint struct {
	mount mountRef
}

func (h *mountPoint) Unmount(ctx context.Context) error {
	return h.mount.Unmount(ctx)
}

func (h *mountPoint) Release() error {
	return h.mount.Release()
}

func (h *mountPoint) NsFd() *os.File {
	return h.mount.NsFd()
}
