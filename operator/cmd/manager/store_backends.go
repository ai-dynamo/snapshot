// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/maintenance"
	"github.com/ai-dynamo/snapshot/operator/internal/maintenance/backends"
	"github.com/ai-dynamo/snapshot/operator/internal/storageprobe"
	operatortypes "github.com/ai-dynamo/snapshot/operator/internal/types"
)

// credentialsRefreshInterval is how long the credentials of a Secret are used
// before the Secret is read again, so that a rotated Secret reaches the next
// cleanup.
const credentialsRefreshInterval = 5 * time.Minute

// newMaintenanceQueue builds the maintenance queue. With a Snapshot namespace
// it serves every SnapshotStore; without one it serves the configured store.
func newMaintenanceQueue(mgr ctrl.Manager, cfg *operatortypes.ArtifactCleanupConfig, snapshotNamespace string,
	mountPath func(string) (string, bool),
) (*maintenance.Queue, error) {
	queue, err := maintenance.NewQueue(
		context.Background(),
		mgr.GetClient(),
		mgr.GetAPIReader(),
		mgr.GetEventRecorderFor("podsnapshotcontent-artifact-cleanup"),
		*cfg,
	)
	if err != nil {
		return nil, err
	}
	if snapshotNamespace != "" {
		factory := storeBackendFactory{
			reader: mgr.GetAPIReader(), namespace: snapshotNamespace, mountPath: mountPath,
			isMountPoint: processMountPointChecker(),
		}
		if cfg.S3 != nil {
			factory.caBundlePath = cfg.S3.CABundlePath
		}
		queue.UseStores(factory)
	}
	return queue, nil
}

// addressingPath is the addressing mode that puts the bucket in the path.
const addressingPath = "path"

// storeBackendFactory builds the maintenance backend of a SnapshotStore from
// what the store names: a claim that the operator mounts, or an S3 location
// with its Secret and CA bundle.
type storeBackendFactory struct {
	reader    client.Reader
	namespace string
	// mountPath returns where the operator mounts a claim.
	mountPath func(claimName string) (string, bool)
	// isMountPoint checks that the path of a claim is a mount point, as the agent does. Without it,
	// a claim that the pod spec lists but the kernel did not mount would be an ordinary directory
	// below another volume. A nil function skips the check.
	isMountPoint func(path string) (bool, error)
	// caBundlePath is the CA bundle of the operator process. A store with no
	// CA bundle of its own uses it.
	caBundlePath string
}

func (f storeBackendFactory) BackendFor(ctx context.Context, store *snapshotv1alpha1.SnapshotStore) (maintenance.Backend, error) {
	switch {
	case store.Spec.PVC != nil && store.Spec.S3 == nil:
		return f.pvc(store.Spec.PVC)
	case store.Spec.S3 != nil && store.Spec.PVC == nil:
		return f.s3(ctx, store.Spec.S3)
	default:
		return nil, fmt.Errorf("exactly one of pvc or s3 must be set")
	}
}

func (f storeBackendFactory) pvc(spec *snapshotv1alpha1.PVCStoreSpec) (maintenance.Backend, error) {
	mount, ok := f.mountPath(spec.ClaimName)
	if !ok {
		return nil, fmt.Errorf("claim %q is not mounted by the operator", spec.ClaimName)
	}
	if f.isMountPoint != nil {
		mounted, err := f.isMountPoint(mount)
		if err != nil {
			return nil, fmt.Errorf("check the mount of claim %q at %s: %w", spec.ClaimName, mount, err)
		}
		if !mounted {
			return nil, fmt.Errorf("claim %q is not mounted at %s in the operator", spec.ClaimName, mount)
		}
	}
	if slices.Contains(strings.Split(spec.SubPath, "/"), "..") {
		return nil, fmt.Errorf("subPath %q leaves the claim", spec.SubPath)
	}
	return backends.NewPVCBackend(filepath.Join(mount, filepath.FromSlash(spec.SubPath))), nil
}

func (f storeBackendFactory) s3(ctx context.Context, spec *snapshotv1alpha1.S3StoreSpec) (maintenance.Backend, error) {
	config := backends.S3ClientConfig{
		Region:       spec.Region,
		Endpoint:     spec.Endpoint,
		PathStyle:    spec.Addressing == addressingPath,
		CABundlePath: f.caBundlePath,
	}
	if ref := spec.CredentialsSecretRef; ref != nil {
		config.Credentials = aws.CredentialsProviderFunc(func(ctx context.Context) (aws.Credentials, error) {
			secret := &corev1.Secret{}
			if err := f.reader.Get(ctx, types.NamespacedName{Namespace: f.namespace, Name: ref.Name}, secret); err != nil {
				return aws.Credentials{}, fmt.Errorf("read Secret %q: %w", ref.Name, err)
			}
			credentials, err := storageprobe.ParseSharedCredentials(secret.Data[ref.Key])
			if err != nil {
				return aws.Credentials{}, fmt.Errorf("Secret %q key %q: %w", ref.Name, ref.Key, err)
			}
			credentials.CanExpire = true
			credentials.Expires = time.Now().Add(credentialsRefreshInterval)
			return credentials, nil
		})
	}
	if ref := spec.CABundleConfigMapRef; ref != nil {
		configMap := &corev1.ConfigMap{}
		if err := f.reader.Get(ctx, types.NamespacedName{Namespace: f.namespace, Name: ref.Name}, configMap); err != nil {
			return nil, fmt.Errorf("read ConfigMap %q: %w", ref.Name, err)
		}
		pem := configMap.Data[ref.Key]
		if pem == "" {
			return nil, fmt.Errorf("ConfigMap %q has no key %q", ref.Name, ref.Key)
		}
		config.CABundlePEM = []byte(pem)
	}
	s3Client, err := backends.NewS3Client(ctx, config)
	if err != nil {
		return nil, err
	}
	return backends.NewS3BackendWithClient(s3Client, spec.Bucket, spec.Prefix), nil
}
