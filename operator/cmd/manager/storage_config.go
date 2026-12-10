// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"os"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/yaml"

	"github.com/ai-dynamo/snapshot/api/storage"
)

// mustStorageConfig reads configPath and returns its decoded form alongside
// the store ID it configures. The S3 access settings at accessPath are added
// to an S3 store. On invalid configuration, it logs the error and exits with
// status 1.
func mustStorageConfig(configPath, accessPath string) (storage.Config, string) {
	cfg, err := loadStorageConfig(configPath)
	if err == nil {
		err = applyS3AccessSettings(&cfg, accessPath)
	}
	if err != nil {
		ctrl.Log.Error(err, "invalid storage configuration")
		os.Exit(1)
	}
	storeID, err := configuredStoreID(cfg, configPath)
	if err != nil {
		ctrl.Log.Error(err, "invalid storage configuration")
		os.Exit(1)
	}
	return cfg, storeID
}

// validateContentBinding requires a configured store when binding is on,
// because the default store is made from it.
func validateContentBinding(storeID string, enabled bool) error {
	if enabled && storeID == "" {
		return fmt.Errorf("bind-new-contents requires snapshot-storage-config")
	}
	return nil
}

// validateSnapshotNamespace refuses binding without the namespace of the pod,
// because the SnapshotStore controller does not run without it and no store
// becomes Ready.
func validateSnapshotNamespace(namespace string, bindingEnabled bool) error {
	if bindingEnabled && namespace == "" {
		return fmt.Errorf("bind-new-contents requires POD_NAMESPACE")
	}
	return nil
}

// loadStorageConfig reads and decodes the chart-rendered storage.yaml.
// configPath == "" is the legacy mode: older deployments supply only
// snapshot-storage-base-path and no resolved backend configuration at all.
func loadStorageConfig(configPath string) (storage.Config, error) {
	if configPath == "" {
		return storage.Config{}, nil
	}
	data, err := os.ReadFile(configPath)
	if err != nil {
		return storage.Config{}, fmt.Errorf("read storage configuration: %w", err)
	}
	var cfg storage.Config
	if err := yaml.UnmarshalStrict(data, &cfg); err != nil {
		return storage.Config{}, fmt.Errorf("decode storage configuration: %w", err)
	}
	return cfg, nil
}

// s3AccessSettings say how the S3 store is reached. The chart renders them in
// s3-access.yaml, apart from the location in storage.yaml.
type s3AccessSettings struct {
	CredentialsSecretRef *storage.KeyRef `json:"credentialsSecretRef,omitempty"`
	Addressing           string          `json:"addressing,omitempty"`
	AllowHTTP            bool            `json:"allowHTTP,omitempty"`
	CABundleConfigMapRef *storage.KeyRef `json:"caBundleConfigMapRef,omitempty"`
}

// applyS3AccessSettings reads the settings at accessPath into the S3 store of
// cfg. An empty path or a configuration without an S3 store reads nothing.
func applyS3AccessSettings(cfg *storage.Config, accessPath string) error {
	if accessPath == "" || cfg.S3 == nil {
		return nil
	}
	data, err := os.ReadFile(accessPath)
	if err != nil {
		return fmt.Errorf("read S3 access settings: %w", err)
	}
	var access s3AccessSettings
	if err := yaml.UnmarshalStrict(data, &access); err != nil {
		return fmt.Errorf("decode S3 access settings: %w", err)
	}
	cfg.S3.CredentialsSecretRef = access.CredentialsSecretRef
	cfg.S3.Addressing = access.Addressing
	cfg.S3.AllowHTTP = access.AllowHTTP
	cfg.S3.CABundleConfigMapRef = access.CABundleConfigMapRef
	return nil
}

// configuredStoreID validates the deployment's resolved backend configuration
// and returns the store identity for whichever single backend it configures.
// Helm supplies it today; a future storage-class resolver can supply the same
// inputs without exposing backend-specific settings in the agent's API.
func configuredStoreID(cfg storage.Config, configPath string) (string, error) {
	if configPath == "" {
		return "", nil
	}
	switch {
	case cfg.PVC != nil && cfg.S3 != nil:
		return "", fmt.Errorf("storage configuration must select exactly one backend, found both pvc and s3")
	case cfg.PVC != nil:
		storeID, err := cfg.PVC.StoreID()
		if err != nil {
			return "", err
		}
		basePath, err := cfg.PVC.NormalizedBasePath()
		if err != nil {
			return "", err
		}
		// The current deployment mounts and uses the whole claim. Accepting a
		// subdirectory would identify a location its filesystem callers do not use.
		if basePath != storage.PVCRoot {
			return "", fmt.Errorf("only the PVC root %q is currently supported", storage.PVCRoot)
		}
		return storeID, nil
	case cfg.S3 != nil:
		// Normalize in place: downstream consumers (the PageBroker S3
		// ConfigMap and the maintenance backend) read cfg.S3.Prefix directly
		// and must see the same key space the store ID was hashed from.
		normalizedPrefix, err := cfg.S3.NormalizedPrefix()
		if err != nil {
			return "", err
		}
		cfg.S3.Prefix = normalizedPrefix
		switch cfg.S3.Addressing {
		case "", addressingPath, "virtual":
		default:
			return "", fmt.Errorf("S3 addressing must be path or virtual, got %q", cfg.S3.Addressing)
		}
		return cfg.S3.StoreID()
	default:
		return "", fmt.Errorf("storage configuration must select a backend (pvc or s3)")
	}
}
