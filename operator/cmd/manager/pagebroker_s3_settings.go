// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"os"
	"path/filepath"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/yaml"
)

// pageBrokerS3Settings are the members of PageBroker's S3 configuration that
// are not store identity inputs. The chart renders them beside storage.yaml.
type pageBrokerS3Settings struct {
	Addressing string              `json:"addressing,omitempty"`
	AllowHTTP  bool                `json:"allowHttp,omitempty"`
	CAFile     string              `json:"caFile,omitempty"`
	Limits     *pageBrokerS3Limits `json:"limits,omitempty"`
}

// pageBrokerS3Limits mirrors PageBroker's "limits" object. PageBroker applies
// its own bounds and defaults to every member left out.
type pageBrokerS3Limits struct {
	TransactionSeconds   *uint64 `json:"transactionSeconds,omitempty"`
	StagingBytes         *uint64 `json:"stagingBytes,omitempty"`
	ActiveTransactions   *uint64 `json:"activeTransactions,omitempty"`
	UploadPartBytes      *uint64 `json:"uploadPartBytes,omitempty"`
	UploadBufferBytes    *uint64 `json:"uploadBufferBytes,omitempty"`
	UploadActiveFiles    *uint64 `json:"uploadActiveFiles,omitempty"`
	RequestSeconds       *uint64 `json:"requestSeconds,omitempty"`
	UploadRequestRetries *uint64 `json:"uploadRequestRetries,omitempty"`
	UploadConnectSeconds *uint64 `json:"uploadConnectSeconds,omitempty"`
}

// loadPageBrokerS3Settings reads the chart-rendered settings file. An empty
// path means none were rendered and PageBroker keeps its defaults.
func loadPageBrokerS3Settings(path string) (pageBrokerS3Settings, error) {
	if path == "" {
		return pageBrokerS3Settings{}, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return pageBrokerS3Settings{}, fmt.Errorf("read PageBroker S3 settings: %w", err)
	}
	var settings pageBrokerS3Settings
	if err := yaml.UnmarshalStrict(data, &settings); err != nil {
		return pageBrokerS3Settings{}, fmt.Errorf("decode PageBroker S3 settings: %w", err)
	}
	if err := settings.validate(); err != nil {
		return pageBrokerS3Settings{}, err
	}
	return settings, nil
}

func (s pageBrokerS3Settings) validate() error {
	switch s.Addressing {
	case "", addressingPath, "virtual":
	default:
		return fmt.Errorf("PageBroker S3 addressing must be path or virtual, got %q", s.Addressing)
	}
	if s.CAFile != "" && !filepath.IsAbs(s.CAFile) {
		return fmt.Errorf("PageBroker S3 caFile must be an absolute path, got %q", s.CAFile)
	}
	return nil
}

// mustPageBrokerS3Settings loads the settings or exits with status 1.
func mustPageBrokerS3Settings(path string) pageBrokerS3Settings {
	settings, err := loadPageBrokerS3Settings(path)
	if err != nil {
		ctrl.Log.Error(err, "invalid PageBroker S3 settings")
		os.Exit(1)
	}
	return settings
}

// startupCABundleReader returns a function that reads the CA bundle that
// PageBroker starts with. An empty path means the system roots. The file is read
// at each call, because the mounted ConfigMap changes in place when the bundle
// is rotated, and PageBroker takes the new bundle when it restarts.
func startupCABundleReader(path string) func() ([]byte, error) {
	return func() ([]byte, error) {
		if path == "" {
			return nil, nil
		}
		return os.ReadFile(path)
	}
}

// mustReadStartupCABundle checks at start that the bundle can be read, or exits with status 1.
func mustReadStartupCABundle(read func() ([]byte, error), path string) {
	if _, err := read(); err != nil {
		ctrl.Log.Error(err, "unable to read the startup CA bundle of PageBroker", "path", path)
		os.Exit(1)
	}
}

// validatePodNamespace refuses an S3 default store without POD_NAMESPACE. The
// operator reads the Secrets and CA bundles of stores from that namespace, and
// without it no SnapshotStore is served, so the cleanup of S3 content could not run.
func validatePodNamespace(s3Default bool, podNamespace string) error {
	if s3Default && podNamespace == "" {
		return fmt.Errorf("POD_NAMESPACE is required with an S3 storage configuration: " +
			"the operator reads the Secrets of stores from that namespace")
	}
	return nil
}
