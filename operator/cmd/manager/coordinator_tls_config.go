// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"fmt"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/ai-dynamo/snapshot/operator/internal/coordinatortls"
)

// bindCoordinatorTLSFlags binds the flags of the built-in issuer of the
// coordinator's TLS certificate. The chart sets all of them for the operator
// to issue the certificate, and none when the cluster provides it.
func bindCoordinatorTLSFlags(flags *flag.FlagSet) *coordinatortls.Config {
	cfg := &coordinatortls.Config{}
	flags.StringVar(&cfg.Namespace, "coordinator-tls-namespace", "",
		"Namespace of the coordinator's CA Secret, TLS Secret and CA bundle ConfigMap, which the operator issues")
	flags.StringVar(&cfg.CASecret, "coordinator-ca-secret", "",
		"Name of the Secret that holds the coordinator's CA certificate and key, which only the operator reads")
	flags.StringVar(&cfg.TLSSecret, "coordinator-tls-secret", "",
		"Name of the kubernetes.io/tls Secret that holds the coordinator's serving certificate and key")
	flags.StringVar(&cfg.CABundle, "coordinator-ca-bundle", "",
		"Name of the ConfigMap that holds the CA certificates the agents trust for the coordinator")
	flags.StringVar(&cfg.ServerName, "coordinator-server-name", "",
		"DNS name of the coordinator's serving certificate, which the agents verify")
	return cfg
}

// addCoordinatorTLSIssuer adds the issuer to mgr when its flags are set. With
// none set it adds nothing, so the operator writes none of the resources, and
// with only some set it returns an error.
func addCoordinatorTLSIssuer(mgr manager.Manager, cfg *coordinatortls.Config) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	if cfg.Namespace == "" {
		return nil
	}
	cfg.Log = ctrl.Log.WithName("coordinator-tls")
	return mgr.Add(coordinatortls.NewIssuer(*cfg, mgr.GetAPIReader(), mgr.GetClient()))
}

// validateCoordinatorCABundle prevents two writers from replacing the same
// ConfigMap when PageBroker uses S3.
func validateCoordinatorCABundle(cfg *coordinatortls.Config, s3Namespace, s3ConfigName string) error {
	if cfg.CABundle != "" && cfg.Namespace == s3Namespace && cfg.CABundle == s3ConfigName {
		return fmt.Errorf("--coordinator-ca-bundle and --pagebroker-s3-config-name both name ConfigMap %s/%s", s3Namespace, s3ConfigName)
	}
	return nil
}
