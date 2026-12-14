// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package coordinatortls

import (
	"fmt"
	"net"
	"strings"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/util/validation"
)

// Config configures an Issuer.
type Config struct {
	// Namespace holds the three resources.
	Namespace string
	// CASecret names the Opaque Secret that holds the CA: ca.crt and ca.key.
	CASecret string
	// TLSSecret names the kubernetes.io/tls Secret that holds the
	// coordinator's serving certificate: tls.crt and tls.key.
	TLSSecret string
	// CABundle names the ConfigMap that holds the trust bundle: ca.crt.
	CABundle string
	// ServerName is the serving certificate's only DNS name, the name the
	// agents verify.
	ServerName string
	// Log receives each certificate issued, and each failure. It is never
	// given a key.
	Log logr.Logger
}

// Validate checks that the issuer is disabled or has a complete set of
// resource names and a DNS name for the serving certificate.
func (cfg Config) Validate() error {
	flags := []struct {
		name, value string
		validate    func(string) []string
	}{
		{"--coordinator-tls-namespace", cfg.Namespace, validation.IsDNS1123Label},
		{"--coordinator-ca-secret", cfg.CASecret, validation.IsDNS1123Subdomain},
		{"--coordinator-tls-secret", cfg.TLSSecret, validation.IsDNS1123Subdomain},
		{"--coordinator-ca-bundle", cfg.CABundle, validation.IsDNS1123Subdomain},
		{"--coordinator-server-name", cfg.ServerName, validation.IsDNS1123Subdomain},
	}
	var missing []string
	for _, f := range flags {
		if f.value == "" {
			missing = append(missing, f.name)
		}
	}
	switch len(missing) {
	case len(flags):
		return nil
	case 0:
	default:
		return fmt.Errorf("set every coordinator TLS flag or none: missing %s", strings.Join(missing, ", "))
	}
	// The CA Secret is Opaque and the serving Secret kubernetes.io/tls, and a
	// Secret's type cannot change. The ConfigMap may share either name.
	if cfg.CASecret == cfg.TLSSecret {
		return fmt.Errorf("--coordinator-ca-secret and --coordinator-tls-secret both name %q", cfg.CASecret)
	}
	// The certificate carries the server name as a DNS name only, and an IP
	// address verifies against IP addresses only. A name that never verifies
	// would make the issuer replace the serving certificate on every resync.
	if net.ParseIP(cfg.ServerName) != nil {
		return fmt.Errorf("--coordinator-server-name %q is an IP address, not a DNS name", cfg.ServerName)
	}
	for _, f := range flags {
		if errs := f.validate(f.value); len(errs) > 0 {
			return fmt.Errorf("%s %q: %s", f.name, f.value, strings.Join(errs, "; "))
		}
	}
	return nil
}
