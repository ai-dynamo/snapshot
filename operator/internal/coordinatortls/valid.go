// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package coordinatortls

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
)

// renewalWindow is how long before expiry to renew a serving certificate.
const renewalWindow = 90 * 24 * time.Hour

const (
	caCertKey = "ca.crt"
	caKeyKey  = "ca.key"
	bundleKey = "ca.crt"
)

// validCA returns the CA that ca.crt and ca.key hold when it may sign: the two
// load together, the certificate is a CA whose key signs certificates, and it
// permits server authentication without DNS name constraints, has no unhandled
// critical extensions, and is valid at now.
func validCA(certPEM, keyPEM []byte, now time.Time) (*authority, error) {
	if len(certPEM) == 0 || len(keyPEM) == 0 {
		return nil, errors.New("ca.crt or ca.key is missing")
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("ca.crt and ca.key do not load together: %w", err)
	}
	switch {
	case !signsCertificates(pair.Leaf):
		return nil, errors.New("ca.crt is not a CA that signs certificates")
	case len(pair.Leaf.UnhandledCriticalExtensions) != 0:
		return nil, errors.New("ca.crt has an unhandled critical extension")
	case len(pair.Leaf.PermittedDNSDomains) != 0 || len(pair.Leaf.ExcludedDNSDomains) != 0:
		return nil, errors.New("ca.crt has DNS name constraints")
	case (len(pair.Leaf.ExtKeyUsage) != 0 || len(pair.Leaf.UnknownExtKeyUsage) != 0) &&
		!slices.Contains(pair.Leaf.ExtKeyUsage, x509.ExtKeyUsageServerAuth) &&
		!slices.Contains(pair.Leaf.ExtKeyUsage, x509.ExtKeyUsageAny):
		return nil, errors.New("ca.crt does not permit server authentication")
	case now.Before(pair.Leaf.NotBefore):
		return nil, fmt.Errorf("ca.crt is not valid until %s", pair.Leaf.NotBefore.Format(time.RFC3339))
	case !now.Before(pair.Leaf.NotAfter):
		return nil, fmt.Errorf("ca.crt expired at %s", pair.Leaf.NotAfter.Format(time.RFC3339))
	}
	return &authority{cert: pair.Leaf, key: pair.PrivateKey}, nil
}

// validBundle reports whether the trust bundle contains only the current CA.
func validBundle(bundle *corev1.ConfigMap, certPEM string) bool {
	return len(bundle.Data) == 1 && len(bundle.BinaryData) == 0 && bundle.Data[bundleKey] == certPEM
}

// validServing checks that the key pair verifies against ca for serverName at
// now, and that the leaf is outside its renewal window.
func validServing(certPEM, keyPEM []byte, ca *x509.Certificate, serverName string, now time.Time) error {
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return fmt.Errorf("tls.crt and tls.key do not load together: %w", err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	if _, err := pair.Leaf.Verify(x509.VerifyOptions{
		Roots: roots, DNSName: serverName, CurrentTime: now,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		return fmt.Errorf("tls.crt does not verify: %w", err)
	}
	if !pair.Leaf.NotAfter.After(now.Add(renewalWindow)) {
		return fmt.Errorf("tls.crt expires at %s, within the renewal window", pair.Leaf.NotAfter.Format(time.RFC3339))
	}
	return nil
}

func signsCertificates(cert *x509.Certificate) bool {
	return cert.IsCA && cert.BasicConstraintsValid && cert.KeyUsage&x509.KeyUsageCertSign != 0
}
