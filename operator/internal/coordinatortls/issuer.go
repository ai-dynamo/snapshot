// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package coordinatortls

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatortypes "github.com/ai-dynamo/snapshot/operator/internal/types"
)

// resyncPeriod is how often the issuer checks its resources.
const resyncPeriod = time.Minute

const (
	componentLabel          = "app.kubernetes.io/component"
	coordinatorTLSComponent = "coordinator-tls"
)

// Issuer keeps the three resources valid. It is a manager.Runnable that runs
// on the leader only.
type Issuer struct {
	cfg    Config
	reader client.Reader
	writer client.Writer
}

// NewIssuer returns an Issuer that reads through reader, the manager's API
// reader, so that it needs no cache and no watch, and writes through writer.
func NewIssuer(cfg Config, reader client.Reader, writer client.Writer) *Issuer {
	return &Issuer{cfg: cfg, reader: reader, writer: writer}
}

// NeedLeaderElection implements manager.LeaderElectionRunnable: only the
// leader writes the resources.
func (i *Issuer) NeedLeaderElection() bool { return true }

// Start checks the resources at startup and after each resync interval. A
// failed pass is retried at the next resync.
func (i *Issuer) Start(ctx context.Context) error {
	wait.UntilWithContext(ctx, func(ctx context.Context) {
		if err := i.Reconcile(ctx, time.Now()); err != nil {
			i.cfg.Log.Error(err, "Failed to issue the coordinator's TLS certificate")
		}
	}, resyncPeriod)
	return nil
}

// Reconcile ensures the CA, trust bundle and serving certificate in that
// order. On a failed write, the next pass starts with the persisted resources.
func (i *Issuer) Reconcile(ctx context.Context, now time.Time) error {
	ca, err := i.ensureCA(ctx, now)
	if err != nil {
		return err
	}
	if err = i.ensureBundle(ctx, ca); err != nil {
		return err
	}
	return i.ensureServing(ctx, ca, now)
}

func (i *Issuer) ensureCA(ctx context.Context, now time.Time) (*authority, error) {
	secret, err := i.readSecret(ctx, i.cfg.CASecret, "--coordinator-ca-secret", corev1.SecretTypeOpaque)
	if err != nil {
		return nil, fmt.Errorf("read the coordinator's CA Secret: %w", err)
	}
	ca, invalid := validCA(secret.Data[caCertKey], secret.Data[caKeyKey], now)
	if invalid == nil {
		return ca, nil
	}
	certPEM, keyPEM, err := newCA(now)
	if err != nil {
		return nil, fmt.Errorf("create the coordinator's CA: %w", err)
	}
	secret.Data = map[string][]byte{caCertKey: certPEM, caKeyKey: keyPEM}
	if err := i.write(ctx, secret); err != nil {
		return nil, fmt.Errorf("write the coordinator's CA Secret: %w", err)
	}
	ca, err = validCA(secret.Data[caCertKey], secret.Data[caKeyKey], now)
	if err != nil {
		return nil, fmt.Errorf("load the coordinator's CA as persisted: %w", err)
	}
	i.cfg.Log.Info("Issued the coordinator's CA",
		"secret", secret.Name, "notAfter", ca.cert.NotAfter, "reason", invalid.Error())
	return ca, nil
}

func (i *Issuer) ensureBundle(ctx context.Context, ca *authority) error {
	bundle := &corev1.ConfigMap{ObjectMeta: i.meta(i.cfg.CABundle)}
	if err := i.readResource(ctx, bundle, "ConfigMap", "--coordinator-ca-bundle"); err != nil {
		return fmt.Errorf("read the coordinator's CA bundle: %w", err)
	}
	certPEM := string(encodeCertificate(ca.cert.Raw))
	if validBundle(bundle, certPEM) {
		return nil
	}
	bundle.Data = map[string]string{bundleKey: certPEM}
	bundle.BinaryData = nil
	if err := i.write(ctx, bundle); err != nil {
		return fmt.Errorf("write the coordinator's CA bundle: %w", err)
	}
	return nil
}

func (i *Issuer) ensureServing(ctx context.Context, ca *authority, now time.Time) error {
	secret, err := i.readSecret(ctx, i.cfg.TLSSecret, "--coordinator-tls-secret", corev1.SecretTypeTLS)
	if err != nil {
		return fmt.Errorf("read the coordinator's serving Secret: %w", err)
	}
	invalid := validServing(secret.Data[corev1.TLSCertKey], secret.Data[corev1.TLSPrivateKeyKey],
		ca.cert, i.cfg.ServerName, now)
	if invalid == nil {
		return nil
	}
	certPEM, keyPEM, err := signServing(ca, i.cfg.ServerName, now)
	if err != nil {
		return fmt.Errorf("sign the coordinator's serving certificate: %w", err)
	}
	secret.Data = map[string][]byte{corev1.TLSCertKey: certPEM, corev1.TLSPrivateKeyKey: keyPEM}
	if err := i.write(ctx, secret); err != nil {
		return fmt.Errorf("write the coordinator's serving Secret: %w", err)
	}
	i.cfg.Log.Info("Issued the coordinator's serving certificate", "secret", secret.Name, "reason", invalid.Error())
	return nil
}

// readSecret sets the type for a new Secret and checks it on an existing one.
func (i *Issuer) readSecret(ctx context.Context, name, flag string, expectedType corev1.SecretType) (*corev1.Secret, error) {
	secret := &corev1.Secret{ObjectMeta: i.meta(name)}
	if err := i.readResource(ctx, secret, "Secret", flag); err != nil {
		return nil, err
	}
	switch {
	case secret.ResourceVersion == "":
		secret.Type = expectedType
	case secret.Type != expectedType:
		return nil, fmt.Errorf("name collision: Secret %s selected by %s has type %q, expected %q",
			client.ObjectKeyFromObject(secret), flag, secret.Type, expectedType)
	}
	return secret, nil
}

// readResource accepts an absent resource or one managed by this issuer.
func (i *Issuer) readResource(ctx context.Context, obj client.Object, kind, flag string) error {
	key := client.ObjectKeyFromObject(obj)
	if err := i.reader.Get(ctx, key, obj); err != nil {
		return client.IgnoreNotFound(err)
	}
	objectLabels := obj.GetLabels()
	if objectLabels[operatortypes.ManagedByLabel] != operatortypes.ManagedByOperator ||
		objectLabels[componentLabel] != coordinatorTLSComponent {
		return fmt.Errorf("name collision: %s %s selected by %s has missing or different issuer labels", kind, key, flag)
	}
	return nil
}

// write labels obj as the issuer's, keeping its other labels. Then it
// creates obj when it was absent, and otherwise updates it on the
// resourceVersion read, so that a concurrent write makes it fail.
func (i *Issuer) write(ctx context.Context, obj client.Object) error {
	issuerLabels := operatortypes.Labels()
	issuerLabels[componentLabel] = coordinatorTLSComponent
	obj.SetLabels(labels.Merge(obj.GetLabels(), issuerLabels))
	if obj.GetResourceVersion() == "" {
		return i.writer.Create(ctx, obj)
	}
	return i.writer.Update(ctx, obj)
}

func (i *Issuer) meta(name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Namespace: i.cfg.Namespace, Name: name}
}
