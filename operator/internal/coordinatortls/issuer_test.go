// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package coordinatortls

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/cert"
	"k8s.io/client-go/util/keyutil"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	operatortypes "github.com/ai-dynamo/snapshot/operator/internal/types"
)

var issuedAt = time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC)

func issuerConfig(namespace string) Config {
	return Config{Namespace: namespace, ServerName: "snapshot-coordinator",
		CASecret: "coordinator-ca", CABundle: "coordinator-bundle", TLSSecret: "coordinator-tls"}
}

type issuerResources struct {
	ca      corev1.Secret
	bundle  corev1.ConfigMap
	serving corev1.Secret
}

func (r *issuerResources) objects() []client.Object {
	return []client.Object{&r.ca, &r.bundle, &r.serving}
}

func readResources(t *testing.T, c client.Reader, cfg Config) *issuerResources {
	t.Helper()
	state := &issuerResources{}
	names := []string{cfg.CASecret, cfg.CABundle, cfg.TLSSecret}
	for i, obj := range state.objects() {
		require.NoError(t, c.Get(t.Context(), client.ObjectKey{Namespace: cfg.Namespace, Name: names[i]}, obj))
	}
	return state
}

// requireWrites checks which resources reconcile changed after the test
// finished arranging its inputs. A missing resource has an empty version.
func requireWrites(t *testing.T, before, after *issuerResources, want [3]bool) {
	t.Helper()
	for i, obj := range before.objects() {
		current := after.objects()[i]
		assert.Equal(t, want[i], obj.GetResourceVersion() != current.GetResourceVersion(), current.GetName())
	}
}

func serves(t *testing.T, state *issuerResources, cfg Config, now time.Time) {
	t.Helper()
	assert.Len(t, state.bundle.Data, 1)
	assert.Empty(t, state.bundle.BinaryData)
	chain, err := cert.ParseCertsPEM([]byte(state.bundle.Data[bundleKey]))
	require.NoError(t, err)
	require.Len(t, chain, 1)
	ca, err := validCA(state.ca.Data[caCertKey], state.ca.Data[caKeyKey], now)
	require.NoError(t, err)
	require.Equal(t, ca.cert.Raw, chain[0].Raw)

	serving, err := tls.X509KeyPair(state.serving.Data[corev1.TLSCertKey], state.serving.Data[corev1.TLSPrivateKeyKey])
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(chain[0])
	_, err = serving.Leaf.Verify(x509.VerifyOptions{DNSName: cfg.ServerName, Roots: roots, CurrentTime: now})
	require.NoError(t, err)
}

func TestIssuerCreatesAndReusesResources(t *testing.T) {
	c := fake.NewClientBuilder().Build()
	cfg := issuerConfig("snapshot")
	issuer := NewIssuer(cfg, c, c)
	require.NoError(t, issuer.Reconcile(t.Context(), issuedAt))
	state := readResources(t, c, cfg)
	serves(t, state, cfg, issuedAt)

	assert.Equal(t, corev1.SecretTypeOpaque, state.ca.Type)
	assert.Equal(t, corev1.SecretTypeTLS, state.serving.Type)
	assert.Len(t, state.ca.Data, 2)
	assert.Len(t, state.serving.Data, 2)
	wantLabels := operatortypes.Labels()
	wantLabels["app.kubernetes.io/component"] = "coordinator-tls"
	for _, obj := range state.objects() {
		assert.Equal(t, wantLabels, obj.GetLabels())
	}
	caKey := state.ca.Data[caKeyKey]
	assert.NotContains(t, state.bundle.Data[bundleKey], "PRIVATE KEY")
	for name, value := range state.serving.Data {
		assert.False(t, bytes.Contains(value, caKey), "%s must not contain the CA key", name)
	}
	pair, err := tls.X509KeyPair(state.serving.Data[corev1.TLSCertKey], state.serving.Data[corev1.TLSPrivateKeyKey])
	require.NoError(t, err)
	ca, err := validCA(state.ca.Data[caCertKey], caKey, issuedAt)
	require.NoError(t, err)
	for _, c := range []*x509.Certificate{ca.cert, pair.Leaf} {
		assert.Equal(t, issuedAt.Add(-time.Hour), c.NotBefore)
		assert.Positive(t, c.SerialNumber.Sign())
		assert.LessOrEqual(t, c.SerialNumber.BitLen(), 128)
	}
	require.NoError(t, ca.cert.CheckSignatureFrom(ca.cert))
	assert.True(t, ca.cert.MaxPathLenZero)
	assert.Empty(t, ca.cert.ExtKeyUsage)
	assert.Equal(t, x509.KeyUsageCertSign, ca.cert.KeyUsage)
	assert.False(t, pair.Leaf.IsCA)
	assert.Equal(t, issuedAt.AddDate(10, 0, 0), ca.cert.NotAfter)
	assert.Equal(t, []string{cfg.ServerName}, pair.Leaf.DNSNames)
	assert.Equal(t, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, pair.Leaf.ExtKeyUsage)
	assert.Equal(t, x509.KeyUsageDigitalSignature, pair.Leaf.KeyUsage)
	assert.Equal(t, issuedAt.AddDate(1, 0, 0), pair.Leaf.NotAfter)
	otherCert, _, err := newCA(issuedAt)
	require.NoError(t, err)
	other, err := cert.ParseCertsPEM(otherCert)
	require.NoError(t, err)
	require.Len(t, other, 1)
	assert.NotEqual(t, ca.cert.SerialNumber, other[0].SerialNumber)
	for _, pem := range [][]byte{state.ca.Data[caKeyKey], state.serving.Data[corev1.TLSPrivateKeyKey]} {
		key, err := keyutil.ParsePrivateKeyPEM(pem)
		require.NoError(t, err)
		ec, ok := key.(*ecdsa.PrivateKey)
		require.True(t, ok)
		assert.Equal(t, elliptic.P256(), ec.Curve)
	}
	reinstalled := NewIssuer(cfg, c, c)
	require.NoError(t, reinstalled.Reconcile(t.Context(), issuedAt))
	requireWrites(t, state, readResources(t, c, cfg), [3]bool{})
}

// TestIssuerRepairsResources checks repair and renewal through Reconcile.
func TestIssuerRepairsResources(t *testing.T) {
	const ca, bundle, serving = 0, 1, 2
	all := [3]bool{true, true, true}
	bundleOnly, servingOnly := [3]bool{false, true}, [3]bool{false, false, true}
	for _, tt := range []struct {
		name  string
		alter func(*testing.T, *issuerResources, client.Client) time.Time
		want  [3]bool
	}{
		{"CA Secret lost", removeResource(ca), all},
		{"bundle lost", removeResource(bundle), bundleOnly},
		{"serving Secret lost", removeResource(serving), servingOnly},
		{"CA key mismatched", damageResource(ca, func(r *issuerResources) {
			r.ca.Data[caKeyKey] = r.serving.Data[corev1.TLSPrivateKeyKey]
		}), all},
		{"CA certificate is malformed", damageResource(ca, func(r *issuerResources) {
			r.ca.Data[caCertKey] = []byte("not a certificate")
		}), all},
		{"CA key is missing", damageResource(ca, func(r *issuerResources) {
			delete(r.ca.Data, caKeyKey)
		}), all},
		{"CA has an unhandled critical extension", replaceCA(func(c *x509.Certificate) {
			c.ExtraExtensions = []pkix.Extension{{
				Id: asn1.ObjectIdentifier{1, 2, 3, 4}, Critical: true, Value: []byte{0x05, 0x00},
			}}
		}), all},
		{"CA excludes the server name", replaceCA(func(c *x509.Certificate) {
			c.ExcludedDNSDomains = []string{issuerConfig("").ServerName}
			c.PermittedDNSDomainsCritical = true
		}), all},
		{"CA expired", atCAExpiry(0), all},
		{"CA near expiry and serving still verified", atCAExpiry(-renewalWindow / 2), servingOnly},
		{"bundle lacks the CA", damageResource(bundle, func(r *issuerResources) {
			r.bundle.Data = nil
			r.bundle.BinaryData = map[string][]byte{bundleKey: r.ca.Data[caCertKey]}
		}), bundleOnly},
		{"bundle includes another certificate", damageResource(bundle, func(r *issuerResources) {
			r.bundle.Data[bundleKey] += string(r.serving.Data[corev1.TLSCertKey])
		}), bundleOnly},
		{"serving key mismatched", damageResource(serving, func(r *issuerResources) {
			r.serving.Data[corev1.TLSPrivateKeyKey] = r.ca.Data[caKeyKey]
		}), servingOnly},
		{"serving certificate is malformed", damageResource(serving, func(r *issuerResources) {
			r.serving.Data[corev1.TLSCertKey] = []byte("not a certificate")
		}), servingOnly},
		{"serving key is missing", damageResource(serving, func(r *issuerResources) {
			delete(r.serving.Data, corev1.TLSPrivateKeyKey)
		}), servingOnly},
		{"serving certificate has another name", replaceServing(false, func(c *x509.Certificate) {
			c.DNSNames = []string{"other-coordinator"}
		}), servingOnly},
		{"serving certificate has another CA", replaceServing(true, nil), servingOnly},
		{"serving certificate is not yet valid", replaceServing(false, func(c *x509.Certificate) {
			c.NotBefore = issuedAt.Add(time.Hour)
		}), servingOnly},
		{"serving certificate is only for client authentication", replaceServing(false, func(c *x509.Certificate) {
			c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		}), servingOnly},
		{"before serving renewal window", atServingRenewal(-time.Second), [3]bool{}},
		{"serving certificate enters renewal window", atServingRenewal(0), servingOnly},
		{"valid data with an unrelated label", damageResource(serving, func(r *issuerResources) {
			r.serving.Labels["other"] = "kept"
		}), [3]bool{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := fake.NewClientBuilder().Build()
			cfg := issuerConfig("snapshot")
			issuer := NewIssuer(cfg, c, c)
			require.NoError(t, issuer.Reconcile(t.Context(), issuedAt))
			before := readResources(t, c, cfg)
			now := tt.alter(t, before, c)
			require.NoError(t, issuer.Reconcile(t.Context(), now))
			after := readResources(t, c, cfg)
			requireWrites(t, before, after, tt.want)
			serves(t, after, cfg, now)
			assert.Equal(t, before.ca.Type, after.ca.Type)
			assert.Equal(t, before.serving.Type, after.serving.Type)
			for i, obj := range after.objects() {
				if tt.want[i] {
					for key, value := range operatortypes.Labels() {
						assert.Equal(t, value, obj.GetLabels()[key])
					}
				}
			}
			require.NoError(t, issuer.Reconcile(t.Context(), now))
			requireWrites(t, after, readResources(t, c, cfg), [3]bool{})
		})
	}
}

// TestIssuerRejectsNameCollisions checks both the management labels and the
// Secret type before the issuer uses or repairs an existing resource.
func TestIssuerRejectsNameCollisions(t *testing.T) {
	cfg := issuerConfig("snapshot")
	seed := fake.NewClientBuilder().Build()
	require.NoError(t, NewIssuer(cfg, seed, seed).Reconcile(t.Context(), issuedAt))

	for _, tt := range []struct {
		name, kind, flag, reason string
		change                   func(*issuerResources) client.Object
	}{
		{"unlabeled CA", "Secret", "--coordinator-ca-secret", "issuer labels", func(r *issuerResources) client.Object {
			r.ca.Labels = nil
			r.ca.Data = map[string][]byte{"foreign": []byte("another component's data")}
			return &r.ca
		}},
		{"foreign bundle", "ConfigMap", "--coordinator-ca-bundle", "issuer labels", func(r *issuerResources) client.Object {
			r.bundle.Labels[operatortypes.ManagedByLabel] = "storage-admin"
			r.bundle.Data = map[string]string{"bundle.pem": "another component's bundle"}
			r.bundle.BinaryData = map[string][]byte{"metadata": {1, 2, 3}}
			return &r.bundle
		}},
		{"missing component label", "Secret", "--coordinator-tls-secret", "issuer labels", func(r *issuerResources) client.Object {
			delete(r.serving.Labels, "app.kubernetes.io/component")
			return &r.serving
		}},
		{"wrong CA Secret type", "Secret", "--coordinator-ca-secret", `has type "kubernetes.io/tls", expected "Opaque"`,
			func(r *issuerResources) client.Object {
				r.ca.Type = corev1.SecretTypeTLS
				r.ca.Data[corev1.TLSCertKey] = r.ca.Data[caCertKey]
				r.ca.Data[corev1.TLSPrivateKeyKey] = r.ca.Data[caKeyKey]
				r.bundle.Data = nil // The CA collision must stop the later bundle repair.
				return &r.ca
			},
		},
		{"wrong serving Secret type", "Secret", "--coordinator-tls-secret", `has type "Opaque", expected "kubernetes.io/tls"`,
			func(r *issuerResources) client.Object {
				r.serving.Type = corev1.SecretTypeOpaque
				return &r.serving
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fixtures := readResources(t, seed, cfg)
			obj := tt.change(fixtures)
			c := fake.NewClientBuilder().Build()
			for _, fixture := range fixtures.objects() {
				fixture.SetResourceVersion("")
				require.NoError(t, c.Create(t.Context(), fixture))
			}
			before := readResources(t, c, cfg)

			err := NewIssuer(cfg, c, c).Reconcile(t.Context(), issuedAt)
			require.ErrorContains(t, err, "name collision")
			assert.ErrorContains(t, err, tt.kind+" "+client.ObjectKeyFromObject(obj).String())
			assert.ErrorContains(t, err, tt.flag)
			assert.ErrorContains(t, err, tt.reason)
			assert.Equal(t, before, readResources(t, c, cfg))
		})
	}
}

func removeResource(index int) func(*testing.T, *issuerResources, client.Client) time.Time {
	return func(t *testing.T, r *issuerResources, c client.Client) time.Time {
		t.Helper()
		obj := r.objects()[index]
		require.NoError(t, c.Delete(t.Context(), obj))
		obj.SetResourceVersion("")
		return issuedAt
	}
}

func damageResource(
	index int, edit func(*issuerResources),
) func(*testing.T, *issuerResources, client.Client) time.Time {
	return func(t *testing.T, r *issuerResources, c client.Client) time.Time {
		t.Helper()
		edit(r)
		require.NoError(t, c.Update(t.Context(), r.objects()[index]))
		return issuedAt
	}
}

func replaceCA(edit func(*x509.Certificate)) func(*testing.T, *issuerResources, client.Client) time.Time {
	return func(t *testing.T, r *issuerResources, c client.Client) time.Time {
		t.Helper()
		r.ca.Data[caCertKey], r.ca.Data[caKeyKey] = issueTestCA(t, edit)
		require.NoError(t, c.Update(t.Context(), &r.ca))
		return issuedAt
	}
}

func atCAExpiry(offset time.Duration) func(*testing.T, *issuerResources, client.Client) time.Time {
	return func(t *testing.T, r *issuerResources, _ client.Client) time.Time {
		t.Helper()
		a, err := validCA(r.ca.Data[caCertKey], r.ca.Data[caKeyKey], issuedAt)
		require.NoError(t, err)
		return a.cert.NotAfter.Add(offset)
	}
}

func atServingRenewal(offset time.Duration) func(*testing.T, *issuerResources, client.Client) time.Time {
	return func(t *testing.T, r *issuerResources, _ client.Client) time.Time {
		t.Helper()
		pair, err := tls.X509KeyPair(r.serving.Data[corev1.TLSCertKey], r.serving.Data[corev1.TLSPrivateKeyKey])
		require.NoError(t, err)
		return pair.Leaf.NotAfter.Add(-renewalWindow).Add(offset)
	}
}

func replaceServing(
	foreignCA bool, edit func(*x509.Certificate),
) func(*testing.T, *issuerResources, client.Client) time.Time {
	return func(t *testing.T, r *issuerResources, c client.Client) time.Time {
		t.Helper()
		certPEM, keyPEM := r.ca.Data[caCertKey], r.ca.Data[caKeyKey]
		if foreignCA {
			var err error
			certPEM, keyPEM, err = newCA(issuedAt)
			require.NoError(t, err)
		}
		a, err := validCA(certPEM, keyPEM, issuedAt)
		require.NoError(t, err)
		template := &x509.Certificate{
			DNSNames:    []string{issuerConfig("").ServerName},
			NotBefore:   issuedAt.Add(-time.Hour),
			NotAfter:    issuedAt.AddDate(1, 0, 0),
			KeyUsage:    x509.KeyUsageDigitalSignature,
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}
		if edit != nil {
			edit(template)
		}
		certPEM, keyPEM, err = issue(template, a)
		require.NoError(t, err)
		r.serving.Data[corev1.TLSCertKey], r.serving.Data[corev1.TLSPrivateKeyKey] = certPEM, keyPEM
		require.NoError(t, c.Update(t.Context(), &r.serving))
		return issuedAt
	}
}

// TestIssuerReusesCAAfterBundleConflict writes a CA, loses a resourceVersion
// race on the bundle, then repairs the bundle without issuing another CA.
func TestIssuerReusesCAAfterBundleConflict(t *testing.T) {
	cfg := issuerConfig("snapshot")
	bundle := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: cfg.Namespace, Name: cfg.CABundle}}
	bundle.Labels = operatortypes.Labels()
	bundle.Labels["app.kubernetes.io/component"] = "coordinator-tls"
	conflict := true
	c := fake.NewClientBuilder().WithObjects(bundle).WithInterceptorFuncs(interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if conflict && obj.GetName() == cfg.CABundle {
				conflict = false
				other := &corev1.ConfigMap{}
				if err := c.Get(ctx, client.ObjectKeyFromObject(obj), other); err != nil {
					return err
				}
				other.Labels["other"] = "kept"
				if err := c.Update(ctx, other); err != nil {
					return err
				}
			}
			return c.Update(ctx, obj, opts...)
		},
	}).Build()
	issuer := NewIssuer(cfg, c, c)
	require.True(t, apierrors.IsConflict(issuer.Reconcile(t.Context(), issuedAt)))
	before := &corev1.Secret{}
	require.NoError(t, c.Get(t.Context(), client.ObjectKey{Namespace: cfg.Namespace, Name: cfg.CASecret}, before))
	serving := &corev1.Secret{}
	err := c.Get(t.Context(), client.ObjectKey{Namespace: cfg.Namespace, Name: cfg.TLSSecret}, serving)
	require.True(t, apierrors.IsNotFound(err))

	require.NoError(t, issuer.Reconcile(t.Context(), issuedAt))
	after := readResources(t, c, cfg)
	assert.Equal(t, before.ResourceVersion, after.ca.ResourceVersion)
	assert.Equal(t, before.Data[caCertKey], after.ca.Data[caCertKey])
	assert.Equal(t, "kept", after.bundle.Labels["other"])
	serves(t, after, cfg, issuedAt)
	require.NoError(t, issuer.Reconcile(t.Context(), issuedAt))
	requireWrites(t, after, readResources(t, c, cfg), [3]bool{})
}

func TestCAValidity(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*x509.Certificate)
		ok   bool
	}{
		{"valid at NotBefore", func(c *x509.Certificate) { c.NotBefore = issuedAt }, true},
		{"expired at NotAfter", func(c *x509.Certificate) { c.NotAfter = issuedAt }, false},
		{"not yet valid", func(c *x509.Certificate) { c.NotBefore = issuedAt.Add(time.Second) }, false},
		{"not a CA", func(c *x509.Certificate) { c.IsCA = false }, false},
		{"cannot sign certificates", func(c *x509.Certificate) { c.KeyUsage = x509.KeyUsageDigitalSignature }, false},
		{"server authentication", func(c *x509.Certificate) {
			c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		}, true},
		{"any authentication", func(c *x509.Certificate) { c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageAny} }, true},
		{"client authentication", func(c *x509.Certificate) {
			c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		}, false},
		{"unknown usage", func(c *x509.Certificate) { c.UnknownExtKeyUsage = []asn1.ObjectIdentifier{{1, 2, 3, 4}} }, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			certPEM, keyPEM := issueTestCA(t, tt.edit)
			_, err := validCA(certPEM, keyPEM, issuedAt)
			assert.Equal(t, tt.ok, err == nil, "%v", err)
		})
	}
}

func issueTestCA(t *testing.T, edit func(*x509.Certificate)) ([]byte, []byte) {
	t.Helper()
	template := &x509.Certificate{
		Subject: pkix.Name{CommonName: "ca"}, NotBefore: issuedAt.Add(-time.Hour), NotAfter: issuedAt.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	edit(template)
	certPEM, keyPEM, err := issue(template, nil)
	require.NoError(t, err)
	return certPEM, keyPEM
}

func TestConfigValidate(t *testing.T) {
	require.NoError(t, (Config{}).Validate())
	for _, tt := range []struct {
		name string
		edit func(*Config)
		msg  string
	}{
		{"complete", func(*Config) {}, ""},
		{"partial", func(c *Config) { c.CABundle = "" }, "missing --coordinator-ca-bundle"},
		{"only server name", func(c *Config) { *c = Config{ServerName: c.ServerName} },
			"missing --coordinator-tls-namespace"},
		{"shared bundle name", func(c *Config) { c.CABundle = c.CASecret }, ""},
		{"shared Secret name", func(c *Config) { c.TLSSecret = c.CASecret }, "both name"},
		{"invalid namespace", func(c *Config) { c.Namespace = "snapshot.system" }, "--coordinator-tls-namespace"},
		{"invalid CA Secret", func(c *Config) { c.CASecret = "Bad_Name" }, "--coordinator-ca-secret"},
		{"invalid serving Secret", func(c *Config) { c.TLSSecret = "Bad_Name" }, "--coordinator-tls-secret"},
		{"invalid bundle", func(c *Config) { c.CABundle = "Bad_Name" }, "--coordinator-ca-bundle"},
		{"invalid server name", func(c *Config) { c.ServerName = "Bad Name" }, "--coordinator-server-name"},
		{"IP address", func(c *Config) { c.ServerName = "127.0.0.1" }, "is an IP address"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := issuerConfig("snapshot")
			tt.edit(&cfg)
			err := cfg.Validate()
			if tt.msg == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.msg)
			}
		})
	}
}
