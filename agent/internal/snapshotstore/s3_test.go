// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package snapshotstore

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func s3Reader(objects ...runtime.Object) (S3Reader, *fake.Clientset) {
	clientset := fake.NewSimpleClientset(objects...)
	return S3Reader{Clientset: clientset, Namespace: "snapshot"}, clientset
}

func secret(name string, data map[string][]byte) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "snapshot", Name: name}, Data: data}
}

func TestS3ReaderReturnsNothingForAStoreWithNoSecretAndNoBundle(t *testing.T) {
	reader, clientset := s3Reader()

	access, err := reader.Read(context.Background(), &snapshotv1alpha1.S3StoreSpec{})

	require.NoError(t, err)
	assert.Empty(t, access.Credentials)
	assert.Empty(t, clientset.Actions(), "workload identity reads nothing")
}

func TestS3ReaderReadsTheSecretAndTheBundleFromTheAPIServer(t *testing.T) {
	reader, clientset := s3Reader(
		secret("creds", map[string][]byte{"credentials": []byte("[default]")}),
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "snapshot", Name: "ca"},
			Data:       map[string]string{"ca.crt": "PEM"},
		},
	)

	access, err := reader.Read(context.Background(), &snapshotv1alpha1.S3StoreSpec{
		CredentialsSecretRef: &snapshotv1alpha1.SecretKeyReference{Name: "creds"},
		CABundleConfigMapRef: &snapshotv1alpha1.ConfigMapKeyReference{Name: "ca"},
	})

	require.NoError(t, err)
	assert.Equal(t, []byte("[default]"), access.Credentials)
	assert.Equal(t, []byte("PEM"), access.CABundle)
	assert.Len(t, clientset.Actions(), 2)
}

func TestS3ReaderMakesTheStoreUnavailableWhenAReadFails(t *testing.T) {
	forbidden := func(clientset *fake.Clientset) {
		clientset.PrependReactor("get", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "creds", errors.New("denied"))
		})
	}
	for name, tc := range map[string]struct {
		objects []runtime.Object
		prepare func(*fake.Clientset)
		spec    snapshotv1alpha1.S3StoreSpec
		message string
	}{
		"forbidden": {
			prepare: forbidden,
			spec:    snapshotv1alpha1.S3StoreSpec{CredentialsSecretRef: &snapshotv1alpha1.SecretKeyReference{Name: "creds"}},
			message: `may not read Secret "creds"`,
		},
		"missing Secret": {
			spec:    snapshotv1alpha1.S3StoreSpec{CredentialsSecretRef: &snapshotv1alpha1.SecretKeyReference{Name: "creds"}},
			message: `Secret "creds" does not exist`,
		},
		"empty value is not workload identity": {
			objects: []runtime.Object{secret("creds", map[string][]byte{"credentials": nil})},
			spec:    snapshotv1alpha1.S3StoreSpec{CredentialsSecretRef: &snapshotv1alpha1.SecretKeyReference{Name: "creds"}},
			message: `no value under key "credentials"`,
		},
		"missing key": {
			objects: []runtime.Object{secret("creds", map[string][]byte{"other": []byte("x")})},
			spec:    snapshotv1alpha1.S3StoreSpec{CredentialsSecretRef: &snapshotv1alpha1.SecretKeyReference{Name: "creds", Key: "credentials"}},
			message: `no value under key "credentials"`,
		},
		"missing ConfigMap": {
			spec:    snapshotv1alpha1.S3StoreSpec{CABundleConfigMapRef: &snapshotv1alpha1.ConfigMapKeyReference{Name: "ca"}},
			message: `ConfigMap "ca" does not exist`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			reader, clientset := s3Reader(tc.objects...)
			if tc.prepare != nil {
				tc.prepare(clientset)
			}

			_, err := reader.Read(context.Background(), &tc.spec)

			var unavailable *UnavailableError
			require.ErrorAs(t, err, &unavailable)
			assert.Contains(t, unavailable.Message, tc.message)
		})
	}
}

func TestS3ReaderRefusesAnUnknownNamespace(t *testing.T) {
	reader, _ := s3Reader()
	reader.Namespace = ""

	_, err := reader.Read(context.Background(), &snapshotv1alpha1.S3StoreSpec{
		CredentialsSecretRef: &snapshotv1alpha1.SecretKeyReference{Name: "creds"},
	})

	var unavailable *UnavailableError
	assert.ErrorAs(t, err, &unavailable)
}

func TestSettingsDigestIsTheSameForTheSameContents(t *testing.T) {
	a := S3Access{Credentials: []byte("[default]"), CABundle: []byte("PEM")}
	b := S3Access{Credentials: []byte("[default]"), CABundle: []byte("PEM")}

	assert.Equal(t, a.SettingsDigest(), b.SettingsDigest())
	assert.Len(t, a.SettingsDigest(), 64)
}

func TestSettingsDigestChangesWithTheCredentialsAndWithTheBundle(t *testing.T) {
	base := S3Access{Credentials: []byte("[default]"), CABundle: []byte("PEM")}

	assert.NotEqual(t, base.SettingsDigest(), S3Access{Credentials: []byte("[other]"), CABundle: []byte("PEM")}.SettingsDigest())
	assert.NotEqual(t, base.SettingsDigest(), S3Access{Credentials: []byte("[default]"), CABundle: []byte("OTHER")}.SettingsDigest())
	assert.NotEqual(t, base.SettingsDigest(), S3Access{CABundle: []byte("PEM")}.SettingsDigest(),
		"a store with no Secret is not the same client as one with a Secret")
}

func TestSettingsDigestSeparatesTheTwoContents(t *testing.T) {
	left := S3Access{Credentials: []byte("ab"), CABundle: []byte("c")}
	right := S3Access{Credentials: []byte("a"), CABundle: []byte("bc")}

	assert.NotEqual(t, left.SettingsDigest(), right.SettingsDigest(),
		"a byte that moves from the credentials to the bundle changes the digest")
}

func TestS3ReaderRefusesSettingsThatDoNotFitTheRequest(t *testing.T) {
	big := make([]byte, MaxS3SettingsBytes)
	for i := range big {
		big[i] = 'A'
	}
	reader, _ := s3Reader(
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "snapshot", Name: "creds"}, Data: map[string][]byte{"credentials": []byte("[default]\n")}},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "snapshot", Name: "ca"}, Data: map[string]string{"ca.crt": string(big)}},
	)

	_, err := reader.Read(context.Background(), &snapshotv1alpha1.S3StoreSpec{
		CredentialsSecretRef: &snapshotv1alpha1.SecretKeyReference{Name: "creds"},
		CABundleConfigMapRef: &snapshotv1alpha1.ConfigMapKeyReference{Name: "ca"},
	})

	var unavailable *UnavailableError
	require.ErrorAs(t, err, &unavailable)
	assert.Contains(t, unavailable.Message, "limit is")
}
