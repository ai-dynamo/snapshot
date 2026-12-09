// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package backends

import (
	"context"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	operatortypes "github.com/ai-dynamo/snapshot/operator/internal/types"
)

func TestNewS3ConfigCopiesEveryField(t *testing.T) {
	cfg := operatortypes.S3Config{
		Bucket: "checkpoints", Prefix: "snapshots", Region: "us-east-1",
		Endpoint: "https://s3.example.com", Addressing: "virtual", CredentialsPath: "/etc/creds", CABundlePath: "/etc/ca.pem",
	}
	assert.Equal(t, S3Config{
		Bucket: "checkpoints", Prefix: "snapshots", Region: "us-east-1",
		Endpoint: "https://s3.example.com", Addressing: "virtual", CredentialsPath: "/etc/creds", CABundlePath: "/etc/ca.pem",
	}, NewS3Config(cfg))
}

type fakeS3API struct {
	listPages     []*s3.ListObjectsV2Output
	deleteInputs  []*s3.DeleteObjectsInput
	deleteOutputs []*s3.DeleteObjectsOutput
	deleteErr     error
	listErr       error
}

func (f *fakeS3API) ListObjectsV2(_ context.Context, _ *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	page := f.listPages[0]
	f.listPages = f.listPages[1:]
	return page, nil
}

func (f *fakeS3API) DeleteObjects(_ context.Context, params *s3.DeleteObjectsInput, _ ...func(*s3.Options)) (*s3.DeleteObjectsOutput, error) {
	f.deleteInputs = append(f.deleteInputs, params)
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	if len(f.deleteOutputs) > 0 {
		out := f.deleteOutputs[0]
		f.deleteOutputs = f.deleteOutputs[1:]
		return out, nil
	}
	return &s3.DeleteObjectsOutput{}, nil
}

func newTestS3Backend(api s3API) *S3Backend {
	return &S3Backend{client: api, bucket: "checkpoints", artifactsPrefix: "snapshots/artifacts/"}
}

func TestS3BackendName(t *testing.T) {
	assert.Equal(t, "S3", newTestS3Backend(nil).Name())
}

func TestS3BackendDeleteRemovesEveryObjectUnderTheContentPrefix(t *testing.T) {
	api := &fakeS3API{listPages: []*s3.ListObjectsV2Output{{
		Contents: []s3types.Object{
			{Key: aws.String("snapshots/artifacts/uid-1/containers/main/index")},
			{Key: aws.String("snapshots/artifacts/uid-1/containers/main/data")},
		},
		IsTruncated: aws.Bool(false),
	}}}
	b := newTestS3Backend(api)

	require.NoError(t, b.Delete(context.Background(), "uid-1"))

	require.Len(t, api.deleteInputs, 1)
	assert.Equal(t, "checkpoints", aws.ToString(api.deleteInputs[0].Bucket))
	assert.Len(t, api.deleteInputs[0].Delete.Objects, 2)
}

func TestS3BackendDeleteIsANoopWhenNothingExists(t *testing.T) {
	api := &fakeS3API{listPages: []*s3.ListObjectsV2Output{{IsTruncated: aws.Bool(false)}}}
	b := newTestS3Backend(api)

	require.NoError(t, b.Delete(context.Background(), "uid-absent"))
	assert.Empty(t, api.deleteInputs)
}

func TestS3BackendDeletePaginatesListing(t *testing.T) {
	api := &fakeS3API{listPages: []*s3.ListObjectsV2Output{
		{Contents: []s3types.Object{{Key: aws.String("snapshots/artifacts/uid-1/a")}}, IsTruncated: aws.Bool(true), NextContinuationToken: aws.String("next")},
		{Contents: []s3types.Object{{Key: aws.String("snapshots/artifacts/uid-1/b")}}, IsTruncated: aws.Bool(false)},
	}}
	b := newTestS3Backend(api)

	require.NoError(t, b.Delete(context.Background(), "uid-1"))
	require.Len(t, api.deleteInputs, 2)
}

func TestS3BackendDeleteRejectsTruncatedListingWithoutContinuationToken(t *testing.T) {
	api := &fakeS3API{listPages: []*s3.ListObjectsV2Output{{
		IsTruncated: aws.Bool(true),
	}}}
	b := newTestS3Backend(api)

	err := b.Delete(context.Background(), "uid-1")
	require.ErrorContains(t, err, "truncated S3 listing without a continuation token")
}

func TestS3BackendDeleteBatchesOverOneThousandObjects(t *testing.T) {
	objects := make([]s3types.Object, deleteObjectsBatchSize+1)
	for i := range objects {
		objects[i] = s3types.Object{Key: aws.String("snapshots/artifacts/uid-1/o")}
	}
	api := &fakeS3API{listPages: []*s3.ListObjectsV2Output{{Contents: objects, IsTruncated: aws.Bool(false)}}}
	b := newTestS3Backend(api)

	require.NoError(t, b.Delete(context.Background(), "uid-1"))

	require.Len(t, api.deleteInputs, 2)
	assert.Len(t, api.deleteInputs[0].Delete.Objects, deleteObjectsBatchSize)
	assert.Len(t, api.deleteInputs[1].Delete.Objects, 1)
}

func TestS3BackendDeleteFailsOnPartialDeleteErrors(t *testing.T) {
	api := &fakeS3API{
		listPages: []*s3.ListObjectsV2Output{{
			Contents:    []s3types.Object{{Key: aws.String("snapshots/artifacts/uid-1/a")}},
			IsTruncated: aws.Bool(false),
		}},
		deleteOutputs: []*s3.DeleteObjectsOutput{{
			Errors: []s3types.Error{{Key: aws.String("snapshots/artifacts/uid-1/a"), Message: aws.String("access denied")}},
		}},
	}
	b := newTestS3Backend(api)

	err := b.Delete(context.Background(), "uid-1")
	require.ErrorContains(t, err, "access denied")
}

func TestS3BackendCandidatesListsUIDsFromCommonPrefixes(t *testing.T) {
	api := &fakeS3API{listPages: []*s3.ListObjectsV2Output{{
		CommonPrefixes: []s3types.CommonPrefix{
			{Prefix: aws.String("snapshots/artifacts/uid-1/")},
			{Prefix: aws.String("snapshots/artifacts/uid-2/")},
		},
		IsTruncated: aws.Bool(false),
	}}}
	b := newTestS3Backend(api)

	candidates, err := b.Candidates(context.Background(), logr.Discard())
	require.NoError(t, err)
	assert.Equal(t, map[string]struct{}{"uid-1": {}, "uid-2": {}}, candidates)
}

func TestS3BackendCandidatesPaginates(t *testing.T) {
	api := &fakeS3API{listPages: []*s3.ListObjectsV2Output{
		{CommonPrefixes: []s3types.CommonPrefix{{Prefix: aws.String("snapshots/artifacts/uid-1/")}}, IsTruncated: aws.Bool(true), NextContinuationToken: aws.String("next")},
		{CommonPrefixes: []s3types.CommonPrefix{{Prefix: aws.String("snapshots/artifacts/uid-2/")}}, IsTruncated: aws.Bool(false)},
	}}
	b := newTestS3Backend(api)

	candidates, err := b.Candidates(context.Background(), logr.Discard())
	require.NoError(t, err)
	assert.Equal(t, map[string]struct{}{"uid-1": {}, "uid-2": {}}, candidates)
}

func TestS3BackendCandidatesRejectsRepeatedContinuationToken(t *testing.T) {
	api := &fakeS3API{listPages: []*s3.ListObjectsV2Output{
		{IsTruncated: aws.Bool(true), NextContinuationToken: aws.String("next")},
		{IsTruncated: aws.Bool(true), NextContinuationToken: aws.String("next")},
	}}
	b := newTestS3Backend(api)

	_, err := b.Candidates(context.Background(), logr.Discard())
	require.ErrorContains(t, err, `truncated S3 listing repeated continuation token "next"`)
}

func TestS3BackendCandidatesReturnsErrorOnListFailure(t *testing.T) {
	api := &fakeS3API{listErr: assert.AnError}
	b := newTestS3Backend(api)

	_, err := b.Candidates(context.Background(), logr.Discard())
	require.Error(t, err)
}

func TestS3ArtifactsPrefix(t *testing.T) {
	for prefix, want := range map[string]string{
		"":                "artifacts/",
		"/":               "artifacts/",
		"snapshots":       "snapshots/artifacts/",
		"/snapshots/":     "snapshots/artifacts/",
		"team/snapshots/": "team/snapshots/artifacts/",
	} {
		assert.Equal(t, want, s3ArtifactsPrefix(prefix), "prefix %q", prefix)
	}
}

func writeS3Credentials(t *testing.T, path, accessKeyID string) {
	t.Helper()
	content := "[default]\naws_access_key_id = " + accessKeyID + "\naws_secret_access_key = fake-secret\n"
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
}

func newListObjectsServer(t *testing.T, newServer func(http.Handler) *httptest.Server) (*httptest.Server, *[]*http.Request) {
	t.Helper()
	var requests []*http.Request
	server := newServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.Clone(context.Background()))
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`))
	}))
	t.Cleanup(server.Close)
	return server, &requests
}

func TestNewS3BackendReachesEndpointWithoutCABundle(t *testing.T) {
	server, requests := newListObjectsServer(t, httptest.NewServer)
	credentialsPath := filepath.Join(t.TempDir(), "credentials")
	writeS3Credentials(t, credentialsPath, "FAKEACCESSKEY")

	b, err := NewS3Backend(context.Background(), S3Config{
		Bucket: "checkpoints", Region: "us-east-1", Endpoint: server.URL, CredentialsPath: credentialsPath,
	})
	require.NoError(t, err)

	_, err = b.Candidates(context.Background(), logr.Discard())
	require.NoError(t, err)
	require.Len(t, *requests, 1)
	assert.Equal(t, "artifacts/", (*requests)[0].URL.Query().Get("prefix"))
	assert.Contains(t, (*requests)[0].Header.Get("Authorization"), "Credential=FAKEACCESSKEY/")
}

// clearAmbientS3Credentials removes every credential source the default chain
// would otherwise pick up from the machine running the test.
func clearAmbientS3Credentials(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_ACCESS_KEY", "AWS_SECRET_KEY",
		"AWS_SESSION_TOKEN", "AWS_PROFILE",
		"AWS_ROLE_ARN", "AWS_WEB_IDENTITY_TOKEN_FILE",
		"AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
		"AWS_CONTAINER_AUTHORIZATION_TOKEN", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
		"AWS_EC2_METADATA_DISABLED", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_STS", "AWS_CA_BUNDLE",
	} {
		t.Setenv(name, "")
	}
	t.Setenv("HOME", t.TempDir())
}

func TestNewS3BackendUsesContainerCredentialsWithoutCredentialsPath(t *testing.T) {
	clearAmbientS3Credentials(t)
	server, requests := newListObjectsServer(t, httptest.NewServer)
	tokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenPath, []byte("fake-projected-token"), 0o600))
	var presentedTokens []string
	credentialEndpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		presentedTokens = append(presentedTokens, r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"AccessKeyId":"FAKECONTAINERKEY","SecretAccessKey":"fake-secret","Token":"fake-session","Expiration":%q}`,
			time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
	}))
	t.Cleanup(credentialEndpoint.Close)
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", credentialEndpoint.URL)
	t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", tokenPath)

	b, err := NewS3Backend(context.Background(), S3Config{Bucket: "checkpoints", Region: "us-east-1", Endpoint: server.URL})
	require.NoError(t, err)

	_, err = b.Candidates(context.Background(), logr.Discard())
	require.NoError(t, err)
	require.Len(t, *requests, 1)
	assert.Contains(t, (*requests)[0].Header.Get("Authorization"), "Credential=FAKECONTAINERKEY/")
	assert.Equal(t, []string{"fake-projected-token"}, presentedTokens)
}

func TestNewS3BackendTrustsCustomCABundleForContainerCredentials(t *testing.T) {
	clearAmbientS3Credentials(t)
	server, requests := newListObjectsServer(t, httptest.NewServer)
	credentialEndpoint := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"AccessKeyId":"FAKECONTAINERKEY","SecretAccessKey":"fake-secret","Token":"fake-session","Expiration":%q}`,
			time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
	}))
	t.Cleanup(credentialEndpoint.Close)
	caBundlePath := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(caBundlePath,
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: credentialEndpoint.Certificate().Raw}), 0o600))
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", credentialEndpoint.URL)

	b, err := NewS3Backend(context.Background(), S3Config{
		Bucket: "checkpoints", Region: "us-east-1", Endpoint: server.URL, CABundlePath: caBundlePath,
	})
	require.NoError(t, err)

	_, err = b.Candidates(context.Background(), logr.Discard())
	require.NoError(t, err)
	require.Len(t, *requests, 1)
	assert.Contains(t, (*requests)[0].Header.Get("Authorization"), "Credential=FAKECONTAINERKEY/")
}

func TestNewS3BackendRecoversFromACredentialEndpointThatDoesNotAnswer(t *testing.T) {
	clearAmbientS3Credentials(t)
	previous := s3CredentialRequestTimeout
	s3CredentialRequestTimeout = 100 * time.Millisecond
	t.Cleanup(func() { s3CredentialRequestTimeout = previous })
	server, requests := newListObjectsServer(t, httptest.NewServer)
	var silent atomic.Bool
	silent.Store(true)
	credentialEndpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if silent.Load() {
			<-r.Context().Done()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"AccessKeyId":"FAKECONTAINERKEY","SecretAccessKey":"fake-secret","Token":"fake-session","Expiration":%q}`,
			time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
	}))
	t.Cleanup(credentialEndpoint.Close)
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", credentialEndpoint.URL)

	b, err := NewS3Backend(context.Background(), S3Config{Bucket: "checkpoints", Region: "us-east-1", Endpoint: server.URL})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err = b.Candidates(ctx, logr.Discard())
	require.Error(t, err)
	assert.Empty(t, *requests)

	silent.Store(false)
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := b.Candidates(ctx, logr.Discard())
		return err == nil
	}, 30*time.Second, 100*time.Millisecond)
	assert.Contains(t, (*requests)[len(*requests)-1].Header.Get("Authorization"), "Credential=FAKECONTAINERKEY/")
}

func TestNewS3BackendRecoversFromAnSTSThatDoesNotAnswer(t *testing.T) {
	clearAmbientS3Credentials(t)
	previous := s3CredentialRequestTimeout
	s3CredentialRequestTimeout = 100 * time.Millisecond
	t.Cleanup(func() { s3CredentialRequestTimeout = previous })
	server, requests := newListObjectsServer(t, httptest.NewServer)
	tokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenPath, []byte("fake-projected-token"), 0o600))
	var silent atomic.Bool
	silent.Store(true)
	sts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if silent.Load() {
			<-r.Context().Done()
			return
		}
		w.Header().Set("Content-Type", "text/xml")
		_, _ = fmt.Fprintf(w, `<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
<AssumeRoleWithWebIdentityResult>
<Credentials><AccessKeyId>FAKESTSKEY</AccessKeyId><SecretAccessKey>fake-secret</SecretAccessKey><SessionToken>fake-session</SessionToken><Expiration>%s</Expiration></Credentials>
<SubjectFromWebIdentityToken>fake-subject</SubjectFromWebIdentityToken>
<AssumedRoleUser><Arn>arn:aws:sts::123456789012:assumed-role/fake/fake</Arn><AssumedRoleId>AROAFAKE:fake</AssumedRoleId></AssumedRoleUser>
<Provider>fake</Provider><Audience>sts.amazonaws.com</Audience>
</AssumeRoleWithWebIdentityResult>
<ResponseMetadata><RequestId>fake-request</RequestId></ResponseMetadata>
</AssumeRoleWithWebIdentityResponse>`, time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
	}))
	t.Cleanup(sts.Close)
	t.Setenv("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/fake")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", tokenPath)
	t.Setenv("AWS_ENDPOINT_URL_STS", sts.URL)

	b, err := NewS3Backend(context.Background(), S3Config{Bucket: "checkpoints", Region: "us-east-1", Endpoint: server.URL})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err = b.Candidates(ctx, logr.Discard())
	require.Error(t, err)
	assert.Empty(t, *requests)

	silent.Store(false)
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := b.Candidates(ctx, logr.Discard())
		return err == nil
	}, 30*time.Second, 100*time.Millisecond)
	assert.Contains(t, (*requests)[len(*requests)-1].Header.Get("Authorization"), "Credential=FAKESTSKEY/")
}

func TestNewS3BackendDoesNotBoundS3RequestsByTheCredentialTimeout(t *testing.T) {
	previous := s3CredentialRequestTimeout
	s3CredentialRequestTimeout = 100 * time.Millisecond
	t.Cleanup(func() { s3CredentialRequestTimeout = previous })
	server, requests := newListObjectsServer(t, func(h http.Handler) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(3 * s3CredentialRequestTimeout)
			h.ServeHTTP(w, r)
		}))
	})
	credentialsPath := filepath.Join(t.TempDir(), "credentials")
	writeS3Credentials(t, credentialsPath, "FAKEACCESSKEY")

	b, err := NewS3Backend(context.Background(), S3Config{
		Bucket: "checkpoints", Region: "us-east-1", Endpoint: server.URL, CredentialsPath: credentialsPath,
	})
	require.NoError(t, err)

	_, err = b.Candidates(context.Background(), logr.Discard())
	require.NoError(t, err)
	require.Len(t, *requests, 1)
}

func TestNewS3BackendRenewsExpiredContainerCredentialsWithTheRotatedToken(t *testing.T) {
	clearAmbientS3Credentials(t)
	server, requests := newListObjectsServer(t, httptest.NewServer)
	tokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenPath, []byte("fake-token-1"), 0o600))
	var presentedTokens []string
	credentialEndpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		presentedTokens = append(presentedTokens, r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		// Already expired, so the next request must renew.
		_, _ = fmt.Fprintf(w, `{"AccessKeyId":"FAKEKEY%d","SecretAccessKey":"fake-secret","Token":"fake-session","Expiration":%q}`,
			len(presentedTokens), time.Now().Add(-time.Minute).UTC().Format(time.RFC3339))
	}))
	t.Cleanup(credentialEndpoint.Close)
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", credentialEndpoint.URL)
	t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", tokenPath)

	b, err := NewS3Backend(context.Background(), S3Config{Bucket: "checkpoints", Region: "us-east-1", Endpoint: server.URL})
	require.NoError(t, err)

	_, err = b.Candidates(context.Background(), logr.Discard())
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(tokenPath, []byte("fake-token-2"), 0o600))
	_, err = b.Candidates(context.Background(), logr.Discard())
	require.NoError(t, err)

	require.Len(t, *requests, 2)
	assert.Contains(t, (*requests)[0].Header.Get("Authorization"), "Credential=FAKEKEY1/")
	assert.Contains(t, (*requests)[1].Header.Get("Authorization"), "Credential=FAKEKEY2/")
	assert.Equal(t, []string{"fake-token-1", "fake-token-2"}, presentedTokens)
}

func TestNewS3BackendNeverUsesInstanceMetadata(t *testing.T) {
	clearAmbientS3Credentials(t)
	server, requests := newListObjectsServer(t, httptest.NewServer)
	metadataRequests := 0
	metadata := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		metadataRequests++
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(metadata.Close)
	t.Setenv("AWS_EC2_METADATA_SERVICE_ENDPOINT", metadata.URL)

	b, err := NewS3Backend(context.Background(), S3Config{Bucket: "checkpoints", Region: "us-east-1", Endpoint: server.URL})
	require.NoError(t, err)

	_, err = b.Candidates(context.Background(), logr.Discard())
	require.Error(t, err)
	assert.Empty(t, *requests)
	assert.Zero(t, metadataRequests)
}

func TestNewS3BackendTrustsCustomCABundle(t *testing.T) {
	server, requests := newListObjectsServer(t, httptest.NewTLSServer)
	dir := t.TempDir()
	caBundlePath := filepath.Join(dir, "ca.pem")
	require.NoError(t, os.WriteFile(caBundlePath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600))
	credentialsPath := filepath.Join(dir, "credentials")
	writeS3Credentials(t, credentialsPath, "FAKEACCESSKEY")

	b, err := NewS3Backend(context.Background(), S3Config{
		Bucket: "checkpoints", Region: "us-east-1", Endpoint: server.URL, CredentialsPath: credentialsPath, CABundlePath: caBundlePath,
	})
	require.NoError(t, err)

	_, err = b.Candidates(context.Background(), logr.Discard())
	require.NoError(t, err)
	assert.Len(t, *requests, 1)
}

func TestNewS3BackendTrustsTheEnvironmentCABundleForS3(t *testing.T) {
	server, requests := newListObjectsServer(t, httptest.NewTLSServer)
	caBundlePath := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(caBundlePath,
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600))
	t.Setenv("AWS_CA_BUNDLE", caBundlePath)
	credentialsPath := filepath.Join(t.TempDir(), "credentials")
	writeS3Credentials(t, credentialsPath, "FAKEACCESSKEY")

	b, err := NewS3Backend(context.Background(), S3Config{
		Bucket: "checkpoints", Region: "us-east-1", Endpoint: server.URL, CredentialsPath: credentialsPath,
	})
	require.NoError(t, err)

	_, err = b.Candidates(context.Background(), logr.Discard())
	require.NoError(t, err)
	require.Len(t, *requests, 1)
}

func TestNewS3BackendRejectsCABundleWithoutCertificates(t *testing.T) {
	caBundlePath := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(caBundlePath, []byte("not a certificate"), 0o600))

	_, err := NewS3Backend(context.Background(), S3Config{
		Bucket: "checkpoints", Region: "us-east-1", CredentialsPath: "unused", CABundlePath: caBundlePath,
	})
	require.ErrorContains(t, err, "contains no usable certificates")
}

func TestSharedCredentialsFileProviderRereadsRotatedCredentials(t *testing.T) {
	credentialsPath := filepath.Join(t.TempDir(), "credentials")
	provider := sharedCredentialsFileProvider(credentialsPath)

	writeS3Credentials(t, credentialsPath, "FIRSTKEY")
	first, err := provider.Retrieve(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "FIRSTKEY", first.AccessKeyID)
	assert.True(t, first.CanExpire)

	writeS3Credentials(t, credentialsPath, "ROTATEDKEY")
	rotated, err := provider.Retrieve(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "ROTATEDKEY", rotated.AccessKeyID)
}

func TestSharedCredentialsFileProviderFailsWithoutKeys(t *testing.T) {
	credentialsPath := filepath.Join(t.TempDir(), "credentials")
	require.NoError(t, os.WriteFile(credentialsPath, []byte("[default]\nregion = us-east-1\n"), 0o600))

	_, err := sharedCredentialsFileProvider(credentialsPath).Retrieve(context.Background())
	require.Error(t, err)
}

func TestNewS3BackendAddressing(t *testing.T) {
	for _, tc := range []struct {
		name, endpoint, addressing string
		wantHost, wantPath         string
	}{
		{name: "default AWS", wantHost: "checkpoints.s3.us-east-1.amazonaws.com", wantPath: "/"},
		{name: "explicit path AWS", addressing: "path", wantHost: "s3.us-east-1.amazonaws.com", wantPath: "/checkpoints"},
		{name: "default custom endpoint", endpoint: "https://s3.example.com", wantHost: "checkpoints.s3.example.com", wantPath: "/"},
		{name: "explicit virtual", endpoint: "https://s3.example.com", addressing: "virtual", wantHost: "checkpoints.s3.example.com", wantPath: "/"},
		{name: "explicit path", endpoint: "https://s3.example.com", addressing: "path", wantHost: "s3.example.com", wantPath: "/checkpoints"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			credentialsPath := filepath.Join(t.TempDir(), "credentials")
			writeS3Credentials(t, credentialsPath, "FAKEACCESSKEY")
			backend, err := NewS3Backend(context.Background(), S3Config{
				Bucket: "checkpoints", Region: "us-east-1", CredentialsPath: credentialsPath,
				Endpoint: tc.endpoint, Addressing: tc.addressing,
			})
			require.NoError(t, err)
			client, ok := backend.client.(*s3.Client)
			require.True(t, ok)
			recorder := &recordS3Addressing{}
			_, err = client.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{Bucket: aws.String("checkpoints")}, func(o *s3.Options) {
				o.HTTPClient = recorder
			})
			require.NoError(t, err)
			require.NotNil(t, recorder.request)
			assert.Equal(t, tc.wantHost, recorder.request.URL.Host)
			assert.Equal(t, strings.TrimSuffix(tc.wantPath, "/"), strings.TrimSuffix(recorder.request.URL.Path, "/"))
		})
	}
}

// Capture the SDK's final signed request without DNS or a live S3 endpoint.
type recordS3Addressing struct{ request *http.Request }

func (r *recordS3Addressing) Do(request *http.Request) (*http.Response, error) {
	r.request = request.Clone(request.Context())
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`))}, nil
}
