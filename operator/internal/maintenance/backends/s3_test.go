// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package backends

import (
	"bytes"
	"context"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeS3API struct {
	listPages     []*s3.ListObjectsV2Output
	deleteInputs  []*s3.DeleteObjectsInput
	deleteOutputs []*s3.DeleteObjectsOutput
	deleteErr     error
	listErr       error
	objects       map[string][]byte
	putErr        error
	putInputs     []*s3.PutObjectInput
	headErr       error
	headInputs    []*s3.HeadObjectInput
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

func (f *fakeS3API) GetObject(_ context.Context, params *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	data, ok := f.objects[aws.ToString(params.Key)]
	if !ok {
		return nil, &s3types.NoSuchKey{}
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(data))}, nil
}

func (f *fakeS3API) PutObject(_ context.Context, params *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	f.putInputs = append(f.putInputs, params)
	if f.putErr != nil {
		return nil, f.putErr
	}
	data, err := io.ReadAll(params.Body)
	if err != nil {
		return nil, err
	}
	if f.objects == nil {
		f.objects = map[string][]byte{}
	}
	f.objects[aws.ToString(params.Key)] = data
	return &s3.PutObjectOutput{}, nil
}

func (f *fakeS3API) HeadObject(_ context.Context, params *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	f.headInputs = append(f.headInputs, params)
	if f.headErr != nil {
		return nil, f.headErr
	}
	if _, ok := f.objects[aws.ToString(params.Key)]; !ok {
		return nil, &s3types.NotFound{}
	}
	return &s3.HeadObjectOutput{}, nil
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

func TestS3BackendDeleteHandlesRemovesOnlyTheObjectsBelowEachHandle(t *testing.T) {
	api := &fakeS3API{listPages: []*s3.ListObjectsV2Output{{
		Contents:    []s3types.Object{{Key: aws.String("snapshots/artifacts/uid-1/containers/main/data")}},
		IsTruncated: aws.Bool(false),
	}}}
	b := newTestS3Backend(api)

	require.NoError(t, b.DeleteHandles(context.Background(), "uid-1", []string{
		"artifacts/uid-1/containers/main",
		"artifacts/uid-1/.origin",
		"artifacts/uid-2/containers/main",
		"artifacts/uid-1/../uid-2/containers/main",
	}))

	require.Len(t, api.deleteInputs, 1, "only the first handle names a place below the content's directory")
	assert.Equal(t, "snapshots/artifacts/uid-1/containers/main/data",
		aws.ToString(api.deleteInputs[0].Delete.Objects[0].Key))
}

func TestS3ReadMarkerReportsAbsentPresentAndTooLarge(t *testing.T) {
	const key = "snapshots/artifacts/uid-1/.origin"
	api := &fakeS3API{objects: map[string][]byte{
		key:                                 []byte("record"),
		"snapshots/artifacts/uid-2/.origin": bytes.Repeat([]byte("x"), maxMarkerSize+1),
	}}
	backend := newTestS3Backend(api)

	data, found, err := backend.ReadMarker(context.Background(), "uid-1", MarkerOrigin)
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "record", string(data))

	_, found, err = backend.ReadMarker(context.Background(), "uid-3", MarkerOrigin)
	require.NoError(t, err)
	assert.False(t, found, "an absent marker is not an error")

	_, _, err = backend.ReadMarker(context.Background(), "uid-2", MarkerOrigin)
	require.ErrorContains(t, err, "larger than")
}

func TestS3WriteMarkerCreatesAMarkerOnlyWhenNoneExists(t *testing.T) {
	api := &fakeS3API{}
	backend := newTestS3Backend(api)

	created, err := backend.WriteMarker(context.Background(), "uid-1", MarkerOrigin, []byte("first"))
	require.NoError(t, err)
	assert.True(t, created)
	require.Len(t, api.putInputs, 1)
	assert.Equal(t, "*", aws.ToString(api.putInputs[0].IfNoneMatch), "the write is conditional")

	created, err = backend.WriteMarker(context.Background(), "uid-1", MarkerOrigin, []byte("second"))
	require.NoError(t, err)
	assert.False(t, created, "an existing marker is not replaced")
	assert.Equal(t, "first", string(api.objects["snapshots/artifacts/uid-1/.origin"]))
	assert.Len(t, api.putInputs, 1, "no second write is sent")
}

type apiError struct{ code string }

func (e apiError) Error() string                 { return e.code }
func (e apiError) ErrorCode() string             { return e.code }
func (e apiError) ErrorMessage() string          { return e.code }
func (e apiError) ErrorFault() smithy.ErrorFault { return smithy.FaultServer }

func TestS3WriteMarkerHandlesALostRaceAndAStoreThatRefusesTheCondition(t *testing.T) {
	for _, tc := range []struct {
		name        string
		err         error
		wantCreated bool
		wantErr     error
		wantAnyErr  bool
	}{
		{name: "a write that loses the race", err: apiError{code: "PreconditionFailed"}},
		{name: "a service without conditional writes", err: apiError{code: "NotImplemented"}, wantErr: ErrMarkerNotSupported},
		{name: "another error", err: assert.AnError, wantAnyErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := newTestS3Backend(&fakeS3API{putErr: tc.err})

			created, err := backend.WriteMarker(context.Background(), "uid-1", MarkerOrigin, []byte("x"))

			assert.Equal(t, tc.wantCreated, created)
			switch {
			case tc.wantErr != nil:
				require.ErrorIs(t, err, tc.wantErr)
			case tc.wantAnyErr:
				require.Error(t, err)
				assert.NotErrorIs(t, err, ErrMarkerNotSupported)
			default:
				require.NoError(t, err, "a lost race is not an error")
			}
		})
	}
}

func TestS3PublicationExistsLooksForTheIndexOfTheHandle(t *testing.T) {
	api := &fakeS3API{objects: map[string][]byte{
		"snapshots/artifacts/uid-1/containers/main/index.json": []byte("{}"),
		// The payload of a publication that has no index yet.
		"snapshots/artifacts/uid-2/containers/main/data/pages": []byte("x"),
	}}
	backend := newTestS3Backend(api)

	exists, err := backend.PublicationExists(context.Background(), "artifacts/uid-1/containers/main")
	require.NoError(t, err)
	assert.True(t, exists)
	require.Len(t, api.headInputs, 1)
	assert.Equal(t, "checkpoints", aws.ToString(api.headInputs[0].Bucket))
	assert.Equal(t, "snapshots/artifacts/uid-1/containers/main/index.json", aws.ToString(api.headInputs[0].Key))

	exists, err = backend.PublicationExists(context.Background(), "artifacts/uid-2/containers/main")
	require.NoError(t, err)
	assert.False(t, exists, "a publication is complete only with its index")
}

func TestS3PublicationExistsReportsAStoreFailureAsAnError(t *testing.T) {
	backend := newTestS3Backend(&fakeS3API{headErr: apiError{code: "AccessDenied"}})

	exists, err := backend.PublicationExists(context.Background(), "artifacts/uid-1/containers/main")

	require.ErrorContains(t, err, "AccessDenied")
	assert.False(t, exists)
}

func TestS3PublicationExistsSendsNoRequestForAHandleThatDoesNotNameAPublication(t *testing.T) {
	api := &fakeS3API{}
	backend := newTestS3Backend(api)

	for _, handle := range []string{
		"", "artifacts/uid-1", "artifacts/uid-1/containers/main/index.json", "artifacts/../containers/main",
		"artifacts/uid-1/containers/..", "other/uid-1/containers/main", "artifacts/uid-1/containers/Main",
	} {
		_, err := backend.PublicationExists(context.Background(), handle)
		require.ErrorIs(t, err, ErrInvalidHandle, "handle %q", handle)
	}
	assert.Empty(t, api.headInputs)
}

// The S3 client, not a fake, decides how a missing object looks. This test
// runs it against an HTTP server.
func TestS3PublicationExistsReadsTheAnswerOfTheStore(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		exists  bool
		wantErr bool
	}{
		{name: "the index exists", status: http.StatusOK, exists: true},
		{name: "the index is absent", status: http.StatusNotFound},
		{name: "the store refuses the request", status: http.StatusForbidden, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests []*http.Request
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests = append(requests, r.Clone(context.Background()))
				w.WriteHeader(tc.status)
			}))
			t.Cleanup(server.Close)
			credentialsPath := filepath.Join(t.TempDir(), "credentials")
			writeS3Credentials(t, credentialsPath, "FAKEACCESSKEY")
			backend, err := NewS3Backend(context.Background(), S3Config{
				Bucket: "checkpoints", Prefix: "snapshots", Region: "us-east-1", Endpoint: server.URL,
				CredentialsPath: credentialsPath,
			})
			require.NoError(t, err)

			exists, err := backend.PublicationExists(context.Background(), "artifacts/uid-1/containers/main")

			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.exists, exists)
			require.NotEmpty(t, requests)
			assert.Equal(t, http.MethodHead, requests[0].Method)
			assert.Equal(t, "/checkpoints/snapshots/artifacts/uid-1/containers/main/index.json", requests[0].URL.Path)
		})
	}
}
