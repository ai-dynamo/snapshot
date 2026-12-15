// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package backends

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/endpointcreds"
	"github.com/aws/aws-sdk-go-v2/feature/ec2/imds"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/go-logr/logr"

	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
)

const (
	NameS3 = "S3"

	// deleteObjectsBatchSize is DeleteObjects' per-request object limit.
	deleteObjectsBatchSize = 1000

	s3CredentialsRefreshInterval = 5 * time.Minute
)

// s3CredentialRequestTimeout bounds one request to a credential service: a
// container credentials endpoint or STS. The SDK shields that request from the
// caller's deadline, so without it a service that never answers would block
// every later cleanup. S3 requests are not bound by it.
var s3CredentialRequestTimeout = 30 * time.Second

// s3API is the subset of the S3 client S3Backend depends on.
type s3API interface {
	ListObjectsV2(ctx context.Context, params *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
	DeleteObjects(ctx context.Context, params *s3.DeleteObjectsInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectsOutput, error)
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	HeadObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
}

// S3Config carries what S3Backend needs to reach one bucket/prefix.
type S3Config struct {
	Bucket          string
	Prefix          string
	Region          string
	Endpoint        string
	CredentialsPath string
	CABundlePath    string
}

// S3Backend implements maintenance.Backend against one S3-compatible bucket.
// Every artifact for a content lives under <prefix>/artifacts/<contentUID>/.
type S3Backend struct {
	client          s3API
	bucket          string
	artifactsPrefix string
}

// NewS3Backend constructs an S3Backend. With cfg.CredentialsPath set, its
// credentials are re-read from that file every s3CredentialsRefreshInterval.
// With it empty, the SDK's default credential chain resolves and refreshes
// them under the operator's workload identity. Instance metadata is excluded
// from that chain, so a workload identity that does not resolve fails instead
// of falling back to the node's role.
func NewS3Backend(ctx context.Context, cfg S3Config) (*S3Backend, error) {
	client, err := NewS3Client(ctx, S3ClientConfig{
		Region:          cfg.Region,
		Endpoint:        cfg.Endpoint,
		PathStyle:       cfg.Endpoint != "",
		CredentialsPath: cfg.CredentialsPath,
		CABundlePath:    cfg.CABundlePath,
	})
	if err != nil {
		return nil, err
	}
	return &S3Backend{client: client, bucket: cfg.Bucket, artifactsPrefix: s3ArtifactsPrefix(cfg.Prefix)}, nil
}

// NewS3BackendWithClient builds an S3Backend on a client the caller made.
func NewS3BackendWithClient(client *s3.Client, bucket, prefix string) *S3Backend {
	return &S3Backend{client: client, bucket: bucket, artifactsPrefix: s3ArtifactsPrefix(prefix)}
}

// S3ClientConfig describes how to reach one S3-compatible service. Credentials
// come from Credentials, else from the file at CredentialsPath, else from the
// default credential chain without instance metadata. The CA bundle comes from
// CABundlePEM, else from the file at CABundlePath, else from system trust.
type S3ClientConfig struct {
	Region          string
	Endpoint        string
	PathStyle       bool
	Credentials     aws.CredentialsProvider
	CredentialsPath string
	CABundlePath    string
	CABundlePEM     []byte
}

// NewS3Client builds an S3 client from cfg.
func NewS3Client(ctx context.Context, cfg S3ClientConfig) (*s3.Client, error) {
	loadOptions := []func(*config.LoadOptions) error{
		config.WithRegion(cfg.Region),
		config.WithSharedConfigFiles([]string{}),
	}
	switch {
	case cfg.Credentials != nil:
		loadOptions = append(loadOptions, config.WithCredentialsProvider(aws.NewCredentialsCache(cfg.Credentials)))
	case cfg.CredentialsPath != "":
		loadOptions = append(loadOptions,
			config.WithCredentialsProvider(aws.NewCredentialsCache(sharedCredentialsFileProvider(cfg.CredentialsPath))))
	default:
		loadOptions = append(loadOptions,
			config.WithSharedCredentialsFiles([]string{}),
			config.WithEC2IMDSClientEnableState(imds.ClientDisabled))
	}
	s3HTTPClient := awshttp.NewBuildableClient()
	switch {
	case len(cfg.CABundlePEM) > 0:
		httpClient, err := caPoolHTTPClient(cfg.CABundlePEM, "the CA bundle")
		if err != nil {
			return nil, err
		}
		s3HTTPClient = httpClient
	case cfg.CABundlePath != "":
		httpClient, err := caBundleHTTPClient(cfg.CABundlePath)
		if err != nil {
			return nil, err
		}
		s3HTTPClient = httpClient
	}
	credentialHTTPClient := s3HTTPClient.WithTimeout(s3CredentialRequestTimeout)
	loadOptions = append(loadOptions,
		config.WithHTTPClient(credentialHTTPClient),
		config.WithEndpointCredentialOptions(func(o *endpointcreds.Options) { o.HTTPClient = credentialHTTPClient }))
	awsCfg, err := config.LoadDefaultConfig(ctx, loadOptions...)
	if err != nil {
		return nil, fmt.Errorf("load S3 client config: %w", err)
	}
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if client, ok := awsCfg.HTTPClient.(*awshttp.BuildableClient); ok {
			o.HTTPClient = client.WithTimeout(0)
		}
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
		}
		o.UsePathStyle = cfg.PathStyle
	}), nil
}

// s3ArtifactsPrefix mirrors PageBroker's key layout (see SNEP-237); do not change independently.
func s3ArtifactsPrefix(prefix string) string {
	return path.Join(strings.Trim(prefix, "/"), "artifacts") + "/"
}

func sharedCredentialsFileProvider(credentialsPath string) aws.CredentialsProviderFunc {
	return func(ctx context.Context) (aws.Credentials, error) {
		shared, err := config.LoadSharedConfigProfile(ctx, config.DefaultSharedConfigProfile, func(o *config.LoadSharedConfigOptions) {
			o.CredentialsFiles = []string{credentialsPath}
			o.ConfigFiles = []string{}
		})
		if err != nil {
			return aws.Credentials{}, fmt.Errorf("load S3 credentials from %q: %w", credentialsPath, err)
		}
		if !shared.Credentials.HasKeys() {
			return aws.Credentials{}, fmt.Errorf("S3 credentials file %q has no access key", credentialsPath)
		}
		credentials := shared.Credentials
		credentials.CanExpire = true
		credentials.Expires = time.Now().Add(s3CredentialsRefreshInterval)
		return credentials, nil
	}
}

// caBundleHTTPClient returns the client for S3 requests and for credential
// requests, trusting only the certificates in caBundlePath.
func caBundleHTTPClient(caBundlePath string) (*awshttp.BuildableClient, error) {
	pem, err := os.ReadFile(caBundlePath)
	if err != nil {
		return nil, fmt.Errorf("read CA bundle %q: %w", caBundlePath, err)
	}
	return caPoolHTTPClient(pem, fmt.Sprintf("CA bundle %q", caBundlePath))
}

func caPoolHTTPClient(pem []byte, label string) (*awshttp.BuildableClient, error) {
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%s contains no usable certificates", label)
	}
	return awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
		if tr.TLSClientConfig == nil {
			tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		tr.TLSClientConfig.RootCAs = roots
	}), nil
}

func (b *S3Backend) Name() string {
	return NameS3
}

// Delete removes every object under the content's artifact prefix; it is a
// no-op when nothing exists for contentUID.
func (b *S3Backend) Delete(ctx context.Context, contentUID string) error {
	return b.deletePrefix(ctx, b.artifactsPrefix+contentUID+"/")
}

// DeleteHandles removes the objects below each handle of the content. It
// leaves the markers and everything else; the next sweep removes what remains.
// A handle outside the content's directory is skipped.
func (b *S3Backend) DeleteHandles(ctx context.Context, contentUID string, handles []string) error {
	for _, handle := range handles {
		rest, ok := handleSubpath(contentUID, handle)
		if !ok {
			continue
		}
		if err := b.deletePrefix(ctx, b.artifactsPrefix+contentUID+"/"+rest+"/"); err != nil {
			return err
		}
	}
	return nil
}

func (b *S3Backend) deletePrefix(ctx context.Context, prefix string) error {
	var continuationToken *string
	for {
		page, err := b.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket:            aws.String(b.bucket),
			Prefix:            aws.String(prefix),
			ContinuationToken: continuationToken,
		})
		if err != nil {
			return fmt.Errorf("list objects under %q: %w", prefix, err)
		}
		if err := b.deleteObjects(ctx, page.Contents); err != nil {
			return err
		}
		if page.IsTruncated == nil || !*page.IsTruncated {
			return nil
		}
		continuationToken, err = nextContinuationToken(continuationToken, page.NextContinuationToken)
		if err != nil {
			return fmt.Errorf("list objects under %q: %w", prefix, err)
		}
	}
}

func (b *S3Backend) deleteObjects(ctx context.Context, objects []s3types.Object) error {
	for start := 0; start < len(objects); start += deleteObjectsBatchSize {
		end := min(start+deleteObjectsBatchSize, len(objects))
		batch := make([]s3types.ObjectIdentifier, 0, end-start)
		for _, object := range objects[start:end] {
			batch = append(batch, s3types.ObjectIdentifier{Key: object.Key})
		}
		out, err := b.client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: aws.String(b.bucket),
			Delete: &s3types.Delete{Objects: batch, Quiet: aws.Bool(true)},
		})
		if err != nil {
			return fmt.Errorf("delete objects: %w", err)
		}
		if len(out.Errors) > 0 {
			return fmt.Errorf("delete objects: %s: %s", aws.ToString(out.Errors[0].Key), aws.ToString(out.Errors[0].Message))
		}
	}
	return nil
}

// Candidates lists content UIDs with artifacts under the store's prefix.
func (b *S3Backend) Candidates(ctx context.Context, _ logr.Logger) (map[string]struct{}, error) {
	candidates := make(map[string]struct{})
	var continuationToken *string
	for {
		page, err := b.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket:            aws.String(b.bucket),
			Prefix:            aws.String(b.artifactsPrefix),
			Delimiter:         aws.String("/"),
			ContinuationToken: continuationToken,
		})
		if err != nil {
			return nil, fmt.Errorf("list artifact prefixes under %q: %w", b.artifactsPrefix, err)
		}
		for _, common := range page.CommonPrefixes {
			uid := strings.TrimSuffix(strings.TrimPrefix(aws.ToString(common.Prefix), b.artifactsPrefix), "/")
			if uid != "" {
				candidates[uid] = struct{}{}
			}
		}
		if page.IsTruncated == nil || !*page.IsTruncated {
			return candidates, nil
		}
		continuationToken, err = nextContinuationToken(continuationToken, page.NextContinuationToken)
		if err != nil {
			return nil, fmt.Errorf("list artifact prefixes under %q: %w", b.artifactsPrefix, err)
		}
	}
}

// nextContinuationToken rejects malformed pagination responses before they can
// make maintenance repeat the same S3 listing indefinitely.
func nextContinuationToken(current, next *string) (*string, error) {
	token := aws.ToString(next)
	if token == "" {
		return nil, fmt.Errorf("truncated S3 listing without a continuation token")
	}
	if current != nil && token == aws.ToString(current) {
		return nil, fmt.Errorf("truncated S3 listing repeated continuation token %q", token)
	}
	return next, nil
}

func (b *S3Backend) markerKey(contentUID, name string) (string, error) {
	if err := validateMarkerName(name); err != nil {
		return "", err
	}
	if err := artifact.ValidatePathElement("artifact owner UID", contentUID); err != nil {
		return "", err
	}
	return b.artifactsPrefix + contentUID + "/" + name, nil
}

// ReadMarker returns the marker of one content directory. It reports false
// when the marker is absent.
func (b *S3Backend) ReadMarker(ctx context.Context, contentUID, name string) ([]byte, bool, error) {
	key, err := b.markerKey(contentUID, name)
	if err != nil {
		return nil, false, err
	}
	out, err := b.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(key)})
	if err != nil {
		var missing *s3types.NoSuchKey
		if errors.As(err, &missing) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("get marker %q: %w", key, err)
	}
	defer func() { _ = out.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(out.Body, maxMarkerSize+1))
	if err != nil {
		return nil, false, fmt.Errorf("read marker %q: %w", key, err)
	}
	if len(data) > maxMarkerSize {
		return nil, false, fmt.Errorf("marker %q is larger than %d bytes", key, maxMarkerSize)
	}
	return data, true, nil
}

// PublicationExists reports whether the store holds a complete publication at
// the artifact handle: its index object exists. It reads no data. A store that
// answers "access denied" for an absent object, because the credentials cannot
// list the bucket, gives an error and not false. A bucket that does not exist
// gives false: the answer to this request does not tell it from an absent
// object. The caller checks first that the store is Ready.
func (b *S3Backend) PublicationExists(ctx context.Context, handle string) (bool, error) {
	uid, container, err := publicationHandle(handle)
	if err != nil {
		return false, err
	}
	key := b.artifactsPrefix + uid + "/" + containersDirectory + "/" + container + "/" + s3PublicationMark
	_, err = b.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(key)})
	if err != nil {
		var apiErr smithy.APIError
		if errors.As(err, &apiErr) && (apiErr.ErrorCode() == "NotFound" || apiErr.ErrorCode() == "NoSuchKey") {
			return false, nil
		}
		return false, fmt.Errorf("inspect publication index %q: %w", key, err)
	}
	return true, nil
}

// WriteMarker creates the marker of one content directory. It never changes
// a marker that exists and reports whether it created one.
func (b *S3Backend) WriteMarker(ctx context.Context, contentUID, name string, data []byte) (bool, error) {
	if _, found, err := b.ReadMarker(ctx, contentUID, name); err != nil || found {
		return false, err
	}
	key, err := b.markerKey(contentUID, name)
	if err != nil {
		return false, err
	}
	_, err = b.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(b.bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(data),
		IfNoneMatch: aws.String("*"),
	})
	if err != nil {
		var apiErr smithy.APIError
		if errors.As(err, &apiErr) {
			switch apiErr.ErrorCode() {
			case "PreconditionFailed":
				return false, nil
			case "NotImplemented", "XNotImplemented":
				return false, fmt.Errorf("%w: put marker %q: %w", ErrMarkerNotSupported, key, err)
			}
		}
		return false, fmt.Errorf("put marker %q: %w", key, err)
	}
	return true, nil
}
