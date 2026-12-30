// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pagebroker

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
)

func isTransportError(err error) bool {
	var transport transportError
	return errors.As(err, &transport)
}

func testPublication() *PublishedArtifact {
	return &PublishedArtifact{
		StoreId:        "store-v1-" + strings.Repeat("a", 64),
		ArtifactHandle: "artifacts/content-1/containers/main/index.json",
	}
}

// Each connection carries one request/reply, including reconnects after lost replies.
func artifactTestServer(t *testing.T, handle func(net.Conn, *Request) error) Client {
	t.Helper()
	listener, err := net.Listen("unix", filepath.Join(t.TempDir(), "pb.sock"))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		for {
			connection, err := listener.Accept()
			if errors.Is(err, net.ErrClosed) {
				done <- nil
				return
			}
			if err == nil {
				err = connection.SetDeadline(time.Now().Add(3 * time.Second))
				if err == nil {
					var message []byte
					message, err = readMessage(connection)
					if err == nil {
						request := new(Request)
						err = proto.Unmarshal(message, request)
						if err == nil {
							err = handle(connection, request)
						}
					}
				}
				_ = connection.Close()
			}
			if err != nil {
				done <- err
				return
			}
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		if err := <-done; err != nil {
			t.Errorf("fake PageBroker: %v", err)
		}
	})
	return Client{ControlSocketPath: listener.Addr().String()}
}

func replyFor(request *Request, result isResponse_Result) *Response {
	return &Response{RequestId: request.RequestId, TransactionId: request.TransactionId, Result: result}
}

func sendResponse(connection net.Conn, response *Response) error {
	message, err := proto.Marshal(response)
	if err != nil {
		return err
	}
	return writeMessage(connection, message)
}

func TestArtifactAndLegacySelectors(t *testing.T) {
	artifact := testPublication()
	target := &ArtifactTarget{StoreId: artifact.StoreId, Artifact: &ArtifactIdentity{ArtifactUid: "content-1", ContainerName: "main"}}
	for _, tc := range []struct {
		name    string
		command isRequest_Command
		call    func(Client, context.Context) (string, error)
		result  isResponse_Result
	}{
		{"artifact checkpoint", &Request_PrepareStagedCheckpoint{PrepareStagedCheckpoint: &PrepareStagedCheckpointRequest{Selector: &PrepareStagedCheckpointRequest_Target{Target: target}}},
			func(c Client, ctx context.Context) (string, error) {
				return c.PrepareArtifactCheckpoint(ctx, "tx", target, nil)
			},
			&Response_StagedCheckpointDirectory{StagedCheckpointDirectory: &StagedCheckpointDirectory{ImageDirectory: proto.String("/staging/checkpoint/tx")}}},
		{"artifact restore", &Request_StagedRestore{StagedRestore: &StagedRestoreRequest{Selector: &StagedRestoreRequest_Artifact{Artifact: artifact}}},
			func(c Client, ctx context.Context) (string, error) {
				return c.StagedArtifactRestore(ctx, "tx", artifact, nil)
			},
			&Response_StagedRestoreDirectory{StagedRestoreDirectory: &StagedRestoreDirectory{ImageDirectory: proto.String("/staging/restore/tx")}}},
		{"metadata", &Request_GetArtifactMetadata{GetArtifactMetadata: &GetArtifactMetadataRequest{Selector: &GetArtifactMetadataRequest_Artifact{Artifact: artifact}}},
			func(c Client, ctx context.Context) (string, error) { return c.GetArtifactMetadata(ctx, "tx", artifact) },
			&Response_GetArtifactMetadataComplete{GetArtifactMetadataComplete: &GetArtifactMetadataComplete{ManifestDirectory: "/staging/metadata/tx", Artifact: artifact}}},
		{"metadata lookup", &Request_GetArtifactMetadata{GetArtifactMetadata: &GetArtifactMetadataRequest{Selector: &GetArtifactMetadataRequest_Target{Target: target}}},
			func(c Client, ctx context.Context) (string, error) {
				resolved, directory, err := c.LookupArtifactMetadata(ctx, "tx", target)
				if err == nil && !proto.Equal(resolved, artifact) {
					return "", fmt.Errorf("resolved %v", resolved)
				}
				return directory, err
			},
			&Response_GetArtifactMetadataComplete{GetArtifactMetadataComplete: &GetArtifactMetadataComplete{ManifestDirectory: "/staging/metadata/tx", Artifact: artifact}}},
		{"legacy checkpoint", &Request_PrepareStagedCheckpoint{PrepareStagedCheckpoint: &PrepareStagedCheckpointRequest{Selector: &PrepareStagedCheckpointRequest_Destination{Destination: filesystem("/checkpoints/destination")}, IoEngine: posixCopy()}},
			func(c Client, ctx context.Context) (string, error) {
				return c.PrepareCheckpoint(ctx, "tx", "/checkpoints/destination")
			},
			&Response_StagedCheckpointDirectory{StagedCheckpointDirectory: &StagedCheckpointDirectory{ImageDirectory: proto.String("/staging/checkpoint/tx")}}},
		{"legacy restore", &Request_StagedRestore{StagedRestore: &StagedRestoreRequest{Selector: &StagedRestoreRequest_Source{Source: filesystem("/checkpoints/source")}, IoEngine: posixCopy()}},
			func(c Client, ctx context.Context) (string, error) {
				return c.StagedRestore(ctx, "tx", "/checkpoints/source")
			},
			&Response_StagedRestoreDirectory{StagedRestoreDirectory: &StagedRestoreDirectory{ImageDirectory: proto.String("/staging/restore/tx")}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := artifactTestServer(t, func(connection net.Conn, request *Request) error {
				want := &Request{RequestId: request.RequestId, TransactionId: proto.String("tx"), Command: tc.command}
				if request.GetRequestId() == "" || !proto.Equal(request, want) {
					return fmt.Errorf("unexpected selector: %v", request)
				}
				return sendResponse(connection, replyFor(request, tc.result))
			})
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if directory, err := tc.call(client, ctx); err != nil || !strings.HasPrefix(directory, "/staging/") {
				t.Fatalf("directory = %q, error = %v", directory, err)
			}
		})
	}
}

func TestFillNodeCacheReturnsSize(t *testing.T) {
	artifact := testPublication()
	artifact.ArtifactHandle = "artifacts/content-1/containers/main"
	artifact.Storage = filesystem("/checkpoints/store")
	sources := []*NodeCacheSource{{ContainerName: "main", Artifact: artifact}}
	for _, tc := range []struct {
		name    string
		timeout time.Duration
		seconds uint32
	}{
		{"default", 0, 0},
		{"subsecond", time.Nanosecond, 1},
		{"rounded up", 1500 * time.Millisecond, 2},
		{"whole seconds", 5 * time.Second, 5},
		{"maximum", (1<<32 - 1) * time.Second, 1<<32 - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := artifactTestServer(t, func(connection net.Conn, request *Request) error {
				want := &FillNodeCacheRequest{
					ArtifactUid: "content-1", Sources: sources, FreeBytes: 64, TransactionTimeoutSeconds: tc.seconds,
				}
				if request.GetTransactionId() != "fill" || !proto.Equal(request.GetFillNodeCache(), want) {
					return fmt.Errorf("unexpected fill request: %v", request)
				}
				return sendResponse(connection, replyFor(request, &Response_NodeCacheFillStaged{
					NodeCacheFillStaged: &NodeCacheFillStaged{SizeBytes: 32},
				}))
			})
			size, err := client.FillNodeCache(t.Context(), "fill", "content-1", sources, 64, tc.timeout)
			if err != nil || size != 32 {
				t.Fatalf("FillNodeCache = %d, %v, want 32, nil", size, err)
			}
		})
	}
}

func TestFillNodeCacheValidatesBeforeRequest(t *testing.T) {
	for _, tc := range []struct {
		name        string
		artifactUID string
		sources     []*NodeCacheSource
		timeout     time.Duration
		wantError   string
	}{
		{name: "missing content UID", sources: []*NodeCacheSource{{}}, wantError: "requires an artifact UID and sources"},
		{name: "missing sources", artifactUID: "content-1", wantError: "requires an artifact UID and sources"},
		{name: "negative timeout", artifactUID: "content-1", sources: []*NodeCacheSource{{}}, timeout: -time.Second, wantError: "must be nonnegative"},
		{name: "large timeout", artifactUID: "content-1", sources: []*NodeCacheSource{{}}, timeout: 1 << 62, wantError: "exceeds the protocol limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var client Client
			_, err := client.FillNodeCache(t.Context(), "fill", tc.artifactUID, tc.sources, 0, tc.timeout)
			if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("FillNodeCache error = %v, want %q", err, tc.wantError)
			}
		})
	}
}

func TestNodeCacheMaintenanceRequests(t *testing.T) {
	for _, tc := range []struct {
		name  string
		want  isRequest_Command
		reply isResponse_Result
		call  func(Client, context.Context) error
	}{
		{
			name:  "delete",
			want:  &Request_DeleteNodeCacheCopy{DeleteNodeCacheCopy: &DeleteNodeCacheCopyRequest{ArtifactUid: "content-1"}},
			reply: &Response_DeleteNodeCacheCopyComplete{DeleteNodeCacheCopyComplete: &DeleteNodeCacheCopyComplete{}},
			call:  func(c Client, ctx context.Context) error { return c.DeleteNodeCacheCopy(ctx, "content-1") },
		},
		{
			name:  "clean detached",
			want:  &Request_CleanDetachedNodeCacheCopy{CleanDetachedNodeCacheCopy: &CleanDetachedNodeCacheCopyRequest{ArtifactUid: "content-1"}},
			reply: &Response_CleanDetachedNodeCacheCopyComplete{CleanDetachedNodeCacheCopyComplete: &CleanDetachedNodeCacheCopyComplete{}},
			call:  func(c Client, ctx context.Context) error { return c.CleanDetachedNodeCacheCopy(ctx, "content-1") },
		},
		{
			name:  "clean",
			want:  &Request_AbortTrackedNodeCacheFills{AbortTrackedNodeCacheFills: &AbortTrackedNodeCacheFillsRequest{}},
			reply: &Response_AbortTrackedNodeCacheFillsComplete{AbortTrackedNodeCacheFillsComplete: &AbortTrackedNodeCacheFillsComplete{}},
			call:  func(c Client, ctx context.Context) error { return c.AbortTrackedNodeCacheFills(ctx) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := artifactTestServer(t, func(connection net.Conn, request *Request) error {
				want := &Request{RequestId: request.RequestId, Command: tc.want}
				if request.GetRequestId() == "" || !proto.Equal(request, want) {
					return fmt.Errorf("unexpected cache maintenance request: %v", request)
				}
				return sendResponse(connection, replyFor(request, tc.reply))
			})
			if err := tc.call(client, t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestNodeCacheFailuresRemainTyped(t *testing.T) {
	for _, tc := range []struct {
		code Failure_Code
		call func(Client, context.Context) error
	}{
		{Failure_NODE_CACHE_COPY_IN_USE, func(c Client, ctx context.Context) error {
			return c.DeleteNodeCacheCopy(ctx, "content-1")
		}},
		{Failure_INSUFFICIENT_STORAGE, func(c Client, ctx context.Context) error {
			_, err := c.FillNodeCache(ctx, "tx", "content-1", []*NodeCacheSource{{ContainerName: "main", Artifact: testPublication()}}, 0, 0)
			return err
		}},
		{Failure_NODE_CACHE_SIZE_LIMIT, func(c Client, ctx context.Context) error {
			sources := []*NodeCacheSource{{ContainerName: "main", Artifact: testPublication()}}
			_, err := c.FillNodeCache(ctx, "tx", "content-1", sources, 0, 0)
			return err
		}},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			client := artifactTestServer(t, func(connection net.Conn, request *Request) error {
				return sendResponse(connection, replyFor(request, &Response_Failure{
					Failure: &Failure{Code: tc.code.Enum()},
				}))
			})
			var failure *FailureError
			if err := tc.call(client, t.Context()); !errors.As(err, &failure) || failure.Code() != tc.code {
				t.Fatalf("node cache error = %v, want %v", err, tc.code)
			}
		})
	}
}

func TestCheckpointCommitRetainsDescriptorAcrossLostReply(t *testing.T) {
	artifact := testPublication()
	var previousID string
	attempts := 0
	client := artifactTestServer(t, func(connection net.Conn, request *Request) error {
		attempts++
		if request.GetCommit() == nil || request.GetTransactionId() != "tx" || request.GetRequestId() == previousID {
			return fmt.Errorf("invalid Commit retry: %v", request)
		}
		previousID = request.GetRequestId()
		if attempts == 1 {
			return nil // Publication completed, but the reply was lost.
		}
		return sendResponse(connection, replyFor(request, &Response_CommitComplete{CommitComplete: &CommitComplete{PublishedArtifact: artifact}}))
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for range 2 { // A later explicit Commit sees the same immutable descriptor too.
		got, err := client.CommitCheckpoint(ctx, "tx", artifact.GetStoreId())
		if err != nil || !proto.Equal(got, artifact) {
			t.Fatalf("CommitCheckpoint() = %v, %v", got, err)
		}
	}
}

func TestArtifactResponsesRejectInvalidResults(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*Response)
	}{
		{"wrong request ID", func(r *Response) { r.RequestId = proto.String("another") }},
		{"wrong transaction ID", func(r *Response) { r.TransactionId = proto.String("another") }},
		{"missing result", func(r *Response) { r.Result = nil }},
		{"wrong result", func(r *Response) { r.Result = &Response_AbortComplete{AbortComplete: &AbortComplete{}} }},
		{"missing descriptor", func(r *Response) { r.GetCommitComplete().PublishedArtifact = nil }},
		{"missing store", func(r *Response) { r.GetCommitComplete().PublishedArtifact.StoreId = "" }},
		{"missing handle", func(r *Response) { r.GetCommitComplete().PublishedArtifact.ArtifactHandle = "" }},
		{"another store", func(r *Response) {
			r.GetCommitComplete().PublishedArtifact.StoreId = "store-v1-" + strings.Repeat("b", 64)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := artifactTestServer(t, func(connection net.Conn, request *Request) error {
				response := replyFor(request, &Response_CommitComplete{CommitComplete: &CommitComplete{PublishedArtifact: testPublication()}})
				tc.mutate(response)
				return sendResponse(connection, response)
			})
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if result, err := client.CommitCheckpoint(ctx, "tx", testPublication().GetStoreId()); err == nil || result != nil {
				t.Fatalf("accepted invalid result: %v, %v", result, err)
			}
		})
	}
}

func TestStorageFailuresRemainTypedAndAreNotRetried(t *testing.T) {
	for _, code := range []Failure_Code{Failure_STORE_MISMATCH, Failure_ACCESS_DENIED, Failure_STORAGE_UNAVAILABLE,
		Failure_ARTIFACT_NOT_FOUND, Failure_ARTIFACT_CORRUPT, Failure_UNSUPPORTED_ARTIFACT, Failure_OUTCOME_UNKNOWN,
		Failure_TRANSACTION_EXPIRED, Failure_Code(99)} {
		t.Run(code.String(), func(t *testing.T) {
			calls := 0
			client := artifactTestServer(t, func(connection net.Conn, request *Request) error {
				calls++
				if calls != 1 {
					return fmt.Errorf("retried definitive Failure")
				}
				return sendResponse(connection, replyFor(request, &Response_Failure{Failure: &Failure{Code: &code, Message: proto.String("failure")}}))
			})
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := client.CommitCheckpoint(ctx, "tx", testPublication().GetStoreId())
			var failure *FailureError
			if !errors.As(err, &failure) || failure.Code() != failureCode(code) {
				t.Fatalf("classification lost: %v", err)
			}
		})
	}
}

func TestOversizedFailureMessageKeepsCode(t *testing.T) {
	for _, code := range []Failure_Code{Failure_STORE_MISMATCH, Failure_ACCESS_DENIED, Failure_STORAGE_UNAVAILABLE,
		Failure_ARTIFACT_NOT_FOUND, Failure_ARTIFACT_CORRUPT, Failure_UNSUPPORTED_ARTIFACT,
		Failure_OUTCOME_UNKNOWN, Failure_TRANSACTION_EXPIRED, Failure_NODE_CACHE_SIZE_LIMIT, Failure_NODE_CACHE_COPY_IN_USE, Failure_NODE_CACHE_COPY_EXISTS} {
		message := strings.Repeat("x", maxFailureMessageSize+1)
		calls := 0
		client := artifactTestServer(t, func(connection net.Conn, request *Request) error {
			calls++
			if calls != 1 {
				return fmt.Errorf("retried invalid failure")
			}
			return sendResponse(connection, replyFor(request, &Response_Failure{
				Failure: &Failure{Code: &code, Message: &message},
			}))
		})
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := client.CommitCheckpoint(ctx, "tx", testPublication().GetStoreId())
		cancel()
		var failure *FailureError
		if !errors.As(err, &failure) || failure.Code() != code {
			t.Fatalf("classification lost for oversized message: %v", err)
		}
		if strings.Contains(err.Error(), message) {
			t.Fatalf("oversized message was not replaced: %v", err)
		}
	}
}

func TestFailureMessageLimitsPreserveLegacyDiagnostics(t *testing.T) {
	for _, code := range []Failure_Code{Failure_UNSPECIFIED, Failure_INVALID_REQUEST, Failure_TRANSACTION_NOT_FOUND,
		Failure_TRANSACTION_CONFLICT, Failure_INSUFFICIENT_STORAGE, Failure_STORAGE_ERROR, Failure_INTERNAL_ERROR,
		Failure_Code(99), Failure_STORAGE_UNAVAILABLE} {
		t.Run(code.String(), func(t *testing.T) {
			message := "filesystem error: " + strings.Repeat("a", 1200)
			if isStorageFailure(code) {
				// The inclusive extension bound counts UTF-8 bytes, not runes.
				message = strings.Repeat("é", maxFailureMessageSize/2)
			}
			client := artifactTestServer(t, func(connection net.Conn, request *Request) error {
				return sendResponse(connection, replyFor(request, &Response_Failure{
					Failure: &Failure{Code: &code, Message: &message},
				}))
			})
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := client.StagedRestore(ctx, "tx", "/checkpoints/source")
			var failure *FailureError
			if !errors.As(err, &failure) || failure.Code() != failureCode(code) || !strings.Contains(err.Error(), message) {
				t.Fatalf("failure diagnostic/classification lost: %v", err)
			}
		})
	}
}

func TestMetadataRejectsOtherOrEmptyResults(t *testing.T) {
	artifact := testPublication()
	target := &ArtifactTarget{StoreId: artifact.StoreId, Artifact: &ArtifactIdentity{ArtifactUid: "content-1", ContainerName: "main"}}
	directory := "/staging/metadata/tx"
	for _, tc := range []struct {
		name          string
		result        isResponse_Result
		lookupAccepts bool
	}{
		{"wrong result", &Response_CommitComplete{CommitComplete: &CommitComplete{}}, false},
		{"empty result", &Response_GetArtifactMetadataComplete{GetArtifactMetadataComplete: &GetArtifactMetadataComplete{}}, false},
		{"missing artifact", &Response_GetArtifactMetadataComplete{GetArtifactMetadataComplete: &GetArtifactMetadataComplete{ManifestDirectory: directory}}, false},
		{"other publication", &Response_GetArtifactMetadataComplete{GetArtifactMetadataComplete: &GetArtifactMetadataComplete{
			ManifestDirectory: directory,
			Artifact:          &PublishedArtifact{StoreId: artifact.StoreId, ArtifactHandle: "artifacts/content-2/containers/main/index.json"},
		}}, true},
		{"other store", &Response_GetArtifactMetadataComplete{GetArtifactMetadataComplete: &GetArtifactMetadataComplete{
			ManifestDirectory: directory,
			Artifact:          &PublishedArtifact{StoreId: "store-v1-" + strings.Repeat("b", 64), ArtifactHandle: artifact.ArtifactHandle},
		}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := artifactTestServer(t, func(connection net.Conn, request *Request) error {
				return sendResponse(connection, replyFor(request, tc.result))
			})
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if _, err := client.GetArtifactMetadata(ctx, "tx", artifact); err == nil {
				t.Fatal("accepted invalid metadata result")
			}
			_, _, err := client.LookupArtifactMetadata(ctx, "tx", target)
			if (err == nil) != tc.lookupAccepts {
				t.Fatalf("lookup accepted = %v, want %v: %v", err == nil, tc.lookupAccepts, err)
			}
		})
	}
}

func TestMetadataAcceptsAnS3PublicationWithoutItsStorage(t *testing.T) {
	artifact := testPublication()
	artifact.Storage = &StorageBackend{Kind: &StorageBackend_S3{S3: &S3Storage{
		Endpoint: "https://s3.example.com", Region: "r", Bucket: "b", Credentials: []byte("secret"),
	}}}
	returned := &PublishedArtifact{StoreId: artifact.StoreId, ArtifactHandle: artifact.ArtifactHandle}
	other := &PublishedArtifact{StoreId: artifact.StoreId, ArtifactHandle: "artifacts/content-2/containers/main/index.json"}
	for _, tc := range []struct {
		name   string
		result *PublishedArtifact
		ok     bool
	}{
		{"the publication without its storage", returned, true},
		{"another publication", other, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := artifactTestServer(t, func(connection net.Conn, request *Request) error {
				return sendResponse(connection, replyFor(request, &Response_GetArtifactMetadataComplete{
					GetArtifactMetadataComplete: &GetArtifactMetadataComplete{ManifestDirectory: "/staging/metadata/tx", Artifact: tc.result},
				}))
			})
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if _, err := client.GetArtifactMetadata(ctx, "tx", artifact); (err == nil) != tc.ok {
				t.Fatalf("accepted = %v, want %v: %v", err == nil, tc.ok, err)
			}
		})
	}
}

func TestLookupReportsMissingPublicationAsTypedFailure(t *testing.T) {
	code := Failure_ARTIFACT_NOT_FOUND
	client := artifactTestServer(t, func(connection net.Conn, request *Request) error {
		if request.GetGetArtifactMetadata().GetTarget() == nil {
			return fmt.Errorf("lookup did not carry a target: %v", request)
		}
		return sendResponse(connection, replyFor(request, &Response_Failure{Failure: &Failure{Code: &code, Message: proto.String("no publication")}}))
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	target := &ArtifactTarget{StoreId: testPublication().StoreId, Artifact: &ArtifactIdentity{ArtifactUid: "content-1", ContainerName: "main"}}
	resolved, directory, err := client.LookupArtifactMetadata(ctx, "tx", target)
	var failure *FailureError
	if !errors.As(err, &failure) || failure.Code() != Failure_ARTIFACT_NOT_FOUND || resolved != nil || directory != "" {
		t.Fatalf("LookupArtifactMetadata() = %v, %q, %v", resolved, directory, err)
	}
}

func TestArtifactRequestsValidateBeforeConnecting(t *testing.T) {
	client := Client{ControlSocketPath: "/nonexistent-pagebroker.sock"}
	ctx := context.Background()
	for _, artifact := range []*PublishedArtifact{nil, {}, {StoreId: "store"}, {ArtifactHandle: "handle"}} {
		_, err := client.GetArtifactMetadata(ctx, "tx", artifact)
		if err == nil || isTransportError(err) {
			t.Fatalf("invalid metadata input: %v", err)
		}
		_, err = client.StagedArtifactRestore(ctx, "tx", artifact, nil)
		if err == nil || isTransportError(err) {
			t.Fatalf("invalid restore input: %v", err)
		}
	}
	for _, target := range []*ArtifactTarget{nil, {}, {StoreId: "store"}, {StoreId: "store", Artifact: &ArtifactIdentity{ArtifactUid: "uid"}}} {
		_, err := client.PrepareArtifactCheckpoint(ctx, "tx", target, nil)
		if err == nil || isTransportError(err) {
			t.Fatalf("invalid target: %v", err)
		}
		_, _, err = client.LookupArtifactMetadata(ctx, "tx", target)
		if err == nil || isTransportError(err) {
			t.Fatalf("invalid lookup target: %v", err)
		}
	}
	artifact := testPublication()
	artifact.ArtifactHandle = strings.Repeat("x", maxMessageSize)
	_, err := client.StagedArtifactRestore(ctx, "tx", artifact, nil)
	if !errors.Is(err, errMessageTooLarge) || isTransportError(err) {
		t.Fatalf("oversized request: %v", err)
	}
}

func TestCheckpointCommitRejectsInvalidWireWithoutRetry(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write func(net.Conn) error
	}{
		{"malformed protobuf", func(c net.Conn) error { return writeMessage(c, []byte{0xff}) }},
		{"oversized frame", func(c net.Conn) error { return binary.Write(c, binary.BigEndian, uint32(maxMessageSize+1)) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			client := artifactTestServer(t, func(c net.Conn, _ *Request) error {
				calls++
				if calls != 1 {
					return fmt.Errorf("retried invalid response")
				}
				return tc.write(c)
			})
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if _, err := client.CommitCheckpoint(ctx, "tx", testPublication().GetStoreId()); err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected immediate protocol error: %v", err)
			}
		})
	}
}

func filesystemPublication() *PublishedArtifact {
	directory := "/checkpoints/.claims/team-a"
	artifact := testPublication()
	artifact.ArtifactHandle = "artifacts/content-1/containers/main"
	artifact.Storage = &StorageBackend{Kind: &StorageBackend_Filesystem{Filesystem: &FilesystemStorage{Directory: &directory}}}
	return artifact
}

func TestDirectArtifactRestoreSendsThePublication(t *testing.T) {
	artifact := filesystemPublication()
	client := artifactTestServer(t, func(connection net.Conn, request *Request) error {
		want := &Request{RequestId: request.RequestId, TransactionId: proto.String("tx"), Command: &Request_DirectRestore{
			DirectRestore: &DirectRestoreRequest{Selector: &DirectRestoreRequest_Artifact{Artifact: artifact}},
		}}
		if !proto.Equal(request, want) {
			return fmt.Errorf("unexpected selector: %v", request)
		}
		return sendResponse(connection, replyFor(request, &Response_DirectRestoreReady{DirectRestoreReady: &DirectRestoreReady{}}))
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if err := client.DirectArtifactRestore(ctx, "tx", artifact); err != nil {
		t.Fatal(err)
	}
}

func TestDirectArtifactRestoreNeedsAFilesystemStore(t *testing.T) {
	client := Client{ControlSocketPath: filepath.Join(t.TempDir(), "absent.sock")}

	err := client.DirectArtifactRestore(context.Background(), "tx", testPublication())

	if err == nil || isTransportError(err) || !strings.Contains(err.Error(), "filesystem store") {
		t.Fatalf("error = %v", err)
	}
}

func TestLegacyDirectRestoreKeepsItsSourceSelector(t *testing.T) {
	client := artifactTestServer(t, func(connection net.Conn, request *Request) error {
		want := &Request{RequestId: request.RequestId, TransactionId: proto.String("tx"), Command: &Request_DirectRestore{
			DirectRestore: &DirectRestoreRequest{
				Selector: &DirectRestoreRequest_Source{Source: filesystem("/checkpoints/source")}, IoEngine: posixCopy(),
			},
		}}
		if !proto.Equal(request, want) {
			return fmt.Errorf("unexpected selector: %v", request)
		}
		return sendResponse(connection, replyFor(request, &Response_DirectRestoreReady{DirectRestoreReady: &DirectRestoreReady{}}))
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if err := client.DirectRestore(ctx, "tx", "/checkpoints/source"); err != nil {
		t.Fatal(err)
	}
}

// The credentials and the CA bundle of an S3 store travel in the request, so a request that
// carries a CA bundle of 100 KiB passes the frame check and reaches PageBroker whole.
func TestArtifactCheckpointRequestCarriesALargeCABundle(t *testing.T) {
	listener, err := net.Listen("unix", filepath.Join(t.TempDir(), "pagebroker.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	bundle := []byte(strings.Repeat("A", 100<<10))
	received := make(chan int, 1)
	server := make(chan error, 1)
	go func() {
		connection, err := listener.Accept()
		if err != nil {
			server <- err
			return
		}
		defer connection.Close()
		request, err := readRequest(connection)
		if err != nil {
			server <- err
			return
		}
		received <- len(request.GetPrepareStagedCheckpoint().GetTarget().GetStorage().GetS3().GetCaBundle())
		server <- writeReply(connection, request, &Response_Failure{Failure: &Failure{
			Code: Failure_INVALID_REQUEST.Enum(), Message: proto.String("stop after the request"),
		}})
	}()
	target := &ArtifactTarget{
		StoreId:  "store-v1-" + strings.Repeat("0", 64),
		Artifact: &ArtifactIdentity{ArtifactUid: "content-uid", ContainerName: "main"},
		Storage: &StorageBackend{Kind: &StorageBackend_S3{S3: &S3Storage{
			Endpoint: "https://s3.example.com", Region: "r", Bucket: "b", CaBundle: bundle,
		}}},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = Client{ControlSocketPath: listener.Addr().String()}.PrepareArtifactCheckpoint(
		ctx, "transaction", target, nil)

	if errors.Is(err, errMessageTooLarge) {
		t.Fatalf("a 100 KiB CA bundle was refused by the frame check: %v", err)
	}
	var got int
	serverDone := false
	select {
	case got = <-received:
	case err := <-server:
		// The server reports the length before it replies, so a nil result still leaves it to read.
		if err != nil {
			t.Fatalf("the fake PageBroker stopped before it read the request: %v", err)
		}
		serverDone = true
		got = <-received
	case <-time.After(10 * time.Second):
		t.Fatal("the fake PageBroker received no request")
	}
	if got != len(bundle) {
		t.Fatalf("PageBroker received %d bytes of the CA bundle, want %d", got, len(bundle))
	}
	if serverDone {
		return
	}
	select {
	case err := <-server:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the fake PageBroker did not finish its reply")
	}
}

func TestGPUArtifactCheckpointIsDirectOnlyInAFilesystemStore(t *testing.T) {
	identity := &ArtifactIdentity{ArtifactUid: "content-1", ContainerName: "main"}
	for _, tc := range []struct {
		name    string
		storage *StorageBackend
		direct  bool
	}{
		{"filesystem store", filesystem("/claims/store"), true},
		{"object store", &StorageBackend{Kind: &StorageBackend_S3{S3: &S3Storage{Bucket: "bucket"}}}, false},
		{"configured store", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := &ArtifactTarget{StoreId: "store", Artifact: identity, Storage: tc.storage}
			command, imageDirectoryOf := gpuArtifactCheckpoint(target, nil)
			direct := &Response{Result: &Response_DirectCheckpointDirectory{
				DirectCheckpointDirectory: &DirectCheckpointDirectory{ImageDirectory: proto.String("/claims/store/tx")}}}
			staged := &Response{Result: &Response_StagedCheckpointDirectory{
				StagedCheckpointDirectory: &StagedCheckpointDirectory{ImageDirectory: proto.String("/staging/checkpoint/tx")}}}
			var want isRequest_Command = &Request_PrepareStagedCheckpoint{PrepareStagedCheckpoint: &PrepareStagedCheckpointRequest{
				Selector: &PrepareStagedCheckpointRequest_Target{Target: target}}}
			response, directory := staged, "/staging/checkpoint/tx"
			if tc.direct {
				want = &Request_PrepareDirectCheckpoint{PrepareDirectCheckpoint: &PrepareDirectCheckpointRequest{
					Selector: &PrepareDirectCheckpointRequest_Target{Target: target}}}
				response, directory = direct, "/claims/store/tx"
			}
			if !proto.Equal(&Request{Command: command}, &Request{Command: want}) {
				t.Fatalf("request = %v, want %v", command, want)
			}
			if got := imageDirectoryOf(response); got != directory {
				t.Fatalf("image directory = %q, want %q", got, directory)
			}
		})
	}
}

func TestNodeCacheInspectionStates(t *testing.T) {
	for _, tc := range []struct {
		state NodeCacheCopyState
		size  uint64
		valid bool
	}{
		{NodeCacheCopyState_MANAGED, 12, true},
		{NodeCacheCopyState_MANAGED, 1 << 63, false},
		{NodeCacheCopyState_ABSENT, 0, true},
		{NodeCacheCopyState_UNMANAGED, 0, true},
		{NodeCacheCopyState_DELETION_PENDING, 0, true},
		{NodeCacheCopyState_ABSENT, 1, false},
		{NodeCacheCopyState_PRESENT, 0, false},
		{0, 0, false},
		{999, 0, false},
	} {
		client := artifactTestServer(t, func(conn net.Conn, req *Request) error {
			if req.GetRequestId() == "" || req.TransactionId != nil || req.GetInspectNodeCacheCopy().GetArtifactUid() != "uid" {
				return fmt.Errorf("unexpected inspection request: %v", req)
			}
			return sendResponse(conn, replyFor(req, &Response_InspectNodeCacheCopyComplete{InspectNodeCacheCopyComplete: &InspectNodeCacheCopyComplete{State: tc.state, SizeBytes: tc.size}}))
		})
		result, err := client.InspectNodeCacheCopy(t.Context(), "uid")
		if (err == nil) != tc.valid || tc.valid && (result.State != tc.state || result.SizeBytes != tc.size) {
			t.Errorf("state %v, size %d: %v, %v", tc.state, tc.size, result, err)
		}
	}
}

func TestNodeCacheInspectionPreservesCorruptionFailure(t *testing.T) {
	client := artifactTestServer(t, func(conn net.Conn, req *Request) error {
		failure := &Failure{Code: Failure_ARTIFACT_CORRUPT.Enum(), Message: proto.String("invalid cache copy layout")}
		return sendResponse(conn, replyFor(req, &Response_Failure{Failure: failure}))
	})
	result, err := client.InspectNodeCacheCopy(t.Context(), "uid")
	var failure *FailureError
	if result != nil || !errors.As(err, &failure) || failure.Code() != Failure_ARTIFACT_CORRUPT {
		t.Fatalf("corrupt copy inspection returned %v, %v", result, err)
	}
}

func TestNodeCacheInspectionRejectsUnexpectedDescriptor(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "unexpected")
	if err != nil {
		t.Fatal(err)
	}
	client := artifactTestServer(t, func(conn net.Conn, req *Request) error {
		msg, err := proto.Marshal(replyFor(req, &Response_InspectNodeCacheCopyComplete{InspectNodeCacheCopyComplete: &InspectNodeCacheCopyComplete{State: NodeCacheCopyState_MANAGED}}))
		if err != nil {
			return err
		}
		return writeRequest(conn.(*net.UnixConn), msg, []*os.File{file})
	})
	if _, err = client.InspectNodeCacheCopy(t.Context(), "uid"); err == nil || !strings.Contains(err.Error(), "unexpected PageBroker response descriptors") {
		t.Errorf("expected descriptor rejection, got %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if path, _ := os.Readlink("/proc/self/fd/" + entry.Name()); path == file.Name() {
			t.Errorf("leaked descriptor %s", entry.Name())
		}
	}
}

func TestNodeCacheProbeStates(t *testing.T) {
	for _, state := range []NodeCacheCopyState{NodeCacheCopyState_ABSENT, NodeCacheCopyState_DELETION_PENDING, NodeCacheCopyState_PRESENT, NodeCacheCopyState_UNMANAGED, NodeCacheCopyState_MANAGED, 0} {
		client := artifactTestServer(t, func(conn net.Conn, req *Request) error {
			probe := req.GetProbeNodeCacheCopy()
			if req.GetRequestId() == "" || req.TransactionId != nil || probe.GetContainerName() != "main" || probe.GetArtifactUid() != "uid" {
				return fmt.Errorf("unexpected probe request: %v", req)
			}
			return sendResponse(conn, replyFor(req, &Response_ProbeNodeCacheCopyComplete{ProbeNodeCacheCopyComplete: &ProbeNodeCacheCopyComplete{State: state}}))
		})
		result, err := client.ProbeNodeCacheCopy(t.Context(), "uid", "main")
		allowed := state == NodeCacheCopyState_ABSENT || state == NodeCacheCopyState_DELETION_PENDING || state == NodeCacheCopyState_PRESENT
		if (err == nil) != allowed || allowed && result.State != state {
			t.Fatalf("state %v: %v, %v", state, result, err)
		}
	}
}

func TestFillNodeCacheFailuresRemainTyped(t *testing.T) {
	for _, code := range []Failure_Code{Failure_NODE_CACHE_SIZE_LIMIT, Failure_NODE_CACHE_COPY_EXISTS, Failure_TRANSACTION_CONFLICT, Failure_INSUFFICIENT_STORAGE} {
		t.Run(code.String(), func(t *testing.T) {
			broker := artifactTestServer(t, func(connection net.Conn, request *Request) error {
				return sendResponse(connection, replyFor(request, &Response_Failure{Failure: &Failure{Code: code.Enum()}}))
			})
			_, err := broker.FillNodeCache(t.Context(), "fill", "uid", []*NodeCacheSource{{ContainerName: "main"}}, 12, time.Minute)
			var failure *FailureError
			if !errors.As(err, &failure) || failure.Code() != code {
				t.Fatalf("FillNodeCache lost failure code %v: %v", code, err)
			}
		})
	}
}
