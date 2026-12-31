// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy/testutil"
	pb "github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/snapshotstore"
	"github.com/ai-dynamo/snapshot/api/storage"
	api "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// The adapter uses the real socket framing and concrete client on every path.
func cacheBrokerSocket(t *testing.T, handle func(*pb.Request) (*pb.Response, error)) pb.Client {
	t.Helper()
	listener, err := net.Listen("unix", filepath.Join(t.TempDir(), "pb.sock"))
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() {
		for {
			conn, err := listener.Accept()
			if errors.Is(err, net.ErrClosed) {
				done <- nil
				return
			}
			if err != nil {
				done <- err
				return
			}
			err = func() error {
				defer conn.Close()
				if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
					return err
				}
				var length uint32
				if err := binary.Read(conn, binary.BigEndian, &length); err != nil {
					return err
				}
				if length > 1<<20 {
					return errors.New("oversized request")
				}
				data := make([]byte, length)
				if _, err := io.ReadFull(conn, data); err != nil {
					return err
				}
				req := &pb.Request{}
				if err := proto.Unmarshal(data, req); err != nil {
					return err
				}
				res, err := handle(req)
				if err != nil || res == nil {
					return err
				}
				res.RequestId = req.RequestId
				res.TransactionId = req.TransactionId
				data, err = proto.Marshal(res)
				if err != nil {
					return err
				}
				if err := binary.Write(conn, binary.BigEndian, uint32(len(data))); err != nil {
					return err
				}
				_, err = conn.Write(data)
				return err
			}()
			if err != nil {
				done <- err
				return
			}
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		select {
		case err := <-done:
			assert.NoError(t, err)
		case <-time.After(7 * time.Second):
			t.Error("socket server did not stop")
		}
	})
	return pb.Client{ControlSocketPath: listener.Addr().String()}
}

func cacheBrokerRequest(t *testing.T, requests <-chan *pb.Request, operation string) *pb.Request {
	t.Helper()
	select {
	case request := <-requests:
		return request
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s request", operation)
		return nil
	}
}

type adapterStores struct {
	store  *api.SnapshotStore
	synced bool
}

func (s adapterStores) Synced() bool { return s.synced }
func (s adapterStores) Get(name string) (*api.SnapshotStore, bool) {
	return s.store, s.store != nil && name == s.store.Name
}
func (s adapterStores) List() []*api.SnapshotStore {
	if s.store == nil {
		return nil
	}
	return []*api.SnapshotStore{s.store}
}

type adapterS3Reader func(context.Context, *api.S3StoreSpec) (snapshotstore.S3Access, error)

func (f adapterS3Reader) Read(ctx context.Context, s *api.S3StoreSpec) (snapshotstore.S3Access, error) {
	return f(ctx, s)
}

func adapterResolver(t *testing.T, s3 bool) *snapshotstore.Resolver {
	t.Helper()
	store := &api.SnapshotStore{ObjectMeta: metav1.ObjectMeta{Name: "source"}, Status: api.SnapshotStoreStatus{StoreID: "store-v1-" + strings.Repeat("a", 64)}, Spec: api.SnapshotStoreSpec{PVC: &api.PVCStoreSpec{ClaimName: "default"}}}
	resolver := &snapshotstore.Resolver{Source: adapterStores{store: store, synced: true}, Claims: snapshotstore.Claims{BasePath: "/checkpoints", DefaultClaim: "default", MountPoints: func() (map[string]bool, error) { return map[string]bool{"/checkpoints": true}, nil }}}
	if s3 {
		store.Spec.PVC = nil
		store.Spec.S3 = &api.S3StoreSpec{Bucket: "bucket", Region: "region"}
		resolver.S3 = adapterS3Reader(func(context.Context, *api.S3StoreSpec) (snapshotstore.S3Access, error) {
			return snapshotstore.S3Access{Credentials: []byte("fake-sensitive-credentials")}, nil
		})
	}
	return resolver
}

func TestPageBrokerAdapterBoundRequests(t *testing.T) {
	for _, s3 := range []bool{false, true} {
		t.Run(map[bool]string{false: "PVC", true: "S3"}[s3], func(t *testing.T) {
			requests := make(chan *pb.Request, 8)
			client := cacheBrokerSocket(t, func(req *pb.Request) (*pb.Response, error) {
				requests <- req
				switch {
				case req.GetFillNodeCache() != nil:
					return &pb.Response{Result: &pb.Response_NodeCacheFillStaged{NodeCacheFillStaged: &pb.NodeCacheFillStaged{SizeBytes: 27}}}, nil
				case req.GetCommit() != nil:
					return &pb.Response{Result: &pb.Response_CommitComplete{CommitComplete: &pb.CommitComplete{}}}, nil
				case req.GetAbort() != nil:
					return &pb.Response{Result: &pb.Response_Failure{Failure: &pb.Failure{Code: pb.Failure_TRANSACTION_NOT_FOUND.Enum()}}}, nil
				case req.GetAbortTrackedNodeCacheFills() != nil:
					return &pb.Response{Result: &pb.Response_AbortTrackedNodeCacheFillsComplete{AbortTrackedNodeCacheFillsComplete: &pb.AbortTrackedNodeCacheFillsComplete{}}}, nil
				case req.GetResetNodeCache() != nil:
					return &pb.Response{Result: &pb.Response_ResetNodeCacheComplete{ResetNodeCacheComplete: &pb.ResetNodeCacheComplete{}}}, nil
				case req.GetDeleteNodeCacheCopy() != nil:
					return &pb.Response{Result: &pb.Response_DeleteNodeCacheCopyComplete{DeleteNodeCacheCopyComplete: &pb.DeleteNodeCacheCopyComplete{}}}, nil
				}
				return nil, errors.New("unexpected operation")
			})
			resolver := adapterResolver(t, s3)
			adapter := &PageBroker{Client: client, Resolver: resolver}
			binding := &api.CheckpointStorageBinding{SnapshotStoreName: "source", StoreID: resolver.Source.List()[0].Status.StoreID}
			request := FillRequest{TransactionID: "fill-id", ContentUID: "directory-uid", ArtifactUID: "source-uid", Binding: binding, Sources: []api.PublishedContainerArtifact{{ContainerName: "main", ArtifactHandle: "opaque-source-uid/elsewhere"}}, FreeBytes: 71, Lifetime: time.Minute}
			size, err := adapter.Stage(t.Context(), request)
			require.NoError(t, err)
			assert.EqualValues(t, 27, size)
			sent := cacheBrokerRequest(t, requests, "fill")
			assert.Equal(t, "fill-id", sent.GetTransactionId())
			assert.Equal(t, "directory-uid", sent.GetFillNodeCache().ArtifactUid)
			assert.EqualValues(t, 71, sent.GetFillNodeCache().FreeBytes)
			assert.Positive(t, sent.GetFillNodeCache().TransactionTimeoutSeconds)
			assert.LessOrEqual(t, sent.GetFillNodeCache().TransactionTimeoutSeconds, uint32(60))
			source := sent.GetFillNodeCache().Sources[0]
			assert.Equal(t, "main", source.ContainerName)
			assert.Equal(t, "opaque-source-uid/elsewhere", source.Artifact.ArtifactHandle)
			if s3 {
				assert.Equal(t, []byte("fake-sensitive-credentials"), source.Artifact.GetStorage().GetS3().Credentials)
			} else {
				assert.Equal(t, "/checkpoints", source.Artifact.GetStorage().GetFilesystem().GetDirectory())
			}
			require.NoError(t, adapter.Commit(t.Context(), "fill-id"))
			assert.Equal(t, "fill-id", cacheBrokerRequest(t, requests, "commit").GetTransactionId())
			require.NoError(t, adapter.Abort(t.Context(), "not-staged"))
			assert.Equal(t, "not-staged", cacheBrokerRequest(t, requests, "abort").GetTransactionId())
			require.NoError(t, adapter.Clean(t.Context()))
			assert.Nil(t, cacheBrokerRequest(t, requests, "clean").TransactionId)
			require.NoError(t, adapter.ResetNodeCache(t.Context()))
			sent = cacheBrokerRequest(t, requests, "reset")
			require.Nil(t, sent.TransactionId)
			require.NotNil(t, sent.GetResetNodeCache())
			require.NoError(t, adapter.Delete(t.Context(), "directory-uid"))
			sent = cacheBrokerRequest(t, requests, "delete")
			assert.Nil(t, sent.TransactionId)
			assert.Equal(t, "directory-uid", sent.GetDeleteNodeCacheCopy().ArtifactUid)
		})
	}
}

func TestPageBrokerAdapterSafeFailures(t *testing.T) {
	for _, tc := range []struct {
		code pb.Failure_Code
		want error
	}{{pb.Failure_UNAVAILABLE, errCacheUnavailable}, {pb.Failure_NODE_CACHE_SIZE_LIMIT, errCacheSizeLimit}, {pb.Failure_INSUFFICIENT_STORAGE, errCacheDiskFull}, {pb.Failure_NODE_CACHE_COPY_IN_USE, errCacheCopyInUse}, {pb.Failure_NODE_CACHE_COPY_EXISTS, errCacheCopyExists}, {pb.Failure_TRANSACTION_CONFLICT, errCacheUnavailable}, {pb.Failure_ACCESS_DENIED, errCacheStorageRead}, {pb.Failure_OUTCOME_UNKNOWN, errCacheUnavailable}} {
		t.Run(tc.code.String(), func(t *testing.T) {
			client := cacheBrokerSocket(t, func(*pb.Request) (*pb.Response, error) {
				return &pb.Response{Result: &pb.Response_Failure{Failure: &pb.Failure{Code: tc.code.Enum(), Message: proto.String("fake-sensitive-credentials")}}}, nil
			})
			adapter := &PageBroker{Client: client}
			assert.ErrorIs(t, adapter.ResetNodeCache(t.Context()), tc.want)
			err := adapter.Delete(t.Context(), "uid")
			assert.ErrorIs(t, err, tc.want)
			assert.NotContains(t, err.Error(), "fake-sensitive")
		})
	}
	t.Run("lost delete reply", func(t *testing.T) {
		client := cacheBrokerSocket(t, func(*pb.Request) (*pb.Response, error) { return nil, nil })
		assert.ErrorIs(t, (&PageBroker{Client: client}).Delete(t.Context(), "uid"), errCacheUnavailable)
	})
	t.Run("lost commit reply", func(t *testing.T) {
		client := cacheBrokerSocket(t, func(*pb.Request) (*pb.Response, error) { return nil, nil })
		ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
		defer cancel()
		assert.ErrorIs(t, (&PageBroker{Client: client}).Commit(ctx, "fill"), context.DeadlineExceeded)
	})
}

func TestPageBrokerAdapterCancellationDuringResolution(t *testing.T) {
	resolver := adapterResolver(t, true)
	entered := make(chan struct{})
	resolver.S3 = adapterS3Reader(func(ctx context.Context, _ *api.S3StoreSpec) (snapshotstore.S3Access, error) {
		close(entered)
		<-ctx.Done()
		return snapshotstore.S3Access{}, ctx.Err()
	})
	adapter := &PageBroker{Resolver: resolver}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := adapter.Stage(ctx, FillRequest{ContentUID: "uid", ArtifactUID: "uid", Binding: &api.CheckpointStorageBinding{SnapshotStoreName: "source", StoreID: resolver.Source.List()[0].Status.StoreID}, Sources: []api.PublishedContainerArtifact{{ContainerName: "main", ArtifactHandle: "handle"}}, Lifetime: time.Minute})
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("resolution did not start")
	}
	cancel()
	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("resolution did not cancel")
	}
}

func TestPageBrokerAdapterLegacyMetadataCleanup(t *testing.T) {
	for _, outcome := range []string{"valid", "lost Abort reply", "wrong UID", "wrong store", "missing handle", "lost reply", "metadata failure", "metadata and abort failure", "abort failure", "invalid metadata and abort failure"} {
		t.Run(outcome, func(t *testing.T) {
			manifestUID := "local-uid"
			if outcome == "wrong UID" || outcome == "invalid metadata and abort failure" {
				manifestUID = "other"
			}
			directory := testutil.WriteNodeCacheCopy(t, t.TempDir(), "metadata", manifestUID, "main")
			requests := make(chan *pb.Request, 8)
			resolver := adapterResolver(t, false)
			storeID, err := (storage.PVC{Namespace: "system", ClaimName: "default", BasePath: storage.PVCRoot}).StoreID()
			require.NoError(t, err)
			var aborts int
			client := cacheBrokerSocket(t, func(req *pb.Request) (*pb.Response, error) {
				requests <- req
				if req.GetAbort() != nil {
					aborts++
					if outcome == "lost Abort reply" && aborts == 1 {
						return nil, nil
					}
					if strings.Contains(outcome, "abort failure") {
						return &pb.Response{Result: &pb.Response_Failure{Failure: &pb.Failure{Code: pb.Failure_UNAVAILABLE.Enum(), Message: proto.String("fake-sensitive-cleanup")}}}, nil
					}
					return &pb.Response{Result: &pb.Response_AbortComplete{AbortComplete: &pb.AbortComplete{}}}, nil
				}
				if req.GetGetArtifactMetadata() != nil {
					if outcome == "metadata failure" || outcome == "metadata and abort failure" {
						return &pb.Response{Result: &pb.Response_Failure{Failure: &pb.Failure{Code: pb.Failure_ARTIFACT_NOT_FOUND.Enum(), Message: proto.String("fake-sensitive-lookup")}}}, nil
					}
					if outcome == "lost reply" {
						return nil, nil
					}
					replyStore := storeID
					if outcome == "wrong store" {
						replyStore = "another-store"
					}
					handle := "opaque-legacy-handle"
					if outcome == "missing handle" {
						handle = ""
					}
					return &pb.Response{Result: &pb.Response_GetArtifactMetadataComplete{GetArtifactMetadataComplete: &pb.GetArtifactMetadataComplete{ManifestDirectory: directory, Artifact: &pb.PublishedArtifact{StoreId: replyStore, ArtifactHandle: handle}}}}, nil
				}
				return &pb.Response{Result: &pb.Response_NodeCacheFillStaged{NodeCacheFillStaged: &pb.NodeCacheFillStaged{SizeBytes: 12}}}, nil
			})
			adapter := &PageBroker{Client: client, Resolver: resolver, Namespace: "system"}
			var logs []string
			ctx := log.IntoContext(t.Context(), funcr.New(func(_, message string) { logs = append(logs, message) }, funcr.Options{}))
			_, err = adapter.Stage(ctx, FillRequest{TransactionID: "fill-id", ContentUID: "local-uid", ArtifactUID: "local-uid", Sources: []api.PublishedContainerArtifact{{ContainerName: "main"}}, FreeBytes: 55, Lifetime: time.Minute})
			if outcome == "valid" || outcome == "lost Abort reply" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			assert.NotContains(t, strings.Join(logs, "\n"), "fake-sensitive")
			if outcome == "metadata and abort failure" || outcome == "invalid metadata and abort failure" {
				assert.NotEmpty(t, logs)
			}
			if outcome == "metadata failure" || outcome == "metadata and abort failure" || outcome == "invalid metadata and abort failure" {
				assert.ErrorIs(t, err, errCacheStorageRead)
			}
			if outcome == "abort failure" {
				assert.ErrorIs(t, err, errCacheUnavailable)
			}
			metadata, abort := cacheBrokerRequest(t, requests, "metadata"), cacheBrokerRequest(t, requests, "metadata abort")
			require.NotNil(t, metadata.GetGetArtifactMetadata())
			assert.NotEqual(t, "fill-id", metadata.GetTransactionId())
			assert.Equal(t, metadata.GetTransactionId(), abort.GetTransactionId())
			require.NotNil(t, abort.GetAbort())
			if outcome == "lost Abort reply" {
				retry := cacheBrokerRequest(t, requests, "retried metadata abort")
				require.NotNil(t, retry.GetAbort())
				assert.Equal(t, abort.GetTransactionId(), retry.GetTransactionId())
				assert.NotEqual(t, abort.GetRequestId(), retry.GetRequestId())
			}
			target := metadata.GetGetArtifactMetadata().GetTarget()
			assert.Equal(t, storeID, target.StoreId)
			assert.Equal(t, "local-uid", target.Artifact.ArtifactUid)
			assert.Equal(t, "main", target.Artifact.ContainerName)
			assert.Equal(t, "/checkpoints", target.Storage.GetFilesystem().GetDirectory())
			if outcome == "valid" || outcome == "lost Abort reply" {
				fill := cacheBrokerRequest(t, requests, "fill")
				assert.Equal(t, "fill-id", fill.GetTransactionId())
				assert.Equal(t, "opaque-legacy-handle", fill.GetFillNodeCache().Sources[0].Artifact.ArtifactHandle)
			} else {
				select {
				case request := <-requests:
					t.Fatalf("unexpected request after metadata cleanup failure: %v", request)
				default:
				}
			}
		})
	}
}

func TestPageBrokerAdapterRefusesMissingLegacyMount(t *testing.T) {
	resolver := adapterResolver(t, false)
	resolver.Claims.MountPoints = func() (map[string]bool, error) { return map[string]bool{}, nil }
	adapter := &PageBroker{Resolver: resolver, Namespace: "system"}
	_, err := adapter.Stage(t.Context(), FillRequest{ContentUID: "uid", ArtifactUID: "uid", Sources: []api.PublishedContainerArtifact{{ContainerName: "main"}}, Lifetime: time.Minute})
	assert.ErrorIs(t, err, errCacheLegacy)
}

type syncingCacheBroker struct {
	*fakeCacheBroker
	ready atomic.Bool
}

func (b *syncingCacheBroker) StoreReady() bool { return b.ready.Load() }

func TestCacheWaitsForStoreSyncWithoutSpendingAnAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		broker := &syncingCacheBroker{fakeCacheBroker: h.broker}
		h.controller.broker = broker
		h.start()
		h.call("clean")
		synctest.Wait()
		first := &api.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, first))
		for len(h.patches) > 0 {
			<-h.patches
		}
		for range 15 {
			h.clock.Step(5 * time.Second)
			synctest.Wait()
		}
		stored := &api.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, stored))
		require.Equal(t, first.Status.UpdatedAt, stored.Status.UpdatedAt)
		require.Empty(t, h.patches, "an unsynced source cannot keep an idle grant alive")
		require.Empty(t, stored.Status.Snapshots)
		require.Empty(t, h.broker.inspected())
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		broker.ready.Store(true)
		h.clock.Step(time.Minute)
		synctest.Wait()
		require.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, stored))
		require.True(t, cacheHasState(api.NodeCacheCopyReady)(stored))
	})
}

func TestCachePassesUnboundContentToLegacyAdapter(t *testing.T) {
	obj, content := cacheFixture(true)
	content.Spec.Storage = nil
	content.Status.Storage = nil
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.start()
	call := h.call("stage")
	assert.Nil(t, call.request.Binding)
	assert.Equal(t, []api.PublishedContainerArtifact{{ContainerName: "main"}}, call.request.Sources)
	h.call("commit")
	h.status(cacheHasState(api.NodeCacheCopyReady))
}

func TestPageBrokerFailureAttemptsThroughController(t *testing.T) {
	for _, tc := range []struct {
		code     pb.Failure_Code
		attempts int32
		state    api.NodeCacheCopyState
	}{
		{pb.Failure_UNAVAILABLE, 1, api.NodeCacheCopyPending},
		{pb.Failure_TRANSACTION_CONFLICT, 1, api.NodeCacheCopyPending},
		{pb.Failure_NODE_CACHE_COPY_EXISTS, 1, api.NodeCacheCopyPending},
		{pb.Failure_INSUFFICIENT_STORAGE, 1, api.NodeCacheCopyPending},
		{pb.Failure_NODE_CACHE_SIZE_LIMIT, 0, api.NodeCacheCopyFailed},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			client := cacheBrokerSocket(t, func(*pb.Request) (*pb.Response, error) {
				return &pb.Response{Result: &pb.Response_Failure{Failure: &pb.Failure{Code: tc.code.Enum(), Message: proto.String("fake-sensitive-backend-message")}}}, nil
			})
			adapter := &PageBroker{Client: client, Resolver: adapterResolver(t, true)}
			obj, content := cacheFixture(true)
			content.Spec.Storage.SnapshotStoreName = "source"
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			h.broker.stage = adapter.Stage
			h.start()
			h.call("stage")
			h.call("abort")
			stored := h.status(func(o *api.SnapshotNodeCache) bool {
				row := cacheRow(o, "content-uid")
				return row != nil && row.State == tc.state && (row.LastFailureTime != nil || row.Reason == api.NodeCacheCopySizeLimit)
			})
			row := cacheRow(stored, "content-uid")
			assert.Equal(t, tc.attempts, row.Attempts)
			assert.NotContains(t, row.Message, "fake-sensitive")
			h.stop()
			assert.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
			assert.Empty(t, h.broker.inspected())
			for len(h.events) > 0 {
				assert.NotContains(t, (<-h.events).Message, "fake-sensitive")
			}
		})
	}
}

func TestPageBrokerResolutionCancellationThroughController(t *testing.T) {
	resolver := adapterResolver(t, true)
	entered := make(chan struct{})
	cancelled := make(chan struct{})
	resolver.S3 = adapterS3Reader(func(ctx context.Context, _ *api.S3StoreSpec) (snapshotstore.S3Access, error) {
		close(entered)
		<-ctx.Done()
		close(cancelled)
		return snapshotstore.S3Access{}, ctx.Err()
	})
	adapter := &PageBroker{Resolver: resolver}
	obj, content := cacheFixture(true)
	content.Spec.Storage.SnapshotStoreName = "source"
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.broker.stage = adapter.Stage
	h.start()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("adapter did not start resolving")
	}
	h.edit(withdrawCacheGrant)
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("withdrawal did not cancel resolution")
	}
	h.call("abort")
	settled := h.status(cacheHasState(api.NodeCacheCopyPending))
	assert.Zero(t, cacheRow(settled, "content-uid").Attempts)
	assert.Nil(t, cacheRow(settled, "content-uid").LastFailureTime)
	assert.Len(t, settled.Spec.Snapshots, 1)
}

func TestPageBrokerImportedFillSeparatesSourceAndDestination(t *testing.T) {
	obj, content := cacheFixture(true)
	content.Spec.Source = nil
	content.Spec.Storage.SnapshotStoreName = "source"
	content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/physical-uid/containers/main"
	obj.Spec.Snapshots[0].ArtifactUID = "physical-uid"
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	requests := make(chan *pb.Request, 8)
	starts := make(chan *api.SnapshotNodeCache, 1)
	socket := cacheBrokerSocket(t, func(request *pb.Request) (*pb.Response, error) {
		select {
		case requests <- request:
		default:
			return nil, errors.New("unexpected repeated broker request")
		}
		switch {
		case request.GetAbortTrackedNodeCacheFills() != nil:
			return &pb.Response{Result: &pb.Response_AbortTrackedNodeCacheFillsComplete{AbortTrackedNodeCacheFillsComplete: &pb.AbortTrackedNodeCacheFillsComplete{}}}, nil
		case request.GetInspectNodeCacheCopy() != nil:
			reply := &pb.InspectNodeCacheCopyComplete{State: pb.NodeCacheCopyState_ABSENT}
			return &pb.Response{Result: &pb.Response_InspectNodeCacheCopyComplete{InspectNodeCacheCopyComplete: reply}}, nil
		case request.GetFillNodeCache() != nil:
			live := &api.SnapshotNodeCache{}
			if err := h.client.Get(t.Context(), client.ObjectKey{Name: "node-a"}, live); err != nil {
				return nil, err
			}
			select {
			case starts <- live:
			default:
				return nil, errors.New("duplicate fill")
			}
			return &pb.Response{Result: &pb.Response_NodeCacheFillStaged{NodeCacheFillStaged: &pb.NodeCacheFillStaged{SizeBytes: 27}}}, nil
		case request.GetCommit() != nil:
			return &pb.Response{Result: &pb.Response_CommitComplete{CommitComplete: &pb.CommitComplete{}}}, nil
		}
		return nil, errors.New("unexpected broker operation")
	})
	h.controller.broker = &PageBroker{Client: socket, Resolver: adapterResolver(t, false)}
	h.start()
	ready := h.status(cacheHasState(api.NodeCacheCopyReady))
	require.NotNil(t, cacheBrokerRequest(t, requests, "clean").GetAbortTrackedNodeCacheFills())

	request := cacheBrokerRequest(t, requests, "fill")
	require.NotNil(t, request.GetFillNodeCache())
	require.NotNil(t, cacheBrokerRequest(t, requests, "commit").GetCommit())
	assert.Equal(t, "content-uid", request.GetFillNodeCache().ArtifactUid)
	assert.Equal(t, "artifacts/physical-uid/containers/main", request.GetFillNodeCache().Sources[0].Artifact.ArtifactHandle)
	select {
	case started := <-starts:
		row := cacheRow(started, "content-uid")
		require.NotNil(t, row)
		assert.Equal(t, api.NodeCacheCopyFilling, row.State)
		assert.Equal(t, "physical-uid", row.ArtifactUID)
	case <-time.After(10 * time.Second):
		t.Fatal("adapter did not observe its confirmed Filling row")
	}
	assert.Equal(t, "physical-uid", cacheRow(ready, "content-uid").ArtifactUID)
	assert.Equal(t, int64(27), ready.Status.Used.Value())
}

func TestPageBrokerInspectionUsesPhysicalIdentityAndSize(t *testing.T) {
	socket := cacheBrokerSocket(t, func(req *pb.Request) (*pb.Response, error) {
		if req.GetInspectNodeCacheCopy().GetArtifactUid() != "physical-uid" || req.TransactionId != nil {
			return nil, errors.New("unexpected inspection request")
		}
		r := &pb.InspectNodeCacheCopyComplete{State: pb.NodeCacheCopyState_MANAGED, SizeBytes: 100}
		return &pb.Response{Result: &pb.Response_InspectNodeCacheCopyComplete{InspectNodeCacheCopyComplete: r}}, nil
	})
	adapter := PageBroker{Client: socket}
	status, err := adapter.Inspect(t.Context(), "physical-uid")
	require.NoError(t, err)
	require.Equal(t, CopyStatus{State: CopyPresent, Size: 100}, status)
}

func TestPageBrokerInspectionClassifiesAccessDenial(t *testing.T) {
	for _, tc := range []struct {
		code     pb.Failure_Code
		expected error
	}{
		{pb.Failure_ACCESS_DENIED, errInspectionDenied},
		{pb.Failure_UNAVAILABLE, errCacheUnavailable},
		{pb.Failure_STORAGE_ERROR, errCacheStorageRead},
	} {
		socket := cacheBrokerSocket(t, func(req *pb.Request) (*pb.Response, error) {
			return &pb.Response{Result: &pb.Response_Failure{Failure: &pb.Failure{Code: tc.code.Enum(), Message: proto.String("private")}}}, nil
		})
		adapter := PageBroker{Client: socket}
		_, err := adapter.Inspect(t.Context(), "uid")
		require.ErrorIs(t, err, tc.expected)
		require.NotContains(t, err.Error(), "private")
	}
}

func TestPageBrokerInspectionStates(t *testing.T) {
	for _, tc := range []struct {
		state pb.NodeCacheCopyState
		full  CopyState
	}{
		{pb.NodeCacheCopyState_ABSENT, CopyAbsent},
		{pb.NodeCacheCopyState_DELETION_PENDING, CopyRemoving},
		{pb.NodeCacheCopyState_UNMANAGED, CopyBlocked},
		{pb.NodeCacheCopyState_PRESENT, CopyUnknown},
		{pb.NodeCacheCopyState_MANAGED, CopyPresent},
		{pb.NodeCacheCopyState(99), CopyUnknown},
	} {
		t.Run(tc.state.String(), func(t *testing.T) {
			socket := cacheBrokerSocket(t, func(req *pb.Request) (*pb.Response, error) {
				result := &pb.InspectNodeCacheCopyComplete{State: tc.state}
				return &pb.Response{Result: &pb.Response_InspectNodeCacheCopyComplete{InspectNodeCacheCopyComplete: result}}, nil
			})
			adapter := PageBroker{Client: socket}
			status, err := adapter.Inspect(t.Context(), "uid")
			require.Equal(t, tc.full, status.State)
			require.Equal(t, tc.full == CopyUnknown, err != nil)
		})
	}
}

func TestPageBrokerInspectionUpdatesInterruptedFills(t *testing.T) {
	for _, test := range []struct {
		name    string
		code    pb.Failure_Code
		wantRow bool
	}{
		{name: "corrupt", code: pb.Failure_ARTIFACT_CORRUPT, wantRow: true},
		{name: "unmarked", wantRow: true},
		{name: "denied", code: pb.Failure_ACCESS_DENIED},
		{name: "unavailable", code: pb.Failure_UNAVAILABLE},
	} {
		t.Run(test.name, func(t *testing.T) {
			obj, content := cacheFixture(false)
			selected := obj.Spec.Snapshots[0]
			var inspected atomic.Bool
			reconciled := make(chan struct{}, 1)
			{
				row := cachePending(selected, nil)
				row.State, row.ArtifactUID = api.NodeCacheCopyFilling, selected.ArtifactUID
				obj.Status.Snapshots = []api.NodeCacheSnapshotStatus{*row}
			}
			refused := make(chan struct{}, 1)
			var rejected atomic.Bool
			h := newCacheHarness(t, obj, content, interceptor.Funcs{
				Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, dst client.Object, opts ...client.GetOption) error {
					if _, ok := dst.(*api.SnapshotNodeCache); ok && inspected.Load() {
						select {
						case reconciled <- struct{}{}:
						default:
						}
					}
					return cl.Get(ctx, key, dst, opts...)
				},
				SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, o client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
					row := cacheRow(o.(*api.SnapshotNodeCache), selected.ContentUID)
					if test.wantRow && row != nil && row.Attempts == 1 && !rejected.Swap(true) {
						refused <- struct{}{}
						return errors.New("interrupted fill status write failed")
					}
					return cl.SubResource(sub).Patch(ctx, o, p, opts...)
				},
			})
			socket := cacheBrokerSocket(t, func(request *pb.Request) (*pb.Response, error) {
				if request.GetAbortTrackedNodeCacheFills() != nil {
					return &pb.Response{Result: &pb.Response_AbortTrackedNodeCacheFillsComplete{AbortTrackedNodeCacheFillsComplete: &pb.AbortTrackedNodeCacheFillsComplete{}}}, nil
				}
				inspect := request.GetInspectNodeCacheCopy()
				if inspect == nil {
					return nil, errors.New("only inspection and startup cleanup are authorized")
				}
				inspected.Store(true)
				state := pb.NodeCacheCopyState_ABSENT
				if inspect.ArtifactUid == selected.ArtifactUID {
					if test.code != pb.Failure_UNSPECIFIED {
						return &pb.Response{Result: &pb.Response_Failure{Failure: &pb.Failure{Code: test.code.Enum()}}}, nil
					}
					state = pb.NodeCacheCopyState_UNMANAGED
				}
				return &pb.Response{Result: &pb.Response_InspectNodeCacheCopyComplete{
					InspectNodeCacheCopyComplete: &pb.InspectNodeCacheCopyComplete{State: state},
				}}, nil
			})
			h.controller.broker = &PageBroker{Client: socket}
			h.start()
			if test.wantRow {
				select {
				case <-refused:
				case <-time.After(5 * time.Second):
					t.Fatal("interrupted fill failure was not recorded")
				}
				h.tick(cacheRetryInterval)
			}
			select {
			case <-reconciled:
			case <-time.After(5 * time.Second):
				t.Fatal("inspection did not finish")
			}
			live := h.status(func(o *api.SnapshotNodeCache) bool {
				row := cacheRow(o, selected.ContentUID)
				return !test.wantRow || row != nil && row.State == api.NodeCacheCopyPending
			})
			row := cacheRow(live, selected.ContentUID)
			if test.wantRow {
				require.NotNil(t, row)
				require.Equal(t, api.NodeCacheCopyPending, row.State)
				require.EqualValues(t, 1, row.Attempts)
			} else {
				require.NotNil(t, row)
				require.Equal(t, api.NodeCacheCopyFilling, row.State)
				require.Zero(t, row.Attempts)
			}
		})
	}
}
