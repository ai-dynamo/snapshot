// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
)

func publicationIn(store string) *pagebroker.PublishedArtifact {
	artifact := &pagebroker.PublishedArtifact{
		StoreId:        "store-v1-" + strings.Repeat("a", 64),
		ArtifactHandle: "artifacts/content/containers/main",
	}
	if store != "" {
		artifact.Storage = &pagebroker.StorageBackend{Kind: &pagebroker.StorageBackend_Filesystem{
			Filesystem: &pagebroker.FilesystemStorage{Directory: &store},
		}}
	}
	return artifact
}

// oneRequestBroker answers a single request and returns what it received.
func oneRequestBroker(t *testing.T, result func(*pagebroker.Request) any) (pagebroker.Client, <-chan *pagebroker.Request) {
	t.Helper()
	listener, err := net.Listen("unix", filepath.Join(t.TempDir(), "broker.sock"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	received := make(chan *pagebroker.Request, 1)
	go func() {
		connection, err := listener.Accept()
		if err != nil {
			return
		}
		defer connection.Close()
		_ = connection.SetDeadline(time.Now().Add(5 * time.Second))
		var size uint32
		if err := binary.Read(connection, binary.BigEndian, &size); err != nil {
			return
		}
		data := make([]byte, size)
		if _, err := io.ReadFull(connection, data); err != nil {
			return
		}
		request := new(pagebroker.Request)
		if err := proto.Unmarshal(data, request); err != nil {
			return
		}
		response := &pagebroker.Response{RequestId: request.RequestId, TransactionId: request.TransactionId}
		switch value := result(request).(type) {
		case *pagebroker.Response_DirectRestoreReady:
			response.Result = value
		case *pagebroker.Response_StagedRestoreDirectory:
			response.Result = value
		}
		data, err = proto.Marshal(response)
		if err != nil {
			return
		}
		if err := binary.Write(connection, binary.BigEndian, uint32(len(data))); err != nil {
			return
		}
		_, _ = connection.Write(data)
		received <- request
	}()
	return pagebroker.Client{ControlSocketPath: listener.Addr().String()}, received
}

func TestPublicationDirectoryIsBelowAFilesystemStore(t *testing.T) {
	got := publicationDirectory(publicationIn("/checkpoints/.claims/team-a/prod"))
	if want := "/checkpoints/.claims/team-a/prod/artifacts/content/containers/main"; got != want {
		t.Errorf("publicationDirectory() = %q, want %q", got, want)
	}
	if got := publicationDirectory(publicationIn("")); got != "" {
		t.Errorf("publicationDirectory() of an object store publication = %q, want none", got)
	}
}

func TestBoundRestoreFromAFilesystemStoreIsDirect(t *testing.T) {
	artifact := publicationIn("/checkpoints")
	broker, received := oneRequestBroker(t, func(*pagebroker.Request) any {
		return &pagebroker.Response_DirectRestoreReady{DirectRestoreReady: &pagebroker.DirectRestoreReady{}}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	staged, gpu, err := prepareRestoreSource(ctx, broker, "tx", true, false, true, artifact, publicationDirectory(artifact), nil)

	if err != nil || staged != "" || gpu != nil {
		t.Fatalf("prepareRestoreSource() = %q, %v, %v", staged, gpu, err)
	}
	request := <-received
	direct := request.GetDirectRestore()
	if direct == nil || !proto.Equal(direct.GetArtifact(), artifact) || direct.GetSource() != nil {
		t.Fatalf("expected a direct restore of the publication, got %v", request.GetCommand())
	}
}

func TestBoundRestoreIsStagedOnRequestOrFromAnObjectStore(t *testing.T) {
	for _, tc := range []struct {
		name     string
		artifact *pagebroker.PublishedArtifact
	}{
		{"staged mode on a filesystem store", publicationIn("/checkpoints")},
		{"object store", publicationIn("")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broker, received := oneRequestBroker(t, func(*pagebroker.Request) any {
				return &pagebroker.Response_StagedRestoreDirectory{
					StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: proto.String("/pagebroker/staging/restore/tx")},
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			staged, _, err := prepareRestoreSource(ctx, broker, "tx", true, false, false, tc.artifact, "", nil)

			if err != nil || staged != "/pagebroker/staging/restore/tx" {
				t.Fatalf("prepareRestoreSource() = %q, %v", staged, err)
			}
			request := <-received
			if got := request.GetStagedRestore(); got == nil || !proto.Equal(got.GetArtifact(), tc.artifact) {
				t.Fatalf("expected a staged restore of the publication, got %v", request.GetCommand())
			}
		})
	}
}
