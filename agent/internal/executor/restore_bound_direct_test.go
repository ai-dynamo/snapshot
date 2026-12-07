// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/testr"
	"google.golang.org/protobuf/proto"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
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

// TestBoundRestoreChoosesItsModeAndMountsTheMatchingSource runs a bound restore through Restore, where
// the decision is made: direct unless the mode is `staged` or the store has no directory. It checks the
// request that PageBroker receives and the source that the agent mounts for each case.
func TestBoundRestoreChoosesItsModeAndMountsTheMatchingSource(t *testing.T) {
	const stagedDirectory = "/pagebroker/staging/restore/test"
	for _, tc := range []struct {
		name         string
		store        string
		mode         string
		wantDirect   bool
		wantArtifact string
		wantStaged   string
	}{
		{
			name: "a filesystem store with no mode set", store: "/checkpoints/.claims/team-a/prod",
			wantDirect: true, wantArtifact: "/checkpoints/.claims/team-a/prod/artifacts/content/containers/main",
		},
		{
			name: "a filesystem store in direct mode", store: "/checkpoints", mode: "direct",
			wantDirect: true, wantArtifact: "/checkpoints/artifacts/content/containers/main",
		},
		{name: "a filesystem store in staged mode", store: "/checkpoints", mode: "staged", wantStaged: stagedDirectory},
		{name: "an object store", store: "", wantStaged: stagedDirectory},
	} {
		t.Run(tc.name, func(t *testing.T) {
			artifact := publicationIn(tc.store)
			manifestDir := t.TempDir()
			manifest := &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "content", ContainerName: "main"}}
			if err := types.WriteManifest(manifestDir, manifest); err != nil {
				t.Fatal(err)
			}
			listener, err := net.Listen("unix", filepath.Join(t.TempDir(), "broker.sock"))
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var events []string
			mounts := &restoreSourceMounter{events: &events, bundleDone: make(chan struct{})}

			server := make(chan error, 1)
			go func() {
				var metadataTx, mainTx string
				// 0: GetArtifactMetadata. 1: its Abort. 2: the restore request. 3: Abort of the restore.
				for i := 0; i < 4; i++ {
					connection, err := listener.Accept()
					if err != nil {
						server <- err
						return
					}
					err = func() error {
						defer connection.Close()
						if err := connection.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
							return err
						}
						var size uint32
						if err := binary.Read(connection, binary.BigEndian, &size); err != nil {
							return err
						}
						data := make([]byte, size)
						if _, err := io.ReadFull(connection, data); err != nil {
							return err
						}
						request := new(pagebroker.Request)
						if err := proto.Unmarshal(data, request); err != nil {
							return err
						}
						response := &pagebroker.Response{RequestId: request.RequestId, TransactionId: request.TransactionId}
						switch i {
						case 0:
							metadataTx = request.GetTransactionId()
							if request.GetGetArtifactMetadata() == nil {
								return fmt.Errorf("expected GetArtifactMetadata, got %v", request.GetCommand())
							}
							response.Result = &pagebroker.Response_GetArtifactMetadataComplete{
								GetArtifactMetadataComplete: &pagebroker.GetArtifactMetadataComplete{
									ManifestDirectory: manifestDir, Artifact: request.GetGetArtifactMetadata().GetArtifact(),
								},
							}
						case 1:
							if request.GetAbort() == nil || request.GetTransactionId() != metadataTx {
								return fmt.Errorf("expected abort of the metadata transaction, got %v", request)
							}
							response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
						case 2:
							mainTx = request.GetTransactionId()
							if tc.wantDirect {
								direct := request.GetDirectRestore()
								if direct == nil || !proto.Equal(direct.GetArtifact(), artifact) || request.GetStagedRestore() != nil {
									return fmt.Errorf("expected a direct restore of the publication, got %v", request.GetCommand())
								}
								response.Result = &pagebroker.Response_DirectRestoreReady{DirectRestoreReady: &pagebroker.DirectRestoreReady{}}
							} else {
								staged := request.GetStagedRestore()
								if staged == nil || !proto.Equal(staged.GetArtifact(), artifact) || request.GetDirectRestore() != nil {
									return fmt.Errorf("expected a staged restore of the publication, got %v", request.GetCommand())
								}
								response.Result = &pagebroker.Response_StagedRestoreDirectory{
									StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: proto.String(stagedDirectory)},
								}
							}
						case 3:
							if request.GetAbort() == nil || request.GetTransactionId() != mainTx {
								return errors.New("expected abort of the restore transaction")
							}
							response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
						}
						data, err = proto.Marshal(response)
						if err != nil {
							return err
						}
						if err := binary.Write(connection, binary.BigEndian, uint32(len(data))); err != nil {
							return err
						}
						_, err = connection.Write(data)
						return err
					}()
					if err != nil {
						server <- err
						return
					}
				}
				server <- nil
			}()

			_, err = Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
				ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
				SkipCompatCheck: true, PageBrokerControlSocketPath: listener.Addr().String(),
				PageBrokerRestoreMode: tc.mode, PublishedArtifact: artifact,
			}, mounts)
			// The fixture has no namespace FD, so nsrestore cannot launch.
			if err == nil {
				t.Fatal("restore unexpectedly succeeded")
			}
			select {
			case err := <-server:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(6 * time.Second):
				t.Fatal("restore did not complete its PageBroker exchange")
			}
			if mounts.artifact != tc.wantArtifact || mounts.staged != tc.wantStaged {
				t.Fatalf("mounted artifact %q and staged %q, want %q and %q", mounts.artifact, mounts.staged, tc.wantArtifact, tc.wantStaged)
			}
		})
	}
}
