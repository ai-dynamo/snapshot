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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/checkpoint-restore/go-criu/v8/crit/images/cgroup"
	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"

	"github.com/ai-dynamo/snapshot/agent/internal/cuda"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

type checkpointPathRuntime struct{}

func (checkpointPathRuntime) ContainerState(context.Context, string) (runtimeapi.ContainerState, error) {
	return runtimeapi.ContainerState_CONTAINER_RUNNING, nil
}

func (checkpointPathRuntime) ResolveContainer(context.Context, string) (int, *specs.Spec, error) {
	return 0, nil, errors.New("stop after path preparation")
}

func (checkpointPathRuntime) ResolveContainerIDByPod(context.Context, string, string, string) (string, error) {
	return "", errors.New("not implemented")
}

func (checkpointPathRuntime) ResolveContainerByPod(context.Context, string, string, string) (int, *specs.Spec, error) {
	return 0, nil, errors.New("not implemented")
}

func (checkpointPathRuntime) ResolveContainerImageID(context.Context, string) (string, error) {
	return "", errors.New("not implemented")
}

func (checkpointPathRuntime) ResolveContainerPodUID(context.Context, string) (string, error) {
	return "", errors.New("not implemented")
}

func (checkpointPathRuntime) ContainerRunning(context.Context, string) (bool, error) {
	return false, errors.New("not implemented")
}

func (checkpointPathRuntime) TerminateContainer(context.Context, string) error {
	return errors.New("not implemented")
}

func (checkpointPathRuntime) ExecSync(context.Context, string, []string, time.Duration) ([]byte, []byte, error) {
	return nil, nil, errors.New("not implemented")
}

func (checkpointPathRuntime) Close() error { return nil }

type checkpointImageRuntime struct {
	checkpointPathRuntime
}

func (checkpointImageRuntime) ResolveContainer(context.Context, string) (int, *specs.Spec, error) {
	return 1, &specs.Spec{}, nil
}

func (checkpointImageRuntime) ResolveContainerImageID(context.Context, string) (string, error) {
	return "", errors.New("runtime image unavailable")
}

func TestCheckpointDoesNotCreateArtifactsBeforeInspection(t *testing.T) {
	cfg := &types.AgentConfig{Storage: types.StorageSpec{BasePath: t.TempDir()}}
	finalDir, err := nsmount.ResolveArtifactPath(cfg.Storage.BasePath, "content-uid", "main")
	require.NoError(t, err)

	_, err = Checkpoint(context.Background(), checkpointPathRuntime{}, logr.Discard(), CheckpointRequest{
		ContentUID:    "content-uid",
		ContainerName: "main",
	}, cfg)
	require.ErrorContains(t, err, "stop after path preparation")
	assert.NoDirExists(t, filepath.Dir(finalDir))
	assert.NoDirExists(t, filepath.Join(cfg.Storage.BasePath, "artifacts", "content-uid", ".tmp"))
}

func TestInspectContainerToleratesUnreadableRuntimeImageID(t *testing.T) {
	var logged []string
	log := funcr.New(func(_, args string) { logged = append(logged, args) }, funcr.Options{})

	_, _, err := inspectContainer(
		context.Background(),
		checkpointImageRuntime{},
		log,
		CheckpointRequest{ContainerID: "container-id"},
	)

	// The fake runtime has no rootfs to offer, so inspection still fails - but
	// after the image ID rather than on it.
	require.ErrorContains(t, err, "failed to get rootfs")
	require.Len(t, logged, 1)
	assert.Contains(t, logged[0], "this checkpoint will not record it")
	assert.Contains(t, logged[0], "runtime image unavailable")
}

func TestConfigureCheckpointRecordsRuntimeImageID(t *testing.T) {
	checkpointDir := t.TempDir()
	_, _, err := configureCheckpoint(
		logr.Discard(),
		&types.CheckpointContainerSnapshot{
			PID:        42,
			ImageID:    "sha256:runtime-content",
			RootFS:     "/",
			NetNSInode: 7,
		},
		CheckpointRequest{
			ContentUID:    "content-uid",
			ContainerID:   "container-id",
			ContainerName: "main",
			Pod: compat.Environment{
				Image:   "registry.example/workload:latest",
				ImageID: "sha256:kubelet-alias",
			},
		},
		&types.AgentConfig{},
		checkpointDir,
		false,
	)
	require.NoError(t, err)

	manifest, err := types.ReadManifest(checkpointDir)
	require.NoError(t, err)
	assert.Equal(t, "registry.example/workload:latest", manifest.K8s.Image)
	assert.Equal(t, "sha256:runtime-content", manifest.K8s.ImageID)
}

func TestGPUCheckpointCannotFallBackWhenExecutionIsMissing(t *testing.T) {
	_, err := captureCheckpoint(context.Background(), nil, &types.CRIUSettings{}, &types.CheckpointManifest{CUDA: types.CUDAManifest{CustomStorage: true}},
		&types.CheckpointContainerSnapshot{CUDAHostPIDs: []int{12}, CUDANSPIDs: []int{12}},
		t.TempDir(), "", logr.Discard(), nil, CheckpointRequest{}, nil)
	require.ErrorContains(t, err, "missing PageBroker CustomStorage execution context")
}

const pageBrokerTestTimeout = 5 * time.Second

func listenPageBroker(t *testing.T) *net.UnixListener {
	t.Helper()
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(t.TempDir(), "broker.sock"), Net: "unix"})
	require.NoError(t, err)
	require.NoError(t, listener.SetDeadline(time.Now().Add(pageBrokerTestTimeout)))
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

func readPageBrokerTestRequest(connection net.Conn) (*pagebroker.Request, error) {
	if err := connection.SetDeadline(time.Now().Add(pageBrokerTestTimeout)); err != nil {
		return nil, err
	}
	var size uint32
	if err := binary.Read(connection, binary.BigEndian, &size); err != nil {
		return nil, err
	}
	message := make([]byte, size)
	if _, err := io.ReadFull(connection, message); err != nil {
		return nil, err
	}
	request := new(pagebroker.Request)
	if err := proto.Unmarshal(message, request); err != nil {
		return nil, err
	}
	return request, nil
}

func replyPageBrokerTest(connection net.Conn, request *pagebroker.Request, response *pagebroker.Response) error {
	response.RequestId = request.RequestId
	response.TransactionId = request.TransactionId
	message, err := proto.Marshal(response)
	if err != nil {
		return err
	}
	header := make([]byte, 4)
	binary.BigEndian.PutUint32(header, uint32(len(message)))
	if request.GetRequestBrokerPidfd() && (response.GetDirectCheckpointDirectory() != nil || response.GetStagedCheckpointDirectory() != nil ||
		response.GetDirectRestoreReady() != nil || response.GetStagedRestoreDirectory() != nil) {
		fd, err := unix.PidfdOpen(os.Getpid(), 0)
		if err != nil {
			return err
		}
		defer unix.Close(fd)
		if _, _, err := connection.(*net.UnixConn).WriteMsgUnix(header, unix.UnixRights(fd), nil); err != nil {
			return err
		}
	} else if _, err := connection.Write(header); err != nil {
		return err
	}
	_, err = connection.Write(message)
	return err
}

func waitPageBrokerTest(t *testing.T, result <-chan error) {
	t.Helper()
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(pageBrokerTestTimeout):
		t.Fatal("PageBroker test server did not finish")
	}
}

func TestCheckpointPreparationFailure(t *testing.T) {
	// Supply only inspection data. Preparation and deferred cleanup use the real
	// client with forced failures. No runtime, CRIU, or GPU execution is tested.
	workingDirectory := t.TempDir()
	t.Chdir(workingDirectory)
	for _, format := range []string{"staged", "custom-storage"} {
		for _, outcome := range []struct{ preparation, cleanup string }{
			{"rejected", "confirmed"},
			{"rejected", "not-found"},
			{"rejected", "lost-reply"},
			{"lost-reply", "confirmed"},
			{"lost-reply", "not-found"},
			{"lost-reply", "lost-reply"},
		} {
			preparation, cleanup := outcome.preparation, outcome.cleanup
			t.Run(format+"/"+preparation+"/"+cleanup, func(t *testing.T) {
				listener := listenPageBroker(t)
				cfg := &types.AgentConfig{
					Storage:                types.StorageSpec{BasePath: t.TempDir()},
					PageBroker:             types.PageBrokerSpec{ControlSocketPath: listener.Addr().String()},
					CustomStorageAvailable: format == "custom-storage",
				}
				req := CheckpointRequest{ContentUID: "content-uid", ContainerName: "main"}
				destination, err := nsmount.ResolveArtifactPath(cfg.Storage.BasePath, req.ContentUID, req.ContainerName)
				require.NoError(t, err)
				ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
				defer cancel()
				transactionID := ""
				exchange := func(phase string) error {
					connection, err := listener.Accept()
					if err != nil {
						return err
					}
					defer connection.Close()
					request, err := readPageBrokerTestRequest(connection)
					if err != nil {
						return err
					}
					response := &pagebroker.Response{}
					switch phase {
					case "prepare":
						received := request.GetPrepareStagedCheckpoint().GetDestination().GetFilesystem().GetDirectory()
						if format == "custom-storage" {
							received = request.GetPrepareDirectCheckpoint().GetDestination().GetFilesystem().GetDirectory()
						}
						transactionID = request.GetTransactionId()
						if received != destination || transactionID == "" {
							return fmt.Errorf("unexpected checkpoint preparation: %v", request)
						}
						if preparation == "lost-reply" {
							return nil
						}
						response.Result = &pagebroker.Response_Failure{Failure: &pagebroker.Failure{
							Code: pagebroker.Failure_STORAGE_ERROR.Enum(), Message: proto.String("storage unavailable"),
						}}
					case "abort":
						if request.GetAbort() == nil || request.GetTransactionId() != transactionID {
							return fmt.Errorf("expected Abort for %q, got %v", transactionID, request)
						}
						if cleanup == "lost-reply" {
							return nil
						}
						response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
						if cleanup == "not-found" {
							response.Result = &pagebroker.Response_Failure{Failure: &pagebroker.Failure{Code: pagebroker.Failure_TRANSACTION_NOT_FOUND.Enum()}}
						}
					}
					return replyPageBrokerTest(connection, request, response)
				}
				server := make(chan error, 1)
				go func() {
					defer listener.Close()
					for _, phase := range []string{"prepare", "abort"} {
						if err := exchange(phase); err != nil {
							server <- err
							return
						}
					}
					server <- nil
				}()
				_, err = checkpoint(ctx, nil, logr.Discard(), req, cfg,
					func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
						state := &types.CheckpointContainerSnapshot{PID: -1, RootFS: workingDirectory}
						if format == "custom-storage" {
							state.CUDAHostPIDs = []int{-1}
							state.CUDANSPIDs = []int{12}
							state.GPUs = compat.GPUInfo{Devices: []compat.GPUDevice{{UUID: "GPU-source"}}}
						}
						return state, 0, nil
					})
				waitPageBrokerTest(t, server)
				require.ErrorContains(t, err, "while preparing PageBroker checkpoint")
				if preparation == "rejected" {
					assert.ErrorContains(t, err, "STORAGE_ERROR: storage unavailable")
				} else {
					assert.ErrorContains(t, err, "while preparing PageBroker checkpoint: read PageBroker response: EOF")
					assert.ErrorIs(t, err, io.EOF)
				}
				switch cleanup {
				case "confirmed":
					assert.NotContains(t, err.Error(), "abort PageBroker checkpoint")
				case "not-found":
					// Already what Abort asked for, so not a cleanup failure.
					assert.NotContains(t, err.Error(), "abort PageBroker checkpoint")
					assert.NotContains(t, err.Error(), "TRANSACTION_NOT_FOUND")
				default:
					assert.ErrorContains(t, err, fmt.Sprintf("abort PageBroker checkpoint %q: read PageBroker response: EOF", transactionID))
					assert.ErrorIs(t, err, io.EOF)
				}
				_, needsRecovery := SuspendedSourceOf(err)
				assert.False(t, needsRecovery)
				for _, path := range []string{workingDirectory, cfg.Storage.BasePath} {
					entries, err := os.ReadDir(path)
					require.NoError(t, err)
					assert.Empty(t, entries, "preparation failure wrote checkpoint files in %s", path)
				}
			})
		}
	}
}

func TestConfigureCheckpointPreservesNativeAndCoordinatorParticipants(t *testing.T) {
	for _, coordinatorPIDs := range [][]int{{623}, {}} {
		t.Run(fmt.Sprint(coordinatorPIDs), func(t *testing.T) {
			directory := t.TempDir()
			identity := testCuInterposeIdentity()
			identity.PIDs = coordinatorPIDs
			state := &types.CheckpointContainerSnapshot{
				PID: 1001, RootFS: "/", NetNSInode: 7,
				CUDAHostPIDs: []int{1001, 1623}, CUDANSPIDs: []int{1, 623}, CuInterpose: identity,
			}
			_, _, err := configureCheckpoint(logr.Discard(), state,
				CheckpointRequest{ContentUID: "content", ContainerName: "main"}, &types.AgentConfig{}, directory, false)
			require.NoError(t, err)
			manifest, err := types.ReadManifest(directory)
			require.NoError(t, err)
			require.Equal(t, []int{1, 623}, manifest.CUDA.PIDs)
			require.Equal(t, identity, manifest.CuInterpose)
		})
	}
}

// Preparation changes shared state, so it runs only for coordinator participants and
// inside captureCheckpoint, whose errors Checkpoint treats as requiring source termination
// unless preparation reports that it left the source unchanged.
func TestCapturePreparesOnlyCoordinatorParticipants(t *testing.T) {
	for _, tc := range []struct {
		name            string
		coordinatorPIDs []int
		wantError       string
	}{
		// PID -1 makes preparation fail before any coordinator starts.
		{name: "coordinator", coordinatorPIDs: []int{1}, wantError: "prepare cuinterpose"},
		// The cancelled context stops at the native CUDA boundary without a helper.
		{name: "frontend only", coordinatorPIDs: []int{}, wantError: "CUDA checkpoint failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			identity := testCuInterposeIdentity()
			identity.PIDs = tc.coordinatorPIDs
			ctx, cancel := context.WithCancel(context.Background())
			if len(tc.coordinatorPIDs) == 0 {
				cancel()
			}
			defer cancel()
			_, err := captureCheckpoint(ctx, nil, &types.CRIUSettings{},
				&types.CheckpointManifest{CuInterpose: identity},
				&types.CheckpointContainerSnapshot{PID: -1, CUDAHostPIDs: []int{1}, CUDANSPIDs: []int{1}},
				t.TempDir(), "", logr.Discard(), nil, CheckpointRequest{}, nil)
			require.ErrorContains(t, err, tc.wantError)
		})
	}
}

// coordinatorEnding makes the capture run a coordinator that only runs ending, a shell
// command, in the test's own namespaces.
func coordinatorEnding(t *testing.T, ending string) {
	t.Helper()
	dir := t.TempDir()
	binary := filepath.Join(dir, "coordinator.sh")
	require.NoError(t, os.WriteFile(binary, []byte("#!/bin/sh\n"+ending+"\n"), 0700))
	// nsenter needs privileges, so a stand-in only runs the command.
	nsenter := "#!/bin/sh\nwhile [ \"$1\" != -- ]; do shift; done\nshift\nexec \"$@\"\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "nsenter"), []byte(nsenter), 0700))
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	originalProcRoot, originalBinary := coordinatorProcRoot, coordinatorBinary
	t.Cleanup(func() { coordinatorProcRoot, coordinatorBinary = originalProcRoot, originalBinary })
	coordinatorProcRoot, coordinatorBinary = "/proc", binary
}

// A failed preparation leaves a source to recover only if the coordinator may have
// asked a process to begin a checkpoint. The coordinator is a stand-in, and the rest
// of the capture runs for real up to it.
func TestCheckpointRecoversTheSourceOnlyIfPreparationMayHaveBegun(t *testing.T) {
	workingDirectory := t.TempDir()
	t.Chdir(workingDirectory)
	for _, tc := range []struct {
		name          string
		ending        string
		needsRecovery bool
	}{
		{"the coordinator asked no process to begin a checkpoint", "exit 3", false},
		{"the coordinator failed after it began", "exit 1", true},
		{"a signal ended the coordinator", "kill -KILL $$", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			coordinatorEnding(t, tc.ending)
			listener := listenPageBroker(t)
			imageDirectory := t.TempDir()
			cfg := &types.AgentConfig{
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: listener.Addr().String()},
			}
			req := CheckpointRequest{ContentUID: "content-uid", ContainerName: "main"}
			ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
			defer cancel()

			seen := make(chan string, 8)
			served := make(chan error, 1)
			go func() {
				for {
					connection, err := listener.Accept()
					if err != nil {
						served <- nil
						return
					}
					request, err := readPageBrokerTestRequest(connection)
					if err != nil {
						_ = connection.Close()
						served <- err
						return
					}
					response := &pagebroker.Response{}
					switch {
					case request.GetPrepareStagedCheckpoint() != nil:
						seen <- "prepare"
						response.Result = &pagebroker.Response_StagedCheckpointDirectory{
							StagedCheckpointDirectory: &pagebroker.StagedCheckpointDirectory{ImageDirectory: &imageDirectory},
						}
					case request.GetAbort() != nil:
						seen <- "abort"
						response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
					default:
						_ = connection.Close()
						served <- fmt.Errorf("unexpected request %v", request)
						return
					}
					err = replyPageBrokerTest(connection, request, response)
					_ = connection.Close()
					if err != nil {
						served <- err
						return
					}
				}
			}()

			originalCapture := captureCheckpointFunc
			t.Cleanup(func() { captureCheckpointFunc = originalCapture })
			captureCheckpointFunc = func(ctx context.Context, criuOpts *criurpc.CriuOpts, criuSettings *types.CRIUSettings,
				data *types.CheckpointManifest, state *types.CheckpointContainerSnapshot, checkpointDir, cudaJobFile string,
				log logr.Logger, gpu *pagebroker.CustomStorageExecution,
				req CheckpointRequest, beforeGroupDump func() error,
			) (*checkpointPhaseTimings, error) {
				// The stubbed inspection found no CUDA process. The capture runs for
				// real on a tree whose one process, this test, uses the coordinator.
				identity := testCuInterposeIdentity()
				identity.PIDs = []int{1}
				data.CuInterpose = identity
				state.PID = os.Getpid()
				state.CUDAHostPIDs = []int{os.Getpid()}
				state.CUDANSPIDs = []int{1}
				return captureCheckpoint(ctx, criuOpts, criuSettings, data, state, checkpointDir, cudaJobFile,
					log, gpu, req, beforeGroupDump)
			}

			_, err := checkpoint(ctx, nil, logr.Discard(), req, cfg,
				func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
					return &types.CheckpointContainerSnapshot{PID: -1, RootFS: workingDirectory}, 0, nil
				})
			require.Equal(t, StepCheckpointGPU, StepOf(err), "%v", err)
			require.ErrorContains(t, err, "prepare cuinterpose: cuinterpose coordinator: ")
			suspended, needsRecovery := SuspendedSourceOf(err)
			assert.Equal(t, tc.needsRecovery, needsRecovery, "%v", err)
			assert.Equal(t, !tc.needsRecovery, errors.Is(err, cuda.ErrSourceUnchanged), "%v", err)
			if tc.needsRecovery {
				// Nothing restores the mappings that preparation removes, so recovery
				// can only end this source.
				assert.True(t, suspended.CuInterposePrepared)
				assert.Equal(t, []int{os.Getpid()}, suspended.GPUPIDs)
			}

			_ = listener.Close()
			waitPageBrokerTest(t, served)
			close(seen)
			var phases []string
			for phase := range seen {
				phases = append(phases, phase)
			}
			assert.Equal(t, []string{"prepare", "abort"}, phases, "either failure releases the transaction")
		})
	}
}

func TestConfigureCheckpointRecordsRootfsExclusions(t *testing.T) {
	for _, tc := range []struct {
		name            string
		postRestoreFile string
		want            []string
	}{
		{
			name: "no postRestore file",
			want: []string{"/var/cache", cuda.CuInterposeSocketPattern, podcontract.StatusDirPath},
		},
		{
			name:            "postRestore file",
			postRestoreFile: "/run/app/resume",
			want:            []string{"/var/cache", cuda.CuInterposeSocketPattern, podcontract.StatusDirPath, "/run/app/resume"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &types.AgentConfig{Overlay: types.OverlaySettings{Exclusions: []string{"/var/cache"}}}
			_, data, err := configureCheckpoint(logr.Discard(), &types.CheckpointContainerSnapshot{PID: 42, RootFS: "/", NetNSInode: 7},
				CheckpointRequest{ContentUID: "content", ContainerName: "main", PostRestoreFile: tc.postRestoreFile}, cfg, t.TempDir(), false)
			require.NoError(t, err)
			require.Equal(t, tc.want, data.Overlay.Exclusions.Exclusions)
			require.Equal(t, []string{"/var/cache"}, cfg.Overlay.Exclusions, "the agent's configured exclusions changed")
		})
	}
}

func TestCheckCuInterposeMountReadOnly(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mounts    []types.MountInfo
		wantError bool
	}{
		{name: "read-only", mounts: []types.MountInfo{{MountPoint: podcontract.CuInterposeMountPath, ReadOnly: true}}},
		{name: "writable", mounts: []types.MountInfo{{MountPoint: podcontract.CuInterposeMountPath}}, wantError: true},
		{name: "writable nested", mounts: []types.MountInfo{{MountPoint: podcontract.CuInterposeMountPath + "/libcuinterpose.so"}}, wantError: true},
		{name: "delivered in image", mounts: []types.MountInfo{{MountPoint: "/models"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkCuInterposeMountReadOnly(tc.mounts)
			if tc.wantError {
				require.ErrorContains(t, err, "must be read-only")
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestCheckpointPageBrokerPrepareFailureDoesNotMutate(t *testing.T) {
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: t.TempDir() + "/pagebroker.sock"},
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	_, err := checkpoint(ctx, checkpointPathRuntime{}, logr.Discard(), CheckpointRequest{
		ContentUID:    "content-uid",
		ContainerName: "main",
	}, cfg, func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
		return &types.CheckpointContainerSnapshot{}, 0, nil
	})
	require.ErrorContains(t, err, "while preparing PageBroker checkpoint")
	assert.NotContains(t, err.Error(), "abort PageBroker checkpoint")
	assert.Less(t, time.Since(start), 3*time.Second)
	_, needsRecovery := SuspendedSourceOf(err)
	assert.False(t, needsRecovery)
	assert.NoDirExists(t, filepath.Join(cfg.Storage.BasePath, "artifacts"))
}

func TestCheckpointBoundRejectsMalformedStoreIDBeforeDialing(t *testing.T) {
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: filepath.Join(t.TempDir(), "pagebroker.sock")},
	}

	_, err := Checkpoint(context.Background(), checkpointPathRuntime{}, logr.Discard(), CheckpointRequest{
		ContentUID:    "content-uid",
		ContainerName: "main",
		StoreID:       "not-a-valid-store-id",
	}, cfg)
	require.ErrorContains(t, err, "validate storage binding")
	assert.NotContains(t, err.Error(), "prepare PageBroker checkpoint")
}

func TestCheckpointBoundSendsArtifactTarget(t *testing.T) {
	storeID := "store-v1-" + fmt.Sprintf("%064x", 1)
	target := &pagebroker.ArtifactTarget{
		StoreId:  storeID,
		Artifact: &pagebroker.ArtifactIdentity{ArtifactUid: "content-uid", ContainerName: "main"},
		Origin:   []byte(`{"version":1}`),
	}
	listener := listenPageBroker(t)
	server := make(chan error, 1)
	go func() {
		for i := 0; i < 2; i++ {
			connection, err := listener.Accept()
			if err != nil {
				server <- err
				return
			}
			request, err := readPageBrokerTestRequest(connection)
			if err != nil {
				connection.Close()
				server <- err
				return
			}
			response := &pagebroker.Response{}
			if i == 0 {
				prepare := request.GetPrepareStagedCheckpoint()
				if prepare == nil || !proto.Equal(prepare.GetTarget(), target) || prepare.GetDestination() != nil {
					connection.Close()
					server <- fmt.Errorf("wrong bound preparation: %v", request)
					return
				}
				response.Result = &pagebroker.Response_Failure{Failure: &pagebroker.Failure{
					Code: pagebroker.Failure_INVALID_REQUEST.Enum(), Message: proto.String("stop after target validation"),
				}}
			} else {
				if request.GetAbort() == nil {
					connection.Close()
					server <- fmt.Errorf("expected Abort: %v", request)
					return
				}
				response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
			}
			err = replyPageBrokerTest(connection, request, response)
			connection.Close()
			if err != nil {
				server <- err
				return
			}
		}
		server <- nil
	}()
	cfg := &types.AgentConfig{PageBroker: types.PageBrokerSpec{ControlSocketPath: listener.Addr().String()}}
	ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
	defer cancel()
	// Inspection precedes preparation; stop at the broker before CUDA or CRIU executes.
	_, err := checkpoint(ctx, nil, logr.Discard(), CheckpointRequest{
		ContentUID: "content-uid", ContainerName: "main", StoreID: storeID, Origin: []byte(`{"version":1}`),
	}, cfg, func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
		return &types.CheckpointContainerSnapshot{}, 0, nil
	})
	require.ErrorContains(t, err, "stop after target validation")
	waitPageBrokerTest(t, server)
}

// Recovery hands back exactly the GPU processes the capture found, so the
// failure has to carry them: a probe cannot tell "not a CUDA process" from a
// helper that failed, and an empty list would strand a suspended workload.
func TestSuspendedSourceOf(t *testing.T) {
	suspended, needsRecovery := SuspendedSourceOf(sourceNeedsRecovery(errors.New("capture failed"), []int{41, 42}, false, false, 0))
	assert.True(t, needsRecovery)
	assert.Equal(t, []int{41, 42}, suspended.GPUPIDs)
	assert.False(t, suspended.CuInterposePrepared)

	_, needsRecovery = SuspendedSourceOf(errors.New("prepare failed"))
	assert.False(t, needsRecovery, "a failure before the source was touched needs no recovery")

	cpuOnly, needsRecovery := SuspendedSourceOf(sourceNeedsRecovery(errors.New("capture failed"), nil, false, false, 0))
	assert.True(t, needsRecovery)
	assert.Empty(t, cpuOnly.GPUPIDs, "a CPU-only capture still needs recovery, with no GPUs to hand back")

	// Multi-GPU preparation removes the tree's shared mappings, which nothing restores.
	multiGPU, needsRecovery := SuspendedSourceOf(sourceNeedsRecovery(errors.New("capture failed"), []int{41}, true, false, 0))
	assert.True(t, needsRecovery)
	assert.True(t, multiGPU.CuInterposePrepared)
}

func TestStandaloneCheckpointReturnsRecoveryAfterFailedDump(t *testing.T) {
	dumpErr := errors.New("dump failed")
	stubCapture(t, func(*types.CheckpointManifest) (*checkpointPhaseTimings, error) {
		return &checkpointPhaseTimings{DumpRetries: 2}, failStep(StepDumpCRIU, dumpErr)
	})
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: serveCheckpointStaging(t, t.TempDir())},
	}
	req := CheckpointRequest{ContentUID: "content", ContainerName: "main", DumpRetriesRemaining: 2}
	_, err := checkpoint(t.Context(), checkpointImageRuntime{}, logr.Discard(), req, cfg, inspectNothing(t))
	require.ErrorIs(t, err, dumpErr)
	require.Equal(t, StepDumpCRIU, StepOf(err))
	suspended, needsRecovery := SuspendedSourceOf(err)
	require.True(t, needsRecovery)
	require.Equal(t, SuspendedSource{DumpRetriesUsed: 2}, suspended)
}

// TestCheckpointCommitFailureReleasesOnlySettledFailures drives a completed dump
// into a failed commit and records what the broker is asked to do next. The dump
// itself is stubbed: the decision under test is the deferred cleanup's.
func TestCheckpointCommitFailureReleasesOnlySettledFailures(t *testing.T) {
	workingDirectory := t.TempDir()
	t.Chdir(workingDirectory)
	for _, tc := range []struct {
		name      string
		code      pagebroker.Failure_Code
		wantAbort bool
	}{
		{"storage error keeps the staged pages", pagebroker.Failure_STORAGE_ERROR, false},
		{"outcome unknown keeps the staged pages", pagebroker.Failure_OUTCOME_UNKNOWN, false},
		{"conflict releases them", pagebroker.Failure_TRANSACTION_CONFLICT, true},
		{"insufficient storage releases them", pagebroker.Failure_INSUFFICIENT_STORAGE, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener := listenPageBroker(t)
			imageDirectory := t.TempDir()
			cfg := &types.AgentConfig{
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: listener.Addr().String()},
			}
			req := CheckpointRequest{ContentUID: "content-uid", ContainerName: "main"}
			ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
			defer cancel()

			seen := make(chan string, 8)
			served := make(chan error, 1)
			go func() {
				for {
					connection, err := listener.Accept()
					if err != nil {
						served <- nil
						return
					}
					request, err := readPageBrokerTestRequest(connection)
					if err != nil {
						_ = connection.Close()
						served <- err
						return
					}
					response := &pagebroker.Response{}
					switch {
					case request.GetPrepareStagedCheckpoint() != nil:
						seen <- "prepare"
						response.Result = &pagebroker.Response_StagedCheckpointDirectory{
							StagedCheckpointDirectory: &pagebroker.StagedCheckpointDirectory{ImageDirectory: &imageDirectory},
						}
					case request.GetCommit() != nil:
						seen <- "commit"
						response.Result = &pagebroker.Response_Failure{Failure: &pagebroker.Failure{
							Code: tc.code.Enum(), Message: proto.String("commit refused"),
						}}
					case request.GetAbort() != nil:
						seen <- "abort"
						response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
					default:
						_ = connection.Close()
						served <- fmt.Errorf("unexpected request %v", request)
						return
					}
					err = replyPageBrokerTest(connection, request, response)
					_ = connection.Close()
					if err != nil {
						served <- err
						return
					}
				}
			}()

			originalCapture := captureCheckpointFunc
			t.Cleanup(func() { captureCheckpointFunc = originalCapture })
			captureCheckpointFunc = func(context.Context, *criurpc.CriuOpts, *types.CRIUSettings, *types.CheckpointManifest,
				*types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution,
				CheckpointRequest, func() error,
			) (*checkpointPhaseTimings, error) {
				return &checkpointPhaseTimings{}, nil
			}

			result, err := checkpoint(ctx, nil, logr.Discard(), req, cfg,
				func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
					return &types.CheckpointContainerSnapshot{PID: -1, RootFS: workingDirectory}, 0, nil
				})
			require.Equal(t, StepCommitCheckpoint, StepOf(err), "the failure must name the commit step")
			require.True(t, result.SourceEnded, "the controller must know the dump completed")
			_ = listener.Close()
			waitPageBrokerTest(t, served)
			close(seen)

			var phases []string
			for phase := range seen {
				phases = append(phases, phase)
			}
			want := []string{"prepare", "commit"}
			if tc.wantAbort {
				want = append(want, "abort")
			}
			assert.Equal(t, want, phases, "a completed dump must not be released for a retryable failure")
		})
	}
}

// A completed dump whose commit cannot reach the broker must keep its staged
// pages. The abort runs on its own context, so it would reach the broker even
// though the capture's is dead — which is what makes releasing here a real risk
// rather than a theoretical one.
func TestCheckpointKeepsStagingWhenTheCommitCannotDial(t *testing.T) {
	workingDirectory := t.TempDir()
	t.Chdir(workingDirectory)
	listener := listenPageBroker(t)
	imageDirectory := t.TempDir()
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: listener.Addr().String()},
	}
	req := CheckpointRequest{ContentUID: "content-uid", ContainerName: "main"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	seen := make(chan string, 8)
	served := make(chan error, 1)
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				served <- nil
				return
			}
			request, err := readPageBrokerTestRequest(connection)
			if err != nil {
				_ = connection.Close()
				served <- err
				return
			}
			response := &pagebroker.Response{}
			switch {
			case request.GetPrepareStagedCheckpoint() != nil:
				seen <- "prepare"
				response.Result = &pagebroker.Response_StagedCheckpointDirectory{
					StagedCheckpointDirectory: &pagebroker.StagedCheckpointDirectory{ImageDirectory: &imageDirectory},
				}
			case request.GetAbort() != nil:
				seen <- "abort"
				response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
			default:
				seen <- "unexpected"
				response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
			}
			err = replyPageBrokerTest(connection, request, response)
			_ = connection.Close()
			if err != nil {
				served <- err
				return
			}
		}
	}()

	originalCapture := captureCheckpointFunc
	t.Cleanup(func() { captureCheckpointFunc = originalCapture })
	captureCheckpointFunc = func(context.Context, *criurpc.CriuOpts, *types.CRIUSettings, *types.CheckpointManifest,
		*types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution, CheckpointRequest, func() error,
	) (*checkpointPhaseTimings, error) {
		// The dump completes just as the capture's context dies, so the commit
		// that follows cannot dial.
		cancel()
		return &checkpointPhaseTimings{}, nil
	}

	_, err := checkpoint(ctx, nil, logr.Discard(), req, cfg,
		func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
			return &types.CheckpointContainerSnapshot{PID: -1, RootFS: workingDirectory}, 0, nil
		})
	require.Equal(t, StepCommitCheckpoint, StepOf(err), "the failure must name the commit step")
	_ = listener.Close()
	waitPageBrokerTest(t, served)
	close(seen)

	var phases []string
	for phase := range seen {
		phases = append(phases, phase)
	}
	assert.Equal(t, []string{"prepare"}, phases, "a dump the broker never heard about must not be released")
}

// The start is recorded before the first step that changes the workload. A
// record that cannot be written, or a source that changed while it was
// written, stops the capture there, with no source to recover.
func TestCheckpointRecordsTheStartBeforeItChangesTheWorkload(t *testing.T) {
	recordFailed := errors.New("apiserver unavailable")
	dumpFailed := errors.New("dump failed")
	for _, tc := range []struct {
		name         string
		recordErr    error
		changeSource bool
		want         []string
		wantErr      error
		wantStep     Step
	}{
		{name: "the record lands", want: []string{"record", "capture"}, wantErr: dumpFailed},
		{name: "the record cannot be written", recordErr: recordFailed, want: []string{"record"},
			wantErr: recordFailed, wantStep: StepRecordStart},
		{name: "the source changes while the record is written", changeSource: true, want: []string{"record"},
			wantErr: ErrPinnedContainerChanged, wantStep: StepInspectSource},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workingDirectory := t.TempDir()
			t.Chdir(workingDirectory)
			requests := make(chan string, 4)
			cfg := &types.AgentConfig{
				Storage:    types.StorageSpec{BasePath: t.TempDir()},
				PageBroker: types.PageBrokerSpec{ControlSocketPath: recordCheckpointStaging(t, t.TempDir(), requests)},
			}

			rt := &changingCaptureRuntime{pid: 1, state: runtimeapi.ContainerState_CONTAINER_RUNNING}
			var order []string
			req := CheckpointRequest{ContentUID: "content-uid", ContainerName: "main", ContainerID: "source",
				RecordStarted: func(context.Context) error {
					order = append(order, "record")
					if tc.changeSource {
						rt.pid = 2
					}
					return tc.recordErr
				}}
			originalCapture := captureCheckpointFunc
			t.Cleanup(func() { captureCheckpointFunc = originalCapture })
			captureCheckpointFunc = func(context.Context, *criurpc.CriuOpts, *types.CRIUSettings, *types.CheckpointManifest,
				*types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution,
				CheckpointRequest, func() error,
			) (*checkpointPhaseTimings, error) {
				order = append(order, "capture")
				return nil, dumpFailed
			}

			_, err := checkpoint(context.Background(), rt, logr.Discard(), req, cfg,
				func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
					return &types.CheckpointContainerSnapshot{PID: 1, RootFS: workingDirectory}, 0, nil
				})

			assert.Equal(t, tc.want, order)
			// The staging is prepared before the record, so a failed record
			// must release it too.
			assert.Equal(t, []string{"prepare", "abort"}, received(requests))
			require.ErrorIs(t, err, tc.wantErr)
			_, suspended := SuspendedSourceOf(err)
			if tc.wantErr == dumpFailed {
				assert.True(t, suspended)
				return
			}
			assert.Equal(t, tc.wantStep, StepOf(err))
			assert.False(t, suspended, "a capture that never started left no source to recover")
		})
	}
}

// The suspend is already paid for, so a dump that fails against a tree CRIU can
// still seize is repeated. The probe decides, not the shape of the failure.
func TestCaptureCheckpointRepeatsTheDump(t *testing.T) {
	dumpRetryInitialDelayOriginal := dumpRetryInitialDelay
	t.Cleanup(func() { dumpRetryInitialDelay = dumpRetryInitialDelayOriginal })
	dumpRetryInitialDelay = time.Millisecond

	for _, tc := range []struct {
		name        string
		limit       int
		failures    int
		wantDumps   int
		wantSuccess bool
	}{
		{name: "a transient failure succeeds on the repeat", limit: 2, failures: 1, wantDumps: 2, wantSuccess: true},
		{name: "repeats stop at the limit", limit: 1, failures: 5, wantDumps: 2},
		{name: "no repeats when none were asked for", limit: 0, failures: 1, wantDumps: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dumps := 0
			originalDump := dumpCheckpointFunc
			t.Cleanup(func() { dumpCheckpointFunc = originalDump })
			dumpCheckpointFunc = func(context.Context, *criurpc.CriuOpts, *types.CRIUSettings, *types.CheckpointManifest,
				*types.CheckpointContainerSnapshot, string, *checkpointPhaseTimings, logr.Logger,
			) error {
				dumps++
				if dumps <= tc.failures {
					return errors.New("no space left on device")
				}
				return nil
			}
			originalDumpable := dumpableFunc
			t.Cleanup(func() { dumpableFunc = originalDumpable })
			dumpableFunc = func(string, snapshotruntime.TreeSnapshot) (bool, string) { return true, "" }
			originalSnapshot := snapshotTreeFunc
			t.Cleanup(func() { snapshotTreeFunc = originalSnapshot })
			snapshotTreeFunc = func(string, []int) (snapshotruntime.TreeSnapshot, error) {
				return snapshotruntime.TreeSnapshot{1: 1}, nil
			}

			timings, err := captureCheckpoint(context.Background(), nil, &types.CRIUSettings{},
				&types.CheckpointManifest{}, &types.CheckpointContainerSnapshot{PID: 1}, t.TempDir(), "",
				logr.Discard(), nil, CheckpointRequest{DumpRetriesRemaining: tc.limit}, nil)

			assert.Equal(t, tc.wantDumps, dumps, "number of dumps")
			assert.Equal(t, tc.wantDumps-1, timings.DumpRetries, "repeats counted, whatever the outcome")
			if tc.wantSuccess {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
		})
	}
}

// A tree CRIU can no longer seize must not be dumped again: the repeat would
// fail the same way, and the probe is what says so.
func TestCaptureCheckpointStopsWhenTheTreeIsNoLongerDumpable(t *testing.T) {
	dumps := 0
	originalDump := dumpCheckpointFunc
	t.Cleanup(func() { dumpCheckpointFunc = originalDump })
	dumpCheckpointFunc = func(context.Context, *criurpc.CriuOpts, *types.CRIUSettings, *types.CheckpointManifest,
		*types.CheckpointContainerSnapshot, string, *checkpointPhaseTimings, logr.Logger,
	) error {
		dumps++
		return errors.New("dump failed")
	}
	originalDumpable := dumpableFunc
	t.Cleanup(func() { dumpableFunc = originalDumpable })
	dumpableFunc = func(string, snapshotruntime.TreeSnapshot) (bool, string) {
		return false, "task 43 of process 42 is still traced by 99"
	}
	originalSnapshot := snapshotTreeFunc
	t.Cleanup(func() { snapshotTreeFunc = originalSnapshot })
	snapshotTreeFunc = func(string, []int) (snapshotruntime.TreeSnapshot, error) {
		return snapshotruntime.TreeSnapshot{1: 1}, nil
	}

	_, err := captureCheckpoint(context.Background(), nil, &types.CRIUSettings{},
		&types.CheckpointManifest{}, &types.CheckpointContainerSnapshot{PID: 1}, t.TempDir(), "",
		logr.Discard(), nil, CheckpointRequest{DumpRetriesRemaining: 5}, nil)

	require.Error(t, err)
	assert.Equal(t, 1, dumps, "a tree CRIU cannot seize must not be dumped again")
}

// Without the tree recorded at suspend there is nothing for the probe to decide
// on, so the dump runs once however many retries were asked for.
func TestCaptureCheckpointDoesNotRepeatWithoutTheRecordedTree(t *testing.T) {
	dumps := 0
	originalDump := dumpCheckpointFunc
	t.Cleanup(func() { dumpCheckpointFunc = originalDump })
	dumpCheckpointFunc = func(context.Context, *criurpc.CriuOpts, *types.CRIUSettings, *types.CheckpointManifest,
		*types.CheckpointContainerSnapshot, string, *checkpointPhaseTimings, logr.Logger,
	) error {
		dumps++
		return errors.New("dump failed")
	}
	originalSnapshot := snapshotTreeFunc
	t.Cleanup(func() { snapshotTreeFunc = originalSnapshot })
	snapshotTreeFunc = func(string, []int) (snapshotruntime.TreeSnapshot, error) {
		return nil, errors.New("read /proc/42/task: permission denied")
	}

	_, err := captureCheckpoint(context.Background(), nil, &types.CRIUSettings{},
		&types.CheckpointManifest{}, &types.CheckpointContainerSnapshot{PID: 1}, t.TempDir(), "",
		logr.Discard(), nil, CheckpointRequest{DumpRetriesRemaining: 5}, nil)

	require.Error(t, err)
	assert.Equal(t, 1, dumps, "without the recorded tree there is nothing to repeat against")
}

// A capture whose context dies stops there, whether the cancellation arrives
// mid-wait or alongside the timer — select picks at random when both are ready.
func TestCaptureCheckpointStopsWhenTheContextIsDone(t *testing.T) {
	for _, tc := range []struct {
		name  string
		delay time.Duration
	}{
		{name: "cancelled while the repeat waits", delay: time.Hour},
		{name: "cancelled as the wait ends", delay: time.Nanosecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dumpRetryInitialDelayOriginal := dumpRetryInitialDelay
			t.Cleanup(func() { dumpRetryInitialDelay = dumpRetryInitialDelayOriginal })
			dumpRetryInitialDelay = tc.delay

			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)

			dumps := 0
			originalDump := dumpCheckpointFunc
			t.Cleanup(func() { dumpCheckpointFunc = originalDump })
			dumpCheckpointFunc = func(context.Context, *criurpc.CriuOpts, *types.CRIUSettings, *types.CheckpointManifest,
				*types.CheckpointContainerSnapshot, string, *checkpointPhaseTimings, logr.Logger,
			) error {
				dumps++
				cancel()
				return errors.New("no space left on device")
			}
			originalDumpable := dumpableFunc
			t.Cleanup(func() { dumpableFunc = originalDumpable })
			dumpableFunc = func(string, snapshotruntime.TreeSnapshot) (bool, string) { return true, "" }
			originalSnapshot := snapshotTreeFunc
			t.Cleanup(func() { snapshotTreeFunc = originalSnapshot })
			snapshotTreeFunc = func(string, []int) (snapshotruntime.TreeSnapshot, error) {
				return snapshotruntime.TreeSnapshot{1: 1}, nil
			}

			_, err := captureCheckpoint(ctx, nil, &types.CRIUSettings{},
				&types.CheckpointManifest{}, &types.CheckpointContainerSnapshot{PID: 1}, t.TempDir(), "",
				logr.Discard(), nil, CheckpointRequest{DumpRetriesRemaining: 5}, nil)

			require.Error(t, err)
			assert.Equal(t, 1, dumps, "a capture whose context is done must not dump again")
		})
	}
}

// Recording the tree walks /proc for every task while the workload is suspended,
// which a capture that cannot repeat has no use for.
func TestCaptureCheckpointSkipsTheTreeWhenNoRetriesRemain(t *testing.T) {
	originalDump := dumpCheckpointFunc
	t.Cleanup(func() { dumpCheckpointFunc = originalDump })
	dumpCheckpointFunc = func(context.Context, *criurpc.CriuOpts, *types.CRIUSettings, *types.CheckpointManifest,
		*types.CheckpointContainerSnapshot, string, *checkpointPhaseTimings, logr.Logger,
	) error {
		return errors.New("dump failed")
	}
	snapshots := 0
	originalSnapshot := snapshotTreeFunc
	t.Cleanup(func() { snapshotTreeFunc = originalSnapshot })
	snapshotTreeFunc = func(string, []int) (snapshotruntime.TreeSnapshot, error) {
		snapshots++
		return snapshotruntime.TreeSnapshot{1: 1}, nil
	}

	_, err := captureCheckpoint(context.Background(), nil, &types.CRIUSettings{},
		&types.CheckpointManifest{}, &types.CheckpointContainerSnapshot{PID: 1}, t.TempDir(), "",
		logr.Discard(), nil, CheckpointRequest{}, nil)

	require.Error(t, err)
	assert.Zero(t, snapshots, "a capture that cannot repeat must not walk the tree")
}

// The shift overflows int64 far enough out, and a zero or negative delay would
// let repeats run back to back with no backoff.
func TestDumpRetryDelayStaysWithinTheBackoff(t *testing.T) {
	for _, attempt := range []int{0, 1, 4, 33, 64, 1000} {
		delay := dumpRetryDelay(attempt)
		assert.Positive(t, delay, "attempt %d", attempt)
		assert.LessOrEqual(t, delay, dumpRetryDelayCeiling, "attempt %d", attempt)
	}
}

// The dumpability probe answers whether another dump can run, not whether it
// could end differently, so a dump nothing could make fit must be stopped
// before the probe gets a say — and before it spends a retry.
func TestCaptureCheckpointStopsWhenRepeatingCannotHelp(t *testing.T) {
	dumps := 0
	originalDump := dumpCheckpointFunc
	t.Cleanup(func() { dumpCheckpointFunc = originalDump })
	dumpCheckpointFunc = func(context.Context, *criurpc.CriuOpts, *types.CRIUSettings, *types.CheckpointManifest,
		*types.CheckpointContainerSnapshot, string, *checkpointPhaseTimings, logr.Logger,
	) error {
		dumps++
		return errors.New("no space left on device")
	}
	originalDumpable := dumpableFunc
	t.Cleanup(func() { dumpableFunc = originalDumpable })
	dumpableFunc = func(string, snapshotruntime.TreeSnapshot) (bool, string) { return true, "" }
	originalSnapshot := snapshotTreeFunc
	t.Cleanup(func() { snapshotTreeFunc = originalSnapshot })
	snapshotTreeFunc = func(string, []int) (snapshotruntime.TreeSnapshot, error) {
		return snapshotruntime.TreeSnapshot{1: 1}, nil
	}

	timings, err := captureCheckpoint(context.Background(), nil, &types.CRIUSettings{},
		&types.CheckpointManifest{}, &types.CheckpointContainerSnapshot{PID: 1}, t.TempDir(), "",
		logr.Discard(), nil, CheckpointRequest{DumpRetriesRemaining: 5, DumpWorthRepeating: func(error) (bool, string) { return false, "it can never fit" }}, nil)

	require.Error(t, err)
	assert.Equal(t, 1, dumps, "a dump nothing could make fit must not be repeated")
	assert.Zero(t, timings.DumpRetries, "the retries it would have spent are kept")
}

// The controller drives OnDumpRepeat by hand, so nothing else proves the
// executor actually calls it, with the count and the dump error that prompted
// the repeat — or that a capture cancelled in the backoff reports nothing,
// since the retry it would have reported is one it never took.
func TestCaptureCheckpointReportsEachRepeat(t *testing.T) {
	dumpRetryInitialDelayOriginal := dumpRetryInitialDelay
	t.Cleanup(func() { dumpRetryInitialDelay = dumpRetryInitialDelayOriginal })
	dumpRetryInitialDelay = time.Millisecond

	type report struct {
		repeat int
		err    string
	}

	for _, tc := range []struct {
		name        string
		cancelAfter int
		wantReports []report
	}{
		{
			name:        "every repeat reports its count and the dump that prompted it",
			cancelAfter: -1,
			wantReports: []report{{1, "dump 1 failed"}, {2, "dump 2 failed"}},
		},
		{
			// Cancelled while the first repeat is backing off: the repeat never
			// starts, so nothing is reported for it.
			name:        "a capture cancelled in the backoff reports nothing",
			cancelAfter: 1,
			wantReports: nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)

			dumps := 0
			originalDump := dumpCheckpointFunc
			t.Cleanup(func() { dumpCheckpointFunc = originalDump })
			dumpCheckpointFunc = func(context.Context, *criurpc.CriuOpts, *types.CRIUSettings, *types.CheckpointManifest,
				*types.CheckpointContainerSnapshot, string, *checkpointPhaseTimings, logr.Logger,
			) error {
				dumps++
				if dumps == tc.cancelAfter {
					cancel()
				}
				return fmt.Errorf("dump %d failed", dumps)
			}
			originalDumpable := dumpableFunc
			t.Cleanup(func() { dumpableFunc = originalDumpable })
			dumpableFunc = func(string, snapshotruntime.TreeSnapshot) (bool, string) { return true, "" }
			originalSnapshot := snapshotTreeFunc
			t.Cleanup(func() { snapshotTreeFunc = originalSnapshot })
			snapshotTreeFunc = func(string, []int) (snapshotruntime.TreeSnapshot, error) {
				return snapshotruntime.TreeSnapshot{1: 1}, nil
			}

			var got []report
			_, err := captureCheckpoint(ctx, nil, &types.CRIUSettings{},
				&types.CheckpointManifest{}, &types.CheckpointContainerSnapshot{PID: 1}, t.TempDir(), "",
				logr.Discard(), nil, CheckpointRequest{DumpRetriesRemaining: 2, OnDumpRepeat: func(repeat int, dumpErr error) { got = append(got, report{repeat, dumpErr.Error()}) }}, nil)

			require.Error(t, err)
			assert.Equal(t, tc.wantReports, got)
		})
	}
}

// TestDumpCheckpointReportsMetadataErrors checks which step reports each
// failure after CRIU has successfully dumped and stopped the source.
func TestDumpCheckpointReportsMetadataErrors(t *testing.T) {
	// A CRIU service-worker reply makes the dump succeed without mutating
	// any real process. The images in each row then exercise metadata reads.
	resp, err := (&criurpc.CriuResp{Type: criurpc.CriuReqType_DUMP.Enum(), Success: proto.Bool(true)}).MarshalVT()
	require.NoError(t, err)
	fixture := filepath.Join(t.TempDir(), "$reply-fixture")
	require.NoError(t, os.Mkdir(fixture, 0o700))
	reply := filepath.Join(fixture, "reply")
	require.NoError(t, os.WriteFile(reply, resp, 0o600))
	binary := filepath.Join(fixture, "criu")
	script := `#!/bin/sh
set -e
dd bs=65536 count=1 <&"$2" >/dev/null 2>/dev/null
cat "${0%/*}/reply" >&"$2"
`
	require.NoError(t, os.WriteFile(binary, []byte(script), 0o700))

	for _, test := range []struct {
		name, message string
		controllers   []string
		wantStep      Step
	}{
		{name: "matching controllers", controllers: []string{"memory"}, message: "core-1.img", wantStep: StepReadSecurityLabels},
		{name: "mismatched controllers", controllers: []string{"devices"}, message: "cgroup.img contains controllers", wantStep: StepDumpCRIU},
		{name: "labels", message: "core-1.img", wantStep: StepReadSecurityLabels},
		{name: "manifest", message: "failed to write checkpoint manifest", wantStep: StepUpdateManifest},
		{name: "overlay", message: "read the files the dump references", wantStep: StepCaptureOverlay},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			state := &types.CheckpointContainerSnapshot{}
			if len(test.controllers) > 0 {
				set := &cgroup.CgSetEntry{
					Id:   proto.Uint32(1),
					Ctls: []*cgroup.CgMemberEntry{{Name: proto.String("memory"), Path: proto.String("/pod")}},
				}
				writeOverlayTestImage(t, dir, "cgroup.img", "CGROUP", &cgroup.CgroupEntry{Sets: []*cgroup.CgSetEntry{set}})
			}
			switch test.name {
			case "labels", "matching controllers", "mismatched controllers":
				// Only a successful controller check should reach this image.
				require.NoError(t, os.WriteFile(filepath.Join(dir, "core-1.img"), []byte("invalid core image"), 0o600))
			case "manifest":
				require.NoError(t, os.Mkdir(filepath.Join(dir, "manifest.yaml"), 0o700))
			case "overlay":
				state.UpperDir = t.TempDir()
				require.NoError(t, os.WriteFile(filepath.Join(dir, "files.img"), []byte("invalid files image"), 0o600))
			}
			manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
				types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
			timings := &checkpointPhaseTimings{DumpRetries: 2}
			opts := &criurpc.CriuOpts{CgroupDumpController: test.controllers}
			err := dumpCheckpoint(t.Context(), opts, &types.CRIUSettings{BinaryPath: binary},
				manifest, state, dir, timings, logr.Discard())
			require.ErrorContains(t, err, test.message)
			assert.Equal(t, test.wantStep, StepOf(err))
			if test.name == "manifest" {
				assert.ErrorIs(t, err, unix.EISDIR)
			}
			assert.True(t, timings.SourceEnded)
		})
	}
}

func TestConfigureCheckpointCgroupControllers(t *testing.T) {
	original := hostProcPath
	t.Cleanup(func() { hostProcPath = original })
	hostProcPath = t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(hostProcPath, "42"), 0o755))
	membership := filepath.Join(hostProcPath, "42", "cgroup")
	state := &types.CheckpointContainerSnapshot{PID: 42, RootFS: "/", NetNSInode: 7}
	req := CheckpointRequest{ContentUID: "content", ContainerID: "container", ContainerName: "main"}
	for _, tc := range []struct {
		name, mode, groups string
		selected, want     []string
		failure            string
	}{
		{"v1 filtered", "soft", "3:cpuacct,cpu:/pod\n2:memory:/pod\n1:net_cls:/shared\n", []string{"cpu", "cpuacct", "memory"}, []string{"cpuacct,cpu", "memory"}, ""},
		{"v1 full", "full", "2:memory:/pod\n", nil, nil, "soft or none"},
		{"hybrid strict", "strict", "2:memory:/pod\n0::/pod\n", nil, nil, "soft or none"},
		{"v2 unchanged", "full", "0::/pod\n", nil, nil, ""},
		{"v1 partial", "none", "3:cpuacct,cpu:/pod\n", []string{"cpu"}, nil, "co-mounted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, os.WriteFile(membership, []byte(tc.groups), 0o600))
			cfg := &types.AgentConfig{CRIU: types.CRIUSettings{ManageCgroupsMode: tc.mode, CgroupV1DumpControllers: tc.selected}}
			dir := t.TempDir()
			opts, _, err := configureCheckpoint(logr.Discard(), state, req, cfg, dir, false)
			if tc.failure != "" {
				require.ErrorContains(t, err, tc.failure)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, opts.GetCgroupDumpController())
			manifest, err := types.ReadManifest(dir)
			require.NoError(t, err)
			require.Equal(t, tc.selected, manifest.CRIUDump.CRIU.CgroupV1DumpControllers)
		})
	}
}
