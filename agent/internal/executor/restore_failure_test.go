// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"net"
	"os"
	"testing"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/testr"
	"google.golang.org/protobuf/proto"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

func TestRestoreFailureKeepsCauseAndCleanupApart(t *testing.T) {
	cause := pagebroker.NewFailureError(pagebroker.Failure_UNAVAILABLE, "busy")
	cleanup := pagebroker.NewFailureError(pagebroker.Failure_ARTIFACT_CORRUPT, "abort refused")
	failure := newRestoreFailure(failStep(StepPrepareRestore, cause), cleanup)

	if failure.Step != StepPrepareRestore || failure.Cause != error(cause) {
		t.Fatalf("failure = %+v, want the step and its cause", failure)
	}
	if want := "while preparing PageBroker restore: PageBroker UNAVAILABLE: busy\nPageBroker ARTIFACT_CORRUPT: abort refused"; failure.Error() != want {
		t.Fatalf("Error() = %q, want %q", failure.Error(), want)
	}
	if StepOf(failure) != StepPrepareRestore {
		t.Fatalf("StepOf = %q", StepOf(failure))
	}
	var code *pagebroker.FailureError
	if !errors.As(failure.Cause, &code) || code.Code() != pagebroker.Failure_UNAVAILABLE {
		t.Fatalf("cause code = %v, want UNAVAILABLE", code)
	}
	if !IsCleanupFailure(failure.Cleanup) || !errors.Is(failure, cleanup) {
		t.Fatalf("cleanup = %v, want a marked cleanup failure reachable from the failure", failure.Cleanup)
	}

	bare := newRestoreFailure(errors.New("restore mounter is required"), nil)
	if bare.Step != "" || bare.Error() != "restore mounter is required" || len(bare.Unwrap()) != 1 {
		t.Fatalf("failure without a step or cleanup = %+v (%q)", bare, bare.Error())
	}
}

func TestRestoreFailureKeepsTheHoldAndNSRestoreErrors(t *testing.T) {
	holdErr := errors.New("hold failed")
	criuErr := errors.New("CRIU failed")
	attempt := errors.Join(failStep(StepKeepPeerConnections, holdErr), failStep(StepRestoreCRIU, criuErr))
	failure := newRestoreFailure(&changedContainerError{err: attempt}, nil)

	if failure.Step != StepKeepPeerConnections || !failure.ContainerChanged {
		t.Fatalf("failure = %+v, want the hold step and a changed container", failure)
	}
	if !errors.Is(failure, holdErr) || !errors.Is(failure, criuErr) || failure.Error() != attempt.Error() {
		t.Fatalf("failure = %q, want both step errors once", failure)
	}
}

func TestNewRestoreFailureReadsTheMarks(t *testing.T) {
	cause := errors.New("boom")
	tests := []struct {
		name             string
		err              error
		wantNonRetryable bool
		wantChanged      bool
	}{
		{name: "unmarked", err: failStep(StepRestoreCRIU, cause)},
		{name: "non-retryable inside the step", err: failStep(StepValidateManifest, nonRetryable(cause)), wantNonRetryable: true},
		{name: "non-retryable outside the step", err: nonRetryable(failStep(StepRestoreCRIU, cause)), wantNonRetryable: true},
		{name: "changed outside the step", err: &changedContainerError{err: failStep(StepRestoreCRIU, cause)}, wantChanged: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			failure := newRestoreFailure(tt.err, nil)
			if failure.NonRetryable != tt.wantNonRetryable || failure.ContainerChanged != tt.wantChanged {
				t.Fatalf("failure = %+v, want NonRetryable %v and ContainerChanged %v", failure, tt.wantNonRetryable, tt.wantChanged)
			}
			if isNonRetryable(failure) != tt.wantNonRetryable || containerChanged(failure) != tt.wantChanged {
				t.Fatalf("isNonRetryable = %v, containerChanged = %v; want %v, %v", isNonRetryable(failure), containerChanged(failure), tt.wantNonRetryable, tt.wantChanged)
			}
			if !errors.Is(failure.Cause, cause) || failure.Error() != tt.err.Error() {
				t.Fatalf("failure = %q with cause %v, want the attempt's text and cause", failure, failure.Cause)
			}
		})
	}
}

func TestRestoreFailureMarksFollowTheFields(t *testing.T) {
	failure := &RestoreFailure{Step: StepRestoreCRIU, Cause: errors.New("boom"), NonRetryable: true, ContainerChanged: true}
	if !isNonRetryable(failure) || !containerChanged(failure) {
		t.Fatalf("isNonRetryable = %v, containerChanged = %v; want both", isNonRetryable(failure), containerChanged(failure))
	}
	if want := "while restoring with CRIU: boom"; failure.Error() != want {
		t.Fatalf("Error() = %q, want %q", failure.Error(), want)
	}
}

// Each case fails one real Restore at a different point and checks what the
// failure says about the next attempt.
func TestRestoreFailureSaysWhatIsLeftForTheNextAttempt(t *testing.T) {
	changedCRIU := &changedContainerError{err: failStep(StepRestoreCRIU, errors.New("CRIU restore failed: exit 1"))}
	tests := []struct {
		name             string
		exchanges        []string
		mutate           func(*types.CheckpointManifest)
		initCmdline      string
		nsErr            error
		validateErr      error
		wantStep         Step
		wantNonRetryable bool
		wantChanged      bool
		wantCode         pagebroker.Failure_Code
	}{
		{
			name:      "nsrestore failed before changing the container",
			exchanges: []string{"stage", "abort"},
			nsErr:     errors.New("nsrestore exited with status 1 without reporting a cause"),
			wantStep:  StepRunNSRestore,
		},
		{
			name:        "nsrestore failed after changing the container",
			exchanges:   []string{"stage", "abort"},
			nsErr:       changedCRIU,
			wantStep:    StepRestoreCRIU,
			wantChanged: true,
		},
		{
			name:        "the restored process failed validation",
			exchanges:   []string{"stage", "commit"},
			validateErr: errors.New("process 4242 is a zombie"),
			wantStep:    StepValidateRestored,
			wantChanged: true,
		},
		{
			name:      "PageBroker refused the artifact",
			exchanges: []string{"corrupt", "abort"},
			wantStep:  StepPrepareRestore,
			wantCode:  pagebroker.Failure_ARTIFACT_CORRUPT,
		},
		{
			name:             "the manifest names another artifact",
			mutate:           func(m *types.CheckpointManifest) { m.Artifact.ContentUID = "other" },
			wantStep:         StepValidateManifest,
			wantNonRetryable: true,
		},
		{
			name:             "PageBroker cannot restore GPU memory it saved",
			mutate:           func(m *types.CheckpointManifest) { m.CUDA.CustomStorage = true },
			wantStep:         StepValidateManifest,
			wantNonRetryable: true,
		},
		{
			name:             "the cuinterpose libraries cannot be verified",
			mutate:           func(m *types.CheckpointManifest) { m.CuInterpose = testCuInterposeIdentity() },
			wantStep:         StepVerifyCuInterpose,
			wantNonRetryable: true,
		},
		{
			name:             "the container does not run the restore proxy",
			initCmdline:      "/bin/sleep",
			wantStep:         StepInspectPlaceholder,
			wantNonRetryable: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			base := t.TempDir()
			directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(directory, 0700); err != nil {
				t.Fatal(err)
			}
			manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
				types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
			if tt.mutate != nil {
				tt.mutate(manifest)
			}
			if err := types.WriteManifest(directory, manifest); err != nil {
				t.Fatal(err)
			}

			originalExec, originalValidate, originalInit := execNSRestoreFunc, validateRestoredProcessFunc, readInitCmdline
			t.Cleanup(func() {
				execNSRestoreFunc, validateRestoredProcessFunc, readInitCmdline = originalExec, originalValidate, originalInit
			})
			execNSRestoreFunc = func(context.Context, logr.Logger, RestoreRequest, *types.RestoreContainerSnapshot, nsmount.MountPoint, string, *pagebroker.CustomStorageExecution, *keptConnections) (*RestoreInNamespaceResult, error) {
				if tt.nsErr != nil {
					return nil, tt.nsErr
				}
				return &RestoreInNamespaceResult{RestoredPID: 4242}, nil
			}
			validateRestoredProcessFunc = func(string, int, string, logr.Logger) error { return tt.validateErr }
			if tt.initCmdline != "" {
				readInitCmdline = func(int) (string, error) { return tt.initCmdline, nil }
			}

			listener := listenPageBroker(t)
			server := make(chan error, 1)
			go func() { server <- servePageBrokerExchanges(listener, directory, tt.exchanges) }()

			events := make(chan string, 16)
			mounts := &cleanupMounter{events: events}
			ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
			defer cancel()
			_, err = Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
				BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
				PageBrokerControlSocketPath: listener.Addr().String(),
				PageBrokerRestoreMode:       "staged", SkipCompatCheck: true,
			}, mounts)

			var failure *RestoreFailure
			if !errors.As(err, &failure) {
				t.Fatalf("Restore() = %v, want a *RestoreFailure", err)
			}
			if failure.Step != tt.wantStep || failure.NonRetryable != tt.wantNonRetryable || failure.ContainerChanged != tt.wantChanged {
				t.Fatalf("failure = step %q, NonRetryable %v, ContainerChanged %v; want %q, %v, %v (%v)",
					failure.Step, failure.NonRetryable, failure.ContainerChanged, tt.wantStep, tt.wantNonRetryable, tt.wantChanged, err)
			}
			if isNonRetryable(err) != tt.wantNonRetryable || containerChanged(err) != tt.wantChanged {
				t.Fatalf("isNonRetryable = %v, containerChanged = %v; want %v, %v (%v)", isNonRetryable(err), containerChanged(err), tt.wantNonRetryable, tt.wantChanged, err)
			}
			if failure.Cleanup != nil {
				t.Fatalf("cleanup = %v, want none", failure.Cleanup)
			}
			var code *pagebroker.FailureError
			if found := errors.As(failure.Cause, &code); found != (tt.wantCode != pagebroker.Failure_UNSPECIFIED) ||
				(found && code.Code() != tt.wantCode) {
				t.Fatalf("cause code = %v, want %v", code, tt.wantCode)
			}
			waitPageBrokerTest(t, server)
		})
	}
}

// servePageBrokerExchanges answers one request per exchange, in order.
func servePageBrokerExchanges(listener *net.UnixListener, directory string, exchanges []string) error {
	for _, exchange := range exchanges {
		connection, err := listener.Accept()
		if err != nil {
			return err
		}
		request, err := readPageBrokerTestRequest(connection)
		if err != nil {
			connection.Close()
			return err
		}
		response := &pagebroker.Response{}
		switch exchange {
		case "stage":
			response.Result = &pagebroker.Response_StagedRestoreDirectory{StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: &directory}}
		case "corrupt":
			response.Result = &pagebroker.Response_Failure{Failure: &pagebroker.Failure{
				Code: pagebroker.Failure_ARTIFACT_CORRUPT.Enum(), Message: proto.String("chunk 3 checksum mismatch"),
			}}
		case "commit":
			if request.GetCommit() == nil {
				connection.Close()
				return errors.New("expected Commit")
			}
			response.Result = &pagebroker.Response_CommitComplete{CommitComplete: &pagebroker.CommitComplete{}}
		case "abort":
			if request.GetAbort() == nil {
				connection.Close()
				return errors.New("expected Abort")
			}
			response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
		}
		err = replyPageBrokerTest(connection, request, response)
		connection.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func TestRestoreFailureChanges(t *testing.T) {
	cleanupFailed := errors.New("abort: unavailable")
	cases := []struct {
		name    string
		failure *RestoreFailure
		want    string
	}{
		{name: "untouched", failure: &RestoreFailure{Step: StepMountBundle}},
		{name: "untouched and non-retryable", failure: &RestoreFailure{Step: StepReadManifest, NonRetryable: true}},
		{
			name:    "changed, with the step",
			failure: &RestoreFailure{Step: StepMountBundle, ContainerChanged: true},
			want:    "changed the container while mounting agent bundle into placeholder",
		},
		{
			name:    "changed, without a step",
			failure: &RestoreFailure{ContainerChanged: true},
			want:    "changed the container",
		},
		{
			name:    "cleanup failed, gives the cause and not the step",
			failure: &RestoreFailure{Step: StepPrepareRestore, Cleanup: cleanupFailed},
			want:    "left something it could not undo: abort: unavailable",
		},
		{
			name:    "changed is reported before cleanup",
			failure: &RestoreFailure{Step: StepMountBundle, ContainerChanged: true, Cleanup: cleanupFailed},
			want:    "changed the container while mounting agent bundle into placeholder",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.failure.Changes(); got != tc.want {
				t.Fatalf("Changes() = %q, want %q", got, tc.want)
			}
		})
	}
}
