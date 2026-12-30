// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/testr"

	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"google.golang.org/protobuf/proto"
)

const testRestoreTransaction = "restore-transaction"

func TestCleanupRestore(t *testing.T) {
	attemptErr := errors.New("nsrestore exited with status 1 without reporting a cause")
	commitErr := failStep(StepCommitRestore, errors.New("commit refused"))
	open := restoreTransaction{id: testRestoreTransaction, attempted: true}
	customStorage := restoreTransaction{id: testRestoreTransaction, attempted: true, customStorage: true}
	tests := []struct {
		name             string
		txn              restoreTransaction
		restored         bool
		restoreErr       error
		cleanupErr       error
		failUnmount      bool
		gpu              bool
		stopErr          error
		replies          []brokerReply
		wantEvents       []string
		wantCleanup      []string
		wantNonRetryable bool
		wantChanged      bool
	}{
		{
			name:       "a failed CPU restore unmounts before it aborts",
			txn:        open,
			restoreErr: attemptErr,
			replies:    []brokerReply{{command: "abort"}},
			wantEvents: []string{"unmount staging", "unmount bundle", "abort"},
		},
		{
			name:             "a refused CPU abort makes the restore failure non-retryable",
			txn:              open,
			restoreErr:       attemptErr,
			replies:          []brokerReply{{command: "abort", refuse: true}},
			wantEvents:       []string{"unmount staging", "unmount bundle", "abort"},
			wantCleanup:      []string{`abort PageBroker restore "` + testRestoreTransaction + `": `},
			wantNonRetryable: true,
		},
		{
			name:        "a mount left behind by a failed restore changes the container",
			txn:         open,
			restoreErr:  attemptErr,
			failUnmount: true,
			replies:     []brokerReply{{command: "abort"}},
			wantEvents:  []string{"unmount staging", "unmount bundle", "abort"},
			wantCleanup: []string{"unmount PageBroker restore source from placeholder: unmount staging failed"},
			wantChanged: true,
		},
		{
			name:       "a preparation that never reached PageBroker is not aborted",
			txn:        restoreTransaction{id: testRestoreTransaction},
			restoreErr: attemptErr,
			wantEvents: []string{"unmount staging", "unmount bundle"},
		},
		{
			name:       "a transaction left to expire is not aborted",
			txn:        restoreTransaction{attempted: true},
			restoreErr: attemptErr,
			wantEvents: []string{"unmount staging", "unmount bundle"},
		},
		{
			name:       "a committed restore has nothing to abort",
			txn:        restoreTransaction{id: testRestoreTransaction, attempted: true, committed: true},
			restored:   true,
			wantEvents: []string{"unmount staging", "unmount bundle"},
		},
		{
			name:       "a failed CustomStorage restore aborts before it unmounts",
			txn:        customStorage,
			restoreErr: attemptErr,
			replies:    []brokerReply{{command: "abort"}},
			wantEvents: []string{"abort", "unmount staging", "unmount bundle"},
		},
		{
			name:       "a late S3 GPU read failure aborts and terminates the target before unmount",
			txn:        customStorage,
			gpu:        true,
			restoreErr: pagebroker.NewFailureError(pagebroker.Failure_STORAGE_ERROR, "checkpoint storage operation failed"),
			replies:    []brokerReply{{command: "abort"}},
			wantEvents: []string{"abort", "terminate", "unmount staging", "unmount bundle"},
		},
		{
			name:             "a refused CustomStorage abort makes the restore failure non-retryable",
			txn:              customStorage,
			restoreErr:       attemptErr,
			replies:          []brokerReply{{command: "abort", refuse: true}},
			wantEvents:       []string{"abort", "unmount staging", "unmount bundle"},
			wantCleanup:      []string{"abort PageBroker restore: "},
			wantNonRetryable: true,
		},
		{
			name:        "a failed stop after the GPU drain is reported with the cleanup",
			txn:         customStorage,
			gpu:         true,
			restoreErr:  attemptErr,
			stopErr:     errors.New("stop refused"),
			replies:     []brokerReply{{command: "abort"}},
			wantEvents:  []string{"abort", "terminate", "unmount staging", "unmount bundle"},
			wantCleanup: []string{"terminate failed restore after GPU drain: stop refused"},
		},
		{
			name:        "a refused CustomStorage release after a restore is a cleanup error",
			txn:         restoreTransaction{id: testRestoreTransaction, attempted: true, customStorage: true, gpuRestored: true},
			restored:    true,
			cleanupErr:  commitErr,
			replies:     []brokerReply{{command: "abort", refuse: true}},
			wantEvents:  []string{"abort", "unmount staging", "unmount bundle"},
			wantCleanup: []string{"commit refused", "release PageBroker restore: "},
		},
		{
			name:        "a failed unmount after a restore is a cleanup error",
			txn:         restoreTransaction{id: testRestoreTransaction, attempted: true, committed: true},
			restored:    true,
			failUnmount: true,
			wantEvents:  []string{"unmount staging", "unmount bundle"},
			wantCleanup: []string{"unmount PageBroker restore source from placeholder: unmount staging failed"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			events := make(chan string, 16)
			txn := tt.txn
			txn.broker = servePageBrokerReplies(t, events, tt.replies...)
			if tt.gpu {
				txn.gpu = testCustomStorageExecution(t, txn.broker.ControlSocketPath)
				txn.terminate = func(context.Context) error {
					events <- "terminate"
					return tt.stopErr
				}
			}
			cleanup := restoreCleanup{mounts: testRestoreMounts(events, tt.failUnmount), restored: tt.restored, err: tt.cleanupErr}

			err := cleanupRestore(context.Background(), testr.New(t), &txn, &cleanup, tt.restoreErr)

			if got := receivedEvents(events); !reflect.DeepEqual(got, tt.wantEvents) {
				t.Fatalf("cleanup steps = %v, want %v", got, tt.wantEvents)
			}
			if len(cleanup.mounts) != 0 {
				t.Fatalf("mounts left tracked = %d, want none", len(cleanup.mounts))
			}
			cleanupErr := err
			if tt.restoreErr != nil {
				var failure *RestoreFailure
				if !errors.As(err, &failure) || !errors.Is(failure.Cause, tt.restoreErr) {
					t.Fatalf("cleanupRestore() = %v, want a RestoreFailure caused by %v", err, tt.restoreErr)
				}
				if failure.NonRetryable != tt.wantNonRetryable || failure.ContainerChanged != tt.wantChanged {
					t.Fatalf("failure NonRetryable %v, ContainerChanged %v; want %v, %v", failure.NonRetryable, failure.ContainerChanged, tt.wantNonRetryable, tt.wantChanged)
				}
				cleanupErr = failure.Cleanup
			} else if err != nil && !errors.As(err, new(*RestoreCleanupError)) {
				t.Fatalf("cleanupRestore() = %v, want a RestoreCleanupError", err)
			}
			if (cleanupErr == nil) != (len(tt.wantCleanup) == 0) {
				t.Fatalf("cleanup = %v, want %q", cleanupErr, tt.wantCleanup)
			}
			for _, want := range tt.wantCleanup {
				if !strings.Contains(cleanupErr.Error(), want) {
					t.Fatalf("cleanup = %v, want it to contain %q", cleanupErr, want)
				}
			}
		})
	}
}

func TestRestoreOutcome(t *testing.T) {
	restoreErr := errors.New("nsrestore exited with status 1 without reporting a cause")
	cleanupErr := errors.New("unmount agent bundle from placeholder: device busy")
	tests := []struct {
		name             string
		restoreErr       error
		cleanup          restoreCleanup
		wantNonRetryable bool
		wantChanged      bool
	}{
		{name: "a clean restore succeeds"},
		{name: "a restore with a failed cleanup still succeeds", cleanup: restoreCleanup{err: cleanupErr}},
		{name: "a clean failure has no cleanup", restoreErr: restoreErr},
		{name: "a failure keeps its cleanup apart", restoreErr: restoreErr, cleanup: restoreCleanup{err: cleanupErr}},
		{
			name:             "a failure whose abort was refused is non-retryable",
			restoreErr:       restoreErr,
			cleanup:          restoreCleanup{err: cleanupErr, nonRetryable: true},
			wantNonRetryable: true,
		},
		{
			name:        "a failure that left a mount behind changed the container",
			restoreErr:  restoreErr,
			cleanup:     restoreCleanup{err: cleanupErr, changedContainer: true},
			wantChanged: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := restoreOutcome(testr.New(t), tt.restoreErr, &tt.cleanup)

			if tt.restoreErr == nil {
				var cleanup *RestoreCleanupError
				switch {
				case tt.cleanup.err == nil && err != nil:
					t.Fatalf("restoreOutcome() = %v, want nil", err)
				case tt.cleanup.err != nil && (!errors.As(err, &cleanup) || cleanup.Err != tt.cleanup.err):
					t.Fatalf("restoreOutcome() = %v, want a RestoreCleanupError for %v", err, tt.cleanup.err)
				}
				return
			}
			var failure *RestoreFailure
			if !errors.As(err, &failure) || !errors.Is(failure.Cause, tt.restoreErr) || errors.Is(failure.Cause, cleanupErr) {
				t.Fatalf("restoreOutcome() = %v, want a RestoreFailure caused by %v alone", err, tt.restoreErr)
			}
			if !errors.Is(failure.Cleanup, tt.cleanup.err) {
				t.Fatalf("cleanup = %v, want %v", failure.Cleanup, tt.cleanup.err)
			}
			if failure.NonRetryable != tt.wantNonRetryable || failure.ContainerChanged != tt.wantChanged {
				t.Fatalf("failure NonRetryable %v, ContainerChanged %v; want %v, %v", failure.NonRetryable, failure.ContainerChanged, tt.wantNonRetryable, tt.wantChanged)
			}
		})
	}
}

func TestReleaseRestoreSource(t *testing.T) {
	tests := []struct {
		name          string
		failUnmount   bool
		replies       []brokerReply
		wantEvents    []string
		wantMounts    int
		wantCommitted bool
		wantOpen      bool
		wantTimed     bool
		wantErr       string
		wantStep      Step
	}{
		{
			name:          "the source is unmounted before the commit",
			replies:       []brokerReply{{command: "commit"}},
			wantEvents:    []string{"unmount staging", "commit"},
			wantMounts:    1,
			wantCommitted: true,
			wantTimed:     true,
		},
		{
			name:        "a failed source unmount leaves the transaction to expire",
			failUnmount: true,
			wantEvents:  []string{"unmount staging"},
			wantMounts:  2,
			wantErr:     "unmount PageBroker restore source from placeholder: unmount staging failed",
		},
		{
			name:       "a refused commit is a cleanup error of the commit step",
			replies:    []brokerReply{{command: "commit", refuse: true}},
			wantEvents: []string{"unmount staging", "commit"},
			wantMounts: 1,
			wantOpen:   true,
			wantTimed:  true,
			wantErr:    "commit refused",
			wantStep:   StepCommitRestore,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			events := make(chan string, 16)
			txn := restoreTransaction{broker: servePageBrokerReplies(t, events, tt.replies...), id: testRestoreTransaction, attempted: true}
			cleanup := restoreCleanup{mounts: testRestoreMounts(events, tt.failUnmount)}
			ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
			defer cancel()

			commitDuration := releaseRestoreSource(ctx, testr.New(t), &txn, &cleanup)

			if got := receivedEvents(events); !reflect.DeepEqual(got, tt.wantEvents) {
				t.Fatalf("release steps = %v, want %v", got, tt.wantEvents)
			}
			if tt.wantTimed && commitDuration <= 0 {
				t.Fatalf("commit duration = %v, want the commit timed", commitDuration)
			}
			if !tt.wantTimed && commitDuration != 0 {
				t.Fatalf("commit duration = %v, want 0 without a commit", commitDuration)
			}
			if len(cleanup.mounts) != tt.wantMounts {
				t.Fatalf("mounts left tracked = %d, want %d", len(cleanup.mounts), tt.wantMounts)
			}
			if txn.committed != tt.wantCommitted || txn.open() != tt.wantOpen {
				t.Fatalf("transaction committed %v, open %v; want %v, %v", txn.committed, txn.open(), tt.wantCommitted, tt.wantOpen)
			}
			if tt.wantErr == "" {
				if cleanup.err != nil {
					t.Fatalf("cleanup error = %v, want none", cleanup.err)
				}
				return
			}
			if cleanup.err == nil || !strings.Contains(cleanup.err.Error(), tt.wantErr) {
				t.Fatalf("cleanup error = %v, want it to contain %q", cleanup.err, tt.wantErr)
			}
			if StepOf(cleanup.err) != tt.wantStep {
				t.Fatalf("cleanup step = %q, want %q", StepOf(cleanup.err), tt.wantStep)
			}
		})
	}
}

func TestRestoreCleanupUnmountsTrackedMountsInReverse(t *testing.T) {
	var calls []string
	var cleanup restoreCleanup
	for _, name := range []string{"bundle", "shim", "source"} {
		cleanup.track(restoreMount{action: "unmount " + name, point: testMountPoint{t: t, name: name, calls: &calls}})
	}
	var tracked []string
	for _, mount := range cleanup.mounts {
		tracked = append(tracked, mount.action)
	}
	if want := []string{"unmount bundle", "unmount shim", "unmount source"}; !reflect.DeepEqual(tracked, want) {
		t.Fatalf("tracked mounts = %v, want %v", tracked, want)
	}

	cleanup.unmountAll(context.Background())

	if want := []string{"unmount source", "unmount shim", "unmount bundle"}; !reflect.DeepEqual(calls, want) {
		t.Fatalf("unmount calls = %v, want %v", calls, want)
	}
	if len(cleanup.mounts) != 0 || cleanup.err != nil {
		t.Fatalf("after unmountAll: %d mounts tracked, cleanup error %v; want none", len(cleanup.mounts), cleanup.err)
	}
}

func TestRestoreCleanupFailJoinsEveryError(t *testing.T) {
	unmountErr := errors.New("unmount agent bundle from placeholder: device busy")
	commitErr := failStep(StepCommitRestore, errors.New("commit refused"))
	var cleanup restoreCleanup

	cleanup.fail(nil)
	if cleanup.err != nil {
		t.Fatalf("cleanup error after a nil failure = %v, want none", cleanup.err)
	}
	cleanup.fail(unmountErr)
	cleanup.fail(commitErr)
	cleanup.fail(nil)

	if !errors.Is(cleanup.err, unmountErr) || !errors.Is(cleanup.err, commitErr) {
		t.Fatalf("cleanup error = %v, want both failures", cleanup.err)
	}
}

func TestRestoreCleanupUnmountSourceWithNoMounts(t *testing.T) {
	var cleanup restoreCleanup

	if cleanup.unmountSource(context.Background()) {
		t.Fatal("unmountSource() = true with no mounts tracked, want false")
	}
	if cleanup.err != nil {
		t.Fatalf("cleanup error = %v, want none", cleanup.err)
	}
}

func TestRestoreTransactionAbort(t *testing.T) {
	tests := []struct {
		name        string
		gpuRestored bool
		wantEvents  []string
	}{
		{name: "an unfinished GPU restore drains through its execution, then stops the container", wantEvents: []string{"abort", "terminate"}},
		{name: "a finished GPU restore leaves its execution to the restored process", gpuRestored: true, wantEvents: []string{"abort"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			events := make(chan string, 4)
			broker := servePageBrokerReplies(t, events, brokerReply{command: "abort"})
			txn := restoreTransaction{
				broker: broker, id: testRestoreTransaction, attempted: true, customStorage: true,
				gpu: testCustomStorageExecution(t, broker.ControlSocketPath), gpuRestored: tt.gpuRestored,
				terminate: func(context.Context) error {
					events <- "terminate"
					return nil
				},
			}
			defer txn.close()

			if abortErr, stopErr := txn.abort(context.Background()); abortErr != nil || stopErr != nil {
				t.Fatalf("abort() = %v, %v", abortErr, stopErr)
			}
			if got := receivedEvents(events); !reflect.DeepEqual(got, tt.wantEvents) {
				t.Fatalf("abort steps = %v, want %v", got, tt.wantEvents)
			}
		})
	}
}

func TestCleanupRestoreClosesTheGPUExecution(t *testing.T) {
	gpu := testCustomStorageExecution(t, filepath.Join(t.TempDir(), "pagebroker.sock"))
	txn := restoreTransaction{customStorage: true, gpu: gpu, gpuRestored: true}

	if err := cleanupRestore(context.Background(), testr.New(t), &txn, &restoreCleanup{}, nil); err != nil {
		t.Fatalf("cleanupRestore() = %v", err)
	}
	if err := gpu.Socket.Close(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("closing the execution socket again = %v, want it closed already", err)
	}
}

func testCustomStorageExecution(t *testing.T, controlSocketPath string) *pagebroker.CustomStorageExecution {
	t.Helper()
	socketFD, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	directory, err := os.Open(filepath.Dir(controlSocketPath))
	if err != nil {
		t.Fatal(err)
	}
	brokerFD, err := unix.PidfdOpen(os.Getpid(), 0)
	if err != nil {
		t.Fatal(err)
	}
	return &pagebroker.CustomStorageExecution{
		Socket: os.NewFile(uintptr(socketFD), "execution"), SocketDirectory: directory,
		BrokerProcess: os.NewFile(uintptr(brokerFD), "broker"),
		SocketName:    filepath.Base(controlSocketPath), TransactionID: testRestoreTransaction, GPUContext: &pagebroker.GpuContext{},
	}
}

type brokerReply struct {
	command string
	refuse  bool
}

func servePageBrokerReplies(t *testing.T, events chan<- string, replies ...brokerReply) pagebroker.Client {
	t.Helper()
	listener := listenPageBroker(t)
	server := make(chan error, 1)
	go func() {
		for _, reply := range replies {
			if err := answerPageBrokerReply(listener, events, reply); err != nil {
				server <- err
				return
			}
		}
		server <- nil
	}()
	t.Cleanup(func() { waitPageBrokerTest(t, server) })
	return pagebroker.Client{ControlSocketPath: listener.Addr().String()}
}

func answerPageBrokerReply(listener *net.UnixListener, events chan<- string, reply brokerReply) error {
	connection, err := listener.Accept()
	if err != nil {
		return err
	}
	defer connection.Close()
	request, err := readPageBrokerTestRequest(connection)
	if err != nil {
		return err
	}
	if request.GetTransactionId() != testRestoreTransaction {
		return fmt.Errorf("transaction = %q, want %q", request.GetTransactionId(), testRestoreTransaction)
	}
	response := &pagebroker.Response{}
	switch {
	case reply.command == "abort" && request.GetAbort() != nil:
		response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
	case reply.command == "commit" && request.GetCommit() != nil:
		response.Result = &pagebroker.Response_CommitComplete{CommitComplete: &pagebroker.CommitComplete{}}
	default:
		return fmt.Errorf("request %v, want %s", request, reply.command)
	}
	events <- reply.command
	if reply.refuse {
		response.Result = &pagebroker.Response_Failure{Failure: &pagebroker.Failure{
			Code: pagebroker.Failure_STORAGE_ERROR.Enum(), Message: proto.String(reply.command + " refused"),
		}}
	}
	return replyPageBrokerTest(connection, request, response)
}

func testRestoreMounts(events chan<- string, failUnmount bool) []restoreMount {
	var bundle, staging int
	var source nsmount.MountPoint = cleanupMount{&staging, events, "staging"}
	if failUnmount {
		source = failingUnmountMount{&staging, events, "staging"}
	}
	return []restoreMount{
		{action: "unmount agent bundle from placeholder", point: cleanupMount{&bundle, events, "bundle"}},
		{action: "unmount PageBroker restore source from placeholder", point: source},
	}
}

func receivedEvents(events <-chan string) []string {
	var received []string
	for {
		select {
		case event := <-events:
			received = append(received, event)
		default:
			return received
		}
	}
}

// testMountPoint satisfies nsmount.MountPoint for executor unit tests.
type testMountPoint struct {
	t          *testing.T
	name       string
	calls      *[]string
	releaseErr error
}

func (m testMountPoint) Unmount(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		m.t.Errorf("cleanup context canceled: %v", err)
	}
	*m.calls = append(*m.calls, "unmount "+m.name)
	return nil
}

func (m testMountPoint) Release() error {
	*m.calls = append(*m.calls, "release "+m.name)
	return m.releaseErr
}

func (m testMountPoint) NsFd() *os.File { return nil }

var _ nsmount.MountPoint = testMountPoint{}

func TestCleanupRestoreMountsRetainsLibrariesOnlyAfterSuccess(t *testing.T) {
	closeErr := errors.New("close namespace fd")
	for _, tc := range []struct {
		name       string
		restored   bool
		releaseErr error
		want       []string
	}{
		{"restore failed", false, nil, []string{"unmount artifact", "unmount shim", "unmount bundle"}},
		{"restored", true, nil, []string{"unmount artifact", "release shim", "unmount bundle"}},
		{"release failed", true, closeErr, []string{"unmount artifact", "release shim", "unmount bundle"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls []string
			mounts := []restoreMount{
				{point: testMountPoint{t: t, name: "bundle", calls: &calls}},
				{point: testMountPoint{t: t, name: "shim", calls: &calls, releaseErr: tc.releaseErr}, keepOnSuccess: true},
				{point: testMountPoint{t: t, name: "artifact", calls: &calls}},
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			err := cleanupRestoreMounts(ctx, mounts, tc.restored)
			if !errors.Is(err, tc.releaseErr) {
				t.Fatalf("cleanup error = %v, want %v", err, tc.releaseErr)
			}
			if !reflect.DeepEqual(calls, tc.want) {
				t.Fatalf("cleanup calls = %v, want %v", calls, tc.want)
			}
		})
	}
}

func TestFailedRestoreWaitsForAbortBeforeTermination(t *testing.T) {
	for _, outcome := range []string{"drained", "termination-error"} {
		t.Run(outcome, func(t *testing.T) {
			listener := listenPageBroker(t)
			socketFD, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
			if err != nil {
				t.Fatal(err)
			}
			directory, err := os.Open(filepath.Dir(listener.Addr().String()))
			if err != nil {
				t.Fatal(err)
			}
			brokerFD, err := unix.PidfdOpen(os.Getpid(), 0)
			if err != nil {
				t.Fatal(err)
			}
			gpu := &pagebroker.CustomStorageExecution{
				Socket: os.NewFile(uintptr(socketFD), "execution"), SocketDirectory: directory,
				BrokerProcess: os.NewFile(uintptr(brokerFD), "broker"),
				SocketName:    filepath.Base(listener.Addr().String()), TransactionID: "failed-restore", GPUContext: &pagebroker.GpuContext{},
			}
			defer gpu.Close()
			// The parent's endpoint was connected by nsrestore before it exited.
			if err := unix.Connect(int(gpu.Socket.Fd()), &unix.SockaddrUnix{Name: listener.Addr().String()}); err != nil {
				t.Fatal(err)
			}
			peer, err := listener.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			abortReceived, replyAllowed := make(chan struct{}), make(chan struct{})
			server := make(chan error, 1)
			go func() {
				connection, err := listener.Accept()
				if err != nil {
					server <- err
					return
				}
				defer connection.Close()
				request, err := readPageBrokerTestRequest(connection)
				if err != nil || request.GetAbort() == nil || request.GetTransactionId() != "failed-restore" {
					server <- fmt.Errorf("restore Abort: %v, %v", request, err)
					return
				}
				close(abortReceived)
				select {
				case <-replyAllowed:
				case <-time.After(pageBrokerTestTimeout):
					server <- errors.New("test did not release Abort reply")
					return
				}
				server <- replyPageBrokerTest(connection, request, &pagebroker.Response{
					Result: &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}},
				})
			}()
			terminated := make(chan struct{}, 1)
			finished := make(chan error, 1)
			stopError := errors.New("container termination failed")
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			go func() {
				abortErr, stopErr := abortRestoreTransaction(ctx, gpu, func(context.Context) error {
					terminated <- struct{}{}
					if outcome == "termination-error" {
						return stopError
					}
					return nil
				})
				if abortErr != nil {
					finished <- fmt.Errorf("abort failed: %w", abortErr)
					return
				}
				finished <- stopErr
			}()
			select {
			case <-abortReceived:
			case err := <-server:
				t.Fatalf("Abort request failed: %v", err)
			case <-time.After(pageBrokerTestTimeout):
				t.Fatal("Abort did not arrive")
			}
			select {
			case <-terminated:
				t.Fatal("terminated before broker confirmed drain")
			case err := <-finished:
				t.Fatalf("cleanup returned before drain: %v", err)
			default:
			}
			close(replyAllowed)
			select {
			case err := <-finished:
				if outcome == "termination-error" {
					if !errors.Is(err, stopError) {
						t.Fatalf("termination error was lost: %v", err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
			case <-time.After(pageBrokerTestTimeout):
				t.Fatal("cleanup did not finish after drain")
			}
			if len(terminated) != 1 {
				t.Fatal("failed container was not terminated exactly once")
			}
			waitPageBrokerTest(t, server)
		})
	}
}
