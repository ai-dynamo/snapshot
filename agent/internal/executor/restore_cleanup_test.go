// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
)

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
				finished <- abortRestoreTransaction(ctx, gpu, func(context.Context) error {
					terminated <- struct{}{}
					if outcome == "termination-error" {
						return stopError
					}
					return nil
				})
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
