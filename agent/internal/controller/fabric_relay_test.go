// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"k8s.io/apimachinery/pkg/types"

	"github.com/ai-dynamo/snapshot/agent/internal/cuda"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/coordinatortest"
	"github.com/ai-dynamo/snapshot/coordinator/server"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

// The two CPU participants have the same records as a FABRIC creator and importer.
// Their Rust coordinators use the Go session. The participants script the GPU operations.
func newFabricRestoreAttempt(t *testing.T, failImport bool) (*[2]*group.Member, func(context.Context, int) error, <-chan struct{}, func()) {
	t.Helper()
	members, run, reached, release := newFabricRestoreSession(t, "restore-attempt", [2]string{"creator", "importer"}, failImport)
	return members, func(ctx context.Context, rank int) error { return run(ctx, members[rank]) }, reached, release
}

// newFabricRestoreSession starts two scripted participants and serves the relay
// for each member that runs against their shared coordination session.
func newFabricRestoreSession(t *testing.T, attempt types.UID, ids [2]string, failImport bool) (*[2]*group.Member, func(context.Context, *group.Member) error, <-chan struct{}, func()) {
	t.Helper()
	tools := os.Getenv("SNAPSHOT_CUINTERPOSE_TEST_DIR")
	if tools == "" {
		t.Skip("set SNAPSHOT_CUINTERPOSE_TEST_DIR to the cuInterpose CPU test binaries")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	srv := coordinatortest.Start(t)
	spec := server.Spec{UID: attempt, Deadline: time.Now().Add(time.Minute),
		Members: []session.Member{{ID: ids[0], Rank: 0}, {ID: ids[1], Rank: 1}}}
	require.NoError(t, srv.Ensure(ctx, spec))
	var members [2]*group.Member
	var pids [2]int
	var directories [2]string
	importReached := make(chan struct{})
	var releaseImport func()
	for rank, pod := range spec.Members {
		client, err := coordinator.Connect(ctx, srv.Config(spec.UID, pod.ID))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })
		members[rank] = group.NewMember(client, string(spec.UID), pod.ID)
		role := [2]string{"creator", "importer"}[rank]
		if rank == 1 && failImport {
			role = "failing-importer"
		}
		directories[rank] = t.TempDir()
		cmd := exec.CommandContext(ctx, filepath.Join(tools, "fabric_participant"), directories[rank], role)
		cmd.Stderr = os.Stderr
		output, err := cmd.StdoutPipe()
		require.NoError(t, err)
		input, err := cmd.StdinPipe()
		require.NoError(t, err)
		require.NoError(t, cmd.Start())
		pids[rank] = cmd.Process.Pid
		t.Cleanup(func() {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		})
		events := bufio.NewReader(output)
		ready, err := events.ReadString('\n')
		require.NoError(t, err)
		require.Equal(t, "ready\n", ready)
		// The test shares its mount namespace with the participants. Each owns
		// the socket for its own PID, as it would in a separate Pod.
		t.Cleanup(func() { _ = os.Remove(fmt.Sprintf("/tmp/cuinterpose-%d.sock", cmd.Process.Pid)) })
		if rank == 1 {
			go func() {
				if event, err := events.ReadString('\n'); err == nil && event == "import\n" {
					close(importReached)
				}
			}()
			releaseImport = sync.OnceFunc(func() {
				_, err := io.WriteString(input, "\n")
				require.NoError(t, err)
			})
		}
	}
	run := func(ctx context.Context, member *group.Member) error {
		rank := member.Rank()
		relay, err := member.OpenRelay(ctx)
		if err != nil {
			return err
		}
		if relay == nil {
			return errors.New("this Pod was admitted without its relay")
		}
		err = cuda.RestoreCuInterpose(ctx, directories[rank], []int{pids[rank]}, filepath.Join(tools, "cuinterpose-coordinator"),
			&cuda.CuInterposeRelay{Session: relay.File, Args: relay.Args})
		return errors.Join(err, relay.Close())
	}
	return &members, run, importReached, releaseImport
}
