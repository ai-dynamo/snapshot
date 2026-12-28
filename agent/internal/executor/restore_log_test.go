// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	"github.com/ai-dynamo/snapshot/agent/internal/restorelogs"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

// stubCRIU replaces the CRIU call of runCRIURestore with run, which gets the
// path of the log that CRIU would write.
func stubCRIU(t *testing.T, run func(logPath string) error) {
	t.Helper()
	originalExpose, originalRestore := exposeLSMForRestoreFunc, executeCRIURestoreFunc
	t.Cleanup(func() { exposeLSMForRestoreFunc, executeCRIURestoreFunc = originalExpose, originalRestore })
	exposeLSMForRestoreFunc = func(string, logr.Logger) (func() error, error) { return func() error { return nil }, nil }
	executeCRIURestoreFunc = func(opts *criurpc.CriuOpts, m *types.CheckpointManifest, _, _ string, _ criu.KeepPlan, _, _ func() error,
		_ logr.Logger) (int32, func() error, time.Duration, time.Duration, error) {
		err := run(filepath.Join(m.CRIUDump.CRIU.WorkDir, opts.GetLogFile()))
		return 42, func() error { return nil }, 0, 0, err
	}
}

// writeAsCRIU opens a log the way CRIU does and writes contents to it.
func writeAsCRIU(path, contents string) error {
	log, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	_, err = log.WriteString(contents)
	return errors.Join(err, log.Close())
}

func runCRIURestoreIn(t *testing.T, workDir string, socket *os.File) error {
	t.Helper()
	opts := &criurpc.CriuOpts{LogFile: proto.String(criu.RestoreLogFilename)}
	manifest := &types.CheckpointManifest{}
	manifest.CRIUDump.CRIU.WorkDir = workDir
	_, _, _, _, err := runCRIURestore(opts, manifest, RestoreOptions{RestoreLog: socket}, testr.New(t))
	return err
}

// Restores can share a work directory on a volume. The second one here runs
// from start to end between the first one's log being opened and written.
func TestRestoresSharingAWorkDirectoryKeepTheirOwnLogs(t *testing.T) {
	for name, criuErr := range map[string]error{"CRIU succeeds": nil, "CRIU fails": errors.New("CRIU restore failed")} {
		t.Run(name, func(t *testing.T) {
			workDir := filepath.Join(t.TempDir(), "criu-work")
			dir := t.TempDir()
			store := restorelogs.New(dir, 1024, 10)
			go store.Run(testr.New(t))
			begin := func(container string) *restorelogs.Attempt {
				return store.Begin(testr.New(t), restorelogs.Source{ContentUID: "content", PodNamespace: "ns", PodName: "pod", Container: container})
			}
			first, second := begin("first"), begin("second")
			nested := false
			stubCRIU(t, func(logPath string) error {
				if nested {
					assert.NoError(t, writeAsCRIU(logPath, "second\n"))
					return criuErr
				}
				nested = true
				assert.ErrorIs(t, runCRIURestoreIn(t, workDir, second.Socket()), criuErr)
				assert.NoError(t, writeAsCRIU(logPath, "first\n"))
				// A restore whose log is not kept uses the usual name.
				assert.NoError(t, writeAsCRIU(filepath.Join(workDir, criu.RestoreLogFilename), "third\n"))
				return criuErr
			})

			require.ErrorIs(t, runCRIURestoreIn(t, workDir, first.Socket()), criuErr)
			first.End(criuErr == nil)
			second.End(criuErr == nil)

			ctx, cancel := context.WithTimeout(t.Context(), pageBrokerTestTimeout)
			defer cancel()
			require.NoError(t, store.Drain(ctx))
			kept, err := os.ReadDir(filepath.Join(dir, "content", "ns", "pod"))
			require.NoError(t, err)
			require.Len(t, kept, 2)
			for _, entry := range kept {
				contents, err := os.ReadFile(filepath.Join(dir, "content", "ns", "pod", entry.Name()))
				require.NoError(t, err)
				container, _, _ := strings.Cut(entry.Name(), "-")
				assert.Equal(t, container+"\n", string(contents))
			}
		})
	}
}

func TestCRIUWritesItsUsualLogWhenNoneIsKept(t *testing.T) {
	workDir := t.TempDir()
	stubCRIU(t, func(logPath string) error {
		assert.Equal(t, filepath.Join(workDir, criu.RestoreLogFilename), logPath)
		return writeAsCRIU(logPath, "log\n")
	})

	require.NoError(t, runCRIURestoreIn(t, workDir, nil))

	entries, err := os.ReadDir(workDir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, criu.RestoreLogFilename, entries[0].Name())
}

// CRIU still runs when its log cannot be kept, here for want of a work directory.
func TestRestoreRunsWhenItsLogCannotBeSent(t *testing.T) {
	store := restorelogs.New(t.TempDir(), 1024, 10)
	attempt := store.Begin(testr.New(t), restorelogs.Source{})
	defer attempt.End(false)
	ran := false
	stubCRIU(t, func(logPath string) error {
		ran = true
		assert.Equal(t, criu.RestoreLogFilename, logPath)
		return nil
	})

	require.NoError(t, runCRIURestoreIn(t, "", attempt.Socket()))

	assert.True(t, ran)
}

// The agent reads the log of a restored process that is gone, under the name
// that nsrestore reports. Another restore's log can be next to it.
func TestDiagnosticsReadOnlyTheAttemptsOwnLog(t *testing.T) {
	const unavailable = "The restore log is not available"
	for _, tc := range []struct {
		name     string
		kept     bool
		reported string
		want     string
	}{
		{name: "logs not kept", want: "usual log failed"},
		{name: "logs not kept but a name reported", reported: criu.RestoreLogFilename, want: "usual log failed"},
		{name: "logs kept", kept: true, reported: "restore-0000000001.log", want: "own log failed"},
		{name: "no name", kept: true, want: unavailable},
		{name: "the usual name when the log was not sent", kept: true, reported: criu.RestoreLogFilename, want: "usual log failed"},
		{name: "a path", kept: true, reported: "../criu-work/restore-0000000001.log", want: unavailable},
		{name: "a path after a valid name", kept: true, reported: "restore-0000000001.log/../restore.log", want: unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			targetRoot := t.TempDir()
			workDir := filepath.Join(targetRoot, "var", "criu-work")
			require.NoError(t, os.MkdirAll(workDir, 0o755))
			require.NoError(t, writeAsCRIU(filepath.Join(workDir, criu.RestoreLogFilename), "usual log failed\n"))
			require.NoError(t, writeAsCRIU(filepath.Join(workDir, "restore-0000000001.log"), "own log failed\n"))
			original := validateRestoredProcessFunc
			t.Cleanup(func() { validateRestoredProcessFunc = original })
			validateRestoredProcessFunc = func(_ string, pid int, restoreLog string, log logr.Logger) error {
				return validateRestoredProcess(targetRoot, pid, restoreLog, log)
			}
			base := t.TempDir()
			artifact := writeRestoreArtifact(t, base, emptyRestoreManifest())
			stubNSRestore(t, &RestoreInNamespaceResult{RestoredPID: 4242, RestoreLog: tc.reported}, nil)
			listener := listenPageBroker(t)
			server := servePageBroker(listener, stageExchange(artifact), commitExchange())
			req := RestoreRequest{
				BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
				PageBrokerControlSocketPath: listener.Addr().String(),
				PageBrokerRestoreMode:       "staged", SkipCompatCheck: true,
			}
			if tc.kept {
				attempt := restorelogs.New(t.TempDir(), 1024, 10).Begin(testr.New(t), restorelogs.Source{})
				defer attempt.End(false)
				req.RestoreLog = attempt.Socket()
			}
			var logged strings.Builder
			log := funcr.New(func(_, args string) { logged.WriteString(args + "\n") }, funcr.Options{})

			_, err := Restore(groupTestContext(t), &restoreFakeRuntime{}, log, req, &cleanupMounter{events: make(chan string, 8)})

			waitPageBrokerTest(t, server)
			assert.Equal(t, StepValidateRestored, StepOf(err), "%v", err)
			for _, text := range []string{"usual log failed", "own log failed", unavailable} {
				assert.Equal(t, text == tc.want, strings.Contains(logged.String(), text), "%q in the agent log", text)
			}
		})
	}
}

func TestNSRestoreChildReceivesTheRestoreLogSocket(t *testing.T) {
	directory, err := os.Open(t.TempDir())
	require.NoError(t, err)
	defer directory.Close()
	socket, err := os.Create(filepath.Join(t.TempDir(), "socket"))
	require.NoError(t, err)
	defer socket.Close()
	cmd := exec.Command("sh", "-eu", "-c", `[ "$1" = --restore-log-fd ]; printf x >&"$2"`, "nsrestore")
	cmd.ExtraFiles = []*os.File{directory, directory, directory}

	inheritRestoreLogSocket(cmd, socket)

	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	data, err := os.ReadFile(socket.Name())
	require.NoError(t, err)
	assert.Equal(t, "x", string(data))
}

func TestKeptRestoreLogDirFollowsSymlinksInTheContainer(t *testing.T) {
	for _, tc := range []struct {
		name, workDir, link, target, want string
	}{
		{name: "a directory", workDir: "/tmp/criu-work", want: "/tmp/criu-work"},
		{name: "a symlink", workDir: "/var/criu-work", link: "/var/criu-work", target: "/work/logs", want: "/work/logs"},
		{name: ".. after a symlink", workDir: "/var/link/../logs", link: "/var/link", target: "/work/sub", want: "/work/logs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rootFS := t.TempDir()
			if tc.link != "" {
				require.NoError(t, os.MkdirAll(filepath.Join(rootFS, tc.target), 0o755))
				require.NoError(t, os.MkdirAll(filepath.Join(rootFS, filepath.Dir(tc.link)), 0o755))
				require.NoError(t, os.Symlink(tc.target, filepath.Join(rootFS, tc.link)))
			}
			state := &types.CheckpointContainerSnapshot{RootFS: rootFS, UpperDir: t.TempDir()}
			assert.Equal(t, tc.want, keptRestoreLogDir(&types.CRIUSettings{WorkDir: tc.workDir}, state, logr.Discard()))
		})
	}

	loop := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(loop, "var"), 0o755))
	require.NoError(t, os.Symlink("/var/loop", filepath.Join(loop, "var", "loop")))
	state := &types.CheckpointContainerSnapshot{RootFS: loop, UpperDir: t.TempDir()}
	assert.Empty(t, keptRestoreLogDir(&types.CRIUSettings{WorkDir: "/var/loop"}, state, logr.Discard()), "a path that does not resolve")
	assert.Empty(t, keptRestoreLogDir(nil, state, logr.Discard()), "no CRIU settings")
	state = &types.CheckpointContainerSnapshot{RootFS: t.TempDir()}
	assert.Empty(t, keptRestoreLogDir(&types.CRIUSettings{WorkDir: "/var/criu-work"}, state, logr.Discard()), "no upper directory")
}

func TestDumpLeavesKeptRestoreLogsOutOfTheRootfsDiff(t *testing.T) {
	rootFS, upperDir, checkpointDir := t.TempDir(), t.TempDir(), t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(rootFS, "var"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(rootFS, "work", "logs"), 0o755))
	require.NoError(t, os.Symlink("/work/logs", filepath.Join(rootFS, "var", "criu-work")))
	logs := filepath.Join(upperDir, "work", "logs")
	for _, name := range []string{"restore-0123456789.log", "restore-0000000001.log", "restore.log"} {
		writeOverlayTestFile(t, logs, name, name)
	}
	writeOverlayTestDump(t, checkpointDir)

	// The fake CRIU puts a directory where a log was before it replies, so a
	// list of the logs taken before the dump would leave that directory out.
	resp, err := (&criurpc.CriuResp{Type: criurpc.CriuReqType_DUMP.Enum(), Success: proto.Bool(true)}).MarshalVT()
	require.NoError(t, err)
	fixture := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(fixture, "reply"), resp, 0o600))
	binary := filepath.Join(fixture, "criu")
	t.Setenv("REPLACED_LOG", filepath.Join(logs, "restore-0000000001.log"))
	// bash, not sh: dash cannot duplicate a file descriptor above 9, and the
	// RPC socket lands on a two-digit number often enough to fail.
	script := `#!/bin/bash
set -e
dd bs=65536 count=1 <&"$2" >/dev/null 2>/dev/null
rm "$REPLACED_LOG"
mkdir "$REPLACED_LOG"
echo data >"$REPLACED_LOG/data"
cat "${0%/*}/reply" >&"$2"
`
	require.NoError(t, os.WriteFile(binary, []byte(script), 0o700))

	state := &types.CheckpointContainerSnapshot{RootFS: rootFS, UpperDir: upperDir}
	data := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	require.NoError(t, dumpCheckpoint(t.Context(), &criurpc.CriuOpts{}, &types.CRIUSettings{BinaryPath: binary, WorkDir: "/var/criu-work"},
		data, state, checkpointDir, &checkpointPhaseTimings{}, logr.Discard()))

	assert.Equal(t, []string{"/work/logs/restore-0123456789.log"}, data.Overlay.Exclusions.Exclusions)
	members := overlayTestArchiveMembers(t, filepath.Join(checkpointDir, "rootfs-diff.tar"))
	assert.NotContains(t, members, "./work/logs/restore-0123456789.log", "the kept log")
	assert.Contains(t, members, "./work/logs/restore-0000000001.log/data", "a directory with a log's name")
	assert.Contains(t, members, "./work/logs/restore.log", "CRIU's usual log")
}
