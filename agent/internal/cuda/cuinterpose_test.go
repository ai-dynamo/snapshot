// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cuda

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// fakeCoordinator records its argv and, for prepare, the directory its inherited
// checkpoint descriptor refers to. A relay sends sessionByte through the
// descriptor that --session-fd names. It reports an error only when it fails.
func fakeCoordinator(t *testing.T, exitCode int) (binary, argvFile string) {
	t.Helper()
	dir := t.TempDir()
	argvFile = filepath.Join(dir, "argv")
	binary = filepath.Join(dir, "coordinator.sh")
	script := "#!/bin/sh\n" +
		"printf '%s\\n' \"$@\" > " + argvFile + "\n" +
		"if [ \"$1\" = --prepare ]; then readlink -f \"$3\" > " + argvFile + ".checkpoint; fi\n" +
		"previous=\n" +
		"for argument in \"$@\"; do\n" +
		"  if [ \"$previous\" = --session-fd ]; then printf " + sessionByte + " >&\"$argument\"; fi\n" +
		"  previous=$argument\n" +
		"done\n" +
		"if [ " + strconv.Itoa(exitCode) + " -ne 0 ]; then echo 'coordinator failed: participant refused' >&2; fi\n" +
		"exit " + strconv.Itoa(exitCode) + "\n"
	if err := os.WriteFile(binary, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	return binary, argvFile
}

// endingCoordinator is a coordinator that only runs ending, a shell command.
func endingCoordinator(t *testing.T, ending string) string {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "coordinator.sh")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\n"+ending+"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	return binary
}

// sessionByte is what the fake coordinator sends through its session socket.
const sessionByte = "s"

// sessionSocket returns a relay with one end of a socket pair as its session
// socket, and the agent's end.
func sessionSocket(t *testing.T) (*CuInterposeRelay, *os.File) {
	t.Helper()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	require.NoError(t, err)
	agent := os.NewFile(uintptr(fds[0]), "agent session socket")
	coordinator := os.NewFile(uintptr(fds[1]), "coordinator session socket")
	t.Cleanup(func() {
		agent.Close()
		coordinator.Close()
	})
	return &CuInterposeRelay{Session: coordinator, Args: []string{"--rank", "1", "--relay-ranks", "0,1"}}, agent
}

// requireSessionByte checks that the coordinator that just ran sent sessionByte
// through relay's session socket, and nothing else. It closes the agent's copy
// of the coordinator's end, so a coordinator that sent nothing reads as the end
// of the stream.
func requireSessionByte(t *testing.T, relay *CuInterposeRelay, agent *os.File) {
	t.Helper()
	require.NoError(t, relay.Session.Close())
	sent, err := io.ReadAll(agent)
	require.NoError(t, err)
	require.Equal(t, sessionByte, string(sent), "what the coordinator sent through its --session-fd")
}

func fakeNSenter(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	binary := filepath.Join(dir, "nsenter")
	script := "#!/bin/sh\n" +
		"while [ \"$1\" != -- ]; do shift; done\n" +
		"shift\n" +
		"exec \"$@\"\n"
	if err := os.WriteFile(binary, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
}

func TestCoordinatorArgvContract(t *testing.T) {
	binary, argvFile := fakeCoordinator(t, 0)
	fakeNSenter(t)
	checkpointDir := t.TempDir()
	target := CuInterposeTarget{ProcRoot: "/proc", HostPID: os.Getpid(), NamespacePIDs: []int{7, 9}, Binary: binary}
	err := PrepareCuInterpose(context.Background(), target, checkpointDir)
	if err != nil {
		t.Fatalf("PrepareCuInterpose() error = %v", err)
	}
	argv, _ := os.ReadFile(argvFile)
	// The coordinator runs inside the container, so it receives the checkpoint
	// directory as an inherited descriptor rather than a host path.
	fields := strings.Split(string(argv), "\n")
	require.Regexp(t, `^/proc/self/fd/[0-9]+$`, fields[2])
	fields[2] = "<checkpoint fd>"
	require.Equal(t, []string{
		"--prepare", "--checkpoint-dir", "<checkpoint fd>",
		"--socket-dir", cuInterposeSocketDir,
		"--process", "7", "--process", "9", "",
	}, fields)
	resolved, _ := os.ReadFile(argvFile + ".checkpoint")
	wantDir, err := filepath.EvalSymlinks(checkpointDir)
	require.NoError(t, err)
	require.Equal(t, wantDir, strings.TrimSpace(string(resolved)))
	if err := InspectCuInterpose(context.Background(), target); err != nil {
		t.Fatal(err)
	}
	argv, _ = os.ReadFile(argvFile)
	want := strings.Join([]string{
		"--inspect", "--socket-dir", cuInterposeSocketDir,
		"--process", "7", "--process", "9", "",
	}, "\n")
	if string(argv) != want {
		t.Fatalf("inspect argv:\n%s\nwant:\n%s", argv, want)
	}

	// Restore already runs inside the restored namespaces.
	restoreArgs := []string{"--restore", "--checkpoint-dir", "/tmp/checkpoint", "--socket-dir", cuInterposeSocketDir, "--process", "623"}
	for _, mode := range []string{"standalone", "group"} {
		t.Run("restore/"+mode, func(t *testing.T) {
			binary, argvFile := fakeCoordinator(t, 0)
			want := restoreArgs
			var relay *CuInterposeRelay
			var agent *os.File
			if mode == "group" {
				relay, agent = sessionSocket(t)
				want = append(want, "--session-fd", "3", "--rank", "1", "--relay-ranks", "0,1")
			}
			require.NoError(t, RestoreCuInterpose(context.Background(), "/tmp/checkpoint", []int{623}, binary, relay))
			argv, err := os.ReadFile(argvFile)
			require.NoError(t, err)
			require.Equal(t, want, strings.Split(strings.TrimSuffix(string(argv), "\n"), "\n"))
			if relay != nil {
				requireSessionByte(t, relay, agent)
			}
		})
	}
}

// A relay that runs in the source container inherits its session socket after
// the descriptors the namespace command already passes, at the number that
// --session-fd names.
func TestCoordinatorInTheSourceContainerInheritsItsSessionSocket(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(context.Context, CuInterposeTarget) error
	}{
		{name: "inspect", run: InspectCuInterpose},
		{name: "prepare", run: func(ctx context.Context, target CuInterposeTarget) error {
			return PrepareCuInterpose(ctx, target, t.TempDir())
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			binary, argvFile := fakeCoordinator(t, 0)
			fakeNSenter(t)
			relay, agent := sessionSocket(t)
			target := CuInterposeTarget{ProcRoot: "/proc", HostPID: os.Getpid(), NamespacePIDs: []int{7}, Binary: binary, Relay: relay}
			require.NoError(t, tc.run(context.Background(), target))
			argv, err := os.ReadFile(argvFile)
			require.NoError(t, err)
			require.Regexp(t, `\n--session-fd\n[0-9]+\n--rank\n1\n--relay-ranks\n0,1\n$`, string(argv))
			requireSessionByte(t, relay, agent)
		})
	}
}

func TestCoordinatorFailureIncludesStderr(t *testing.T) {
	binary, _ := fakeCoordinator(t, 3)
	fakeNSenter(t)
	target := CuInterposeTarget{ProcRoot: "/proc", HostPID: os.Getpid(), NamespacePIDs: []int{1}, Binary: binary}
	for _, err := range []error{
		InspectCuInterpose(context.Background(), target),
		PrepareCuInterpose(context.Background(), target, t.TempDir()),
		RestoreCuInterpose(context.Background(), "/checkpoint", []int{1}, binary, nil),
	} {
		if err == nil {
			t.Fatal("expected failure")
		}
		for _, want := range []string{"exit status 3", "coordinator failed: participant refused"} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("error %q lacks %q", err, want)
			}
		}
	}
}

// Only a prepare that exits with the coordinator's status for it left the source
// unchanged. A coordinator that a signal ended has no status, and may have begun.
func TestPrepareReportsTheSourceUnchangedOnlyForTheCoordinatorsStatus(t *testing.T) {
	fakeNSenter(t)
	for _, tc := range []struct {
		name      string
		ending    string
		unchanged bool
	}{
		{"it asked no process to begin a checkpoint", "exit 3", true},
		{"it failed after it began", "exit 1", false},
		{"it refused its arguments", "exit 2", false},
		{"a signal ended it", "kill -KILL $$", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			binary := endingCoordinator(t, tc.ending)
			target := CuInterposeTarget{ProcRoot: "/proc", HostPID: os.Getpid(), NamespacePIDs: []int{1}, Binary: binary}
			err := PrepareCuInterpose(context.Background(), target, t.TempDir())
			require.Error(t, err)
			require.Equal(t, tc.unchanged, errors.Is(err, ErrSourceUnchanged), "%v", err)
			require.ErrorContains(t, err, "cuinterpose coordinator: ")

			// The status means this only for a prepare.
			require.NotErrorIs(t, InspectCuInterpose(context.Background(), target), ErrSourceUnchanged)
			require.NotErrorIs(t, RestoreCuInterpose(context.Background(), "/checkpoint", []int{1}, binary, nil), ErrSourceUnchanged)
		})
	}
}
