// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package restoreproxy

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// These tests are not parallel: the proxy waits on any child of the process,
// so two tests running at once could collect each other's children.

type proxyRun struct {
	dir     string
	signals chan os.Signal
	exit    chan int
}

// startProxy runs the proxy in its own sentinel directory. args are the proxy's
// own arguments: "--" and the container's command.
func startProxy(t *testing.T, pollInterval time.Duration, args ...string) *proxyRun {
	t.Helper()
	return startProxyIn(t, t.TempDir(), pollInterval, args...)
}

func startProxyIn(t *testing.T, dir string, pollInterval time.Duration, args ...string) *proxyRun {
	t.Helper()
	r := &proxyRun{dir: dir, signals: make(chan os.Signal, 4), exit: make(chan int, 1)}
	cfg := Config{
		SentinelDir:  r.dir,
		Args:         args,
		ProcRoot:     "/proc",
		Signals:      r.signals,
		PollInterval: pollInterval,
		Log:          testr.New(t),
	}
	go func() { r.exit <- Run(cfg) }()
	return r
}

func (r *proxyRun) complete(t *testing.T, contents string) {
	t.Helper()
	// Publish the way the agent does: write a temp file, then rename it.
	tmp := filepath.Join(r.dir, ".restore-complete.tmp")
	require.NoError(t, os.WriteFile(tmp, []byte(contents), 0o644))
	require.NoError(t, os.Rename(tmp, filepath.Join(r.dir, podcontract.RestoreCompleteFile)))
}

func (r *proxyRun) exitCode(t *testing.T) int {
	t.Helper()
	select {
	case code := <-r.exit:
		return code
	case <-time.After(10 * time.Second):
		t.Fatal("proxy did not exit")
		return 0
	}
}

func (r *proxyRun) assertRunning(t *testing.T) {
	t.Helper()
	select {
	case code := <-r.exit:
		t.Fatalf("proxy exited early with %d", code)
	case <-time.After(200 * time.Millisecond):
	}
}

// startChild starts a shell script as a child of the test process, which
// stands in for the restored process the proxy inherits.
func startChild(t *testing.T, script string) int {
	t.Helper()
	cmd := exec.Command("sh", "-c", script)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	return cmd.Process.Pid
}

func pidFile(pid int) string {
	return string(podcontract.FormatRestoreComplete(podcontract.RestoreComplete{PID: pid}))
}

func TestRunRefusesResultLeftByEarlierContainer(t *testing.T) {
	for _, name := range []string{podcontract.RestoreCompleteFile, podcontract.RestoreFailedFile} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, name)
			require.NoError(t, os.WriteFile(path, []byte("pid=1\n"), 0o644))

			code := Run(Config{SentinelDir: dir, ProcRoot: "/proc", Log: testr.New(t)})

			assert.Equal(t, podcontract.RestoreNotRepeatableExitCode, code)
			assert.FileExists(t, path, "the proxy must never delete a restore result file")
		})
	}
}

// TestRunRejectsAnotherContainersCompletion covers a marker that arrives
// after the replacement proxy has already begun waiting.
func TestRunRejectsAnotherContainersCompletion(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	child := exec.CommandContext(ctx, "sh", "-c", "read line; exit 42")
	control, err := child.StdinPipe()
	require.NoError(t, err)
	signals := make(chan os.Signal, 1)
	require.NoError(t, child.Start())
	t.Cleanup(func() { _ = child.Process.Release() })
	watchDirFn = func(string, logr.Logger) (<-chan struct{}, func()) {
		marker := fmt.Sprintf("pid=%d\nattempt=restore-uid\ncontainerID=original\n", child.Process.Pid)
		require.NoError(t, os.WriteFile(filepath.Join(dir, podcontract.RestoreCompleteFile), []byte(marker), 0o644))
		signals <- syscall.SIGTERM
		return nil, func() {}
	}
	t.Cleanup(func() { watchDirFn = watchDir })

	code := Run(Config{SentinelDir: dir, Args: []string{"--container-id=replacement", "--"}, ProcRoot: "/proc", Signals: signals, Log: testr.New(t)})

	var exited *exec.ExitError
	require.NoError(t, control.Close())
	err = child.Wait()
	assert.Equal(t, podcontract.RestoreNotRepeatableExitCode, code)
	if assert.ErrorAs(t, err, &exited, "the proxy leaves the child for its own waiter") {
		assert.Equal(t, 42, exited.ExitCode())
	}
}

func TestRunMirrorsWorkloadExit(t *testing.T) {
	r := startProxy(t, time.Hour)
	pid := startChild(t, "sleep 0.2; exit 7")
	r.assertRunning(t)

	r.complete(t, pidFile(pid))

	assert.Equal(t, 7, r.exitCode(t))
	assert.FileExists(t, filepath.Join(r.dir, podcontract.RestoreCompleteFile))
}

func TestRunWakesOnInotify(t *testing.T) {
	// An hour-long poll means only the inotify watch can wake the proxy.
	r := startProxy(t, time.Hour)
	pid := startChild(t, "exit 0")
	r.assertRunning(t)

	r.complete(t, pidFile(pid))

	assert.Equal(t, 0, r.exitCode(t))
}

// The proxy starts before the agent writes anything, so it creates the
// directory itself to watch it.
func TestRunCreatesSentinelDirToWatch(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "tmp", "snapshot-status")
	r := startProxyIn(t, dir, time.Hour)
	pid := startChild(t, "exit 0")
	r.assertRunning(t)
	assert.DirExists(t, dir)

	r.complete(t, pidFile(pid))

	assert.Equal(t, 0, r.exitCode(t))
}

// A proxy that cannot create the directory, as a user without write access to
// /tmp, polls for the result the agent writes.
func TestRunPollsWhenSentinelDirCannotBeCreated(t *testing.T) {
	mkdirAllFn = func(string, os.FileMode) error { return fs.ErrPermission }
	t.Cleanup(func() { mkdirAllFn = os.MkdirAll })
	dir := filepath.Join(t.TempDir(), "snapshot")
	r := startProxyIn(t, dir, 10*time.Millisecond)
	pid := startChild(t, "exit 0")
	r.assertRunning(t)

	// The agent creates the directory as it writes the result.
	require.NoError(t, os.Mkdir(dir, 0o755))
	r.complete(t, pidFile(pid))

	assert.Equal(t, 0, r.exitCode(t))
}

// The agent normally kills the container on a failed restore. When it cannot,
// restore-failed is the proxy's only way to learn that no restore is coming.
func TestRunExitsWhenRestoreFailsWhileWaiting(t *testing.T) {
	r := startProxy(t, time.Hour)
	r.assertRunning(t)

	path := filepath.Join(r.dir, podcontract.RestoreFailedFile)
	require.NoError(t, os.WriteFile(path, []byte("failed\n"), 0o644))

	assert.Equal(t, podcontract.RestoreNotRepeatableExitCode, r.exitCode(t))
	assert.FileExists(t, path, "the proxy must never delete a restore result file")
}

func TestRunSignalBeforeRestore(t *testing.T) {
	r := startProxy(t, time.Hour)
	r.signals <- syscall.SIGUSR1
	r.assertRunning(t)

	r.signals <- syscall.SIGINT

	assert.Equal(t, 128+int(syscall.SIGINT), r.exitCode(t))
}

func TestRunForwardsSignals(t *testing.T) {
	t.Run("workload handles the signal", func(t *testing.T) {
		ready := filepath.Join(t.TempDir(), "ready")
		pid := startChild(t, `trap 'exit 42' TERM; touch `+ready+`; while :; do sleep 0.05; done`)
		require.Eventually(t, func() bool { _, err := os.Stat(ready); return err == nil }, 5*time.Second, 10*time.Millisecond)
		r := startProxy(t, time.Hour)
		r.assertRunning(t)
		r.complete(t, pidFile(pid))
		r.assertRunning(t)

		r.signals <- syscall.SIGTERM

		assert.Equal(t, 42, r.exitCode(t))
	})

	t.Run("workload has no handler", func(t *testing.T) {
		pid := startChild(t, "exec sleep 30")
		r := startProxy(t, time.Hour)
		r.assertRunning(t)
		r.complete(t, pidFile(pid))
		r.assertRunning(t)

		r.signals <- syscall.SIGTERM

		assert.Equal(t, 128+int(syscall.SIGTERM), r.exitCode(t))
	})
}

// A signal and restore-complete can arrive together. If the signal wins the
// wake-up, the proxy must still follow the restored workload and pass the
// signal on, not exit and leave the workload running.
func TestRunForwardsSignalThatRacesRestore(t *testing.T) {
	// No inotify and an hour-long poll: only the signal can wake the wait, so
	// it always finds restore-complete already on disk.
	watchDirFn = func(string, logr.Logger) (<-chan struct{}, func()) { return nil, func() {} }
	t.Cleanup(func() { watchDirFn = watchDir })

	ready := filepath.Join(t.TempDir(), "ready")
	pid := startChild(t, `trap 'exit 42' TERM; touch `+ready+`; while :; do sleep 0.05; done`)
	require.Eventually(t, func() bool { _, err := os.Stat(ready); return err == nil }, 5*time.Second, 10*time.Millisecond)
	r := startProxy(t, time.Hour)
	r.assertRunning(t)
	r.complete(t, pidFile(pid))

	r.signals <- syscall.SIGTERM

	assert.Equal(t, 42, r.exitCode(t), "the proxy must forward the signal, not exit with 143")
}

func TestRunPrefersRestoreFailedOverSignal(t *testing.T) {
	// As above: only the signal can wake the wait, so it finds restore-failed.
	watchDirFn = func(string, logr.Logger) (<-chan struct{}, func()) { return nil, func() {} }
	t.Cleanup(func() { watchDirFn = watchDir })

	r := startProxy(t, time.Hour)
	r.assertRunning(t)
	require.NoError(t, os.WriteFile(filepath.Join(r.dir, podcontract.RestoreFailedFile), []byte("failed\n"), 0o644))

	r.signals <- syscall.SIGTERM

	assert.Equal(t, podcontract.RestoreNotRepeatableExitCode, r.exitCode(t), "restore-failed must win over the signal, not exit with 143")
}

// Run forwards whatever arrives on its channel, so what reaches the workload
// is decided by the subscription: a signal missing from ForwardedSignals is
// dropped before Run sees it.
func TestForwardedSignals(t *testing.T) {
	subscribe := func(t *testing.T) <-chan os.Signal {
		t.Helper()
		signals := make(chan os.Signal, 256)
		signal.Notify(signals, ForwardedSignals...)
		t.Cleanup(func() { signal.Stop(signals) })
		return signals
	}

	t.Run("a stop signal other than SIGTERM is delivered", func(t *testing.T) {
		signals := subscribe(t)

		// The official httpd image stops with SIGWINCH.
		require.NoError(t, syscall.Kill(os.Getpid(), syscall.SIGWINCH))

		timeout := time.After(5 * time.Second)
		for {
			select {
			case got := <-signals:
				if got == syscall.SIGWINCH {
					return
				}
			case <-timeout:
				t.Fatal("SIGWINCH sent to the process did not reach the subscription")
			}
		}
	})

	t.Run("signals about the proxy itself are left out", func(t *testing.T) {
		signals := subscribe(t)

		// A child's exit raises SIGCHLD, and the Go runtime preempts busy
		// goroutines with SIGURG.
		require.NoError(t, exec.Command("true").Run())
		busyUntil := time.Now().Add(300 * time.Millisecond)
		for range 4 {
			go func() {
				for time.Now().Before(busyUntil) {
				}
			}()
		}
		time.Sleep(time.Until(busyUntil) + 50*time.Millisecond)

		var got []os.Signal
		for len(signals) > 0 {
			got = append(got, <-signals)
		}
		assert.NotContains(t, got, os.Signal(syscall.SIGCHLD))
		assert.NotContains(t, got, os.Signal(syscall.SIGURG))
	})
}

// coldStartFake stands in for the container's command. A real exec does not
// return, so the fake records what the proxy asked for and returns
// errExecReplaced: the exit code 126 the proxy then reports is only the fake's.
// It replaces execFn and lookPathFn until the test ends.
type coldStartFake struct {
	dir string

	execCalled bool
	execPath   string
	execArgv   []string
	// triggerGone is whether the cold-start file was already removed when exec
	// was called.
	triggerGone bool
	// execErr is what exec returns. It defaults to errExecReplaced.
	execErr error
	// lookErr, if set, is what the lookup returns for every name.
	lookErr error
}

var errExecReplaced = errors.New("exec replaced the process")

func newColdStartFake(t *testing.T) *coldStartFake {
	t.Helper()
	f := &coldStartFake{dir: t.TempDir()}
	originalExec, originalLookPath := execFn, lookPathFn
	t.Cleanup(func() { execFn, lookPathFn = originalExec, originalLookPath })
	lookPathFn = func(file string) (string, error) {
		if f.lookErr != nil {
			return "", f.lookErr
		}
		if file == "server" || file == "/usr/bin/server" {
			return "/usr/bin/server", nil
		}
		return "", exec.ErrNotFound
	}
	execFn = func(path string, argv, _ []string) error {
		f.execCalled, f.execPath, f.execArgv = true, path, argv
		_, err := os.Stat(filepath.Join(f.dir, podcontract.ColdStartFile))
		f.triggerGone = os.IsNotExist(err)
		if f.execErr != nil {
			return f.execErr
		}
		return errExecReplaced
	}
	return f
}

// run calls Run directly, for a request that is already there at start.
func (f *coldStartFake) run(t *testing.T, args []string) int {
	t.Helper()
	return Run(Config{SentinelDir: f.dir, Args: args, ProcRoot: "/proc", PollInterval: time.Hour, Log: testr.New(t)})
}

func (f *coldStartFake) requestColdStart(t *testing.T) {
	t.Helper()
	// Publish the way the agent does: write a temp file, then rename it.
	tmp := filepath.Join(f.dir, ".cold-start.tmp")
	require.NoError(t, os.WriteFile(tmp, nil, 0o644))
	require.NoError(t, os.Rename(tmp, filepath.Join(f.dir, podcontract.ColdStartFile)))
}

func TestRunColdStartAtStart(t *testing.T) {
	for name, tc := range map[string]struct {
		args     []string
		wantArgv []string
	}{
		"command":                 {args: []string{"--", "server"}, wantArgv: []string{"server"}},
		"command and arguments":   {args: []string{"--", "server", "--port", "8000"}, wantArgv: []string{"server", "--port", "8000"}},
		"a path":                  {args: []string{"--", "/usr/bin/server", "-v"}, wantArgv: []string{"/usr/bin/server", "-v"}},
		"later -- is not special": {args: []string{"--", "server", "--", "--x"}, wantArgv: []string{"server", "--", "--x"}},
		"empty argument":          {args: []string{"--", "server", ""}, wantArgv: []string{"server", ""}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newColdStartFake(t)
			f.requestColdStart(t)

			code := f.run(t, tc.args)

			assert.True(t, f.execCalled)
			assert.Equal(t, "/usr/bin/server", f.execPath)
			assert.Equal(t, tc.wantArgv, f.execArgv)
			assert.True(t, f.triggerGone, "the cold-start file must be removed before the command runs")
			assert.Equal(t, podcontract.ColdStartExecFailedExitCode, code, "only the fake's exec returns")
		})
	}
}

// The request wins over restore results an earlier container left behind, and
// those results are not touched.
func TestRunColdStartWinsOverRestoreFiles(t *testing.T) {
	for _, name := range []string{podcontract.RestoreCompleteFile, podcontract.RestoreFailedFile} {
		t.Run(name, func(t *testing.T) {
			f := newColdStartFake(t)
			stale := filepath.Join(f.dir, name)
			require.NoError(t, os.WriteFile(stale, []byte("pid=1\n"), 0o644))
			f.requestColdStart(t)

			f.run(t, []string{"--", "server"})

			assert.True(t, f.execCalled)
			assert.FileExists(t, stale, "the proxy must never delete a restore result file")
		})
	}
}

func TestRunColdStartWhileWaiting(t *testing.T) {
	f := newColdStartFake(t)
	// An hour-long poll means only the inotify watch can wake the proxy.
	r := startProxyIn(t, f.dir, time.Hour, "--", "server", "--port", "8000")
	r.assertRunning(t)

	f.requestColdStart(t)

	assert.Equal(t, podcontract.ColdStartExecFailedExitCode, r.exitCode(t), "only the fake's exec returns")
	assert.True(t, f.execCalled)
	assert.Equal(t, []string{"server", "--port", "8000"}, f.execArgv)
	assert.True(t, f.triggerGone)
}

func TestRunColdStartExitCodes(t *testing.T) {
	for name, tc := range map[string]struct {
		args    []string
		execErr error
		lookErr error
		want    int
		// wantExec is whether the command was found and exec was tried.
		wantExec bool
	}{
		"no arguments":             {args: nil, want: podcontract.RestoreProxyErrorExitCode},
		"-- and no command":        {args: []string{"--"}, want: podcontract.RestoreProxyErrorExitCode},
		"arguments without the --": {args: []string{"server"}, want: podcontract.RestoreProxyErrorExitCode},
		"command not on PATH":      {args: []string{"--", "missing"}, want: podcontract.ColdStartCommandNotFoundExitCode},
		// exec.LookPath reports a missing path with a "/" as the stat error,
		// not as exec.ErrNotFound.
		"path that does not exist":                     {args: []string{"--", "/no/such/command"}, lookErr: &exec.Error{Name: "/no/such/command", Err: fs.ErrNotExist}, want: podcontract.ColdStartCommandNotFoundExitCode},
		"path that is not executable":                  {args: []string{"--", "/etc/passwd"}, lookErr: &exec.Error{Name: "/etc/passwd", Err: fs.ErrPermission}, want: podcontract.ColdStartExecFailedExitCode},
		"found only relative to the working directory": {args: []string{"--", "server"}, lookErr: &exec.Error{Name: "server", Err: exec.ErrDot}, want: podcontract.ColdStartExecFailedExitCode},
		"exec fails": {args: []string{"--", "server"}, execErr: syscall.EACCES, want: podcontract.ColdStartExecFailedExitCode, wantExec: true},
	} {
		t.Run(name, func(t *testing.T) {
			f := newColdStartFake(t)
			f.execErr, f.lookErr = tc.execErr, tc.lookErr
			f.requestColdStart(t)

			code := f.run(t, tc.args)

			assert.Equal(t, tc.want, code)
			// Whatever went wrong, a restarted container must not find the request.
			assert.NoFileExists(t, filepath.Join(f.dir, podcontract.ColdStartFile))
			assert.Equal(t, tc.wantExec, f.execCalled)
		})
	}
}

func TestRunColdStartDoesNotRunWhenTheRequestCannotBeRemoved(t *testing.T) {
	f := newColdStartFake(t)
	// A directory with something in it exists, but cannot be removed.
	trigger := filepath.Join(f.dir, podcontract.ColdStartFile)
	require.NoError(t, os.MkdirAll(filepath.Join(trigger, "child"), 0o755))

	code := f.run(t, []string{"--", "server"})

	assert.Equal(t, podcontract.RestoreProxyErrorExitCode, code)
	assert.False(t, f.execCalled, "a request that cannot be removed would run the command again on every restart")
}

// SIGTERM and a cold-start request can arrive together. The container is being
// stopped, so the command is not started, and the request is still consumed.
func TestRunColdStartLosesToSignal(t *testing.T) {
	// No inotify and an hour-long poll: only the signal can wake the wait, so
	// it always finds the request already on disk.
	watchDirFn = func(string, logr.Logger) (<-chan struct{}, func()) { return nil, func() {} }
	t.Cleanup(func() { watchDirFn = watchDir })

	f := newColdStartFake(t)
	r := startProxyIn(t, f.dir, time.Hour, "--", "server")
	r.assertRunning(t)
	f.requestColdStart(t)

	r.signals <- syscall.SIGTERM

	assert.Equal(t, 128+int(syscall.SIGTERM), r.exitCode(t))
	assert.False(t, f.execCalled)
	assert.NoFileExists(t, filepath.Join(f.dir, podcontract.ColdStartFile))
}

// The tests above replace exec. This one starts the test binary as the proxy,
// so the real syscall.Exec and exec.LookPath run. What a fake cannot show is how
// the operating system answers for a command that is missing, cannot be run, or
// is not a program, and that the command really becomes the process.
func TestRunColdStartRealExec(t *testing.T) {
	scratch := t.TempDir()
	notExecutable := filepath.Join(scratch, "not-executable")
	require.NoError(t, os.WriteFile(notExecutable, []byte("#!/bin/sh\necho no\n"), 0o644))
	notAProgram := filepath.Join(scratch, "not-a-program")
	require.NoError(t, os.WriteFile(notAProgram, []byte("plain text, no shebang\n"), 0o755))

	for name, tc := range map[string]struct {
		command    []string
		wantCode   int
		wantOutput string
	}{
		"command and arguments":                 {command: []string{"sh", "-c", `echo "ran $0 $1"; exit 7`, "a", "b"}, wantCode: 7, wantOutput: "ran a b"},
		"the environment":                       {command: []string{"sh", "-c", `echo "$` + helperValueEnv + `"`}, wantOutput: "from-the-pod"},
		"not on PATH":                           {command: []string{"no-such-command-for-the-proxy-test"}, wantCode: podcontract.ColdStartCommandNotFoundExitCode},
		"path that does not exist":              {command: []string{"/no/such/command"}, wantCode: podcontract.ColdStartCommandNotFoundExitCode},
		"file that is not executable":           {command: []string{notExecutable}, wantCode: podcontract.ColdStartExecFailedExitCode},
		"a directory":                           {command: []string{scratch}, wantCode: podcontract.ColdStartExecFailedExitCode},
		"executable file that is not a program": {command: []string{notAProgram}, wantCode: podcontract.ColdStartExecFailedExitCode},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, podcontract.ColdStartFile), nil, 0o644))
			// The first "--" ends the test binary's own flags; the second is the
			// proxy's, before the container's command.
			args := append([]string{"-test.run=^TestHelperProcess$", "--", "--"}, tc.command...)
			cmd := exec.Command(os.Args[0], args...)
			cmd.Env = append(os.Environ(), helperDirEnv+"="+dir, helperValueEnv+"=from-the-pod")

			out, err := cmd.CombinedOutput()

			code := 0
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) {
				code = exitErr.ExitCode()
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantCode, code, string(out))
			assert.Contains(t, string(out), tc.wantOutput)
			assert.NoFileExists(t, filepath.Join(dir, podcontract.ColdStartFile))
		})
	}
}

const (
	helperDirEnv   = "RESTORE_PROXY_TEST_HELPER_DIR"
	helperValueEnv = "RESTORE_PROXY_TEST_VALUE"
)

// TestHelperProcess is the proxy that TestRunColdStartRealExec starts. It is
// not a test of its own, and skips unless that test started it.
func TestHelperProcess(t *testing.T) {
	dir := os.Getenv(helperDirEnv)
	if dir == "" {
		t.Skip("only runs as the process TestRunColdStartRealExec starts")
	}
	os.Exit(Run(Config{SentinelDir: dir, Args: flag.Args(), ProcRoot: "/proc", PollInterval: time.Hour, Log: logr.Discard()}))
}

func TestContainerCommand(t *testing.T) {
	for name, tc := range map[string]struct {
		args []string
		want []string
	}{
		"none":                  {args: nil, want: nil},
		"only the --":           {args: []string{"--"}, want: []string{}},
		"command and arguments": {args: []string{"--", "a", "b"}, want: []string{"a", "b"}},
		"no --":                 {args: []string{"a", "b"}, want: nil},
		"a flag first":          {args: []string{"--x", "--", "a"}, want: nil},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, containerCommand(tc.args))
		})
	}
}

func TestRunProxyErrors(t *testing.T) {
	for name, contents := range map[string]string{
		"malformed":   "done\n",
		"missing pid": "future=1\n",
		"not a child": pidFile(os.Getppid()),
	} {
		t.Run(name, func(t *testing.T) {
			r := startProxy(t, time.Hour)
			r.assertRunning(t)
			r.complete(t, contents)
			assert.Equal(t, podcontract.RestoreProxyErrorExitCode, r.exitCode(t))
		})
	}
}

func TestWaitForPidCleansUpOtherChildren(t *testing.T) {
	other := startChild(t, "exit 3")
	target := startChild(t, "sleep 0.3; exit 5")

	r := waitForPid(target)

	require.NoError(t, r.err)
	assert.Equal(t, 5, exitCode(r.status))
	var status unix.WaitStatus
	_, err := unix.Wait4(other, &status, unix.WNOHANG, nil)
	assert.ErrorIs(t, err, unix.ECHILD, "the other child should already be cleaned up")
}

func TestExitCode(t *testing.T) {
	for name, tc := range map[string]struct {
		status unix.WaitStatus
		want   int
	}{
		"success":   {status: 0, want: 0},
		"exit 1":    {status: 1 << 8, want: 1},
		"exit 255":  {status: 255 << 8, want: 255},
		"SIGKILL":   {status: unix.WaitStatus(syscall.SIGKILL), want: 137},
		"SIGTERM":   {status: unix.WaitStatus(syscall.SIGTERM), want: 143},
		"stopped":   {status: unix.WaitStatus(syscall.SIGSTOP)<<8 | 0x7f, want: podcontract.RestoreProxyErrorExitCode},
		"core dump": {status: unix.WaitStatus(syscall.SIGSEGV) | 0x80, want: 128 + int(syscall.SIGSEGV)},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, exitCode(tc.status))
		})
	}
}

func TestReadCmdline(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "42"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(root, "42", "cmdline"), []byte("python\x00-m\x00server\x00"), 0o644))

	assert.Equal(t, "python -m server", readCmdline(root, 42))
	assert.Contains(t, readCmdline(root, 7), "unreadable")
}
