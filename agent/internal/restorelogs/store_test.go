// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package restorelogs

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// logPath is the path in the store of a log of pod.
func logPath(pod string) string {
	return filepath.Join("content", "ns", pod, "main-"+strings.Repeat("A", 26)+"-failed.log")
}

// save keeps a log of pod that is age old.
func save(t *testing.T, store *Store, pod, contents string, age time.Duration) {
	t.Helper()
	require.NoError(t, store.save(strings.NewReader(contents), int64(len(contents)), logPath(pod)))
	when := time.Now().Add(-age)
	require.NoError(t, os.Chtimes(filepath.Join(store.dir, logPath(pod)), when, when))
}

// files returns the files under dir, with their contents.
func files(t *testing.T, dir string) map[string]string {
	t.Helper()
	found := map[string]string{}
	require.NoError(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.Type().IsRegular() {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		found[rel] = string(data)
		return err
	}))
	return found
}

// end runs one attempt to its end, with contents as what CRIU wrote. The
// container's filesystem is gone by then.
func end(t *testing.T, store *Store, log logr.Logger, pod, contents string, succeeded bool) {
	t.Helper()
	attempt := store.Begin(log, Source{ContentUID: "content", PodNamespace: "ns", PodName: pod, Container: "main"})
	workDir := filepath.Join(t.TempDir(), "criu-work")
	name, err := Send(attempt.Socket(), workDir)
	require.NoError(t, err)
	require.True(t, ValidName(name), name)
	require.NoError(t, os.WriteFile(filepath.Join(workDir, name), []byte(contents), 0o600))
	require.NoError(t, os.RemoveAll(workDir))
	attempt.End(succeeded)
}

func drain(t *testing.T, store *Store) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, store.Drain(ctx))
}

func TestStoreKeepsTheLogUnderThePod(t *testing.T) {
	dir := t.TempDir()
	store := New(dir, 1024, 10)
	go store.Run(testr.New(t))

	end(t, store, testr.New(t), "good.v1", "restored\n", true)
	end(t, store, testr.New(t), "bad", "Error (criu/x.c:1): no\n", false)
	end(t, store, testr.New(t), "empty", "", false)
	drain(t, store)

	kept := files(t, dir)
	require.Len(t, kept, 2)
	for path, contents := range kept {
		want, outcome := "restored\n", "succeeded"
		if filepath.Dir(path) != "content/ns/good.v1" {
			want, outcome = "Error (criu/x.c:1): no\n", "failed"
			assert.Equal(t, "content/ns/bad", filepath.Dir(path))
		}
		assert.Equal(t, want, contents)
		assert.Regexp(t, logName, filepath.Base(path))
		assert.Regexp(t, "^main-.*-"+outcome+`\.log$`, filepath.Base(path))
		info, err := os.Stat(filepath.Join(dir, path))
		require.NoError(t, err)
		assert.Equal(t, fs.FileMode(0o600), info.Mode().Perm())
	}
}

func TestSaveRemovesTheOldestLogsToFit(t *testing.T) {
	for name, tc := range map[string]struct {
		maxBytes int64
		maxFiles int
		size     int
		want     []string
	}{
		"room for all":         {maxBytes: 40, maxFiles: 4, size: 10, want: []string{"old", "older", "oldest", "new"}},
		"one file too many":    {maxBytes: 1024, maxFiles: 3, size: 10, want: []string{"old", "older", "new"}},
		"one byte too many":    {maxBytes: 39, maxFiles: 10, size: 10, want: []string{"old", "older", "new"}},
		"room only for itself": {maxBytes: 39, maxFiles: 10, size: 39, want: []string{"new"}},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			seed := New(dir, 1024, 10)
			save(t, seed, "older", strings.Repeat("x", 10), 2*time.Hour)
			save(t, seed, "oldest", strings.Repeat("x", 10), 3*time.Hour)
			save(t, seed, "old", strings.Repeat("x", 10), time.Hour)

			save(t, New(dir, tc.maxBytes, tc.maxFiles), "new", strings.Repeat("x", tc.size), 0)

			var pods []string
			for path := range files(t, dir) {
				pods = append(pods, filepath.Base(filepath.Dir(path)))
			}
			assert.ElementsMatch(t, tc.want, pods)
			entries, err := os.ReadDir(filepath.Join(dir, "content", "ns"))
			require.NoError(t, err)
			assert.Len(t, entries, len(tc.want), "the directories of a removed log go with it")
		})
	}
}

// onRead calls itself before a log is read.
type onRead func()

func (f onRead) Read([]byte) (int, error) { f(); return 0, io.EOF }

func TestSaveMakesRoomBeforeItCopies(t *testing.T) {
	dir := t.TempDir()
	store := New(dir, 100, 10)
	save(t, store, "old", strings.Repeat("x", 60), time.Hour)
	read := false

	err := store.save(onRead(func() {
		read = true
		assert.NotContains(t, files(t, dir), logPath("old"))
	}), 60, logPath("new"))

	require.ErrorIs(t, err, io.EOF, "part of a log is not kept as the whole")
	assert.True(t, read)
	assert.Empty(t, files(t, dir), "a failed copy leaves nothing behind")
}

func TestLogLargerThanTheLimitIsSkippedWithAWarning(t *testing.T) {
	dir := t.TempDir()
	store := New(dir, 100, 10)
	save(t, store, "old", strings.Repeat("x", 60), time.Hour)
	go store.Run(testr.New(t))
	var logged []string

	end(t, store, funcr.New(func(_, args string) { logged = append(logged, args) }, funcr.Options{}),
		"new", strings.Repeat("x", 101), true)
	drain(t, store)

	assert.Equal(t, map[string]string{logPath("old"): strings.Repeat("x", 60)}, files(t, dir))
	require.Len(t, logged, 1)
	assert.Contains(t, logged[0], "Warning: restore log not kept")
}

// An agent can stop during a copy, and start again with lower limits.
func TestRunFirstCleansWhatAnEarlierAgentLeft(t *testing.T) {
	dir := t.TempDir()
	seed := New(dir, 1024, 10)
	save(t, seed, "old", "old\n", time.Hour)
	save(t, seed, "new", "new\n", 0)
	require.NoError(t, os.WriteFile(filepath.Join(dir, partialName), []byte("part"), 0o600))
	store := New(dir, 1024, 1)

	go store.Run(testr.New(t))
	// An empty log is not kept, so it makes no room itself.
	end(t, store, testr.New(t), "empty", "", false)
	drain(t, store)

	assert.Equal(t, map[string]string{logPath("new"): "new\n"}, files(t, dir))
}

// Several installations can share a node, and by default also the directory.
func TestStoreWaitsForAnotherAgentToLeaveTheDirectory(t *testing.T) {
	dir := t.TempDir()
	partial := filepath.Join(dir, partialName)
	require.NoError(t, os.WriteFile(partial, []byte("the other agent's"), 0o600))
	other, err := os.Open(dir)
	require.NoError(t, err)
	defer other.Close()
	require.NoError(t, unix.Flock(int(other.Fd()), unix.LOCK_EX))
	store := New(dir, 1024, 10)
	logged := make(chan string, 10)
	go store.Run(funcr.New(func(_, args string) { logged <- args }, funcr.Options{}))
	end(t, store, testr.New(t), "pod", "log\n", true)

	select {
	case line := <-logged:
		assert.Contains(t, line, "config.restore.preserveLogs.path")
	case <-time.After(10 * time.Second):
		t.Fatal("the agent did not report that the directory is in use")
	}
	assert.Equal(t, map[string]string{partialName: "the other agent's"}, files(t, dir))

	require.NoError(t, os.Remove(partial))
	require.NoError(t, other.Close())
	waitForKeptLogs(t, dir, "pod", 1)
	drain(t, store)
	assert.Len(t, files(t, dir), 1)
}

// A shutdown does not wait for logs that cannot be copied before it.
func TestDrainDoesNotWaitWhileAnotherAgentHoldsTheDirectory(t *testing.T) {
	dir := t.TempDir()
	other, err := os.Open(dir)
	require.NoError(t, err)
	defer other.Close()
	require.NoError(t, unix.Flock(int(other.Fd()), unix.LOCK_EX))
	store := New(dir, 1024, 10)
	go store.Run(logr.Discard())
	end(t, store, logr.Discard(), "pod", "log\n", true)
	require.Eventually(t, store.locking.Load, 10*time.Second, 10*time.Millisecond)

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, store.Drain(ctx))
	assert.Empty(t, files(t, dir))

	// The agent copies the log once the directory is free.
	require.NoError(t, other.Close())
	waitForKeptLogs(t, dir, "pod", 1)
}

// waitForKeptLogs waits until n logs of pod are in the store under dir. A log
// appears there only once its copy is complete.
func waitForKeptLogs(t *testing.T, dir, pod string, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		entries, _ := os.ReadDir(filepath.Join(dir, "content", "ns", pod))
		return len(entries) == n
	}, 10*time.Second, 20*time.Millisecond)
}

func TestStoreKeepsNoLogWithoutItsLock(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "restore-logs")
	store := New(dir, 1024, 10)
	go store.Run(logr.Discard())
	end(t, store, logr.Discard(), "pod", "log\n", true)
	drain(t, store)

	// The directory is back, but the agent could not lock it when it started.
	require.NoError(t, os.Mkdir(dir, 0o700))
	end(t, store, testr.New(t), "pod", "log\n", true)
	drain(t, store)

	assert.Len(t, files(t, dir), 1)
	other, err := os.Open(dir)
	require.NoError(t, err)
	defer other.Close()
	require.ErrorIs(t, unix.Flock(int(other.Fd()), unix.LOCK_EX|unix.LOCK_NB), unix.EWOULDBLOCK)
}

// Each waiting log is an open file in the agent, so a copy that hangs must not
// let them add up.
func TestLogsBeyondTheQueueAreSkipped(t *testing.T) {
	dir := t.TempDir()
	store := New(dir, 1<<20, 2*maxWaiting)
	var logged []string
	log := funcr.New(func(_, args string) { logged = append(logged, args) }, funcr.Options{})
	for range maxWaiting {
		end(t, store, logr.Discard(), "pod", "log\n", false)
	}
	open := openFiles(t)

	end(t, store, log, "late", "log\n", false)

	assert.Equal(t, open, openFiles(t))
	require.Len(t, logged, 1)
	assert.Contains(t, logged[0], "Warning: restore log not kept")
	go store.Run(testr.New(t))
	drain(t, store)
	assert.Len(t, files(t, dir), maxWaiting)
}

func openFiles(t *testing.T) int {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	require.NoError(t, err)
	return len(entries)
}

func TestDrainWaitsForAttemptsToEnd(t *testing.T) {
	dir := t.TempDir()
	store := New(dir, 1024, 10)
	go store.Run(testr.New(t))
	attempt := store.Begin(testr.New(t), Source{ContentUID: "content", PodNamespace: "ns", PodName: "pod", Container: "main"})
	workDir := t.TempDir()
	name, err := Send(attempt.Socket(), workDir)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(workDir, name), []byte("log\n"), 0o600))

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, store.Drain(ctx), context.DeadlineExceeded)

	attempt.End(true)
	attempt.End(false)
	drain(t, store)
	assert.Len(t, files(t, dir), 1, "only the first End counts")
}

func TestAttemptWithoutALog(t *testing.T) {
	var off *Store
	attempt := off.Begin(testr.New(t), Source{})
	assert.Nil(t, attempt.Socket())
	attempt.End(true)

	store := New(t.TempDir(), 1024, 10)
	attempt = store.Begin(testr.New(t), Source{})
	_, err := Send(attempt.Socket(), "")
	require.ErrorContains(t, err, "config.criu.workDir")
	attempt.End(false)
	drain(t, store)
}

func TestTheStoreRemovesOnlyItsOwnLogs(t *testing.T) {
	dir, outside := t.TempDir(), t.TempDir()
	name := filepath.Base(logPath("pod"))
	// A log elsewhere that a link in the store leads to, and files that differ
	// from a log in name, depth or type.
	require.NoError(t, os.WriteFile(filepath.Join(outside, name), []byte("outside"), 0o600))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "content", "ns", "pod", "deeper"), 0o700))
	require.NoError(t, os.Symlink(outside, filepath.Join(dir, "content", "ns", "link")))
	require.NoError(t, os.Symlink(filepath.Join(outside, name), filepath.Join(dir, logPath("pod"))))
	others := map[string]string{
		name:                            "",
		"content/ns/pod/notes.log":      "",
		"content/ns/pod/deeper/" + name: "",
	}
	for path := range others {
		require.NoError(t, os.WriteFile(filepath.Join(dir, path), nil, 0o600))
	}
	store := New(dir, 1024, 1)
	save(t, store, "old", "old\n", time.Hour)

	save(t, store, "new", "new\n", 0)

	others[logPath("new")] = "new\n"
	assert.Equal(t, others, files(t, dir))
	assert.Equal(t, map[string]string{name: "outside"}, files(t, outside))
}

func TestSaveStaysInTheDirectory(t *testing.T) {
	dir, outside := t.TempDir(), t.TempDir()
	require.NoError(t, os.Symlink(outside, filepath.Join(dir, "content")))

	require.Error(t, New(dir, 1024, 10).save(strings.NewReader("log\n"), 4, logPath("pod")))

	assert.Empty(t, files(t, outside))
	assert.Empty(t, files(t, dir))
}

func TestSaveAddsNoLogWhenAnOldOneCannotBeRemoved(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can remove a file from a read-only directory")
	}
	dir := t.TempDir()
	store := New(dir, 1024, 1)
	save(t, store, "old", "old\n", time.Hour)
	podDir := filepath.Join(dir, filepath.Dir(logPath("old")))
	require.NoError(t, os.Chmod(podDir, 0o500))
	t.Cleanup(func() { _ = os.Chmod(podDir, 0o700) })

	require.ErrorIs(t, store.save(strings.NewReader("new\n"), 4, logPath("new")), fs.ErrPermission)

	assert.Equal(t, map[string]string{logPath("old"): "old\n"}, files(t, dir))
}

func TestExclusionsLeaveTooManyLogsIn(t *testing.T) {
	upperDir := t.TempDir()
	dir := filepath.Join(upperDir, "var", "criu-work")
	require.NoError(t, os.MkdirAll(dir, 0o755))
	for i := range maxExclusions + 1 {
		require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("restore-%010d.log", i)), nil, 0o600))
	}
	exclusions, err := Exclusions(upperDir, "/var/criu-work")
	require.ErrorContains(t, err, "more than 100 regular files")
	assert.Nil(t, exclusions)

	require.NoError(t, os.Remove(filepath.Join(dir, "restore-0000000000.log")))
	exclusions, err = Exclusions(upperDir, "/var/criu-work")
	require.NoError(t, err)
	assert.Len(t, exclusions, maxExclusions)
}

func TestExclusionsCoverOnlyTheLogsSendCreates(t *testing.T) {
	upperDir := t.TempDir()
	const workDir = "/var/criu[1]"
	dir := filepath.Join(upperDir, workDir)
	// Names that Send could return, but not on a regular file. Send skips them.
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "restore-0000000001.log", "data"), 0o755))
	for _, other := range []string{"restore.log", "restore-audit.log", "restore-2026-debug.log", "restore-1.log"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, other), nil, 0o600))
	}
	require.NoError(t, os.Symlink("restore.log", filepath.Join(dir, "restore-0000000002.log")))
	attempt := New(t.TempDir(), 1024, 10).Begin(logr.Discard(), Source{})
	defer attempt.End(false)
	name, err := Send(attempt.Socket(), dir)
	require.NoError(t, err)

	exclusions, err := Exclusions(upperDir, workDir)
	require.NoError(t, err)
	require.Equal(t, []string{`/var/criu\[1\]/` + name}, exclusions)
	for path, want := range map[string]bool{
		filepath.Join(workDir, name):      true,
		filepath.Join("/var/criu1", name): false,
	} {
		matched, err := filepath.Match(exclusions[0], path)
		require.NoError(t, err)
		assert.Equal(t, want, matched, path)
	}

	exclusions, err = Exclusions(upperDir, "/var/criu-work")
	require.NoError(t, err)
	assert.Empty(t, exclusions, "a work directory missing from the upper directory")

	require.NoError(t, os.Symlink("criu[1]", filepath.Join(upperDir, "var", "link")))
	exclusions, err = Exclusions(upperDir, "/var/link")
	require.NoError(t, err)
	assert.Empty(t, exclusions, "a work directory behind a symlink, which tar does not follow")
}
