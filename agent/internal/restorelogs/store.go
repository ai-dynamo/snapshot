// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package restorelogs keeps copies of restore logs in a directory on the node,
// within a limit on their total size and their number.
package restorelogs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
	"k8s.io/apimachinery/pkg/util/wait"
)

const (
	// logDepth is how many directories a log is below the store's directory.
	logDepth = 3
	// partialName is the copy being made, of which there is one at a time.
	partialName = ".restore-log.partial"
	// maxWaiting is how many logs can wait for their copy. Each is an open file.
	maxWaiting = 32
)

// logName is the destination container, a random ID and the outcome. The store
// counts and removes only files with such a name, so it leaves alone anything
// else in its directory.
var logName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?-[A-Z2-7]{26}-(succeeded|failed)\.log$`)

// Store keeps restore logs under dir, as
// <content UID>/<Pod namespace>/<Pod name>/<container>-<ID>-<outcome>.log.
// Only Run changes the directory. It goes through an os.Root, so a link in the
// directory cannot make it write or remove a file elsewhere.
type Store struct {
	dir      string
	maxBytes int64
	maxFiles int
	waiting  chan endedAttempt
	// lock keeps the agents of other installations on the node out of dir
	// until this agent exits.
	lock *os.File
	// locking is set while Run waits for another agent to release dir.
	locking atomic.Bool
	// attempts counts those that have not ended or whose log is still to copy.
	attempts atomic.Int32
}

func New(dir string, maxBytes int64, maxFiles int) *Store {
	return &Store{dir: dir, maxBytes: maxBytes, maxFiles: maxFiles, waiting: make(chan endedAttempt, maxWaiting)}
}

// Run copies the logs of ended attempts, one at a time, and does not return.
func (s *Store) Run(log logr.Logger) {
	err := s.takeLock(log)
	if err == nil {
		err = s.clean()
	}
	if err != nil {
		log.Error(err, "Failed to prepare the restore log directory", "path", s.dir)
	}
	for attempt := range s.waiting {
		s.keep(attempt)
		s.attempts.Add(-1)
	}
}

// Drain waits until every attempt has ended and its log is copied, or until
// ctx ends. It does not wait while another agent holds the directory, as no
// log is copied until then.
func (s *Store) Drain(ctx context.Context) error {
	return wait.PollUntilContextCancel(ctx, 50*time.Millisecond, true, func(context.Context) (bool, error) {
		return s.attempts.Load() == 0 || s.locking.Load(), nil
	})
}

// takeLock locks the directory, unless this agent already holds the lock.
func (s *Store) takeLock(log logr.Logger) error {
	if s.lock != nil {
		return nil
	}
	dir, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	err = unix.Flock(int(dir.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		log.Error(err, "No restore log is kept while another agent uses the directory; "+
			"each installation on a node needs its own config.restore.preserveLogs.path", "path", s.dir)
		s.locking.Store(true)
		err = unix.Flock(int(dir.Fd()), unix.LOCK_EX)
		s.locking.Store(false)
	}
	if err != nil {
		_ = dir.Close()
		return fmt.Errorf("lock %s: %w", s.dir, err)
	}
	s.lock = dir
	return nil
}

// clean removes what an earlier agent left: a partial copy, and the oldest
// logs if the limits are lower now.
func (s *Store) clean() error {
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return s.makeRoom(root, 0, 0)
}

func (s *Store) keep(attempt endedAttempt) {
	defer attempt.src.Close()
	info, err := attempt.src.Stat()
	switch {
	case err != nil:
	case info.Size() == 0:
		attempt.log.Info("No restore log to keep: CRIU wrote none")
		return
	case info.Size() > s.maxBytes:
		attempt.log.Info("Warning: restore log not kept",
			"reason", fmt.Sprintf("it has %d bytes, and the limit for all logs is %d", info.Size(), s.maxBytes))
		return
	default:
		if err = s.takeLock(attempt.log); err == nil {
			err = s.save(attempt.src, info.Size(), attempt.path)
		}
	}
	if err != nil {
		attempt.log.Error(err, "Failed to keep the restore log")
		return
	}
	attempt.log.Info("Kept the restore log", "path", filepath.Join(s.dir, attempt.path))
}

// save copies the first size bytes of src to path. The oldest logs go first,
// so the directory is never over its limits.
func (s *Store) save(src io.Reader, size int64, path string) error {
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := s.makeRoom(root, 1, size); err != nil {
		return err
	}
	partial, err := root.OpenFile(partialName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = io.CopyN(partial, src, size)
	// A write can still fail once it is flushed or the file is closed.
	err = errors.Join(err, partial.Sync(), partial.Close())
	if err == nil {
		err = root.MkdirAll(filepath.Dir(path), 0o700)
	}
	if err == nil {
		err = root.Rename(partialName, path)
	}
	if err != nil {
		_ = root.Remove(partialName)
	}
	return err
}

type savedLog struct {
	path    string
	size    int64
	modTime time.Time
}

// makeRoom removes a partial copy, then the oldest logs until the rest stay
// within both limits with `files` more logs of `bytes` bytes in total.
func (s *Store) makeRoom(root *os.Root, files int, bytes int64) error {
	if err := root.Remove(partialName); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	logs, err := savedLogs(root)
	if err != nil {
		return err
	}
	slices.SortStableFunc(logs, func(a, b savedLog) int { return a.modTime.Compare(b.modTime) })
	files += len(logs)
	for _, log := range logs {
		bytes += log.size
	}
	for _, oldest := range logs {
		if files <= s.maxFiles && bytes <= s.maxBytes {
			break
		}
		if err := root.Remove(oldest.path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("remove old restore log: %w", err)
		}
		files--
		bytes -= oldest.size
		// The log's directories go with it, up to one that is not empty.
		for dir := filepath.Dir(oldest.path); dir != "." && root.Remove(dir) == nil; dir = filepath.Dir(dir) {
		}
	}
	return nil
}

func savedLogs(root *os.Root) ([]savedLog, error) {
	var logs []savedLog
	err := fs.WalkDir(root.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		depth := strings.Count(path, "/")
		if entry.IsDir() && depth == logDepth {
			return fs.SkipDir
		}
		if depth != logDepth || !entry.Type().IsRegular() || !logName.MatchString(entry.Name()) {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		logs = append(logs, savedLog{path: path, size: info.Size(), modTime: info.ModTime()})
		return nil
	})
	return logs, err
}
