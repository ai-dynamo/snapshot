// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package restorelogs

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	mathrand "math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
)

// Source is the restore a log comes from.
type Source struct {
	ContentUID   string
	PodNamespace string
	PodName      string
	Container    string
}

// Attempt is a restore attempt whose log is to be kept. The log is in the
// placeholder's filesystem, so nsrestore opens it and sends the open file over
// a socket. The agent looks up no path there, which could hang or lead to
// another container, and can still read the log once the container is gone.
// A nil Attempt is one whose log is not kept.
type Attempt struct {
	store     *Store
	log       logr.Logger
	source    Source
	agent     *os.File
	nsrestore *os.File
	ended     bool
}

// endedAttempt is a log that waits for its copy to path in the store.
type endedAttempt struct {
	log  logr.Logger
	src  *os.File
	path string
}

// Begin registers an attempt, which Drain waits for until it ends. It returns
// nil if s is nil, as no logs are kept then.
func (s *Store) Begin(log logr.Logger, source Source) *Attempt {
	if s == nil {
		return nil
	}
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		log.Error(err, "Failed to keep the restore log")
		return nil
	}
	s.attempts.Add(1)
	return &Attempt{
		store: s, log: log, source: source,
		agent:     os.NewFile(uintptr(fds[0]), "restore-log-agent"),
		nsrestore: os.NewFile(uintptr(fds[1]), "restore-log-nsrestore"),
	}
}

// Socket returns the end of the socket that nsrestore passes to Send.
func (a *Attempt) Socket() *os.File {
	if a == nil {
		return nil
	}
	return a.nsrestore
}

// End queues the log that nsrestore sent, if any, and does not wait for its
// copy. Only the first call counts. A log that cannot be kept is reported in
// the agent log and does not change the restore's result.
func (a *Attempt) End(succeeded bool) {
	if a == nil || a.ended {
		return
	}
	a.ended = true
	src, err := a.receive()
	_ = a.agent.Close()
	_ = a.nsrestore.Close()
	switch {
	case err != nil:
		a.log.Error(err, "Failed to keep the restore log")
	case src == nil:
		a.log.Info("No restore log to keep: nsrestore sent none")
	default:
		outcome := "failed"
		if succeeded {
			outcome = "succeeded"
		}
		name := fmt.Sprintf("%s-%s-%s.log", a.source.Container, rand.Text(), outcome)
		path := filepath.Join(a.source.ContentUID, a.source.PodNamespace, a.source.PodName, name)
		select {
		case a.store.waiting <- endedAttempt{log: a.log, src: src, path: path}:
			return
		default:
			_ = src.Close()
			a.log.Info("Warning: restore log not kept", "reason", fmt.Sprintf("%d logs already wait for their copy", maxWaiting))
		}
	}
	a.store.attempts.Add(-1)
}

// receive returns the log that nsrestore sent, or nil if it sent none. It
// does not wait for one.
func (a *Attempt) receive() (*os.File, error) {
	control := make([]byte, unix.CmsgSpace(4))
	_, n, _, _, err := unix.Recvmsg(int(a.agent.Fd()), make([]byte, 1), control, unix.MSG_DONTWAIT|unix.MSG_CMSG_CLOEXEC)
	if errors.Is(err, unix.EAGAIN) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("receive the restore log: %w", err)
	}
	messages, err := unix.ParseSocketControlMessage(control[:n])
	if err != nil {
		return nil, fmt.Errorf("receive the restore log: %w", err)
	}
	for _, message := range messages {
		if fds, err := unix.ParseUnixRights(&message); err == nil && len(fds) == 1 {
			return os.NewFile(uintptr(fds[0]), "restore-log"), nil
		}
	}
	return nil, errors.New("receive the restore log: the message holds no file")
}

var sentName = regexp.MustCompile(`^restore-[0-9]{10}\.log$`)

// ValidName reports whether name is one that Send can return.
func ValidName(name string) bool {
	return sentName.MatchString(name)
}

// Exclusions returns tar exclusions for the logs that Send created in workDir,
// a path in the container with no symlinks, as found in the container's overlay
// upper directory. Only regular files with a name that Send returns are
// excluded, each by its exact path, so a directory with such a name stays in
// the checkpoint. Wildcards in workDir are escaped, so that they match only
// themselves. The directory is not looked for through a symlink in upperDir,
// as tar does not archive anything there.
func Exclusions(upperDir, workDir string) ([]string, error) {
	dir := upperDir
	for part := range strings.SplitSeq(strings.TrimPrefix(filepath.Clean(workDir), "/"), "/") {
		if part == "" {
			continue
		}
		dir = filepath.Join(dir, part)
		info, err := os.Lstat(dir)
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, nil
		}
	}
	file, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var exclusions []string
	for {
		entries, err := file.ReadDir(128)
		for _, entry := range entries {
			if !entry.Type().IsRegular() || !ValidName(entry.Name()) {
				continue
			}
			if len(exclusions) == maxExclusions {
				return nil, fmt.Errorf("%s holds more than %d regular files with restore log names", workDir, maxExclusions)
			}
			exclusions = append(exclusions, filepath.Join(globEscaper.Replace(workDir), entry.Name()))
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	slices.Sort(exclusions)
	return exclusions, nil
}

// maxExclusions bounds the tar arguments that Exclusions returns. A restore
// leaves one log in the container it restores.
const maxExclusions = 100

var globEscaper = strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`, `]`, `\]`)

// Send creates a file in workDir for CRIU to write its log to, sends it to the
// agent over socket, and returns its name. The file is new for each attempt,
// as restores can share a work directory.
func Send(socket *os.File, workDir string) (string, error) {
	if workDir == "" {
		return "", errors.New("the snapshot was taken without config.criu.workDir, so CRIU writes the log next to the checkpoint images")
	}
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		return "", err
	}
	file, err := createLog(workDir)
	if err != nil {
		return "", err
	}
	defer file.Close()
	if err := unix.Sendmsg(int(socket.Fd()), []byte{0}, unix.UnixRights(int(file.Fd())), nil, 0); err != nil {
		_ = os.Remove(file.Name())
		return "", fmt.Errorf("send the restore log: %w", err)
	}
	return filepath.Base(file.Name()), nil
}

// createLog creates a file with a new name in workDir, restore-<number>.log,
// where the number has ten digits. Like os.CreateTemp, it keeps workDir as it
// is, as CRIU opens that path.
func createLog(workDir string) (*os.File, error) {
	dir := strings.TrimSuffix(workDir, string(os.PathSeparator)) + string(os.PathSeparator)
	for range 10000 {
		name := fmt.Sprintf("restore-%010d.log", mathrand.Uint32())
		file, err := os.OpenFile(dir+name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if !errors.Is(err, fs.ErrExist) {
			return file, err
		}
	}
	return nil, fmt.Errorf("no free restore log name in %s", workDir)
}
