// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package storageprobe

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
)

// pvcSteps runs the file system steps of a PVC check. Tests replace it.
var pvcSteps = runPVCSteps

// inFlight holds the claims whose steps have not returned, keyed by mount path
// and base path, so a hung mount is checked by one goroutine at a time.
var inFlight sync.Map

// checkPVC runs the file system steps in a goroutine, because a hung mount
// blocks them without a way to interrupt, and returns when the context ends.
func checkPVC(ctx context.Context, clusterID string, store PVC) error {
	if slices.Contains(strings.Split(store.BasePath, "/"), "..") {
		return &Failure{Err: fmt.Errorf("base path %q leaves the claim", store.BasePath)}
	}
	if err := ctx.Err(); err != nil {
		return &Failure{Step: StepWrite, Err: err}
	}
	key := store.MountPath + "\x00" + store.BasePath
	if _, busy := inFlight.LoadOrStore(key, struct{}{}); busy {
		return &Failure{Err: fmt.Errorf("a previous check of the claim has not returned")}
	}
	steps := pvcSteps
	done := make(chan error, 1)
	go func() {
		defer inFlight.Delete(key)
		done <- steps(clusterID, store)
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return &Failure{Err: fmt.Errorf("the claim did not answer: %w", ctx.Err())}
	}
}

// runPVCSteps runs every step through a handle confined to the claim, so a
// symbolic link in the claim cannot send a write outside it. The test file is
// removed on every exit after it was written.
func runPVCSteps(clusterID string, store PVC) error {
	base := path.Clean("/" + store.BasePath)
	directory := filepath.Join(filepath.FromSlash(strings.TrimPrefix(base, "/")), artifactsDirectory)
	file := filepath.Join(directory, accessCheckName(clusterID))

	claim, err := os.OpenRoot(store.MountPath)
	if err != nil {
		return &Failure{Step: StepWrite, Err: err}
	}
	defer func() { _ = claim.Close() }()
	if err := claim.MkdirAll(directory, 0o755); err != nil {
		return &Failure{Step: StepWrite, Err: err}
	}
	if err := removeStaleAccessCheck(claim, file); err != nil {
		return &Failure{Step: StepWrite, Err: err}
	}
	if err := writeAccessCheck(claim, file); err != nil {
		return &Failure{Step: StepWrite, Err: err}
	}
	defer func() { _ = claim.Remove(file) }()
	got, err := claim.ReadFile(file)
	if err != nil {
		return &Failure{Step: StepRead, Err: err}
	}
	if !bytes.Equal(got, accessCheckPayload) {
		return &Failure{Step: StepRead, Err: fmt.Errorf("the object read back differs from the one written")}
	}
	entries, err := fs.ReadDir(claim.FS(), filepath.ToSlash(directory))
	if err != nil {
		return &Failure{Step: StepList, Err: err}
	}
	found := false
	for _, entry := range entries {
		if entry.Name() == accessCheckName(clusterID) {
			found = true
			break
		}
	}
	if !found {
		return &Failure{Step: StepList, Err: fmt.Errorf("the object is not in the listing")}
	}
	if err := claim.Remove(file); err != nil {
		return &Failure{Step: StepDelete, Err: err}
	}
	return nil
}

// writeAccessCheck creates the test file. It refuses a name that exists, so
// it does not write through a symbolic link.
func writeAccessCheck(claim *os.Root, file string) error {
	f, err := claim.OpenFile(file, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(accessCheckPayload); err != nil {
		_ = f.Close()
		_ = claim.Remove(file)
		return err
	}
	return f.Close()
}

// removeStaleAccessCheck removes a regular file left by an interrupted check.
// Anything else at that name is left for the write step to refuse.
func removeStaleAccessCheck(claim *os.Root, file string) error {
	info, err := claim.Lstat(file)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return nil
	}
	return claim.Remove(file)
}
