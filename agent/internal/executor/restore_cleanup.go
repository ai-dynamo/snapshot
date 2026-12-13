// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-logr/logr"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
)

const failedRestoreTerminationTimeout = 30 * time.Second

func cleanupRestore(ctx context.Context, log logr.Logger, txn *restoreTransaction, cleanup *restoreCleanup, restoreErr error) error {
	defer txn.close()
	if txn.customStorage && txn.open() {
		abortErr, stopErr := txn.abort(ctx)
		if abortErr != nil {
			if restoreErr != nil {
				cleanup.nonRetryable = true
				cleanup.fail(fmt.Errorf("abort PageBroker restore: %w", abortErr))
			} else {
				cleanup.fail(fmt.Errorf("release PageBroker restore: %w", abortErr))
			}
		}
		if stopErr != nil {
			cleanup.fail(fmt.Errorf("terminate failed restore after GPU drain: %w", stopErr))
		}
	}
	cleanup.unmountAll(ctx)
	if !txn.customStorage && txn.open() {
		if err := abortPageBrokerTransaction(txn.broker, txn.id); err != nil {
			if restoreErr != nil {
				cleanup.nonRetryable = true
			}
			cleanup.fail(fmt.Errorf("abort PageBroker restore %q: %w", txn.id, err))
		}
	}
	return restoreOutcome(log, restoreErr, cleanup)
}

func restoreOutcome(log logr.Logger, restoreErr error, cleanup *restoreCleanup) error {
	if cleanup.err != nil {
		log.Error(cleanup.err, "restore cleanup failed")
	}
	if restoreErr == nil {
		if cleanup.err != nil {
			return NewRestoreCleanupError(cleanup.err)
		}
		return nil
	}
	if cleanup.nonRetryable {
		restoreErr = nonRetryable(restoreErr)
	}
	if cleanup.changedContainer {
		restoreErr = &changedContainerError{err: restoreErr}
	}
	return newRestoreFailure(restoreErr, cleanup.err)
}

func releaseRestoreSource(ctx context.Context, log logr.Logger, txn *restoreTransaction, cleanup *restoreCleanup) (commitDuration time.Duration) {
	if !cleanup.unmountSource(ctx) {
		log.Info("skipping PageBroker commit after a failed staging unmount; the transaction will expire", "transaction", txn.id)
		txn.leaveForExpiry()
		return 0
	}
	commitStart := time.Now()
	if err := txn.commit(ctx); err != nil {
		log.Error(err, "failed to commit PageBroker restore")
		cleanup.fail(failStep(StepCommitRestore, err))
	}
	return time.Since(commitStart)
}

type restoreTransaction struct {
	broker        pagebroker.Client
	id            string
	customStorage bool
	attempted     bool
	committed     bool
	gpu           *pagebroker.CustomStorageExecution
	gpuRestored   bool
	terminate     func(context.Context) error
}

func (t *restoreTransaction) open() bool {
	return t.id != "" && t.attempted && !t.committed
}

func (t *restoreTransaction) abort(ctx context.Context) (abortErr, stopErr error) {
	if t.gpu != nil && !t.gpuRestored {
		return abortRestoreTransaction(ctx, t.gpu, t.terminate)
	}
	return abortPageBrokerTransaction(t.broker, t.id), nil
}

func (t *restoreTransaction) commit(ctx context.Context) error {
	if err := t.broker.Commit(ctx, t.id); err != nil {
		return err
	}
	t.committed = true
	return nil
}

func (t *restoreTransaction) leaveForExpiry() {
	t.id = ""
}

func (t *restoreTransaction) close() {
	if t.gpu != nil {
		t.gpu.Close()
	}
}

type restoreCleanup struct {
	mounts   []restoreMount
	restored bool
	err      error
	// A mount left behind stays in the container, and an abort that failed
	// may leave the transaction open: another attempt must not run beside it.
	changedContainer bool
	nonRetryable     bool
}

func (c *restoreCleanup) track(mount restoreMount) {
	c.mounts = append(c.mounts, mount)
}

func (c *restoreCleanup) fail(err error) {
	c.err = errors.Join(c.err, err)
}

func (c *restoreCleanup) unmountAll(ctx context.Context) {
	if err := cleanupRestoreMounts(ctx, c.mounts, c.restored); err != nil {
		c.fail(err)
		c.changedContainer = true
	}
	c.mounts = nil
}

func (c *restoreCleanup) unmountSource(ctx context.Context) bool {
	if len(c.mounts) == 0 {
		return false
	}
	source := c.mounts[len(c.mounts)-1]
	if err := source.point.Unmount(ctx); err != nil {
		c.fail(fmt.Errorf("%s: %w", source.action, err))
		// Kept tracked so unmountAll retries it; dropped, it would stay
		// mounted until the restored container exits on its own.
		return false
	}
	c.mounts = c.mounts[:len(c.mounts)-1]
	return true
}

type restoreMount struct {
	action        string
	point         nsmount.MountPoint
	keepOnSuccess bool
}

func cleanupRestoreMounts(ctx context.Context, mounts []restoreMount, restored bool) error {
	var cleanupErr error
	cleanupCtx := context.WithoutCancel(ctx)
	for i := len(mounts) - 1; i >= 0; i-- {
		if restored && mounts[i].keepOnSuccess {
			if err := mounts[i].point.Release(); err != nil {
				cleanupErr = errors.Join(cleanupErr, fmt.Errorf("release retained mount namespace: %w", err))
			}
			continue
		}
		if err := mounts[i].point.Unmount(cleanupCtx); err != nil {
			cleanupErr = errors.Join(cleanupErr, fmt.Errorf("%s: %w", mounts[i].action, err))
		}
	}
	return cleanupErr
}

// abortRestoreTransaction keeps failed targets alive until the broker confirms
// that all imported CUDA mappings and storage transfers have been drained.
func abortRestoreTransaction(ctx context.Context, gpu *pagebroker.CustomStorageExecution, terminate func(context.Context) error) (abortErr, stopErr error) {
	abortErr = gpu.Abort(ctx)
	if terminate != nil {
		stopCtx, stop := context.WithTimeout(context.Background(), failedRestoreTerminationTimeout)
		defer stop()
		stopErr = terminate(stopCtx)
	}
	return abortErr, stopErr
}
