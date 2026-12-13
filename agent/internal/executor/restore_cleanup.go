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
		if err := txn.abort(ctx); err != nil {
			if restoreErr != nil {
				restoreErr = errors.Join(restoreErr, fmt.Errorf("abort PageBroker restore: %w", err))
			} else {
				cleanup.fail(fmt.Errorf("release PageBroker restore: %w", err))
			}
		}
	}
	cleanup.unmountAll(ctx)
	if !txn.customStorage && txn.open() {
		if err := txn.abort(ctx); err != nil {
			cleanup.fail(fmt.Errorf("abort PageBroker restore %q: %w", txn.id, err))
		}
	}
	return restoreOutcome(log, restoreErr, cleanup.err)
}

func restoreOutcome(log logr.Logger, restoreErr, cleanupErr error) error {
	if cleanupErr == nil {
		return restoreErr
	}
	log.Error(cleanupErr, "restore cleanup failed")
	if restoreErr == nil {
		return NewRestoreCleanupError(cleanupErr)
	}
	return errors.Join(restoreErr, cleanupErr)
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

func (t *restoreTransaction) abort(ctx context.Context) error {
	if t.gpu != nil && !t.gpuRestored {
		return abortRestoreTransaction(ctx, t.gpu, t.terminate)
	}
	return abortPageBrokerTransaction(t.broker, t.id)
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
}

func (c *restoreCleanup) track(mount restoreMount) {
	c.mounts = append(c.mounts, mount)
}

func (c *restoreCleanup) fail(err error) {
	c.err = errors.Join(c.err, err)
}

func (c *restoreCleanup) unmountAll(ctx context.Context) {
	c.fail(cleanupRestoreMounts(ctx, c.mounts, c.restored))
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
func abortRestoreTransaction(ctx context.Context, gpu *pagebroker.CustomStorageExecution, terminate func(context.Context) error) error {
	abortErr := gpu.Abort(ctx)
	if terminate != nil {
		stopCtx, stop := context.WithTimeout(context.Background(), failedRestoreTerminationTimeout)
		defer stop()
		if err := terminate(stopCtx); err != nil {
			return errors.Join(abortErr, fmt.Errorf("terminate failed restore after GPU drain: %w", err))
		}
	}
	return abortErr
}
