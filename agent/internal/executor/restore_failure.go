// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import "errors"

// RestoreFailure is a failed restore attempt: where and why it failed, and
// what it leaves for another attempt.
type RestoreFailure struct {
	// Step and Cause come from failStep. A typed cause keeps its type, such as
	// a *pagebroker.FailureError or a *compat.IncompatibleError.
	Step  Step
	Cause error
	// NonRetryable is set when no other attempt can succeed, or none can
	// start safely, such as after an abort that left the transaction open.
	NonRetryable bool
	// ContainerChanged is set when the attempt changed the destination
	// container, so another attempt needs a new container.
	ContainerChanged bool
	// Cleanup holds the unmount and abort failures. It is reported, and never
	// read as the cause.
	Cleanup error
}

func (f *RestoreFailure) Error() string { return errors.Join(f.Unwrap()...).Error() }

func (f *RestoreFailure) Unwrap() []error {
	attempt := f.Cause
	if f.Step != "" && StepOf(attempt) != f.Step {
		attempt = failStep(f.Step, f.Cause)
	}
	if f.NonRetryable {
		attempt = nonRetryable(attempt)
	}
	if f.ContainerChanged {
		attempt = &changedContainerError{err: attempt}
	}
	if f.Cleanup == nil {
		return []error{attempt}
	}
	return []error{attempt, f.Cleanup}
}

func newRestoreFailure(err, cleanup error) *RestoreFailure {
	failure := &RestoreFailure{
		Step:             StepOf(err),
		Cause:            err,
		NonRetryable:     isNonRetryable(err),
		ContainerChanged: containerChanged(err),
	}
	// Follow single-error wrappers only. A join can carry both the TCP hold
	// failure and the nsrestore failure, so keep the whole cause in that case.
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		if stepErr, ok := cause.(*StepError); ok {
			failure.Cause = stepErr.Err
			break
		}
	}
	if cleanup != nil {
		failure.Cleanup = CleanupFailure(cleanup)
	}
	return failure
}

// nonRetryableError marks a failure no other attempt can fix.
type nonRetryableError struct {
	err error
}

func (e *nonRetryableError) Error() string { return e.err.Error() }

func (e *nonRetryableError) Unwrap() error { return e.err }

func nonRetryable(err error) error { return &nonRetryableError{err: err} }

func isNonRetryable(err error) bool {
	var marked *nonRetryableError
	return errors.As(err, &marked)
}
