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

// Changes says in words what the failed attempt did to the container that it
// could not undo, for a message. It is empty when the attempt left the
// container as it found it. The text follows "the restore", as in "the restore
// changed the container while mounting agent bundle into placeholder".
//
// It reads the same two fields as a caller that asks whether the container is
// untouched: ContainerChanged and Cleanup. NonRetryable is not read, because
// it says nothing about the container. Step is read only for a change to the
// container: it is the step that failed, and a failed cleanup is not
// necessarily about that step, so the cleanup text gives the cause alone.
func (f *RestoreFailure) Changes() string {
	switch {
	case f.ContainerChanged:
		if f.Step == "" {
			return "changed the container"
		}
		return "changed the container while " + string(f.Step)
	case f.Cleanup != nil:
		return "left something it could not undo: " + f.Cleanup.Error()
	}
	return ""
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
