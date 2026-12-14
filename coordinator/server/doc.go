// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package server serves Snapshot coordination sessions from an embedded NATS
// server with JetStream. The host supplies an Authorizer and calls
// [Server.MarkReady] after it has tried to ensure a session for each unfinished attempt.
//
// [Server.Ensure] reserves space for a session's buckets. A full server
// returns session.ErrTooMany so the host can retry. If the data cannot ever
// fit, Ensure opens only the control bucket and records session.ReasonRefused.
// Control keys use a separate file store so a full memory cap does not
// prevent ending a session. The file store does not outlive the process.
//
// [Server.FailUncommitted] fails a session that has not finished admission.
// [Server.Remove] ends the session and releases its reservation.
package server
