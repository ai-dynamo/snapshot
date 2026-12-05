// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package groups ensures, fails, and removes sessions for capture and restore
// attempts whose rank-0 member runs on the coordinator's node. It reads
// restore ranks from the group content. [Attempts.MemberNodes] supplies
// placement for authorization.
//
// Build the parts before starting the manager. Call [NewAttempts] to register
// the cache indexes. Pass its result to agentauth.New as Placement. Pass the
// Authorizer to server.New, then call [Setup] with the attempts, the server,
// and the host's node.
//
// At startup, the controller tries to ensure a session for each unfinished
// attempt the node serves before it marks the server ready.
package groups
