// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package agentauth authorizes Snapshot agents by their Pod-bound
// ServiceAccount tokens. The host passes a Placement to [New] so the
// Authorizer can check the node of the requested attempt member. The
// errors it returns identify the refusal and never include a token.
package agentauth
