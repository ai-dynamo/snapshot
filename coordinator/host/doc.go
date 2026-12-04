// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package host runs the Snapshot coordinator in its own Pod. [Run] wires
// group reconciliation, agent authorization, and the session server together
// in a controller-runtime manager and serves the health endpoint.
package host
