// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package coordinatortls issues the Snapshot coordinator's TLS certificate.
// [Issuer] checks its resources on the operator leader at startup and every
// minute. It replaces missing or invalid data in three resources:
//
//   - The CA Secret holds ca.crt and ca.key. It keeps previous.crt until the
//     replaced CA expires.
//   - The serving Secret holds tls.crt and tls.key for the coordinator.
//   - The trust bundle ConfigMap holds ca.crt for the agents.
package coordinatortls
