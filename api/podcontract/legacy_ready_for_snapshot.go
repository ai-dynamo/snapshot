// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Temporary until v0.7.0: workloads built for releases before v0.4.0 write
// ReadyForSnapshotFile on the control volume. In v0.7.0, delete this file, and
// make the readiness probe that the operator gives a SnapshotJob's source
// container (operator/internal/protocol/source_job.go) read only
// ReadyForSnapshotPath.

package podcontract

// LegacyReadyForSnapshotPath is where workloads built for releases before
// v0.4.0 write ReadyForSnapshotFile, on the control volume.
const LegacyReadyForSnapshotPath = SnapshotControlMountPath + "/" + ReadyForSnapshotFile
