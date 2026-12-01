// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package podcontract defines Snapshot's workload Pod contract and provides
// helpers to build, validate, and interpret restore Pods.
//
// A standalone restore Pod names its PodSnapshot in [RestoreFromAnnotation].
// Use [Build] to prepare it and [Validate] to check it.
//
// Use [BuildGroupTarget] to prepare a group restore Pod, and
// [ParseGroupRestoreDeclaration] to read its declaration. The operator claims
// the Pod by setting [RestoreGroupUIDAnnotation].
package podcontract
