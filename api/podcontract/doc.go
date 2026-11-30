// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package podcontract defines Snapshot's workload Pod contract and provides
// helpers to build, validate, and interpret restore Pods.
//
// A standalone restore Pod names its PodSnapshot in RestoreFromAnnotation.
// Build and Validate shape and check it.
//
// A group restore Pod declares its snapshot and identity labels when the
// owner creates it. BuildGroupTarget writes the declaration and shapes its
// destination. The operator and agent parse the declaration separately from
// resolving the one container mapping. A different destination can be named
// in RestoreContainerMapAnnotation.
//
// The operator records the Pod and its validated mapping before claiming it
// with a conditional patch that writes only RestoreGroupUIDAnnotation. It
// fixes membership when the group forms and pins each destination before
// restore. A claimed Pod serves one attempt.
package podcontract
