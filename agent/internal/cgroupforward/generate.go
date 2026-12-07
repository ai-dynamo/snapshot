// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cgroupforward

// One little-endian object serves amd64 and arm64: the programs read only
// their context, and no kernel structure.
//go:generate go tool bpf2go -target bpfel forward forward.bpf.c -- -Wall -Werror
