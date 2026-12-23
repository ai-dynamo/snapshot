// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cgrouphold

// One little-endian object serves amd64 and arm64: the programs read only the
// packet, through helpers, and no kernel structure.
//go:generate go tool bpf2go -target bpfel hold hold.bpf.c -- -Wall -Werror
