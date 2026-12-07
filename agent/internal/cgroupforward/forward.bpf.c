// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Only bpf2go compiles this file. The tag keeps it out of the Go build, which
// refuses a C file in a package that does not use cgo.
//go:build ignore

// The two programs of a forward. Attached to a cgroup, they replace an IPv4
// address in moved with the address it maps to, in every bind() and connect()
// of the cgroup's sockets, before the kernel uses the address. The port stays.

#include <linux/bpf.h>
#include <bpf/bpf_helpers.h>

// The verdict that lets a bind() or connect() go on.
enum { ALLOW = 1 };

// moved maps an IPv4 address that a Pod had at capture to the address it has
// now, both in network byte order. The loader sizes it for the forward's
// addresses.
struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 1);
	__type(key, __u32);
	__type(value, __u32);
} moved SEC(".maps");

static __always_inline int forward(struct bpf_sock_addr *ctx)
{
	__u32 address = ctx->user_ip4;
	__u32 *now = bpf_map_lookup_elem(&moved, &address);

	if (now)
		ctx->user_ip4 = *now;
	return ALLOW;
}

SEC("cgroup/bind4")
int forward_bind(struct bpf_sock_addr *ctx)
{
	return forward(ctx);
}

SEC("cgroup/connect4")
int forward_connect(struct bpf_sock_addr *ctx)
{
	return forward(ctx);
}

// The helper above is not reserved for GPL programs, so the programs carry the
// license of this file.
char LICENSE[] SEC("license") = "Apache-2.0";
