// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Only bpf2go compiles this file. The tag keeps it out of the Go build, which
// refuses a C file in a package that does not use cgo.
//go:build ignore

// The two programs of a hold. Attached to a cgroup, they drop every TCP packet
// of the connections in held and pass every other packet. With drop_all set,
// they drop every packet but TCP between two sockets of one cgroup.
//
// The kernel runs a cgroup's egress program on each packet that a socket of
// the cgroup sends, and its ingress program on each packet that it delivers to
// such a socket. Both see whole packets: ingress runs after reassembly and
// egress before fragmentation.

#include <linux/bpf.h>
#include <linux/if_ether.h>
#include <linux/in.h>
#include <linux/ip.h>
#include <linux/ipv6.h>
#include <stddef.h>
#include <bpf/bpf_endian.h>
#include <bpf/bpf_helpers.h>

// The verdicts of a cgroup_skb program. A sender whose packet an egress
// program drops gets an error, as from a firewall: EPERM from a UDP send. TCP
// keeps that error from the process, and sends the segment again as it does
// one that was lost on the way, less and less often, for minutes. With
// DROP_CONGESTED, which only an egress program may return, the packet counts
// as lost to congestion on this host instead, and the sender gets no error.
// TCP sends such a segment again every half second and ends the connection
// after tcp_retries2 tries, which by default is 8 seconds.
enum { DROP = 0, PASS = 1, DROP_CONGESTED = 2 };

// connection is a TCP connection as the cgroup's socket has it. An address is
// in network byte order, and an IPv4 address is stored as its IPv4-mapped IPv6
// address, so an IPv6 connection fits the same key. A port is in host byte
// order.
struct connection {
	__u8 local_addr[16];
	__u8 remote_addr[16];
	__u16 local_port;
	__u16 remote_port;
};

// held is the set of connections whose packets the programs drop. The loader
// sizes it for the hold's connections.
struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 1);
	__type(key, struct connection);
	__type(value, __u8);
} held SEC(".maps");

// drop_all makes the programs drop every packet, of any protocol and address
// family, whatever held has, except a TCP packet between two sockets of one
// cgroup: see is_internal. The loader sets it before it loads the programs.
const volatile __u8 drop_all;

// drops counts the packets that each program has dropped.
struct drops {
	__u64 ingress;
	__u64 egress;
};

struct {
	__uint(type, BPF_MAP_TYPE_ARRAY);
	__uint(max_entries, 1);
	__type(key, __u32);
	__type(value, struct drops);
} dropped SEC(".maps");

// set_ipv4 stores an IPv4 address in addr, which is all zero, as ::ffff:a.b.c.d.
static __always_inline void set_ipv4(__u8 addr[16], __be32 ipv4)
{
	addr[10] = 0xff;
	addr[11] = 0xff;
	__builtin_memcpy(&addr[12], &ipv4, sizeof(ipv4));
}

// is_held reports whether skb is a TCP packet of a connection in held.
static __always_inline int is_held(struct __sk_buff *skb, int egress)
{
	struct connection connection = {};
	struct iphdr ip;
	// A TCP header starts with the two ports.
	struct {
		__be16 source;
		__be16 dest;
	} tcp;

	if (skb->protocol != bpf_htons(ETH_P_IP))
		return 0;
	// The packet of a cgroup_skb program starts at the network header.
	if (bpf_skb_load_bytes(skb, 0, &ip, sizeof(ip)) < 0 || ip.protocol != IPPROTO_TCP)
		return 0;
	if (bpf_skb_load_bytes(skb, ip.ihl * 4, &tcp, sizeof(tcp)) < 0)
		return 0;
	// The cgroup's socket is the source of a packet it sends and the
	// destination of a packet it receives.
	if (egress) {
		set_ipv4(connection.local_addr, ip.saddr);
		set_ipv4(connection.remote_addr, ip.daddr);
		connection.local_port = bpf_ntohs(tcp.source);
		connection.remote_port = bpf_ntohs(tcp.dest);
	} else {
		set_ipv4(connection.local_addr, ip.daddr);
		set_ipv4(connection.remote_addr, ip.saddr);
		connection.local_port = bpf_ntohs(tcp.dest);
		connection.remote_port = bpf_ntohs(tcp.source);
	}
	return bpf_map_lookup_elem(&held, &connection) != NULL;
}

// LOOPBACK_IFINDEX is the index of the loopback device, which every network
// namespace gives it.
#define LOOPBACK_IFINDEX 1

// is_internal reports whether skb is a TCP packet between the socket that the
// program runs for and another socket of the same cgroup. One dump records
// both ends of their connection: see InstallAll in hold.go. Only a packet over
// the loopback device stays in the network namespace. An IPv6 packet with an
// extension header before its TCP header does not count.
static __always_inline int is_internal(struct __sk_buff *skb, int egress)
{
	// The other socket receives what the program's socket sends, and sends
	// what it receives. The tuple is that of a packet to the other socket.
	struct bpf_sock_tuple tuple = {};
	struct {
		__be16 source;
		__be16 dest;
	} tcp;
	struct bpf_sock *other;
	__u32 size;
	int internal;

	if (skb->ifindex != LOOPBACK_IFINDEX)
		return 0;
	if (skb->protocol == bpf_htons(ETH_P_IP)) {
		struct iphdr ip;

		if (bpf_skb_load_bytes(skb, 0, &ip, sizeof(ip)) < 0 || ip.protocol != IPPROTO_TCP ||
		    bpf_skb_load_bytes(skb, ip.ihl * 4, &tcp, sizeof(tcp)) < 0)
			return 0;
		tuple.ipv4.saddr = egress ? ip.saddr : ip.daddr;
		tuple.ipv4.daddr = egress ? ip.daddr : ip.saddr;
		tuple.ipv4.sport = egress ? tcp.source : tcp.dest;
		tuple.ipv4.dport = egress ? tcp.dest : tcp.source;
		size = sizeof(tuple.ipv4);
	} else if (skb->protocol == bpf_htons(ETH_P_IPV6)) {
		struct ipv6hdr ip;

		if (bpf_skb_load_bytes(skb, 0, &ip, sizeof(ip)) < 0 || ip.nexthdr != IPPROTO_TCP ||
		    bpf_skb_load_bytes(skb, sizeof(ip), &tcp, sizeof(tcp)) < 0)
			return 0;
		__builtin_memcpy(tuple.ipv6.saddr, egress ? &ip.saddr : &ip.daddr, sizeof(tuple.ipv6.saddr));
		__builtin_memcpy(tuple.ipv6.daddr, egress ? &ip.daddr : &ip.saddr, sizeof(tuple.ipv6.daddr));
		tuple.ipv6.sport = egress ? tcp.source : tcp.dest;
		tuple.ipv6.dport = egress ? tcp.dest : tcp.source;
		size = sizeof(tuple.ipv6);
	} else {
		return 0;
	}
	other = bpf_sk_lookup_tcp(skb, &tuple, size, BPF_F_CURRENT_NETNS, 0);
	if (!other)
		return 0;
	// The kernel runs the program for a socket of the cgroup it is attached
	// to, or of a descendant: the cgroup of skb is that socket's.
	internal = bpf_sk_cgroup_id(other) == bpf_skb_cgroup_id(skb);
	bpf_sk_release(other);
	return internal;
}

// is_tcp reports whether skb is a TCP packet. An IPv6 packet with an extension
// header before its TCP header does not count as one.
static __always_inline int is_tcp(struct __sk_buff *skb)
{
	__u32 offset;
	__u8 protocol;

	if (skb->protocol == bpf_htons(ETH_P_IP))
		offset = offsetof(struct iphdr, protocol);
	else if (skb->protocol == bpf_htons(ETH_P_IPV6))
		offset = offsetof(struct ipv6hdr, nexthdr);
	else
		return 0;
	return bpf_skb_load_bytes(skb, offset, &protocol, sizeof(protocol)) == 0 && protocol == IPPROTO_TCP;
}

static __always_inline int filter(struct __sk_buff *skb, int egress)
{
	struct drops *drops;
	__u32 zero = 0;

	if (drop_all ? is_internal(skb, egress) : !is_held(skb, egress))
		return PASS;
	drops = bpf_map_lookup_elem(&dropped, &zero);
	if (drops)
		__sync_fetch_and_add(egress ? &drops->egress : &drops->ingress, 1);
	// A TCP connection has to outlast the hold with what it could not
	// send, so its packets are dropped as a firewall drops them. A sender of
	// anything else, which would get the firewall's error, gets none.
	return egress && !is_tcp(skb) ? DROP_CONGESTED : DROP;
}

SEC("cgroup_skb/ingress")
int hold_ingress(struct __sk_buff *skb)
{
	return filter(skb, 0);
}

SEC("cgroup_skb/egress")
int hold_egress(struct __sk_buff *skb)
{
	return filter(skb, 1);
}

// No helper above is reserved for GPL programs, so the programs carry the
// license of this file.
char LICENSE[] SEC("license") = "Apache-2.0";
