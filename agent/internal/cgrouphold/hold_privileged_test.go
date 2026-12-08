// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cgrouphold

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/link"
)

// These tests attach programs to cgroups that they make below the cgroup of the
// test process. A socket belongs to the cgroup of the task that created it, so
// a test moves itself into a cgroup to create a socket there.

const (
	// stallTime is how long a test waits for a byte that must not arrive.
	// Without a hold, a byte arrives over loopback at once.
	stallTime = 500 * time.Millisecond
	// resumeTime is how long a test waits for a byte once nothing holds it
	// any more. The byte arrives with its sender's next retransmission, and
	// the retransmissions have slowed down during the hold.
	resumeTime = 30 * time.Second
	// unsentTime is how long a test leaves a connection with data that its
	// hold drops. TCP gives up on data that it takes for lost to congestion
	// on its own host after 8 seconds, with the default tcp_retries2 of 15.
	unsentTime = 9 * time.Second
	// keeperEnv tells the test binary to be a process that inherits a hold's
	// files and keeps them until its standard input ends.
	keeperEnv = "SNAPSHOT_CGROUPHOLD_TEST_KEEPER"
)

func TestMain(m *testing.M) {
	if os.Getenv(keeperEnv) != "" {
		_, _ = io.Copy(io.Discard, os.Stdin)
		return
	}
	os.Exit(m.Run())
}

func TestHoldStallsItsConnectionsOfItsCgroupOnly(t *testing.T) {
	requirePrivileges(t)
	cgroup, other := testCgroup(t), testCgroup(t)
	held := connect(t, cgroup)
	notHeld := connect(t, cgroup)
	outside := connect(t, other)

	// The hold also lists a connection of another cgroup's socket.
	hold, err := Install(cgroup, []Connection{held.connection, outside.connection})
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Lift() //nolint:errcheck

	send(t, held.client)
	send(t, held.server)
	if arrives(t, held.server, stallTime) {
		t.Error("the held connection delivered what the cgroup's socket sent")
	}
	if arrives(t, held.client, stallTime) {
		t.Error("the held connection delivered what its peer sent to the cgroup's socket")
	}
	for name, free := range map[string]*pair{"of the same cgroup that is not held": notHeld, "of another cgroup": outside} {
		send(t, free.client)
		send(t, free.server)
		if !arrives(t, free.server, resumeTime) || !arrives(t, free.client, resumeTime) {
			t.Errorf("the hold stalled a connection %s", name)
		}
	}
	ingress, egress, err := hold.Dropped()
	if err != nil {
		t.Fatal(err)
	}
	if ingress == 0 || egress == 0 {
		t.Errorf("dropped %d packets on their way in and %d on their way out, want some of each", ingress, egress)
	}

	// Lift detaches the programs also while another process has the links,
	// as nsrestore does.
	startKeeper(t, hold)
	if err := hold.Lift(); err != nil {
		t.Fatal(err)
	}
	if n := attached(t, cgroup); n != 0 {
		t.Errorf("the cgroup has %d programs after the lift, want none", n)
	}
	if !arrives(t, held.server, resumeTime) || !arrives(t, held.client, resumeTime) {
		t.Error("the held connection did not resume after the lift")
	}
	if err := hold.Lift(); err != nil {
		t.Errorf("second Lift = %v, want it to succeed", err)
	}
	finalIngress, finalEgress, err := hold.Dropped()
	if err != nil || finalIngress < ingress || finalEgress < egress {
		t.Errorf("Dropped after the lift = %d, %d, %v, want at least %d, %d", finalIngress, finalEgress, err, ingress, egress)
	}
}

func TestHoldOfEverythingStallsTCPAndUDPOfItsCgroupOnly(t *testing.T) {
	requirePrivileges(t)
	cgroup, other := testCgroup(t), testCgroup(t)
	held, outside := connect(t, cgroup), connect(t, other)
	heldUDP, outsideUDP := connectUDP(t, cgroup), connectUDP(t, other)

	hold, err := InstallAll(cgroup)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Lift() //nolint:errcheck

	for name, stalled := range map[string]*pair{"TCP connection": held, "UDP socket": heldUDP} {
		send(t, stalled.client)
		send(t, stalled.server)
		if arrives(t, stalled.server, stallTime) {
			t.Errorf("the cgroup's %s delivered what it sent", name)
		}
		if arrives(t, stalled.client, stallTime) {
			t.Errorf("the cgroup's %s received what its peer sent", name)
		}
	}
	for name, free := range map[string]*pair{"TCP connection": outside, "UDP socket": outsideUDP} {
		send(t, free.client)
		send(t, free.server)
		if !arrives(t, free.server, resumeTime) || !arrives(t, free.client, resumeTime) {
			t.Errorf("the hold stalled the %s of another cgroup", name)
		}
	}
	// A connection the cgroup opens during the hold is held too.
	if late, err := dial(t, cgroup, "tcp4", listen(t).Addr().String(), stallTime); err == nil {
		late.Close()
		t.Error("the cgroup opened a connection during the hold")
	}
	ingress, egress, err := hold.Dropped()
	if err != nil {
		t.Fatal(err)
	}
	if ingress == 0 || egress == 0 {
		t.Errorf("dropped %d packets on their way in and %d on their way out, want some of each", ingress, egress)
	}

	if err := hold.Lift(); err != nil {
		t.Fatal(err)
	}
	if n := attached(t, cgroup); n != 0 {
		t.Errorf("the cgroup has %d programs after the lift, want none", n)
	}
	if !arrives(t, held.server, resumeTime) || !arrives(t, held.client, resumeTime) {
		t.Error("the TCP connection did not resume after the lift")
	}
	// UDP does not send a dropped datagram again.
	send(t, heldUDP.client)
	send(t, heldUDP.server)
	if !arrives(t, heldUDP.server, resumeTime) || !arrives(t, heldUDP.client, resumeTime) {
		t.Error("the UDP socket did not work after the lift")
	}
}

// One dump records both ends of a connection between two sockets of the
// cgroup, and its restore fails on what one end could not send: see InstallAll.
func TestHoldOfEverythingPassesTCPBetweenSocketsOfItsCgroup(t *testing.T) {
	requirePrivileges(t)
	cgroup := testCgroup(t)
	internal := map[string]*pair{}
	for network, address := range map[string]string{"tcp4": "127.0.0.1:0", "tcp6": "[::1]:0"} {
		connected, err := connectWithin(t, cgroup, network, address)
		if err != nil && network == "tcp6" {
			t.Logf("no IPv6 connection over loopback here: %v", err)
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		internal[network] = connected
	}
	outside := connect(t, cgroup)

	hold, err := InstallAll(cgroup)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Lift() //nolint:errcheck

	for network, free := range internal {
		send(t, free.client)
		send(t, free.server)
		if !arrives(t, free.server, resumeTime) || !arrives(t, free.client, resumeTime) {
			t.Errorf("the hold stalled a %s connection between two sockets of its cgroup", network)
		}
	}
	send(t, outside.client)
	if arrives(t, outside.server, stallTime) {
		t.Error("the hold passed what the cgroup's socket sent to a socket of another cgroup")
	}
}

// A source runs under its hold until CRIU freezes it, and again after a dump
// that failed, and a restored member waits under its hold for its peers. What
// it sends meanwhile must wait, as behind a firewall, and not end the
// connection.
func TestHoldKeepsAConnectionWhoseDataItDrops(t *testing.T) {
	requirePrivileges(t)
	for name, install := range map[string]func(string, *pair) (*Hold, error){
		"a hold of the connection": func(cgroup string, held *pair) (*Hold, error) {
			return Install(cgroup, []Connection{held.connection})
		},
		"a hold of everything": func(cgroup string, _ *pair) (*Hold, error) { return InstallAll(cgroup) },
	} {
		t.Run(name, func(t *testing.T) {
			cgroup := testCgroup(t)
			held := connect(t, cgroup)
			hold, err := install(cgroup, held)
			if err != nil {
				t.Fatal(err)
			}
			defer hold.Lift() //nolint:errcheck
			// The waits run side by side. Only one test at a time can move the
			// test process into a cgroup, as connect does.
			t.Parallel()

			send(t, held.client)
			if arrives(t, held.server, unsentTime) {
				t.Fatal("the connection delivered what it sent during the hold")
			}
			if err := hold.Lift(); err != nil {
				t.Fatal(err)
			}
			if !arrives(t, held.server, resumeTime) {
				t.Error("the connection did not deliver, after the lift, what it sent during the hold")
			}
		})
	}
}

// Two members of a pod group that use the host network of one node have the
// two ends of their connection in one network namespace, each in its own
// container's cgroup, and each member holds its own end. The connection
// delivers nothing while either hold is in place, and lives on once both are
// lifted.
func TestHoldsOfBothEndsOfAConnectionInOneNamespaceStallItUntilBothAreLifted(t *testing.T) {
	requirePrivileges(t)
	clientCgroup, serverCgroup := testCgroup(t), testCgroup(t)
	p := connectAcross(t, clientCgroup, serverCgroup)
	clientHold, err := Install(clientCgroup, []Connection{p.connection})
	if err != nil {
		t.Fatal(err)
	}
	defer clientHold.Lift() //nolint:errcheck
	serverHold, err := Install(serverCgroup, []Connection{{Local: p.connection.Remote, Remote: p.connection.Local}})
	if err != nil {
		t.Fatal(err)
	}
	defer serverHold.Lift() //nolint:errcheck

	send(t, p.client)
	send(t, p.server)
	if arrives(t, p.server, stallTime) || arrives(t, p.client, stallTime) {
		t.Fatal("the connection delivered data while both of its ends were held")
	}
	if err := clientHold.Lift(); err != nil {
		t.Fatal(err)
	}
	if arrives(t, p.server, stallTime) || arrives(t, p.client, stallTime) {
		t.Error("the connection delivered data while one of its ends was still held")
	}
	if err := serverHold.Lift(); err != nil {
		t.Fatal(err)
	}
	if !arrives(t, p.server, resumeTime) || !arrives(t, p.client, resumeTime) {
		t.Error("the connection did not resume once both holds were lifted")
	}
}

// Links stack, as they do with the programs other software attaches, so two
// holds on one cgroup stay apart.
func TestHoldsDoNotAffectEachOther(t *testing.T) {
	requirePrivileges(t)
	cgroup := testCgroup(t)
	var pairs []*pair
	var holds []*Hold
	for range 2 {
		p := connect(t, cgroup)
		hold, err := Install(cgroup, []Connection{p.connection})
		if err != nil {
			t.Fatal(err)
		}
		defer hold.Lift() //nolint:errcheck
		pairs, holds = append(pairs, p), append(holds, hold)
	}
	for _, p := range pairs {
		send(t, p.client)
		if arrives(t, p.server, stallTime) {
			t.Fatal("a held connection delivered what the cgroup's socket sent")
		}
	}

	if err := holds[0].Lift(); err != nil {
		t.Fatal(err)
	}
	if !arrives(t, pairs[0].server, resumeTime) {
		t.Error("the connection of the lifted hold did not resume")
	}
	// The other direction has sent nothing yet, so nothing but the hold
	// delays it.
	send(t, pairs[1].server)
	if arrives(t, pairs[1].client, stallTime) {
		t.Error("lifting one hold released the connection of the other")
	}
	if err := holds[1].Lift(); err != nil {
		t.Fatal(err)
	}
	if !arrives(t, pairs[1].server, resumeTime) || !arrives(t, pairs[1].client, resumeTime) {
		t.Error("the connection of the second hold did not resume")
	}
}

// One agent holds the containers of several captures and restores of its node
// at once, each on its own cgroup. For hostNetwork Pods their sockets are all
// in the node's network namespace, as the sockets of this test are in one.
// When one hold ends, by its lift or because the process that had its links is
// gone, every other hold stays, and a socket outside the held cgroups is never
// delayed.
func TestHoldStaysWhenTheHoldOfAnotherCgroupEnds(t *testing.T) {
	requirePrivileges(t)
	installs := map[string]func(string, *pair) (*Hold, error){
		"a hold of a connection": func(cgroup string, held *pair) (*Hold, error) {
			return Install(cgroup, []Connection{held.connection})
		},
		"a hold of everything": func(cgroup string, _ *pair) (*Hold, error) { return InstallAll(cgroup) },
	}
	ends := map[string]func(*testing.T, *Hold){
		"is lifted": func(t *testing.T, hold *Hold) {
			if err := hold.Lift(); err != nil {
				t.Fatal(err)
			}
		},
		"goes with the process that had its links": func(t *testing.T, hold *Hold) {
			keeper := startKeeper(t, hold)
			// What the kernel does with the descriptors of an agent that dies.
			hold.close()
			if err := keeper.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			_ = keeper.Wait()
		},
	}
	for kind, install := range installs {
		for how, end := range ends {
			t.Run(kind+" that "+how, func(t *testing.T) {
				ending, staying, other := testCgroup(t), testCgroup(t), testCgroup(t)
				ended, stayed, free := connect(t, ending), connect(t, staying), connect(t, other)
				endingHold, err := install(ending, ended)
				if err != nil {
					t.Fatal(err)
				}
				defer endingHold.Lift() //nolint:errcheck
				stayingHold, err := install(staying, stayed)
				if err != nil {
					t.Fatal(err)
				}
				defer stayingHold.Lift() //nolint:errcheck
				passes := func(when string) {
					t.Helper()
					send(t, free.client)
					send(t, free.server)
					if !arrives(t, free.server, resumeTime) || !arrives(t, free.client, resumeTime) {
						t.Errorf("a connection outside the held cgroups stalled %s", when)
					}
				}

				send(t, ended.client)
				send(t, stayed.client)
				if arrives(t, ended.server, stallTime) || arrives(t, stayed.server, stallTime) {
					t.Fatal("a held connection delivered what the cgroup's socket sent")
				}
				passes("while both holds were in place")

				end(t, endingHold)
				if n := attached(t, ending); n != 0 {
					t.Errorf("the cgroup of the hold that ended has %d programs, want none", n)
				}
				if n := attached(t, staying); n != 2 {
					t.Errorf("the cgroup of the other hold has %d programs, want the hold's 2", n)
				}
				if !arrives(t, ended.server, resumeTime) {
					t.Error("the connection of the hold that ended did not resume")
				}
				// The other direction has sent nothing yet, so nothing but the
				// hold delays it.
				send(t, stayed.server)
				if arrives(t, stayed.client, stallTime) {
					t.Error("the end of one hold released the connection of the other")
				}
				passes("after one hold ended")

				if err := stayingHold.Lift(); err != nil {
					t.Fatal(err)
				}
				if !arrives(t, stayed.server, resumeTime) || !arrives(t, stayed.client, resumeTime) {
					t.Error("the connection of the other hold did not resume after its lift")
				}
			})
		}
	}
}

func TestHoldLastsWhileAProcessHasItsFiles(t *testing.T) {
	requirePrivileges(t)
	cgroup := testCgroup(t)
	held := connect(t, cgroup)
	hold, err := Install(cgroup, []Connection{held.connection})
	if err != nil {
		t.Fatal(err)
	}
	keeper := startKeeper(t, hold)
	// What the kernel does with the descriptors of an agent that dies.
	hold.close()

	send(t, held.client)
	send(t, held.server)
	if arrives(t, held.server, stallTime) || arrives(t, held.client, stallTime) {
		t.Fatal("the hold did not outlast the process that installed it")
	}
	if err := keeper.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = keeper.Wait()
	// The kernel has closed the files of a process by the time it can be
	// waited for.
	if n := attached(t, cgroup); n != 0 {
		t.Errorf("the cgroup has %d programs after the process with the hold's files was killed, want none", n)
	}
	if !arrives(t, held.server, resumeTime) || !arrives(t, held.client, resumeTime) {
		t.Error("the held connection did not resume after the process with the hold's files was killed")
	}
}

func TestCheckLeavesNoHold(t *testing.T) {
	requirePrivileges(t)
	cgroup := testCgroup(t)
	if err := Check(cgroup); err != nil {
		t.Fatal(err)
	}
	if n := attached(t, cgroup); n != 0 {
		t.Errorf("the cgroup has %d programs after the check, want none", n)
	}
}

// The set has one key for a connection, as the cgroup's socket has it, and each
// program builds that key from a packet: the egress program from a packet that
// the socket sends, the ingress program from one that it receives. This runs
// both programs on packets with fixed addresses and ports.
func TestProgramsDropAHeldConnectionsPacketsInBothDirections(t *testing.T) {
	requirePrivileges(t)
	spec, err := loadHold()
	if err != nil {
		t.Fatal(err)
	}
	spec.Maps[holdMapHeld].Contents = []ebpf.MapKV{
		{Key: key(connection("10.1.4.21:40000", "10.1.4.22:6001")), Value: uint8(0)},
	}
	var objects holdObjects
	if err := spec.LoadAndAssign(&objects, nil); err != nil {
		t.Fatal(err)
	}
	defer objects.Close()

	const tcp, udp = 6, 17
	local, remote := [4]byte{10, 1, 4, 21}, [4]byte{10, 1, 4, 22}
	// The verdicts of a cgroup_skb program.
	const drop, pass = 0, 1
	for _, tc := range []struct {
		name                 string
		program              *ebpf.Program
		protocol             byte
		source, dest         [4]byte
		sourcePort, destPort uint16
		want                 uint32
	}{
		{"what the socket sends", objects.HoldEgress, tcp, local, remote, 40000, 6001, drop},
		{"what the socket receives", objects.HoldIngress, tcp, remote, local, 6001, 40000, drop},
		// The other end's packets, if its socket were in this cgroup. The hold
		// lists a connection from one end only.
		{"what the peer's end sends", objects.HoldEgress, tcp, remote, local, 6001, 40000, pass},
		{"what the peer's end receives", objects.HoldIngress, tcp, local, remote, 40000, 6001, pass},
		{"another local port", objects.HoldEgress, tcp, local, remote, 40001, 6001, pass},
		{"another remote port", objects.HoldIngress, tcp, remote, local, 6002, 40000, pass},
		{"another remote address", objects.HoldEgress, tcp, local, [4]byte{10, 1, 4, 23}, 40000, 6001, pass},
		{"a UDP packet with the same addresses and ports", objects.HoldEgress, udp, local, remote, 40000, 6001, pass},
	} {
		got, _, err := tc.program.Test(ipv4Packet(tc.protocol, tc.source, tc.dest, tc.sourcePort, tc.destPort))
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got != tc.want {
			t.Errorf("%s: the program returned %d, want %d", tc.name, got, tc.want)
		}
	}
}

// ipv4Packet returns an Ethernet frame with an IPv4 packet of protocol, from
// source to dest. The transport header has the two ports, where TCP and UDP
// have them, and a TCP header's length.
func ipv4Packet(protocol byte, source, dest [4]byte, sourcePort, destPort uint16) []byte {
	frame := make([]byte, 14+20+20)
	// EtherType: IPv4.
	frame[12], frame[13] = 0x08, 0x00
	ip := frame[14:34]
	// Version 4, and a header of five 32-bit words.
	ip[0] = 0x45
	binary.BigEndian.PutUint16(ip[2:], uint16(len(frame)-14))
	// Time to live.
	ip[8] = 64
	ip[9] = protocol
	copy(ip[12:16], source[:])
	copy(ip[16:20], dest[:])
	transport := frame[34:]
	binary.BigEndian.PutUint16(transport[0:], sourcePort)
	binary.BigEndian.PutUint16(transport[2:], destPort)
	// A TCP header of five 32-bit words.
	transport[12] = 5 << 4
	return frame
}

func requirePrivileges(t *testing.T) {
	t.Helper()
	if os.Getenv("SNAPSHOT_PRIVILEGED_TESTS") != "1" {
		t.Skip("set SNAPSHOT_PRIVILEGED_TESTS=1 in a privileged Linux environment")
	}
}

// ownCgroup returns the cgroup of the test process, on a node with cgroup v2
// alone.
func ownCgroup(t *testing.T) string {
	t.Helper()
	membership, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		t.Fatal(err)
	}
	path, unified := strings.CutPrefix(strings.TrimSpace(string(membership)), "0::")
	if !unified {
		t.Fatalf("the test process is in the cgroups %q, want one cgroup v2", membership)
	}
	return filepath.Join("/sys/fs/cgroup", path)
}

// testCgroup makes a cgroup below the test's own.
func testCgroup(t *testing.T) string {
	t.Helper()
	cgroup, err := os.MkdirTemp(ownCgroup(t), "cgrouphold-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Remove(cgroup); err != nil {
			t.Errorf("remove the test cgroup: %v", err)
		}
	})
	return cgroup
}

// enter moves the test process into cgroup.
func enter(t *testing.T, cgroup string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(cgroup, "cgroup.procs"), []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
		t.Fatal(err)
	}
}

// pair is a TCP connection over loopback. The client's socket belongs to the
// cgroup that connect was given, the server's to the test's own. connection is
// the pair as the client's end has it.
type pair struct {
	client, server net.Conn
	connection     Connection
}

// listen listens for TCP connections over loopback, with a socket of the
// test's own cgroup, until the test ends.
func listen(t *testing.T) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	return listener
}

// dial connects to address with a socket of cgroup, and gives up after
// timeout.
func dial(t *testing.T, cgroup, network, address string, timeout time.Duration) (net.Conn, error) {
	t.Helper()
	own := ownCgroup(t)
	enter(t, cgroup)
	defer enter(t, own)
	return net.DialTimeout(network, address, timeout)
}

func connect(t *testing.T, cgroup string) *pair {
	t.Helper()
	listener := listen(t)
	client, err := dial(t, cgroup, "tcp4", listener.Addr().String(), resumeTime)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	server, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	return &pair{
		client: client,
		server: server,
		connection: Connection{
			Local:  netip.MustParseAddrPort(client.LocalAddr().String()),
			Remote: netip.MustParseAddrPort(client.RemoteAddr().String()),
		},
	}
}

// connectAcross is connect with the server's socket in serverCgroup: the
// listener is a socket of that cgroup, and an accepted socket belongs to the
// cgroup of its listener.
func connectAcross(t *testing.T, clientCgroup, serverCgroup string) *pair {
	t.Helper()
	own := ownCgroup(t)
	enter(t, serverCgroup)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	enter(t, own)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	client, err := dial(t, clientCgroup, "tcp4", listener.Addr().String(), resumeTime)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	server, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	return &pair{
		client: client,
		server: server,
		connection: Connection{
			Local:  netip.MustParseAddrPort(client.LocalAddr().String()),
			Remote: netip.MustParseAddrPort(client.RemoteAddr().String()),
		},
	}
}

// connectWithin connects two sockets of cgroup over loopback, with a listener
// at address.
func connectWithin(t *testing.T, cgroup, network, address string) (*pair, error) {
	t.Helper()
	own := ownCgroup(t)
	enter(t, cgroup)
	listener, err := net.Listen(network, address)
	enter(t, own)
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { listener.Close() })
	client, err := dial(t, cgroup, network, listener.Addr().String(), resumeTime)
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { client.Close() })
	// The accepted socket belongs to the cgroup of its listener.
	server, err := listener.Accept()
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { server.Close() })
	return &pair{client: client, server: server}, nil
}

// connectUDP is connect for a pair of connected UDP sockets.
func connectUDP(t *testing.T, cgroup string) *pair {
	t.Helper()
	// The server's socket takes its peer once the client's address is known.
	reserved, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	serverAddr := reserved.LocalAddr().(*net.UDPAddr)
	reserved.Close()
	client, err := dial(t, cgroup, "udp4", serverAddr.String(), resumeTime)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	server, err := net.DialUDP("udp4", serverAddr, client.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	return &pair{client: client, server: server}
}

// send writes one byte to the peer of conn.
func send(t *testing.T, conn net.Conn) {
	t.Helper()
	if _, err := conn.Write([]byte{0}); err != nil {
		t.Fatal(err)
	}
}

// arrives reports whether conn receives one byte from its peer in time.
func arrives(t *testing.T, conn net.Conn, in time.Duration) bool {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(in)); err != nil {
		t.Fatal(err)
	}
	_, err := io.ReadFull(conn, make([]byte, 1))
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return false
	}
	if err != nil {
		t.Fatal(err)
	}
	return true
}

// attached returns how many programs are attached to cgroup itself for
// packets on their way in or out.
func attached(t *testing.T, cgroup string) int {
	t.Helper()
	directory, err := os.Open(cgroup)
	if err != nil {
		t.Fatal(err)
	}
	defer directory.Close()
	programs := 0
	for _, attach := range []ebpf.AttachType{ebpf.AttachCGroupInetIngress, ebpf.AttachCGroupInetEgress} {
		result, err := link.QueryPrograms(link.QueryOptions{Target: int(directory.Fd()), Attach: attach})
		if err != nil {
			t.Fatal(err)
		}
		programs += len(result.Programs)
	}
	return programs
}

// startKeeper starts a process that inherits the files of hold and keeps them
// until it is killed or the test ends.
func startKeeper(t *testing.T, hold *Hold) *exec.Cmd {
	t.Helper()
	keeper := exec.Command(os.Args[0])
	keeper.Env = append(os.Environ(), keeperEnv+"=1")
	keeper.ExtraFiles = hold.Files()
	stdin, err := keeper.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := keeper.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stdin.Close()
		_ = keeper.Wait()
	})
	return keeper
}
