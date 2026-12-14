// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/cgrouphold"
	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/tcphold"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

// connectionHold is a cgrouphold.Hold.
type connectionHold interface {
	Close()
	Add([]cgrouphold.Connection) error
	Files() []*os.File
	Dropped() (ingress, egress uint64, err error)
	Lift() error
}

// installHoldFunc is overridden in tests: cgrouphold.Install attaches programs
// to a container's cgroup, which takes the agent's capabilities.
var installHoldFunc = func(cgroupPath string, connections []criu.TCPConnection) (connectionHold, error) {
	return cgrouphold.Install(cgroupPath, packetTuples(connections))
}

func packetTuples(connections []criu.TCPConnection) []cgrouphold.Connection {
	held := make([]cgrouphold.Connection, 0, len(connections))
	for _, c := range connections {
		held = append(held, cgrouphold.Connection{Local: c.Local, Remote: c.Remote})
	}
	return held
}

// maxConnectionsValue is the size of the largest value that a member's restore
// publishes of its TCP sockets, encoded: half of the memory that a member
// reserves in the session, which its admission and its relay's records share.
// The number of tuples that fit depends on address and port lengths.
const maxConnectionsValue = session.DefaultMemberBytes / 2

// keptConnections is the agent's side of a group member's restore, which keeps
// the member's TCP connections to the other members: those whose other end
// another member restores from its own image, as planKeptConnections tells.
//
// A kept connection comes back in each member's own restore, and the members
// finish seconds apart. A packet that reaches a peer before the peer's socket
// exists draws a reset that kills the connection at both ends, and kernel
// timers send such packets even from a socket in repair mode, so the hold
// drops every packet of the kept connections from before CRIU runs. nsrestore
// restores those sockets without SO_KEEPALIVE, so no keepalive probe can abort
// them meanwhile, and stops at CRIU's post-restore, before CRIU takes the
// sockets out of repair mode and resumes the tasks. Once every member has
// restored its sockets, the agent lifts the hold, turns keepalive back on, and
// lets CRIU continue, so no task runs while a peer it talks to does not exist
// yet.
//
// The hold is on the cgroup of the restore Pod's container, into which CRIU
// moves the restored processes before they create their sockets. The agent has
// the hold's links from the install until its lift, which detaches the
// programs whoever else has the links: in serve once every member has restored
// its sockets, or in close when the restore failed before that. nsrestore
// inherits a copy of the links, as does the nsenter that starts it and exits
// with it, and does nothing with them. They keep the hold in place for as long
// as nsrestore lives when the agent dies before its lift: nsrestore then gets
// no answer, aborts the CRIU restore, which ends the restored processes, and
// exits, and the kernel removes the hold with the last copy. The links are
// close-on-exec in nsrestore, so CRIU and the restored processes never have
// them, and the hold is not pinned, so no hold outlasts both the agent and
// nsrestore.
type keptConnections struct {
	log     logr.Logger
	attempt string
	// peers maps the other members' IPs at capture to their IPs now.
	peers criu.IPMap
	// plan holds, encoded, what nsrestore takes from the other members: the
	// connections it keeps, which are those of connections, and the number
	// of local endpoints whose final ports nsrestore will report.
	plan *os.File
	// socketsRestored returns once every member has restored its sockets.
	socketsRestored func(context.Context) error
	connections     []criu.TCPConnection
	localCount      int
	ipMap           criu.IPMap
	// hold drops the packets of connections. It is nil when there are none.
	hold connectionHold
	// cgroup is the directory of the cgroup that the hold is on, whose
	// processes have the sockets of connections once CRIU has restored them.
	cgroup string
	// lifted is set once a lift has removed the hold, after which there is
	// nothing left to lift.
	lifted atomic.Bool
	// stopped is set when serve failed because its context ended, as when
	// wait stops it once nsrestore has exited. Such a failure is not why
	// nsrestore failed.
	stopped bool
	// waited is how long CRIU waited for the other members to restore their
	// sockets, once wait has returned.
	waited time.Duration
	// agent and nsrestore are the two ends of the peer sync socket. nsrestore
	// inherits its end.
	agent, nsrestore *os.File
	// stop ends serve's context.
	stop   context.CancelFunc
	served chan error
}

// keepConnections agrees with g's other members on the connections that a
// restore from checkpointPath keeps, holds them on the cgroup of the
// placeholder that snap describes, and serves nsrestore's end of the peer sync
// socket until nsrestore reports its restored sockets. Only a capture that
// kept its established connections has any to keep. Every member takes part in
// the agreement and passes the sockets-restored barrier, whether or not it
// keeps a connection.
func keepConnections(ctx context.Context, log logr.Logger, g *group.Member, manifest *types.CheckpointManifest,
	targetPodIP string, snap *types.RestoreContainerSnapshot, checkpointPath string,
) (*keptConnections, error) {
	peers, ipMap, err := groupIPMaps(g, manifest, targetPodIP)
	if err != nil {
		return nil, err
	}
	plan, err := planKeptConnections(ctx, g, manifest, checkpointPath, ipMap)
	if err != nil {
		return nil, err
	}
	var connections []criu.TCPConnection
	if len(plan.Connections) > 0 {
		if connections, err = criu.PreservedConnections(checkpointPath, ipMap, plan.Connections); err != nil {
			return nil, fmt.Errorf("list the preserved connections: %w", err)
		}
	}
	planFile, err := keepPlanFile(plan)
	if err != nil {
		return nil, err
	}
	agent, nsrestore, err := peerSyncSocket()
	if err != nil {
		_ = planFile.Close()
		return nil, err
	}
	k := &keptConnections{
		log:             log,
		attempt:         g.Attempt(),
		peers:           peers,
		plan:            planFile,
		socketsRestored: func(ctx context.Context) error { return g.Barrier(ctx, group.SocketsRestored) },
		connections:     connections,
		localCount:      plan.LocalCount,
		ipMap:           ipMap,
		agent:           agent,
		nsrestore:       nsrestore,
		served:          make(chan error, 1),
	}
	log.Info("Agreed with the pod group's other members on the connections to keep", "attempt", k.attempt,
		"crossMember", len(plan.Connections), "localEndpoints", plan.LocalCount)
	if err := k.install(manifest, snap.CgroupRoot); err != nil {
		k.close()
		return nil, err
	}
	k.start(ctx)
	return k, nil
}

// planKeptConnections agrees with g's other members on what the restore from
// checkpointPath keeps. The member tells the others what its image has of TCP
// sockets, as criu.ReadMemberSockets lists it with ipMap, the restore's IP
// map, and reads what theirs have. It keeps a candidate of its own when
// another member has the same connection as a candidate, from the other end.
// Every member reads the same lists, so the two members that have the ends of
// a connection both keep it or both restore it closed, as they do with a
// candidate whose other end no member's image has, which was something else
// that had a member's IP.
//
// The image is on the node only once the restore has staged it, which is after
// the admitted barrier, so a failure here fails the attempt for every member.
func planKeptConnections(ctx context.Context, g *group.Member, manifest *types.CheckpointManifest,
	checkpointPath string, ipMap criu.IPMap,
) (criu.KeepPlan, error) {
	if !manifest.CRIUDump.CRIU.TcpEstablished {
		return exchangeKeptConnections(ctx, g, criu.MemberSockets{})
	}
	ownIP, _ := netip.ParseAddr(manifest.K8s.PodIP)
	own, err := criu.ReadMemberSockets(checkpointPath, ownIP, ipMap)
	if err != nil {
		return criu.KeepPlan{}, fmt.Errorf("list the image's TCP sockets: %w", err)
	}
	return exchangeKeptConnections(ctx, g, own)
}

func exchangeKeptConnections(ctx context.Context, g *group.Member, own criu.MemberSockets) (criu.KeepPlan, error) {
	value, err := json.Marshal(own)
	if err != nil {
		return criu.KeepPlan{}, err
	}
	if len(value) > maxConnectionsValue {
		return criu.KeepPlan{}, fmt.Errorf("the member's %d TCP candidates take %d bytes to publish, over the limit of %d bytes", len(own.Candidates), len(value), maxConnectionsValue)
	}
	values, err := g.ExchangeConnections(ctx, value)
	if err != nil {
		return criu.KeepPlan{}, err
	}
	members := make([]criu.MemberSockets, len(values))
	for rank, value := range values {
		decoder := json.NewDecoder(bytes.NewReader(value))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&members[rank]); err != nil {
			return criu.KeepPlan{}, fmt.Errorf("decode the connections of rank %d: %w", rank, err)
		}
	}
	plan := keepPlan(g.Rank(), members)
	plan.LocalCount = own.LocalCount
	return plan, nil
}

// Both ends must have exactly one owner. A sidecar shares the Pod IP, but
// contributes no sockets to the captured container's inventory.
func keepPlan(rank int, members []criu.MemberSockets) criu.KeepPlan {
	owners := make(map[criu.TCPTuple]int)
	for peer, sockets := range members {
		for _, candidate := range sockets.Candidates {
			if _, seen := owners[candidate]; seen {
				owners[candidate] = -1
			} else {
				owners[candidate] = peer
			}
		}
	}
	var plan criu.KeepPlan
	for _, candidate := range members[rank].Candidates {
		peer, found := owners[candidate.Reverse()]
		if owners[candidate] == rank && found && peer >= 0 && peer != rank {
			plan.Connections = append(plan.Connections, candidate)
		}
	}
	return plan
}

// keepPlanFile returns a file that holds plan, encoded, for nsrestore to
// inherit and read from its start. It is in memory, and gone with its last
// descriptor.
func keepPlanFile(plan criu.KeepPlan) (*os.File, error) {
	encoded, err := json.Marshal(plan)
	if err != nil {
		return nil, err
	}
	fd, err := unix.MemfdCreate("keep-plan", unix.MFD_CLOEXEC)
	if err != nil {
		return nil, fmt.Errorf("create the file of the kept connections: %w", err)
	}
	file := os.NewFile(uintptr(fd), "keep-plan")
	if _, err := file.WriteAt(encoded, 0); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("write the file of the kept connections: %w", err)
	}
	return file, nil
}

// ReadKeepPlan reads the plan that the agent passed nsrestore in file, and
// closes it.
func ReadKeepPlan(file *os.File) (criu.KeepPlan, error) {
	defer file.Close()
	var plan criu.KeepPlan
	// From the file's start, wherever a reader before this one left it.
	decoder := json.NewDecoder(io.NewSectionReader(file, 0, math.MaxInt64))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&plan); err != nil {
		return criu.KeepPlan{}, fmt.Errorf("read the kept connections: %w", err)
	}
	return plan, nil
}

// install installs the hold on k's connections, if it has any, on the cgroup
// at cgroupRoot.
func (k *keptConnections) install(manifest *types.CheckpointManifest, cgroupRoot string) error {
	if len(k.connections) == 0 && k.localCount == 0 {
		return nil
	}
	var err error
	if k.cgroup, err = heldCgroup(manifest, cgroupRoot); err != nil {
		return err
	}
	var hold connectionHold
	if k.localCount > 0 {
		hold, err = cgrouphold.Prepare(k.cgroup, packetTuples(k.connections), k.localCount)
	} else {
		hold, err = installHoldFunc(k.cgroup, k.connections)
	}
	if err != nil {
		return err
	}
	k.hold = hold
	k.log.Info("Holding the connections kept for the group's other members",
		"attempt", k.attempt, "cgroup", k.cgroup, "connections", len(k.connections))
	for _, c := range k.connections {
		k.log.V(1).Info("Holding a connection", "attempt", k.attempt,
			"local", c.Local.String(), "remote", c.Remote.String(), "keepalive", c.KeepAlive)
	}
	return nil
}

// heldCgroup returns the directory of the cgroup on which a restore from
// manifest holds its kept connections: the one at cgroupRoot, the
// placeholder's, where CRIU puts the restored processes, and with them their
// sockets, in every manageCgroupsMode but ignore.
func heldCgroup(manifest *types.CheckpointManifest, cgroupRoot string) (string, error) {
	if cgroupRoot == "" {
		return "", errors.New("the cgroup of the restore Pod's container is not known, and a pod group holds " +
			"the kept TCP connections on it: check that the node uses cgroup v2")
	}
	if mode := manifest.CRIUDump.CRIU.ManageCgroupsMode; !criu.RestoresIntoCgroupRoot(mode) {
		return "", fmt.Errorf("the capture's manageCgroupsMode %q leaves the restored processes out of the "+
			"container's cgroup, where a pod group holds the kept TCP connections: capture with manageCgroupsMode soft", mode)
	}
	return filepath.Join(snapshotruntime.HostCgroupPath, cgroupRoot), nil
}

// checkKeptConnections refuses, before g's attempt commits, a restore that
// could not keep its connections to g's other members: one whose IP map moves
// two Pods to one IP or maps an IP that is not IPv4, or, for a capture that
// kept its established connections, one into a hostNetwork Pod or one where a
// hold of no connection cannot be installed on the placeholder's cgroup, at
// cgroupRoot, and lifted.
func checkKeptConnections(g *group.Member, manifest *types.CheckpointManifest, targetPodIP string, hostNetwork bool,
	cgroupRoot string,
) error {
	if err := checkPodNetwork("the restore Pod", hostNetwork, manifest.CRIUDump.CRIU.TcpEstablished); err != nil {
		return err
	}
	if _, _, err := groupIPMaps(g, manifest, targetPodIP); err != nil {
		return err
	}
	if !manifest.CRIUDump.CRIU.TcpEstablished {
		return nil
	}
	cgroupPath, err := heldCgroup(manifest, cgroupRoot)
	if err != nil {
		return err
	}
	return cgrouphold.Check(cgroupPath)
}

// checkPodNetwork refuses a member whose Pod, which pod names, uses hostNetwork
// when the member keeps its TCP connections. Such a Pod's network namespace is
// the node's. CRIU's dump locks the connections it keeps in the Pod's network
// namespace, and leaves them locked once the dump succeeds, so the capture
// would leave rules in the node's firewall. The node's IP is every hostNetwork
// Pod's, so a connection to a peer's IP need not reach the peer.
func checkPodNetwork(pod string, hostNetwork, keepsConnections bool) error {
	if !hostNetwork || !keepsConnections {
		return nil
	}
	return fmt.Errorf("%s sets hostNetwork, and a pod group does not keep the TCP connections of a hostNetwork Pod: "+
		"run it on the Pod network, without hostNetwork", pod)
}

// groupIPMaps returns peers, which maps the IPs g's other members had at
// capture to their IPs now, and the restore's IP map, which also maps this
// Pod's own IP. It refuses an IP that is not IPv4, since neither the INET
// remap nor the hold handles another.
func groupIPMaps(g *group.Member, manifest *types.CheckpointManifest, targetPodIP string) (peers, ipMap criu.IPMap, err error) {
	if !manifest.CRIUDump.CRIU.TcpEstablished {
		return nil, nil, nil
	}
	peers, err = g.PeerIPs(manifest.PodGroup.Members)
	if err != nil {
		return nil, nil, err
	}
	ipMap, err = criu.RestoreIPMap(manifest, targetPodIP, peers)
	if err != nil {
		return nil, nil, err
	}
	for from, to := range ipMap {
		if !from.Is4() || !to.Is4() {
			return nil, nil, fmt.Errorf("the restore maps IPv4 addresses only, not %s to %s", from, to)
		}
	}
	return peers, ipMap, nil
}

// start runs serve under a context that wait ends.
func (k *keptConnections) start(ctx context.Context) {
	ctx, k.stop = context.WithCancel(ctx)
	go func() { k.served <- k.serve(ctx) }()
}

// peerSyncSocket creates the socket on which nsrestore reports its restored
// sockets and the agent lets it continue.
func peerSyncSocket() (agent, nsrestore *os.File, err error) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("create the peer sync socket: %w", err)
	}
	// A non-blocking end lets closing it end a read in progress.
	if err := unix.SetNonblock(fds[0], true); err != nil {
		_ = unix.Close(fds[0])
		_ = unix.Close(fds[1])
		return nil, nil, fmt.Errorf("create the peer sync socket: %w", err)
	}
	return os.NewFile(uintptr(fds[0]), "peer-sync-agent"), os.NewFile(uintptr(fds[1]), "peer-sync-nsrestore"), nil
}

// inherit passes nsrestore the peer IPs, its end of the peer sync socket, the
// plan of the connections it keeps, and the hold's links.
func (k *keptConnections) inherit(cmd *exec.Cmd) {
	cmd.Args = append(cmd.Args, "--peer-ips", k.peers.String(),
		"--peer-sync-fd", strconv.Itoa(firstExtraFileDescriptor+len(cmd.ExtraFiles)))
	cmd.ExtraFiles = append(cmd.ExtraFiles, k.nsrestore)
	cmd.Args = append(cmd.Args, "--keep-plan-fd", strconv.Itoa(firstExtraFileDescriptor+len(cmd.ExtraFiles)))
	cmd.ExtraFiles = append(cmd.ExtraFiles, k.plan)
	if k.hold == nil {
		return
	}
	for _, link := range k.hold.Files() {
		cmd.Args = append(cmd.Args, "--hold-fd", strconv.Itoa(firstExtraFileDescriptor+len(cmd.ExtraFiles)))
		cmd.ExtraFiles = append(cmd.ExtraFiles, link)
	}
}

// serve waits for nsrestore to report its restored sockets, then for every
// member to have restored theirs, lifts the hold, turns keepalive back on, and
// lets nsrestore continue with one byte. An error before that byte closes the
// agent's end of the socket, so nsrestore gets no answer and aborts this
// member's CRIU restore before its tasks run. After sockets-restored, a peer
// can still fail, for example while it lifts its hold or turns keepalive back
// on. That does not stop this member, whose tasks may already have resumed.
// The attempt then ends for every member through the session, with
// session.ReasonMemberFailed.
func (k *keptConnections) serve(ctx context.Context) (err error) {
	// After a successful write, nsrestore already has its answer.
	defer k.agent.Close()
	// This runs before the close, so before nsrestore can fail because of err.
	defer func() { k.stopped = err != nil && ctx.Err() != nil }()
	stop := context.AfterFunc(ctx, func() { _ = k.agent.Close() })
	defer stop()
	if k.localCount > 0 {
		decoder := json.NewDecoder(k.agent)
		local := make([]criu.TCPConnection, k.localCount)
		for i := range local {
			if err := decoder.Decode(&local[i]); err != nil {
				return fmt.Errorf("read final local TCP endpoint: %w", err)
			}
			for _, endpoint := range []*netip.AddrPort{&local[i].Local, &local[i].Remote} {
				if ip, ok := k.ipMap[endpoint.Addr()]; ok {
					*endpoint = netip.AddrPortFrom(ip, endpoint.Port())
				}
			}
		}
		if err := k.hold.Add(packetTuples(local)); err != nil {
			return err
		}
		k.connections = append(k.connections, local...)
		if _, err := k.agent.Write([]byte{0}); err != nil {
			return fmt.Errorf("acknowledge local TCP hold: %w", err)
		}
	}
	if _, err := io.ReadFull(k.agent, make([]byte, 1)); err != nil {
		return fmt.Errorf("nsrestore did not report its restored sockets: %w", err)
	}
	start := time.Now()
	if err := k.socketsRestored(ctx); err != nil {
		return fmt.Errorf("wait for the other members to restore their sockets: %w", err)
	}
	k.waited = time.Since(start)
	// A coordinator barrier can return a previously recorded release even
	// when this restore was cancelled while it waited.
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := k.lift(); err != nil {
		return err
	}
	if err := tcphold.RestoreKeepalive(ctx, k.cgroup, k.connections); err != nil {
		return fmt.Errorf("turn keepalive back on: %w", err)
	}
	// Stopping the close orders a cancellation against the write. If the close
	// has started, or the context ended before stop, the byte is not sent. A
	// cancellation after stop finds the byte already committed.
	if !stop() || ctx.Err() != nil {
		return ctx.Err()
	}
	if _, err := k.agent.Write([]byte{0}); err != nil {
		return fmt.Errorf("let nsrestore continue: %w", err)
	}
	k.log.Info("Every member restored its sockets", "attempt", k.attempt, "waited", k.waited.String())
	return nil
}

// wait returns, once nsrestore has exited with nsrestoreErr, how the restore
// went. A failure to keep the connections is why nsrestore failed, so it comes
// first, unless serve failed only because its context ended. nsrestore's own
// failure then comes first. Both are kept.
func (k *keptConnections) wait(nsrestoreErr error) error {
	// nsrestore has exited, so serve has nothing left to wait for. Its context
	// ends before the close of nsrestore's end, so a read that the close ends
	// counts as stopped too.
	k.stop()
	_ = k.nsrestore.Close()
	keepErr := failStep(StepKeepPeerConnections, <-k.served)
	if keepErr == nil {
		return nsrestoreErr
	}
	if k.stopped && nsrestoreErr != nil {
		return errors.Join(nsrestoreErr, keepErr)
	}
	return errors.Join(keepErr, nsrestoreErr)
}

// lift removes the hold, if the member keeps any connection and no lift has
// removed it yet. A lift that failed can be tried again.
func (k *keptConnections) lift() error {
	if k.hold == nil || k.lifted.Load() {
		return nil
	}
	if err := k.hold.Lift(); err != nil {
		return err
	}
	k.lifted.Store(true)
	// A lifted hold has its final counts, which cannot fail to be read.
	ingress, egress, _ := k.hold.Dropped()
	k.log.Info("Lifted the hold on the kept connections",
		"attempt", k.attempt, "dropped_ingress", ingress, "dropped_egress", egress)
	return nil
}

// close lifts the hold, unless serve has, and closes both ends of the peer
// sync socket and the plan. The hold is still there when the restore failed
// before every member restored its sockets, or when serve's lift failed.
func (k *keptConnections) close() {
	if err := k.lift(); err != nil {
		k.log.Error(err, "Failed to detach the hold; closing its remaining references", "attempt", k.attempt)
		k.hold.Close()
		k.lifted.Store(true)
	}
	_ = k.plan.Close()
	_ = k.nsrestore.Close()
	_ = k.agent.Close()
}

// awaitPeers returns the post-restore hook of a group member's nsrestore: it
// reports the restored sockets to the agent on sync, one byte, and waits for
// the agent's byte that lets the restore continue. No answer aborts the
// restore.
func awaitPeers(sync io.ReadWriter) func() error {
	return func() error {
		if _, err := sync.Write([]byte{0}); err != nil {
			return fmt.Errorf("report the restored sockets to the agent: %w", err)
		}
		if _, err := io.ReadFull(sync, make([]byte, 1)); err != nil {
			return fmt.Errorf("the agent did not let the restore continue: %w", err)
		}
		return nil
	}
}
