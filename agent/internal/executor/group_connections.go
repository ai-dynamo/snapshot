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
	"os"
	"os/exec"
	"path/filepath"
	"slices"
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
	Files() []*os.File
	Dropped() (ingress, egress uint64, err error)
	Lift() error
}

// installHoldFunc is overridden in tests: cgrouphold.Install attaches programs
// to a container's cgroup, which takes the agent's capabilities.
var installHoldFunc = func(cgroupPath string, connections []criu.TCPConnection) (connectionHold, error) {
	held := make([]cgrouphold.Connection, 0, len(connections))
	for _, c := range connections {
		held = append(held, cgrouphold.Connection{Local: c.Local, Remote: c.Remote})
	}
	installed, err := cgrouphold.Install(cgroupPath, held)
	if err != nil {
		return nil, err
	}
	return installed, nil
}

// maxConnectionsValue is the size of the largest value that a member's restore
// publishes of its TCP sockets, encoded: half of the memory that a member
// reserves in the session, which its admission and its relay's records share.
// A connection takes about 32 bytes, so this is over 30,000 of them.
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
	// connections it keeps, which are those of connections, and the ports it
	// leaves to the other members on its node.
	plan *os.File
	// socketsRestored returns once every member has restored its sockets.
	socketsRestored func(context.Context) error
	connections     []criu.TCPConnection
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
		agent:           agent,
		nsrestore:       nsrestore,
		served:          make(chan error, 1),
	}
	log.Info("Agreed with the pod group's other members on the connections to keep", "attempt", k.attempt,
		"kept", len(plan.Connections), "avoidedPorts", len(plan.AvoidPorts))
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
// Two members that have one IP now restore into one network namespace, the
// node's, where each binds the ports its image listens on. So the plan avoids,
// for the connections that this restore gives a new port, the listen ports of
// the members that share this member's IP.
//
// The image is on the node only once the restore has staged it, which is after
// the admitted barrier, so a failure here fails the attempt for every member.
func planKeptConnections(ctx context.Context, g *group.Member, manifest *types.CheckpointManifest,
	checkpointPath string, ipMap criu.IPMap,
) (criu.KeepPlan, error) {
	own, err := criu.ReadMemberSockets(checkpointPath, ipMap)
	if err != nil {
		return criu.KeepPlan{}, fmt.Errorf("list the image's TCP sockets: %w", err)
	}
	if !manifest.CRIUDump.CRIU.TcpEstablished {
		// CRIU restores every TCP socket of such a capture closed, so the
		// member has no connection to keep, and nsrestore disconnects them in
		// the image, as for a Pod on its own.
		own.Candidates = nil
	}
	value, err := json.Marshal(own)
	if err != nil {
		return criu.KeepPlan{}, err
	}
	if len(value) > maxConnectionsValue {
		return criu.KeepPlan{}, fmt.Errorf("the member's %d connections to the IPs of the pod group's members and its "+
			"%d listen ports take %d bytes to publish, over the limit of %d bytes", len(own.Candidates),
			len(own.ListenPorts), len(value), maxConnectionsValue)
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
	return keepPlan(g.Rank(), members, g.Admissions()), nil
}

// keepPlan returns the plan of the member at rank, from members, what every
// member's image has of TCP sockets, and admissions, both by rank: see
// planKeptConnections.
func keepPlan(rank int, members []criu.MemberSockets, admissions []group.Admission) criu.KeepPlan {
	var plan criu.KeepPlan
	others := make(map[criu.TCPTuple]struct{})
	for peer, sockets := range members {
		if peer == rank {
			continue
		}
		for _, candidate := range sockets.Candidates {
			others[candidate] = struct{}{}
		}
		if admissions[peer].PodIP == admissions[rank].PodIP {
			plan.AvoidPorts = append(plan.AvoidPorts, sockets.ListenPorts...)
		}
	}
	for _, candidate := range members[rank].Candidates {
		if _, kept := others[candidate.Reverse()]; kept {
			plan.Connections = append(plan.Connections, candidate)
		}
	}
	slices.Sort(plan.AvoidPorts)
	plan.AvoidPorts = slices.Compact(plan.AvoidPorts)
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
	if len(k.connections) == 0 {
		return nil
	}
	var err error
	if k.cgroup, err = heldCgroup(manifest, cgroupRoot); err != nil {
		return err
	}
	if k.hold, err = installHoldFunc(k.cgroup, k.connections); err != nil {
		return err
	}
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
// kept its established connections, one whose members do not share their IPs
// as they did at capture, as checkSharedIPs tells, or one where a hold of no
// connection cannot be installed on the placeholder's cgroup, at cgroupRoot,
// and lifted.
//
// None of this depends on the restore Pod's network namespace: the map is of
// Pod IPs, which for a Pod on the host network is its node's, and the hold is
// on a cgroup.
func checkKeptConnections(g *group.Member, manifest *types.CheckpointManifest, targetPodIP, cgroupRoot string) error {
	keepsConnections := manifest.CRIUDump.CRIU.TcpEstablished
	if keepsConnections {
		if err := checkSharedIPs(g, manifest.PodGroup.Members); err != nil {
			return err
		}
	}
	if _, _, err := groupIPMaps(g, manifest, targetPodIP); err != nil {
		return err
	}
	if !keepsConnections {
		return nil
	}
	cgroupPath, err := heldCgroup(manifest, cgroupRoot)
	if err != nil {
		return err
	}
	return cgrouphold.Check(cgroupPath)
}

// checkSharedIPs refuses the restore of a pod group that keeps its TCP
// connections unless the members that had one IP in captured, the member
// table that the restore reads from its artifact, are the members that have
// one IP now, as their admissions tell. Members with one IP are hostNetwork
// Pods on one node, which have the node's IP.
//
// The restore moves each IP of the capture to one IP, and both addresses of
// every kept connection with it. Members that shared a node have connections
// to the one IP they had, which cannot move to two, so they must come back on
// one node. Members that did not share a node must not come back on one: two
// connections that differed only in their members' IPs would then be one.
//
// Every member reads the same admissions and the same table, so every member
// finds the same pair.
func checkSharedIPs(g *group.Member, captured []types.PodGroupManifestMember) error {
	ids, admissions := g.MemberIDs(), g.Admissions()
	for rank, member := range captured {
		for other := range rank {
			was, is := captured[other].PodIP, admissions[other].PodIP
			switch shared, shares := member.PodIP == was, admissions[rank].PodIP == is; {
			case shared && !shares:
				return fmt.Errorf("members %s and %s had one IP at capture, %s, as hostNetwork Pods on one node do, "+
					"and have the IPs %s and %s now: members that shared a node at capture must restore onto one "+
					"node, since the restore of a pod group that keeps its TCP connections moves an IP to one IP",
					ids[other], ids[rank], was, is, admissions[rank].PodIP)
			case shares && !shared:
				return fmt.Errorf("members %s and %s both have the IP %s now, as hostNetwork Pods on one node do, "+
					"and had the IPs %s and %s at capture: only members that shared a node at capture can restore "+
					"onto one node, since the restore of a pod group that keeps its TCP connections moves each IP "+
					"to an IP of its own", ids[other], ids[rank], is, was, member.PodIP)
			}
		}
	}
	return nil
}

// groupIPMaps returns peers, which maps the IPs g's other members had at
// capture to their IPs now, and the restore's IP map, which also maps this
// Pod's own IP. It refuses an IP that is not IPv4, since neither the INET
// remap nor the hold handles another.
func groupIPMaps(g *group.Member, manifest *types.CheckpointManifest, targetPodIP string) (peers, ipMap criu.IPMap, err error) {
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
	if _, err := io.ReadFull(k.agent, make([]byte, 1)); err != nil {
		return fmt.Errorf("nsrestore did not report its restored sockets: %w", err)
	}
	start := time.Now()
	if err := k.socketsRestored(ctx); err != nil {
		return fmt.Errorf("wait for the other members to restore their sockets: %w", err)
	}
	k.waited = time.Since(start)
	if err := k.lift(); err != nil {
		return err
	}
	if err := tcphold.RestoreKeepalive(k.cgroup, k.connections); err != nil {
		return fmt.Errorf("turn keepalive back on: %w", err)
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
		k.log.Error(err, "Failed to lift the hold", "attempt", k.attempt)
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
