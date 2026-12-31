// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	"github.com/ai-dynamo/snapshot/agent/internal/cuda"
	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/logging"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
)

func main() {
	// Started through a bundle shim (criu, tar, ip), nsrestore is only a
	// loader trampoline: it must not parse flags, log, or touch the
	// environment, because its arguments and output belong to that binary.
	if name := filepath.Base(os.Args[0]); nsmount.IsShim(name) {
		runShim(name, os.Args[1:])
	}

	run(executor.RestoreInNamespace)
}

func run(restore func(context.Context, executor.RestoreOptions, logr.Logger) (*executor.RestoreInNamespaceResult, error)) {
	// Logs go to stderr so stdout is reserved for the structured result.
	log := logging.ConfigureLogger("stderr").WithName("nsrestore")

	checkpointPath := flag.String("checkpoint-path", "", "Path to checkpoint directory")
	var customStorage customStorageFlags
	flag.IntVar(&customStorage.pageBrokerSocketDirectoryFD, "pagebroker-socket-directory-fd", -1, "Inherited PageBroker socket directory")
	flag.IntVar(&customStorage.hostProcFD, "host-proc-fd", -1, "Inherited host proc directory for PID resolution")
	flag.IntVar(&customStorage.executionFD, "pagebroker-execution-fd", -1, "Inherited PageBroker execution socket")
	flag.IntVar(&customStorage.brokerProcessFD, "pagebroker-process-fd", -1, "Inherited PageBroker pidfd")
	flag.IntVar(&customStorage.cancelFD, "cancel-fd", -1, "Inherited cancellation pipe")
	flag.StringVar(&customStorage.pageBrokerSocketName, "pagebroker-socket-name", "", "PageBroker control socket name")
	flag.StringVar(&customStorage.gpuContext, "gpu-context", "", "GPU context JSON")
	flag.StringVar(&customStorage.pageBrokerTransactionID, "pagebroker-transaction", "", "PageBroker storage transaction")
	cudaDeviceMap := flag.String("cuda-device-map", "", "CUDA device map for cuda-checkpoint-helper restore")
	gpuMountAliases := flag.String("gpu-mount-aliases", "{}", "Checkpoint path to destination GPU path JSON")
	cgroupRoot := flag.String("cgroup-root", "", "CRIU cgroup root remap path")
	lsmProfile := flag.String("lsm-profile", "", "CRIU lsm_profile for the restored processes")
	lsmMountContext := flag.String("lsm-mount-context", "", "CRIU lsm_mount_context for the mounts CRIU recreates")
	targetPodIP := flag.String("target-pod-ip", "", "Restore pod IP for CRIU TCP socket remapping")
	var peerIPs criu.IPMap
	flag.Var(&peerIPs, "peer-ips", "Capture-time to current IPs of the other members of the Pod's group, as old=new,...")
	keepPlanFD := flag.Int("keep-plan-fd", -1, "Inherited file listing preserved cross-member TCP tuples and the number of local endpoints to register")
	peerSyncFD := flag.Int("peer-sync-fd", -1, "Inherited socket for registering final local TCP ports and waiting for all members to restore their sockets")
	relaySessionFD := flag.Int("relay-session-fd", -1, "Inherited session socket of the cuInterpose relay of a pod group member")
	relayArgs := flag.String("relay-args", "", "Space-separated arguments that place the cuInterpose relay in its pod group")
	var holdFDs []int
	flag.Func("hold-fd", "Inherited BPF link that keeps the packet filter attached if the agent exits before detaching it (once per link)", func(value string) error {
		fd, err := strconv.Atoi(value)
		holdFDs = append(holdFDs, fd)
		return err
	})
	restoreLogFD := flag.Int("restore-log-fd", -1, "Inherited socket that takes the restore log to the agent")
	bundleDir := flag.String("bundle-dir", nsmount.SnapshotBinDst, "Path where the agent binary bundle is mounted in this namespace")
	flag.Parse()

	if *checkpointPath == "" {
		fatal(log, nil, "--checkpoint-path is required")
	}

	if err := useInjectedBundle(*bundleDir); err != nil {
		fatal(log, err, "failed to point lookups at the injected bundle")
	}

	opts := executor.RestoreOptions{
		CheckpointPath:  *checkpointPath,
		CUDADeviceMap:   *cudaDeviceMap,
		CgroupRoot:      *cgroupRoot,
		LSMProfile:      *lsmProfile,
		LSMMountContext: *lsmMountContext,
		TargetPodIP:     *targetPodIP,
		PeerIPs:         peerIPs,
		BundleDir:       *bundleDir,
	}

	if *peerSyncFD >= 0 {
		if err := validateInheritedDescriptors([]inheritedDescriptor{{"peer sync socket", *peerSyncFD, unix.S_IFSOCK}}); err != nil {
			fatal(log, err, "invalid peer sync socket")
		}
		opts.PeerSync = os.NewFile(uintptr(*peerSyncFD), "peer-sync")
	}
	if *keepPlanFD >= 0 {
		if err := validateInheritedDescriptors([]inheritedDescriptor{{"keep plan", *keepPlanFD, unix.S_IFREG}}); err != nil {
			fatal(log, err, "invalid keep plan")
		}
		plan, err := executor.ReadKeepPlan(os.NewFile(uintptr(*keepPlanFD), "keep-plan"))
		if err != nil {
			fatal(log, err, "invalid keep plan")
		}
		opts.Keep = plan
	}
	if err := keepHoldLinks(holdFDs); err != nil {
		fatal(log, err, "invalid hold links")
	}
	if *relaySessionFD >= 0 {
		if err := validateInheritedDescriptors([]inheritedDescriptor{{"relay session socket", *relaySessionFD, unix.S_IFSOCK}}); err != nil {
			fatal(log, err, "invalid relay session socket")
		}
		opts.Relay = &cuda.CuInterposeRelay{
			Session: os.NewFile(uintptr(*relaySessionFD), "relay-session"),
			Args:    strings.Fields(*relayArgs),
		}
	}

	if *restoreLogFD >= 0 {
		if err := validateInheritedDescriptors([]inheritedDescriptor{{"restore log socket", *restoreLogFD, unix.S_IFSOCK}}); err != nil {
			fatal(log, err, "invalid restore log socket")
		}
		opts.RestoreLog = os.NewFile(uintptr(*restoreLogFD), "restore-log")
	}

	var err error
	opts.CustomStorageExecution, opts.HostProc, err = parseCustomStorageOptions(flag.CommandLine, customStorage)
	if err != nil {
		fatal(log, err, "invalid CustomStorage options")
	}
	ctx := logr.NewContext(context.Background(), log)
	if opts.CustomStorageExecution != nil {
		defer opts.CustomStorageExecution.Close()
		defer opts.HostProc.Close()
		var cancel context.CancelFunc
		ctx, cancel = cancellationContext(ctx, os.NewFile(uintptr(customStorage.cancelFD), "restore-cancellation"))
		defer cancel()
	}

	if err := json.Unmarshal([]byte(*gpuMountAliases), &opts.GPUMountAliases); err != nil {
		fatal(log, err, "invalid GPU device paths")
	}
	result, err := restore(ctx, opts, log)
	if err != nil {
		// The host agent reads the cause from stdout; stderr only reaches its logs.
		_ = json.NewEncoder(os.Stdout).Encode(executor.NewRestoreInNamespaceFailure(err))
		fatal(log, err, "restore failed")
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		fatal(log, err, "Failed to write restore result")
	}
}

func cancellationContext(ctx context.Context, file *os.File) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		var data [1]byte
		_, _ = file.Read(data[:])
		cancel()
	}()
	return ctx, func() {
		file.Close()
		cancel()
	}
}

const minimumInheritedDescriptor = 3

type customStorageFlags struct {
	pageBrokerSocketDirectoryFD int
	hostProcFD                  int
	executionFD                 int
	cancelFD                    int
	brokerProcessFD             int
	pageBrokerSocketName        string
	gpuContext                  string
	pageBrokerTransactionID     string
}

type inheritedDescriptor struct {
	name string
	fd   int
	kind uint32
}

func validateInheritedDescriptors(descriptors []inheritedDescriptor) error {
	for _, descriptor := range descriptors {
		var info unix.Stat_t
		if err := unix.Fstat(descriptor.fd, &info); err != nil {
			return fmt.Errorf("stat %s descriptor: %w", descriptor.name, err)
		}
		if info.Mode&unix.S_IFMT != descriptor.kind {
			return fmt.Errorf("invalid %s descriptor type", descriptor.name)
		}
		unix.CloseOnExec(descriptor.fd)
	}
	return nil
}

// keepHoldLinks keeps a reference to each link while nsrestore runs. The agent
// detaches the filters on release. If it exits first, the links protect the
// sockets while nsrestore aborts CRIU. Close-on-exec keeps the descriptors out
// of CRIU and the restored workload.
func keepHoldLinks(fds []int) error {
	for _, fd := range fds {
		if fd < minimumInheritedDescriptor {
			return fmt.Errorf("hold link descriptor %d is not an inherited descriptor", fd)
		}
		if _, err := unix.FcntlInt(uintptr(fd), unix.F_SETFD, unix.FD_CLOEXEC); err != nil {
			return fmt.Errorf("hold link descriptor %d: %w", fd, err)
		}
	}
	return nil
}

func parseCustomStorageOptions(flags *flag.FlagSet, input customStorageFlags) (*pagebroker.CustomStorageExecution, *os.File, error) {
	supplied := false
	flags.Visit(func(option *flag.Flag) {
		switch option.Name {
		case "pagebroker-process-fd", "pagebroker-socket-directory-fd", "host-proc-fd", "pagebroker-execution-fd", "cancel-fd", "pagebroker-socket-name", "gpu-context", "pagebroker-transaction":
			supplied = true
		}
	})
	if !supplied {
		return nil, nil, nil
	}
	if input.pageBrokerSocketDirectoryFD < minimumInheritedDescriptor || input.hostProcFD < minimumInheritedDescriptor ||
		input.executionFD < minimumInheritedDescriptor || input.cancelFD < minimumInheritedDescriptor || input.brokerProcessFD < minimumInheritedDescriptor ||
		input.pageBrokerSocketName == "" || input.pageBrokerTransactionID == "" || input.gpuContext == "" {
		return nil, nil, fmt.Errorf("CustomStorage requires socket and host proc directories, an execution socket, a cancellation pipe, a broker pidfd, a socket name, a transaction ID, and GPU context")
	}
	if err := validateInheritedDescriptors([]inheritedDescriptor{
		{"PageBroker socket directory", input.pageBrokerSocketDirectoryFD, unix.S_IFDIR},
		{"host proc directory", input.hostProcFD, unix.S_IFDIR},
		{"PageBroker execution socket", input.executionFD, unix.S_IFSOCK},
		{"cancellation pipe", input.cancelFD, unix.S_IFIFO},
	}); err != nil {
		return nil, nil, err
	}
	// Signal 0 validates the descriptor. EINVAL is expected when the broker is
	// outside our PID namespace. Polling that pidfd still observes its exit.
	if err := unix.PidfdSendSignal(input.brokerProcessFD, 0, nil, 0); err != nil &&
		!errors.Is(err, unix.ESRCH) && !errors.Is(err, unix.EPERM) && !errors.Is(err, unix.EINVAL) {
		return nil, nil, fmt.Errorf("invalid PageBroker process descriptor: %w", err)
	}
	unix.CloseOnExec(input.brokerProcessFD)
	gpuContext := new(pagebroker.GpuContext)
	if err := json.Unmarshal([]byte(input.gpuContext), gpuContext); err != nil {
		return nil, nil, fmt.Errorf("decode GPU context: %w", err)
	}
	execution := &pagebroker.CustomStorageExecution{
		SocketDirectory: os.NewFile(uintptr(input.pageBrokerSocketDirectoryFD), "pagebroker-socket-directory"),
		Socket:          os.NewFile(uintptr(input.executionFD), "pagebroker-execution"),
		BrokerProcess:   os.NewFile(uintptr(input.brokerProcessFD), "pagebroker-process"),
		SocketName:      input.pageBrokerSocketName,
		GPUContext:      gpuContext,
		TransactionID:   input.pageBrokerTransactionID,
	}
	return execution, os.NewFile(uintptr(input.hostProcFD), "host-proc"), nil
}

func fatal(log logr.Logger, err error, msg string) {
	if err != nil {
		log.Error(err, msg)
	} else {
		log.Info(msg)
	}
	os.Exit(1)
}

// runShim replaces this process with the bundled binary called name, started
// under the bundled loader (see the bundle layout comment in internal/nsmount).
// It returns only by exiting, with status 127 like a shell that cannot run a
// command, so criu reports the failure as the child's.
func runShim(name string, args []string) {
	executable, err := os.Executable()
	if err == nil {
		var loader string
		var argv []string
		loader, argv, err = nsmount.ShimCommand(executable, name, args)
		if err == nil {
			err = unix.Exec(loader, argv, os.Environ())
		}
	}
	fmt.Fprintf(os.Stderr, "nsrestore: cannot run bundled %s under the bundled loader: %v\n", name, err)
	os.Exit(127)
}

// useInjectedBundle points binary lookups at the agent bundle mounted into this
// namespace. The placeholder ships no restore tooling, so criu and the binaries
// criu forks (ip, tar) must resolve from the bundle.
//
// PATH is set on nsrestore's own environment rather than per-command: criu is
// launched by go-criu, and criu in turn forks ip and tar, so neither child is
// reachable through an exec.Cmd we control. Both inherit this environment.
// shim/ comes first so those children start under the bundled loader rather
// than the placeholder's PT_INTERP.
//
// lib/ is deliberately not put on LD_LIBRARY_PATH. The bundled binaries reach it
// through the loader's --library-path, and the placeholder's own binaries that
// criu and tar start (sh, gzip) inherit this environment: lib/ holds libraries
// built against the agent's glibc, such as libselinux, which those binaries
// would load in place of their own and fail on an older glibc. The inherited
// LD_LIBRARY_PATH is left alone, since it selects the CUDA driver library
// cuda-checkpoint-helper loads.
//
// The inherited PATH arrives via the inherited env from the agent (execNSRestore
// sets cmd.Env = os.Environ()), so no flag is needed to pass it through argv.
func useInjectedBundle(bundleDir string) error {
	newPATH := filepath.Join(bundleDir, nsmount.BundleShimDir) + ":" + bundleDir
	if inherited := os.Getenv("PATH"); inherited != "" {
		newPATH += ":" + inherited
	}
	return os.Setenv("PATH", newPATH)
}
