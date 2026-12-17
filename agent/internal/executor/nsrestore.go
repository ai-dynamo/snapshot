// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"

	"github.com/ai-dynamo/snapshot/agent/internal/affinity"
	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	"github.com/ai-dynamo/snapshot/agent/internal/cuda"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// RestoreOptions holds configuration for an in-namespace restore.
type RestoreOptions struct {
	CPUTopology            types.CPUTopology
	cpuPlan                affinity.Plan
	CustomStorageExecution *pagebroker.CustomStorageExecution
	HostProc               *os.File // Host proc remains accessible after CRIU changes mounts.
	CheckpointPath         string
	CUDADeviceMap          string
	GPUMountAliases        map[string]string
	CgroupRoot             string
	LSMProfile             string
	LSMMountContext        string
	TargetPodIP            string
	// PeerIPs maps the IP each other member of the Pod's group had at capture to
	// its IP now. Empty for a Pod restored on its own.
	PeerIPs criu.IPMap
	// Keep is what the restore takes from the other members of the Pod's
	// group: the connections to them that it keeps. Empty for a Pod restored
	// on its own.
	Keep criu.KeepPlan
	// PeerSync, for a group member, is the socket on which the restore tells the
	// agent that CRIU has restored every process and socket, and waits, before
	// any of them runs, until the agent lets it continue.
	PeerSync *os.File
	// BundleDir is the path where the agent's binary bundle is mounted inside this namespace.
	BundleDir string
	// Relay, for a member of a pod group, runs the cuInterpose coordinator as
	// its Pod's relay in the group.
	Relay *cuda.CuInterposeRelay
}

// RestoreInNamespaceProgress is a line nsrestore writes on stdout ahead of its
// result.
type RestoreInNamespaceProgress struct {
	// ChangingContainer is sent right before nsrestore first changes the
	// container. A failed run that never sent it left the container as it was.
	ChangingContainer bool `json:"changingContainer"`
}

type RestoreInNamespaceResult struct {
	RestoredPID            int           `json:"restoredPID"`
	CleanupError           *CleanupError `json:"cleanupError,omitempty"`
	OverlayCaptureDuration time.Duration `json:"overlayCaptureDuration"`
	CRIUPrepareDuration    time.Duration `json:"criuPrepareDuration"`
	CRIURestoreDuration    time.Duration `json:"criuRestoreDuration"`
	CUDARestoreDuration    time.Duration `json:"cudaRestoreDuration"`
	// Error is set, with every other field empty, when nsrestore exits non-zero.
	// Step names the part of the in-namespace restore it came from, when known.
	// Code is the PageBroker failure code, when PageBroker reported the failure.
	Error string `json:"error,omitempty"`
	Step  string `json:"step,omitempty"`
	Code  string `json:"code,omitempty"`
}

// NewRestoreInNamespaceFailure is the result nsrestore reports for a failed
// restore.
func NewRestoreInNamespaceFailure(err error) RestoreInNamespaceResult {
	result := RestoreInNamespaceResult{Error: err.Error(), Step: string(StepOf(err))}
	var failure *pagebroker.FailureError
	if errors.As(err, &failure) {
		result.Code = failure.Code().String()
	}
	return result
}

// CleanupError is the wire representation of a successful restore whose
// in-namespace cleanup did not fully complete.
type CleanupError struct {
	Action  string `json:"action"`
	Message string `json:"message"`
}

func (e *CleanupError) Error() string {
	return fmt.Sprintf("%s: %s", e.Action, e.Message)
}

// RestoreInNamespace performs a full restore from inside the target container's namespaces.
func RestoreInNamespace(ctx context.Context, opts RestoreOptions, log logr.Logger) (*RestoreInNamespaceResult, error) {
	log.Info("Starting nsrestore workflow",
		"checkpoint_path", opts.CheckpointPath,
		"has_cuda_map", opts.CUDADeviceMap != "",
		"cgroup_root", opts.CgroupRoot,
		"lsm_profile", opts.LSMProfile,
		"lsm_mount_context", opts.LSMMountContext,
		"target_pod_ip_present", opts.TargetPodIP != "",
		"peers", len(opts.PeerIPs),
	)
	m, err := types.ReadManifest(opts.CheckpointPath)
	if err != nil {
		return nil, failStep(StepCheckStagedCheckpoint, fmt.Errorf("failed to read manifest: %w", err))
	}
	if (m.CUDA.CPUAffinity != nil) != (len(opts.CPUTopology.GPUNodes) > 0) {
		return nil, failStep(StepCheckStagedCheckpoint, errors.New("staged CPU affinity differs from restore plan"))
	}
	opts.cpuPlan, err = affinity.Resolve(m.CUDA.CPUAffinity, opts.CPUTopology)
	if err != nil {
		return nil, failStep(StepPrepareCRIURestore, err)
	}
	if m.CUDA.CustomStorage && opts.CustomStorageExecution == nil {
		return nil, failStep(StepCheckStagedCheckpoint, errors.New("CustomStorage checkpoint requires PageBroker execution"))
	}
	if !m.CUDA.CustomStorage && opts.CustomStorageExecution != nil {
		return nil, failStep(StepCheckStagedCheckpoint, errors.New("checkpoint does not use CustomStorage but PageBroker execution was supplied"))
	}
	if opts.CustomStorageExecution != nil {
		if opts.CustomStorageExecution.SocketDirectory == nil || opts.CustomStorageExecution.Socket == nil || opts.HostProc == nil || opts.CustomStorageExecution.GPUContext == nil || opts.CustomStorageExecution.TransactionID == "" {
			return nil, failStep(StepCheckStagedCheckpoint, errors.New("invalid PageBroker CustomStorage execution context"))
		}
	}
	log.V(1).Info("Loaded checkpoint manifest",
		"ext_mounts", len(m.CRIUDump.ExtMnt),
		"criu_log_level", m.CRIUDump.CRIU.LogLevel,
		"manage_cgroups_mode", m.CRIUDump.CRIU.ManageCgroupsMode,
		"checkpoint_has_cuda", !m.CUDA.IsEmpty(),
	)
	cudaJobFile := ""
	if !m.CUDA.IsEmpty() && !m.CUDA.CustomStorage {
		cudaJobFile, err = cuda.JobFileFromCheckpoint(opts.CheckpointPath)
		if err != nil {
			return nil, failStep(StepPrepareGPURestore, err)
		}
		if err := cuda.CheckJobFile(cudaJobFile, len(m.CUDA.SourceGPUUUIDs), m.CuInterpose.UsesCoordinator()); err != nil {
			return nil, failStep(StepPrepareGPURestore, err)
		}
	}

	// Keeping a peer's connections strips their keepalive, which only the
	// agent turns back on, once every member has restored its sockets.
	if (len(opts.PeerIPs) > 0 || len(opts.Keep.Connections) > 0 || opts.Keep.LocalCount > 0) && opts.PeerSync == nil {
		return nil, failStep(StepPrepareCRIURestore, errors.New("peer IPs and kept connections need the peer sync socket"))
	}
	if opts.Keep.LocalCount > 0 {
		opts.Keep.RegisterLocal = registerLocalEndpoints(opts.PeerSync)
	}
	ipMap, err := criu.RestoreIPMap(m, opts.TargetPodIP, opts.PeerIPs)
	if err != nil {
		return nil, failStep(StepPrepareCRIURestore, err)
	}
	if err := criu.ConfigureInetRemap(m, ipMap, log); err != nil {
		return nil, failStep(StepPrepareCRIURestore, err)
	}
	criuOpts, err := criu.BuildRestoreOpts(m, opts.CgroupRoot, opts.LSMProfile, opts.LSMMountContext, log)
	if err != nil {
		return nil, failStep(StepPrepareCRIURestore, err)
	}

	executeTimings, restoredPID, cleanupErr, err := executeRestore(ctx, criuOpts, m, opts, cudaJobFile, log)
	if err != nil {
		return nil, err
	}

	result := &RestoreInNamespaceResult{
		RestoredPID:            restoredPID,
		OverlayCaptureDuration: executeTimings.overlayCaptureDuration,
		CRIUPrepareDuration:    executeTimings.criuPrepareDuration,
		CRIURestoreDuration:    executeTimings.criuRestoreDuration,
		CUDARestoreDuration:    executeTimings.cudaRestoreDuration,
	}
	if cleanupErr != nil {
		result.CleanupError = &CleanupError{
			Action:  "clean CRIU restore resources",
			Message: cleanupErr.Error(),
		}
	}
	return result, nil
}

type nsrestorePhaseTimings struct {
	overlayCaptureDuration time.Duration
	criuPrepareDuration    time.Duration
	criuRestoreDuration    time.Duration
	cudaRestoreDuration    time.Duration
}

func executeRestore(
	ctx context.Context,
	criuOpts *criurpc.CriuOpts,
	m *types.CheckpointManifest,
	opts RestoreOptions,
	cudaJobFile string,
	log logr.Logger,
) (timings *nsrestorePhaseTimings, restoredPID int, cleanupErr error, retErr error) {
	timings = &nsrestorePhaseTimings{}

	if err := json.NewEncoder(os.Stdout).Encode(RestoreInNamespaceProgress{ChangingContainer: true}); err != nil {
		return nil, 0, nil, failStep(StepApplyRootfsDiff, fmt.Errorf("report restore progress: %w", err))
	}
	overlayStart := time.Now()
	if err := snapshotruntime.ApplyRootfsDiff(opts.CheckpointPath, "/", opts.BundleDir, log); err != nil {
		return nil, 0, nil, failStep(StepApplyRootfsDiff, fmt.Errorf("rootfs diff failed: %w", err))
	}
	if err := snapshotruntime.ApplyDeletedFiles(opts.CheckpointPath, "/", log); err != nil {
		log.Error(err, "Failed to apply deleted files")
	}
	timings.overlayCaptureDuration = time.Since(overlayStart)
	cudaRestoreJobFile := ""
	if cudaJobFile != "" {
		liveJobFile, err := cuda.PrepareLiveJobFile(cudaJobFile)
		if err != nil {
			return nil, 0, nil, failStep(StepPrepareGPURestore, fmt.Errorf("prepare CUDA checkpoint job file: %w", err))
		}
		cudaRestoreJobFile = liveJobFile
		if err := os.Setenv(cuda.JobFileEnv, cudaRestoreJobFile); err != nil {
			return nil, 0, nil, failStep(StepPrepareGPURestore, fmt.Errorf("set CUDA checkpoint job file environment: %w", err))
		}
	}

	gpuMounts, err := criu.PrepareGPUDeviceMounts(opts.GPUMountAliases, log)
	if err != nil {
		return nil, 0, nil, failStep(StepPrepareGPURestore, fmt.Errorf("prepare GPU device mounts: %w", err))
	}
	gpuMountsCommitted := false
	defer func() {
		if err := gpuMounts.Close(gpuMountsCommitted); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("clean GPU device mounts: %w", err))
		}
	}()

	// Unmount placeholder's /dev/shm so CRIU can recreate tmpfs with checkpointed content
	if err := unmountShmForCRIU(realShmUnmountOps); err != nil {
		return nil, 0, nil, failStep(StepRestoreCRIU, err)
	}

	if err := snapshotruntime.RemountProcSys(true); err != nil {
		return nil, 0, nil, failStep(StepRestoreCRIU, fmt.Errorf("failed to remount /proc/sys read-write for restore: %w", err))
	}
	defer func() {
		if err := snapshotruntime.RemountProcSys(false); err != nil {
			log.Error(err, "Failed to remount /proc/sys read-only after restore")
		}
	}()

	// Open the cuda-checkpoint-helper fd BEFORE CRIU runs. CRIU restores the
	// original mount namespace of the checkpointed process, which did not include
	// the bundle mount at /tmp/snapshot-binaries. The C helper's umount code
	// tolerates ENOENT from umount2 with the comment "Already gone (CRIU removed
	// it during namespace restore)" — confirming this is observed behaviour. By
	// opening the binary now and exec'ing via /proc/self/fd/N after CRIU returns,
	// the fd remains valid even if the mount is gone.
	var cudaHelperFdPath string
	var coordinatorFdPath string
	if !m.CUDA.IsEmpty() && !m.CUDA.CustomStorage {
		helperPath := filepath.Join(opts.BundleDir, cuda.HelperBinaryName)
		f, err := os.Open(helperPath)
		if err != nil {
			return nil, 0, nil, failStep(StepPrepareGPURestore, fmt.Errorf("failed to open cuda-checkpoint-helper before CRIU restore: %w", err))
		}
		defer f.Close()
		cudaHelperFdPath = fmt.Sprintf("/proc/self/fd/%d", f.Fd())
	}
	if m.CuInterpose.UsesCoordinator() {
		coordinator, err := os.Open(filepath.Join(opts.BundleDir, cuda.CoordinatorBinaryName))
		if err != nil {
			return nil, 0, nil, failStep(StepPrepareGPURestore, fmt.Errorf("failed to open cuinterpose-coordinator before CRIU restore: %w", err))
		}
		defer coordinator.Close()
		coordinatorFdPath = fmt.Sprintf("/proc/self/fd/%d", coordinator.Fd())
	}

	// The restore-complete and restore-failed sentinels live on the pod
	// emptyDir mounted at SnapshotControlMountPath. Clear them here, in that
	// mount namespace, so each attempt writes them at most once: a leftover
	// restore-complete from an earlier incarnation cannot release the restored
	// process before this CRIU/CUDA attempt finishes. A missing file is already
	// gone; a missing mount is a hard error.
	for _, name := range []string{podcontract.RestoreCompleteFile, podcontract.RestoreFailedFile} {
		if err := snapshotruntime.RemoveControlSentinel(podcontract.SnapshotControlMountPath, name); err != nil {
			return nil, 0, nil, failStep(StepRestoreCRIU, fmt.Errorf("remove stale %s sentinel: %w", name, err))
		}
	}

	if err := criu.RemoveKdatCache("/"); err != nil {
		return nil, 0, nil, failStep(StepRestoreCRIU, fmt.Errorf("remove CRIU's kernel cache from the restore target: %w", err))
	}
	criuPID, cleanup, prepare, restore, err := runCRIURestore(criuOpts, m, opts, log)
	if err != nil {
		return nil, 0, nil, err
	}
	restoredPID = int(criuPID)
	// Cleanup runs after CUDA unlock. A cleanup-only failure is returned
	// separately so the host controller can warn without killing the workload.
	defer func() {
		if err := cleanup(); err != nil {
			log.Error(err, "failed to clean CRIU restore resources")
			if retErr == nil {
				cleanupErr = err
			}
		}
	}()
	timings.criuPrepareDuration = prepare
	timings.criuRestoreDuration = restore

	if cudaRestoreJobFile != "" {
		uid, gid, err := snapshotruntime.ReadProcessFilesystemIDs("/proc", restoredPID)
		if err != nil {
			return nil, 0, nil, failStep(StepRestoreCUDA, fmt.Errorf("read restored process credentials: %w", err))
		}
		if err := cuda.SetLiveJobFileOwner(cudaRestoreJobFile, uid, gid); err != nil {
			return nil, 0, nil, failStep(StepRestoreCUDA, fmt.Errorf("set CUDA checkpoint job file ownership: %w", err))
		}
	}
	processes, err := snapshotruntime.ReadProcessTable("/proc")
	if err != nil {
		return nil, 0, nil, failStep(StepRestoreCRIU, fmt.Errorf("failed to read restored process table: %w", err))
	}
	log.V(1).Info("Restored process table snapshot",
		"proc_root", "/proc",
		"criu_callback_pid", restoredPID,
		"process_count", len(processes),
		"manifest_cuda_pids", m.CUDA.PIDs,
	)
	for _, process := range processes {
		log.V(1).Info("Restored process entry",
			"observed_pid", process.ObservedPID,
			"parent_pid", process.ParentPID,
			"outermost_pid", process.OutermostPID,
			"innermost_pid", process.InnermostPID,
			"namespace_pids", process.NamespacePIDs,
			"cmdline", process.Cmdline,
		)
	}

	if !m.CUDA.IsEmpty() {
		timings.cudaRestoreDuration, err = restoreGPU(ctx, m, opts, processes, restoredPID, gpuMounts,
			cudaJobFile, cudaHelperFdPath, coordinatorFdPath, log)
		if err != nil {
			return nil, 0, nil, err
		}
	}

	// Retain aliases only once CUDA restore and unlock have also succeeded.
	gpuMountsCommitted = true
	return timings, restoredPID, nil, nil
}

var (
	exposeLSMForRestoreFunc = criu.ExposeLSMForRestore
	executeCRIURestoreFunc  = criu.ExecuteRestore
)

// runCRIURestore runs the CRIU restore with the restore target's LSM visible to
// CRIU, and keeps the TCP connections of opts.Keep. The LSM undo is CRIU's
// pre-restore hook, and runs again on return in case CRIU stopped before the
// hook.
func runCRIURestore(
	criuOpts *criurpc.CriuOpts,
	m *types.CheckpointManifest,
	opts RestoreOptions,
	log logr.Logger,
) (int32, func() error, time.Duration, time.Duration, error) {
	hideLSM, err := exposeLSMForRestoreFunc(opts.LSMProfile, log)
	if err != nil {
		return 0, nil, 0, 0, failStep(StepRestoreCRIU, err)
	}
	defer func() {
		if err := hideLSM(); err != nil {
			log.Error(err, "failed to remove the LSM mounts for CRIU")
		}
	}()
	pid, cleanup, prepare, restore, err := executeCRIURestoreFunc(criuOpts, m, opts.CheckpointPath, opts.BundleDir, opts.Keep, hideLSM, opts.postRestore(m.CUDA.PIDs), log)
	if err != nil {
		return 0, nil, 0, 0, failStep(StepRestoreCRIU, err)
	}
	return pid, cleanup, prepare, restore, nil
}

// restoreGPU restores the CUDA state of the processes CRIU restored under
// restoredPID, and returns how long that took. It remaps the checkpoint-time
// innermost namespace PIDs onto the PIDs visible in processes before invoking
// cuda-checkpoint. A checkpoint that uses the cuInterpose coordinator then runs
// it, and its failure fails the restore, so the application never receives
// restore-complete.
func restoreGPU(ctx context.Context, m *types.CheckpointManifest, opts RestoreOptions, processes []snapshotruntime.ProcessDetails,
	restoredPID int, gpuMounts *criu.GPUDeviceMounts, cudaJobFile, cudaHelperFdPath, coordinatorFdPath string, log logr.Logger,
) (time.Duration, error) {
	restorePIDs, err := snapshotruntime.ResolveManifestPIDsToObservedPIDs(processes, restoredPID, m.CUDA.PIDs)
	if err != nil {
		return 0, failStep(StepRestoreCUDA, fmt.Errorf("failed to resolve restored CUDA PIDs: %w", err))
	}
	log.V(1).Info("Resolved manifest CUDA PIDs to current restore PIDs",
		"manifest_cuda_pids", m.CUDA.PIDs,
		"restored_cuda_pids", restorePIDs,
		"criu_callback_pid", restoredPID,
	)
	cudaStart := time.Now()
	for _, pid := range restorePIDs {
		if err := gpuMounts.RestoreNativePaths(pid); err != nil {
			return 0, failStep(StepRestoreCUDA, fmt.Errorf("restore GPU device mounts: %w", err))
		}
	}
	if m.CUDA.CustomStorage {
		// Kept serial: running the CustomStorage restores in parallel slows them.
		err = restoreCustomStorage(ctx, opts, m.CUDA.PIDs, restorePIDs, log)
	} else {
		concurrency := len(restorePIDs)
		if cudaJobFile != "" {
			// The launch-job file is not thread safe.
			concurrency = 1
		}
		_, err = cuda.RestoreAndUnlockProcessTree(ctx, restorePIDs, opts.CUDADeviceMap, cudaHelperFdPath, concurrency, log)
	}
	cudaDuration := time.Since(cudaStart)
	if err != nil {
		return 0, failStep(StepRestoreCUDA, fmt.Errorf("CUDA restore failed: %w", err))
	}
	if m.CuInterpose.UsesCoordinator() {
		// CUDA is unlocked, but the application still waits for restore-complete. Socket
		// names retain the checkpoint's innermost namespace PIDs, whereas the native CUDA
		// calls above need PIDs visible to the restoring process.
		err := cuda.RestoreCuInterpose(ctx, opts.CheckpointPath, m.CuInterpose.PIDs, coordinatorFdPath, opts.Relay)
		if err != nil {
			return 0, failStep(StepRestoreCUDA, fmt.Errorf("restore cuinterpose: %w", err))
		}
	}
	return cudaDuration, nil
}

func restoreCustomStorage(ctx context.Context, opts RestoreOptions, capturedPIDs, restorePIDs []int, log logr.Logger) error {
	// These PIDs are visible in nsrestore's namespace. Host PIDs are not valid
	// inputs to pidfd_open after namespace entry.
	pidfds, err := snapshotruntime.OpenProcessHandles(restorePIDs)
	if err != nil {
		return err
	}
	defer func() {
		for _, file := range pidfds {
			file.Close()
		}
	}()
	hostProcRoot := fmt.Sprintf("/proc/self/fd/%d", opts.HostProc.Fd())
	hostPIDs, err := snapshotruntime.ResolveHostPIDs(hostProcRoot, "/proc", restorePIDs)
	if err != nil {
		return fmt.Errorf("resolve restored GPU host PIDs: %w", err)
	}
	if err := snapshotruntime.CheckProcessHandles(pidfds); err != nil {
		return err
	}
	result, err := opts.CustomStorageExecution.Restore(ctx, capturedPIDs, hostPIDs, pidfds)
	if err != nil {
		return err
	}
	logGPUResult(log, result)
	return nil
}

// Apply and verify CPU masks while the tree is still stopped. A group
// member must not signal its peers until this succeeds.
func (o RestoreOptions) postRestore(pids []int) func(int32) error {
	if o.PeerSync == nil && o.cpuPlan == nil {
		return nil
	}
	return func(root int32) error {
		if o.cpuPlan != nil {
			if err := o.cpuPlan.Apply(int(root), pids); err != nil {
				return fmt.Errorf("restore CUDA thread affinity: %w", err)
			}
		}
		if o.PeerSync != nil {
			return awaitPeers(o.PeerSync)()
		}
		return nil
	}
}

// registerLocalEndpoints waits until the agent has armed every final tuple.
func registerLocalEndpoints(sync io.ReadWriter) func([]criu.TCPConnection) error {
	return func(connections []criu.TCPConnection) error {
		enc := json.NewEncoder(sync)
		for _, c := range connections {
			if err := enc.Encode(c); err != nil {
				return err
			}
		}
		var ack [1]byte
		_, err := io.ReadFull(sync, ack[:])
		return err
	}
}
