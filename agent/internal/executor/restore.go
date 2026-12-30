// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/uuid"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	"github.com/ai-dynamo/snapshot/agent/internal/cuda"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/logging"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/restorelogs"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// execNSRestoreFunc is overridden in tests: execNSRestore execs the real
// nsrestore binary inside the placeholder's namespaces, which needs a live
// placeholder process and is not something a unit test can satisfy.
var execNSRestoreFunc = execNSRestore

// GroupRestoreDestination writes to the verified destination of a group restore.
type GroupRestoreDestination interface {
	WriteRefreshEnvironment(context.Context, *specs.Process) error
	MarkFailed(context.Context) error
}

// validateRestoredProcessFunc is overridden in tests: validateRestoredProcess
// stats the restored process through /host/proc, which only exists on a real node.
var validateRestoredProcessFunc = validateRestoredProcess

// writeRefreshEnvironmentFunc is overridden in tests: it writes through
// /host/proc, which only exists on a real node.
var writeRefreshEnvironmentFunc = snapshotruntime.WriteRefreshEnvironment

// Tests can substitute the host procfs used to inspect GPU state and processes.
var hostProcPath = snapshotruntime.HostProcPath

// cuInterposeBundlePath is overridden in tests: the library bundle only exists
// in the agent image.
var cuInterposeBundlePath = nsmount.CuInterposeBundlePath

// Tests replace the cgroup lookup because /host/proc exists only on a node.
var resolveCgroupRootFromHostPID = snapshotruntime.ResolveCgroupRootFromHostPID

// RestoreMounter installs the fixed binary bundle, the cuinterpose libraries and one
// validated checkpoint artifact inside a placeholder container's mount namespace.
type RestoreMounter interface {
	MountBundle(ctx context.Context, pid int) (nsmount.MountPoint, error)
	MountCuInterpose(ctx context.Context, namespaceMount nsmount.MountPoint) (nsmount.MountPoint, error)
	MountArtifact(ctx context.Context, namespaceMount nsmount.MountPoint, artifactPath string) (nsmount.MountPoint, error)
	MountPageBroker(ctx context.Context, namespaceMount nsmount.MountPoint, stagingPath string) (nsmount.MountPoint, error)
}

// prepareGPUMapping produces the plan used by both mount inspection and nsrestore.
// Compatibility policy remains in the registered checks, not in this preparation.
func prepareGPUMapping(log logr.Logger, manifest *types.CheckpointManifest, uuids []string,
	resolvePaths func() (map[string]string, error),
) (string, map[string]string, error) {
	// Let the compatibility gate report count mismatches before positional pairing.
	if len(uuids) == 0 || len(uuids) != len(manifest.CUDA.SourceGPUUUIDs) {
		return "", nil, nil
	}
	deviceMap, err := cuda.BuildDeviceMap(manifest.CUDA.SourceGPUUUIDs, uuids, log)
	if err != nil {
		return "", nil, err
	}
	if len(manifest.CUDA.DevicePaths) == 0 {
		return deviceMap, nil, nil
	}
	paths, err := resolvePaths()
	if err != nil {
		return "", nil, err
	}
	aliases, err := criu.GPUMountAliases(manifest, deviceMap, paths)
	return deviceMap, aliases, err
}

// RestoreCleanupError reports a successful restore whose cleanup did not fully
// complete. The controller logs it, emits a warning event, and completes restore.
type RestoreCleanupError struct {
	Err error
}

func NewRestoreCleanupError(err error) *RestoreCleanupError {
	return &RestoreCleanupError{Err: err}
}

func (e *RestoreCleanupError) Error() string { return e.Err.Error() }
func (e *RestoreCleanupError) Unwrap() error { return e.Err }

// RestoreRequest holds the parameters for a restore operation.
type RestoreRequest struct {
	ContentUID                  string
	BasePath                    string
	ContainerID                 string
	StartedAt                   time.Time
	PodName                     string
	PodNamespace                string
	TargetPodIP                 string
	HostNetwork                 bool
	ArtifactContainerName       string
	DestinationContainerName    string
	Clientset                   kubernetes.Interface
	CustomStorageAvailable      bool
	PageBrokerControlSocketPath string
	PageBrokerRestoreMode       string

	// Group, for a member of a pod group, runs the restore as the member's part
	// in the group's restore. Nil for a Pod restored on its own. The caller joins
	// the group and leaves it once the restore has succeeded. A failed restore
	// fails the attempt for every member.
	Group *group.Member

	// RecordMemberStarted, for a member of a pod group, is called once the
	// attempt has committed, right after the admitted barrier and before the
	// member's first irreversible step, so the caller can record that the
	// member started. An error fails the attempt: the barrier has passed, so
	// with session.ReasonMemberFailed. Nil records nothing.
	RecordMemberStarted func(context.Context) error
	GroupDestination    GroupRestoreDestination

	// PublishedArtifact, when set, switches restore to the artifact-addressed
	// RPCs; read from the content's recorded status, never reconstructed here.
	PublishedArtifact *pagebroker.PublishedArtifact

	// Decided by the caller, so both gates reach the same answer.
	SkipCompatCheck bool
	// WithoutProxy restores into a container whose PID 1 is its own command,
	// on a node without the restore proxy. Otherwise PID 1 must be the proxy.
	WithoutProxy bool

	// RestoreLog, when set, is the socket on which nsrestore sends this
	// attempt's restore log.
	RestoreLog *os.File
}

// RestoreResult identifies the processes a successful restore leaves behind.
type RestoreResult struct {
	// PlaceholderHostPID is the placeholder container's host PID, so callers
	// can reach into the container's mount namespace (e.g. to write sentinels
	// under /snapshot-control) without re-resolving via the runtime.
	PlaceholderHostPID int
	// RestoredPID is the restored process, relative to the container's PID
	// namespace.
	RestoredPID int
}

// fetchArtifactMetadata retrieves and parses the manifest, then releases the
// metadata transaction on every exit. Parses before the deferred Abort runs,
// since Abort invalidates the staging directory.
func fetchArtifactMetadata(ctx context.Context, broker pagebroker.Client, artifact *pagebroker.PublishedArtifact) (manifest *types.CheckpointManifest, retErr error) {
	transactionID := uuid.NewString()
	defer func() {
		abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), pageBrokerAbortTimeout)
		defer cancel()
		if err := broker.Abort(abortCtx, transactionID); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("abort PageBroker metadata transaction %q: %w", transactionID, err))
		}
	}()
	dir, err := broker.GetArtifactMetadata(ctx, transactionID, artifact)
	if err != nil {
		return nil, fmt.Errorf("get PageBroker artifact metadata: %w", err)
	}
	manifest, err = types.ReadManifest(dir)
	if err != nil {
		return nil, fmt.Errorf("read PageBroker artifact manifest: %w", err)
	}
	return manifest, nil
}

// Restore performs external restore for the given request.
// The DaemonSet side inspects the placeholder and launches nsrestore,
// which handles rootfs application, CRIU restore, and CUDA restore inside the namespace.
//
// A failed attempt returns a *RestoreFailure. A RestoreCleanupError still
// carries the result: the restore itself succeeded.
func Restore(ctx context.Context, rt snapshotruntime.Runtime, log logr.Logger, req RestoreRequest, mounts RestoreMounter) (restored RestoreResult, retErr error) {
	ctx = logr.NewContext(ctx, log)

	broker := pagebroker.Client{ControlSocketPath: req.PageBrokerControlSocketPath}
	txn := restoreTransaction{broker: broker}
	var cleanup restoreCleanup
	defer func() { retErr = cleanupRestore(ctx, log, &txn, &cleanup, retErr) }()
	// Deferred after the cleanup, so it runs first: the other members learn of
	// the failure without waiting for this member's cleanup, whose PageBroker
	// abort alone can take pageBrokerAbortTimeout. A restore that only fails
	// its cleanup has released its member, and its cleanup's errors join
	// retErr only after this has run.
	defer failGroupOnFailure(ctx, log, req.Group, &retErr)
	if mounts == nil {
		return RestoreResult{}, fmt.Errorf("restore mounter is required")
	}

	restoreStart := time.Now()
	log.Info("=== Starting external restore ===",
		"content_uid", req.ContentUID,
		"pod", req.PodName,
		"namespace", req.PodNamespace,
		"source_container", req.ArtifactContainerName,
		"destination_container", req.DestinationContainerName,
	)

	bound := req.PublishedArtifact != nil
	var artifactPath string
	var manifest *types.CheckpointManifest
	var err error
	if bound {
		manifest, err = fetchArtifactMetadata(ctx, broker, req.PublishedArtifact)
		if err != nil {
			return RestoreResult{}, failStep(StepResolveArtifact, err)
		}
	} else {
		artifactPath, err = nsmount.ResolveArtifact(req.BasePath, req.ContentUID, req.ArtifactContainerName)
		if err != nil {
			return RestoreResult{}, failStep(StepResolveArtifact, err)
		}
		manifest, err = types.ReadManifest(artifactPath)
		if err != nil {
			return RestoreResult{}, failStep(StepReadManifest, err)
		}
	}
	if err := validateRestoreManifest(req, manifest); err != nil {
		return RestoreResult{}, failStep(StepValidateManifest, nonRetryable(err))
	}
	if manifest.CuInterpose != nil {
		// These libraries belong to the checkpointed process. The agent supplies their
		// files, but an upgraded bundle may differ from the bytes loaded at capture.
		if err := cuda.VerifyCuInterposeLibraryIdentity(cuInterposeBundlePath, manifest.CuInterpose); err != nil {
			return RestoreResult{}, failStep(StepVerifyCuInterpose, nonRetryable(err))
		}
	}

	txn.customStorage = manifest.CUDA.CustomStorage
	if err := validateCustomStorageRestore(req, manifest); err != nil {
		return RestoreResult{}, failStep(StepValidateManifest, nonRetryable(err))
	}

	if req.Group != nil && req.ContainerID == "" {
		req.ContainerID, err = rt.ResolveContainerIDByPod(ctx, req.PodName, req.PodNamespace, req.DestinationContainerName)
		if err != nil {
			return RestoreResult{}, failStep(StepInspectPlaceholder, err)
		}
	}
	snap, gpuDeviceMapDuration, err := inspectRestore(ctx, rt, log, req, manifest)
	if err != nil {
		return RestoreResult{}, failStep(StepInspectPlaceholder, err)
	}

	var gpuContext *pagebroker.GpuContext
	if txn.customStorage {
		gpuContext, err = pagebroker.NewGPUContext(manifest.CUDA.PIDs, snap.TargetGPUUUIDs, snap.CUDADeviceMap)
		if err != nil {
			return RestoreResult{}, failStep(StepBuildGPUContext, err)
		}
	}
	// groupDuration is the time spent in the pod group's admission and
	// barriers, mostly waiting for the other members.
	var groupDuration time.Duration
	checkPlaceholder := func() error { return checkPinnedContainer(ctx, rt, req.ContainerID, snap.PlaceholderPID) }
	if req.Group != nil {
		// Every check above only read the artifact and the placeholder, so a
		// refusal leaves the placeholder as Snapshot found it.
		admitStart := time.Now()
		if err := admitRestore(ctx, req.Group, req.TargetPodIP, manifest, snap.TargetGPUUUIDs, func() error {
			// The TCP preflight briefly attaches an empty hold to the placeholder's cgroup.
			if manifest.CRIUDump.CRIU.TcpEstablished {
				if err := checkPlaceholder(); err != nil {
					return err
				}
			}
			if err := checkKeptConnections(req.Group, manifest, req.TargetPodIP, req.HostNetwork, snap.CgroupRoot); err != nil {
				return err
			}
			return checkPlaceholder()
		}); err != nil {
			return RestoreResult{}, failStep(StepAdmitGroup, err)
		}
		groupDuration = time.Since(admitStart)
		// A member with fabric peers got here only once their GPUs passed the
		// NVLink check.
		log.Info("Admitted to the pod group", "rank", req.Group.Rank(),
			"fabricPeers", manifest.PodGroup.FabricPeers, "multicastPeers", manifest.PodGroup.MulticastPeers,
			"gpus", snap.TargetGPUUUIDs)
		if err := checkPlaceholder(); err != nil {
			return RestoreResult{}, failStep(StepRecordGroupStart, err)
		}
		if req.RecordMemberStarted != nil {
			if err := req.RecordMemberStarted(ctx); err != nil {
				return RestoreResult{}, failStep(StepRecordGroupStart, err)
			}
			// The placeholder can restart while the status write is in flight.
			if err := checkPlaceholder(); err != nil {
				return RestoreResult{}, failStep(StepWriteRefreshEnv, err)
			}
		}
	}

	// The first change to the destination, and before CRIU, so the file is
	// there before the restored process runs.
	switch {
	case req.Group == nil:
		err = writeRefreshEnvironmentFunc(snap.PlaceholderPID, snap.Process)
	case req.GroupDestination == nil:
		err = errors.New("group restore requires a verified destination control volume")
	default:
		err = req.GroupDestination.WriteRefreshEnvironment(ctx, snap.Process)
	}
	if err != nil {
		return RestoreResult{}, failStep(StepWriteRefreshEnv, err)
	}

	if req.Group != nil {
		// MountBundle opens the namespace by PID after the environment write.
		if err := checkPlaceholder(); err != nil {
			return RestoreResult{}, failStep(StepMountBundle, err)
		}
	}
	bundleMount, err := mounts.MountBundle(ctx, snap.PlaceholderPID)
	if err != nil {
		return RestoreResult{}, failStep(StepMountBundle, err)
	}
	cleanup.track(restoreMount{
		action: "unmount agent bundle from placeholder",
		point:  bundleMount,
	})

	if manifest.CuInterpose != nil {
		shimMount, err := mounts.MountCuInterpose(ctx, bundleMount)
		if err != nil {
			return RestoreResult{}, failStep(StepMountCuInterpose, err)
		}
		cleanup.track(restoreMount{
			action:        "unmount cuinterpose from placeholder",
			point:         shimMount,
			keepOnSuccess: true,
		})
	}

	var pageBrokerStageDuration, pageBrokerMountDuration, pageBrokerCommitDuration time.Duration
	txn.id = uuid.NewString()
	stageStart := time.Now()
	direct := req.PageBrokerRestoreMode != "staged"
	if bound {
		artifactPath = publicationDirectory(req.PublishedArtifact)
		direct = direct && artifactPath != ""
	}
	var staged string
	txn.attempted = true
	staged, txn.gpu, err = prepareRestoreSource(ctx, broker, txn.id, bound, txn.customStorage, direct, req.PublishedArtifact, artifactPath, gpuContext)
	pageBrokerStageDuration = time.Since(stageStart)
	if err != nil {
		txn.attempted = !pagebroker.IsDialError(err)
		return RestoreResult{}, failStep(StepPrepareRestore, err)
	}
	mountStart := time.Now()
	sourceMount, containerCheckpointPath, err := mountRestoreSource(ctx, mounts, bundleMount, direct, artifactPath, staged)
	pageBrokerMountDuration = time.Since(mountStart)
	if err != nil {
		return RestoreResult{}, failStep(StepMountRestoreSource, err)
	}
	// Tracked last: unmountSource takes the last tracked mount as the source.
	cleanup.track(restoreMount{
		action: "unmount PageBroker restore source from placeholder",
		point:  sourceMount,
	})

	var kept *keptConnections
	var result *RestoreInNamespaceResult
	if req.Group != nil {
		// Staging and mounting can outlive the placeholder inspected at admission.
		err = waitForPinnedRestoreContainer(ctx, rt, req.ContainerID, snap.PlaceholderPID)
		if err == nil {
			checkpointPath := artifactPath
			if !direct {
				checkpointPath = staged
			}
			kept, err = keepConnections(ctx, log, req.Group, manifest, req.TargetPodIP, snap, checkpointPath)
			if err != nil {
				err = failStep(StepKeepPeerConnections, err)
			} else {
				defer kept.close()
				// Reading the images and installing the hold can outlive the target.
				err = failStep(StepRunNSRestore, waitForPinnedRestoreContainer(ctx, rt, req.ContainerID, snap.PlaceholderPID))
			}
		}
	}
	if err == nil {
		result, err = execNSRestoreFunc(ctx, log, req, snap, bundleMount, containerCheckpointPath, txn.gpu, kept)
	}
	if kept != nil {
		err = kept.wait(err)
	}
	if err != nil {
		if txn.customStorage && req.Group == nil && containerChanged(err) {
			// Processes nsrestore left behind stop once the abort drained the GPU
			// work PageBroker gave them. An untouched container holds nothing of
			// PageBroker's, so it is kept for another attempt.
			txn.terminate = func(stopCtx context.Context) error {
				return rt.TerminateContainer(stopCtx, req.ContainerID)
			}
		} else if txn.customStorage && req.GroupDestination != nil && !errors.Is(ctx.Err(), context.Canceled) {
			markerCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), pageBrokerAbortTimeout)
			markerErr := req.GroupDestination.MarkFailed(markerCtx)
			cancel()
			if markerErr != nil {
				log.Error(markerErr, "Failed to mark the group destination before abort")
			}
		}
		return RestoreResult{}, failStepUnlessNamed(StepRunNSRestore, err)
	}
	if kept != nil {
		// CRIU waited at sockets-restored for the other members, which the
		// summary counts as the group's time, not CRIU's.
		result.CRIURestoreDuration -= kept.waited
		groupDuration += kept.waited
	}
	txn.gpuRestored = txn.customStorage
	pageBrokerCommitDuration = releaseRestoreSource(ctx, log, &txn, &cleanup)
	if result.CleanupError != nil {
		cleanup.fail(result.CleanupError)
	}
	validateRestored := func() error {
		// The namespace PID is only meaningful inside the original placeholder.
		if req.Group != nil {
			if err := waitForPinnedRestoreContainer(ctx, rt, req.ContainerID, snap.PlaceholderPID); err != nil {
				return err
			}
		}
		return validateRestoredProcessFunc(snap.TargetRoot, result.RestoredPID, restoreLogName(req, result), log)
	}
	if err := validateRestored(); err != nil {
		return RestoreResult{}, &changedContainerError{err: failStep(StepValidateRestored, err)}
	}
	if req.Group != nil {
		// No member is released before every member is reconstructed.
		releaseStart := time.Now()
		if err := req.Group.Barrier(ctx, group.Release); err != nil {
			return RestoreResult{}, &changedContainerError{err: failStep(StepGroupBarrier, err)}
		}
		groupDuration += time.Since(releaseStart)
		// A member can lose its restored process while waiting for its peers.
		if err := validateRestored(); err != nil {
			return RestoreResult{}, &changedContainerError{err: failStep(StepValidateRestored, err)}
		}
	}

	// Restored processes still need these paths for lazy core loading and
	// LD_PRELOAD in later child processes. Only temporary restore mounts go away.
	// Release closes the agent's fd. The retained bind belongs to the workload
	// mount namespace and disappears when that namespace is destroyed.
	cleanup.restored = true
	// CustomStorage restores clean up in the deferred PageBroker release path.
	if !txn.customStorage {
		cleanup.unmountAll(ctx)
	}
	wall := time.Since(restoreStart)
	unaccounted := remainingDuration(wall,
		pageBrokerStageDuration,
		pageBrokerMountDuration,
		pageBrokerCommitDuration,
		gpuDeviceMapDuration,
		result.OverlayCaptureDuration,
		result.CRIUPrepareDuration,
		result.CRIURestoreDuration,
		result.CUDARestoreDuration,
		groupDuration,
	)
	phases := map[string]string{
		"pagebroker_stage":  pageBrokerStageDuration.String(),
		"pagebroker_mount":  pageBrokerMountDuration.String(),
		"pagebroker_commit": pageBrokerCommitDuration.String(),
		"gpu_device_map":    gpuDeviceMapDuration.String(),
		"overlay_capture":   result.OverlayCaptureDuration.String(),
		"criu_prepare":      result.CRIUPrepareDuration.String(),
		"criu_restore":      result.CRIURestoreDuration.String(),
		"cuda_restore":      result.CUDARestoreDuration.String(),
		"unaccounted":       unaccounted.String(),
	}
	if req.Group != nil {
		phases["group"] = groupDuration.String()
	}
	summary := map[string]any{
		"duration": wall.String(),
		"phases":   phases,
	}
	if !req.StartedAt.IsZero() {
		summary["started_to_complete"] = time.Since(req.StartedAt).String()
	}
	log.Info("Restore timing summary", "restore", summary)
	log.Info("=== External restore completed ===",
		"restored_pid", result.RestoredPID,
		"placeholder_host_pid", snap.PlaceholderPID,
	)

	restored.RestoredPID = result.RestoredPID
	if req.Group == nil {
		restored.PlaceholderHostPID = snap.PlaceholderPID
	}
	return restored, nil
}

// publicationDirectory returns the directory of a publication in a filesystem
// store, or "" for a publication in an object store, which has no direct read.
func publicationDirectory(artifact *pagebroker.PublishedArtifact) string {
	store := artifact.GetStorage().GetFilesystem().GetDirectory()
	if store == "" {
		return ""
	}
	return filepath.Join(store, artifact.GetArtifactHandle())
}

// prepareRestoreSource starts the PageBroker transaction that stages, or for a
// direct restore opens in place, the checkpoint this restore reads from. A
// bound restore is direct only from a filesystem store.
func prepareRestoreSource(ctx context.Context, broker pagebroker.Client, transactionID string, bound, usePageBrokerGPU, direct bool, publishedArtifact *pagebroker.PublishedArtifact, artifactPath string, gpuContext *pagebroker.GpuContext) (staged string, gpu *pagebroker.CustomStorageExecution, err error) {
	if bound && direct {
		if usePageBrokerGPU {
			gpu, err = broker.PrepareGPUDirectArtifactRestore(ctx, transactionID, publishedArtifact, gpuContext)
			return "", gpu, err
		}
		err = broker.DirectArtifactRestore(ctx, transactionID, publishedArtifact)
		return "", nil, err
	}
	if bound {
		if usePageBrokerGPU {
			// Bound GPU restore.
			staged, gpu, err = broker.PrepareGPUStagedArtifactRestore(ctx, transactionID, publishedArtifact, nil, gpuContext)
			return staged, gpu, err
		}
		// Bound CPU restore.
		staged, err = broker.StagedArtifactRestore(ctx, transactionID, publishedArtifact, nil)
		return staged, nil, err
	}
	if usePageBrokerGPU {
		if direct {
			// Legacy GPU restore, direct from the filesystem artifact.
			gpu, err = broker.PrepareGPUDirectRestore(ctx, transactionID, artifactPath, gpuContext)
			return "", gpu, err
		}
		// Legacy GPU restore, staged through PageBroker.
		staged, gpu, err = broker.PrepareGPUStagedRestore(ctx, transactionID, artifactPath, gpuContext)
		return staged, gpu, err
	}
	if direct {
		// Legacy CPU restore, direct from the filesystem artifact.
		err = broker.DirectRestore(ctx, transactionID, artifactPath)
		return "", nil, err
	}
	// Legacy CPU restore, staged through PageBroker.
	staged, err = broker.StagedRestore(ctx, transactionID, artifactPath)
	return staged, nil, err
}

// mountRestoreSource mounts the direct artifact or the PageBroker-staged copy into
// the placeholder and reports which path nsrestore should read the checkpoint from.
func mountRestoreSource(ctx context.Context, mounts RestoreMounter, bundleMount nsmount.MountPoint, direct bool, artifactPath, staged string) (nsmount.MountPoint, string, error) {
	if direct {
		sourceMount, err := mounts.MountArtifact(ctx, bundleMount, artifactPath)
		return sourceMount, nsmount.CheckpointDst, err
	}
	sourceMount, err := mounts.MountPageBroker(ctx, bundleMount, staged)
	return sourceMount, nsmount.PageBrokerDst, err
}

func remainingDuration(wall time.Duration, parts ...time.Duration) time.Duration {
	var sum time.Duration
	for _, part := range parts {
		sum += part
	}
	if wall <= sum {
		return 0
	}
	return wall - sum
}

// restoreLogName returns the name of this attempt's restore log in the
// container, or "" when nsrestore did not report a valid one.
func restoreLogName(req RestoreRequest, result *RestoreInNamespaceResult) string {
	if req.RestoreLog == nil {
		return criu.RestoreLogFilename
	}
	// nsrestore reports the usual name when it could not give the attempt a
	// log of its own. CRIU then writes restore.log, as with preserveLogs off.
	if result.RestoreLog != criu.RestoreLogFilename && !restorelogs.ValidName(result.RestoreLog) {
		return ""
	}
	return result.RestoreLog
}

func validateRestoredProcess(targetRoot string, restoredPID int, restoreLog string, log logr.Logger) error {
	procRoot := filepath.Join(targetRoot, "proc")
	if err := snapshotruntime.ValidateProcessState(procRoot, restoredPID); err != nil {
		restoreLogPath := ""
		if restoreLog != "" {
			restoreLogPath = filepath.Join(targetRoot, "var", "criu-work", restoreLog)
		} else {
			log.Info("The restore log is not available: nsrestore did not report its name")
		}
		logging.LogProcessDiagnostics(procRoot, restoredPID, restoreLogPath, log)
		return err
	}
	return nil
}

func validateRestoreManifest(req RestoreRequest, manifest *types.CheckpointManifest) error {
	if manifest.Artifact.ContentUID != req.ContentUID || manifest.Artifact.ContainerName != req.ArtifactContainerName {
		return fmt.Errorf(
			"checkpoint manifest artifact %s/%s does not match requested artifact %s/%s",
			manifest.Artifact.ContentUID,
			manifest.Artifact.ContainerName,
			req.ContentUID,
			req.ArtifactContainerName,
		)
	}
	// The member's connections to the other members, and the memory it shares
	// with them, restore only with the group.
	if manifest.PodGroup != nil && req.Group == nil {
		return fmt.Errorf("the checkpoint is member %s of pod group capture %s, and restores only with its group",
			manifest.PodGroup.MemberID, manifest.PodGroup.CaptureUID)
	}
	return nil
}

func validateCustomStorageRestore(req RestoreRequest, manifest *types.CheckpointManifest) error {
	if !manifest.CUDA.CustomStorage {
		return nil
	}
	if !req.CustomStorageAvailable {
		return fmt.Errorf("PageBroker does not support CustomStorage restore")
	}
	return nil
}

// lsmProfileFromSpec returns the security label the runtime gave the
// placeholder container, in CRIU's lsm_profile form, so the restored
// processes take the container's label, as runc does on its restores. A
// container without a label gets CRIU's "none".
func lsmProfileFromSpec(spec *specs.Spec) string {
	if spec == nil || spec.Process == nil {
		return criu.LSMProfileNone
	}
	if p := spec.Process.ApparmorProfile; p != "" && p != "unconfined" {
		return "apparmor:" + p
	}
	if spec.Process.SelinuxLabel != "" {
		return "selinux:" + spec.Process.SelinuxLabel
	}
	return criu.LSMProfileNone
}

// mountLabelFromSpec returns the SELinux label the runtime gave the
// placeholder container's mounts, for CRIU's lsm_mount_context, as CRI-O and
// Podman pass it on their restores. A container without one gets "".
func mountLabelFromSpec(spec *specs.Spec) string {
	if spec == nil || spec.Linux == nil {
		return ""
	}
	return spec.Linux.MountLabel
}

// readInitCmdline returns the command line of the container's PID 1, given
// its host PID. Tests replace it.
var readInitCmdline = func(pid int) (string, error) {
	details, err := snapshotruntime.ReadProcessDetails(snapshotruntime.HostProcPath, pid)
	if err != nil {
		return "", err
	}
	return details.Cmdline, nil
}

// CheckRestoreProxy refuses a container whose PID 1 is not the restore proxy.
// The agent's NRI plugin makes the proxy PID 1 when the container is created.
// Without the proxy, nothing in the container waits for the restore, and the
// container does not end when the restored workload does.
//
// The controller calls it too during post-restart recovery, where a cold-started
// container's PID 1 is already the workload command and must fail immediately.
func CheckRestoreProxy(pid int) error {
	cmdline, err := readInitCmdline(pid)
	if err != nil {
		return fmt.Errorf("read the command of the container's PID 1: %w", err)
	}
	// Adding " " makes sure the path is not just the start of a different app's name (snapshot-restore-proxy-other).
	if !strings.HasPrefix(cmdline+" ", podcontract.RestoreProxyPath+" ") {
		return nonRetryable(fmt.Errorf("the container's PID 1 is %q, not %s: the agent's NRI plugin did not set up this container; check that NRI is enabled in the container runtime",
			cmdline, podcontract.RestoreProxyPath))
	}
	return nil
}

// restoreProxyStartupTimeout and restoreProxyPollInterval bound how long
// WaitForRestoreProxy waits for the OCI runtime init process (such as runc
// init) to finish execve into the restore proxy. Tests override them.
var (
	restoreProxyStartupTimeout = 2 * time.Second
	restoreProxyPollInterval   = 10 * time.Millisecond
)

func specUsesRestoreProxy(spec *specs.Spec) bool {
	return spec != nil &&
		spec.Process != nil &&
		len(spec.Process.Args) > 0 &&
		spec.Process.Args[0] == podcontract.RestoreProxyPath
}

// WaitForRestoreProxy checks that PID 1 is the restore proxy. When the
// container's OCI spec configures the restore proxy as PID 1, it polls briefly
// so a container whose runtime init process (e.g. runc init) has not finished
// execve yet is not mistaken for one created without NRI.
func WaitForRestoreProxy(ctx context.Context, pid int, spec *specs.Spec) error {
	err := CheckRestoreProxy(pid)
	if err == nil || !specUsesRestoreProxy(spec) || errors.Is(err, os.ErrNotExist) || ctx.Err() != nil {
		return err
	}

	deadline := time.NewTimer(restoreProxyStartupTimeout)
	defer deadline.Stop()
	ticker := time.NewTicker(restoreProxyPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return err
		case <-deadline.C:
			return CheckRestoreProxy(pid)
		case <-ticker.C:
			err = CheckRestoreProxy(pid)
			if err == nil || errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
}

func inspectRestore(
	ctx context.Context,
	rt snapshotruntime.Runtime,
	log logr.Logger,
	req RestoreRequest,
	manifest *types.CheckpointManifest,
) (*types.RestoreContainerSnapshot, time.Duration, error) {
	var (
		placeholderPID int
		ociSpec        *specs.Spec
		err            error
	)
	if req.ContainerID != "" {
		placeholderPID, ociSpec, err = rt.ResolveContainer(ctx, req.ContainerID)
	} else {
		placeholderPID, ociSpec, err = rt.ResolveContainerByPod(ctx, req.PodName, req.PodNamespace, req.DestinationContainerName)
	}
	if err != nil {
		return nil, 0, fmt.Errorf("failed to resolve placeholder container: %w", err)
	}
	log.V(1).Info("Resolved placeholder container", "pid", placeholderPID)
	if !req.WithoutProxy {
		if err := WaitForRestoreProxy(ctx, placeholderPID, ociSpec); err != nil {
			return nil, 0, err
		}
	}

	// Read only for the image-digest check, which treats a blank value as
	// unknown, so neither a skipped gate nor a runtime that cannot answer is
	// worth failing a restore over.
	targetImageID := ""
	if !req.SkipCompatCheck && manifest.K8s.ImageID != "" {
		if req.ContainerID == "" {
			log.Info("No container ID for this restore; not comparing the runtime image ID")
		} else {
			targetImageID, err = rt.ResolveContainerImageID(ctx, req.ContainerID)
			if err != nil {
				log.Error(err, "Failed to resolve the placeholder image ID; not comparing it",
					"containerID", req.ContainerID)
				targetImageID = ""
			}
		}
	}

	cgroupRoot, err := resolveCgroupRootFromHostPID(placeholderPID)
	if errors.Is(err, snapshotruntime.ErrCgroupV1Unsupported) {
		return nil, 0, fmt.Errorf("cannot restore into the destination container: %w", err)
	}
	if err != nil {
		log.Error(err, "Failed to resolve placeholder cgroup root; proceeding without explicit cgroup remap")
		cgroupRoot = ""
	}

	targetRoot := fmt.Sprintf("%s/%d/root", snapshotruntime.HostProcPath, placeholderPID)
	lsmProfile := lsmProfileFromSpec(ociSpec)
	if err := snapshotruntime.ValidateNativeTmpfs(ociSpec, manifest.CRIUDump); err != nil {
		return nil, 0, err
	}
	if err := refuseUnlabeledRestore(manifest, lsmProfile); err != nil {
		return nil, 0, err
	}
	if err := refuseUserNamespaceRestore(ociSpec); err != nil {
		return nil, 0, err
	}

	var (
		targetGPUs       compat.GPUInfo
		targetGPUUUIDs   []string
		discoverDuration time.Duration
	)
	if !manifest.CUDA.IsEmpty() {
		if len(manifest.CUDA.SourceGPUUUIDs) == 0 {
			return nil, 0, fmt.Errorf("missing source GPU UUIDs in checkpoint manifest")
		}
		discoverStart := time.Now()
		// One nvidia-smi answers both the MIG check and GPU discovery.
		visible := cuda.ListVisibleGPUs(ctx, hostProcPath, placeholderPID, ociSpec)
		if err := refuseMIGRestore(log, placeholderPID, visible, req.SkipCompatCheck); err != nil {
			return nil, 0, err
		}
		var env []string
		if ociSpec != nil && ociSpec.Process != nil {
			env = ociSpec.Process.Env
		}
		targetGPUs, err = cuda.DiscoverGPUs(ctx, req.Clientset, req.PodName, req.PodNamespace,
			req.DestinationContainerName, env, visible, log)
		discoverDuration = time.Since(discoverStart)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to get target GPU UUIDs: %w", err)
		}
		targetGPUUUIDs = cuda.GPUUUIDs(targetGPUs)
	}

	deviceMapStart := time.Now()
	cudaDeviceMap, gpuMountAliases, err := prepareGPUMapping(
		log, manifest, targetGPUUUIDs,
		func() (map[string]string, error) {
			return cuda.ResolveDevicePaths(snapshotruntime.HostProcPath, placeholderPID, targetGPUUUIDs)
		},
	)
	if err != nil {
		return nil, 0, err
	}
	deviceMapDuration := time.Since(deviceMapStart)

	if err := inspectCompatibility(log, manifest, targetGPUs, gpuMountAliases, targetRoot, targetImageID, req.SkipCompatCheck); err != nil {
		return nil, 0, err
	}
	// Even when policy checks are skipped, CUDA requires one target per source.
	if len(targetGPUUUIDs) != len(manifest.CUDA.SourceGPUUUIDs) {
		return nil, 0, fmt.Errorf("source and target GPU counts differ")
	}

	var process *specs.Process
	if ociSpec != nil {
		process = ociSpec.Process
	}
	return &types.RestoreContainerSnapshot{
		TargetGPUUUIDs:  targetGPUUUIDs,
		PlaceholderPID:  placeholderPID,
		TargetRoot:      targetRoot,
		CgroupRoot:      cgroupRoot,
		LSMProfile:      lsmProfile,
		LSMMountContext: mountLabelFromSpec(ociSpec),
		CUDADeviceMap:   cudaDeviceMap,
		GPUMountAliases: gpuMountAliases,
		Process:         process,
	}, discoverDuration + deviceMapDuration, nil
}

// existingMountPaths reports which recorded mount destinations resolve inside
// the placeholder's rootfs. Only what the checkpoint recorded is looked up, so a
// gate on this path costs one stat per volume the checkpoint actually used.
//
// Only a path that is definitely absent is left out. Any other stat failure is
// this agent failing to look rather than the pod missing a volume, and reporting
// it as missing would refuse a restore that would have worked.
func existingMountPaths(targetRoot string, destinations []string, aliases map[string]string) []string {
	existing := make([]string, 0, len(destinations))
	for _, destination := range destinations {
		path := destination
		if alias, ok := aliases[path]; ok {
			path = alias
		}
		if _, err := os.Stat(filepath.Join(targetRoot, path)); !os.IsNotExist(err) {
			existing = append(existing, destination)
		}
	}
	return existing
}

// waitForPinnedRestoreContainer lets a transient CRI read recover within the
// attempt's context. A confirmed replacement cannot recover.
func waitForPinnedRestoreContainer(ctx context.Context, rt snapshotruntime.Runtime, id string, expectedPID int) error {
	var lastErr error
	err := wait.PollUntilContextCancel(ctx, 100*time.Millisecond, true, func(ctx context.Context) (bool, error) {
		lastErr = checkPinnedContainer(ctx, rt, id, expectedPID)
		switch {
		case lastErr == nil:
			return true, nil
		case errors.Is(lastErr, ErrPinnedContainerChanged):
			return false, lastErr
		case status.Code(lastErr) == codes.PermissionDenied, status.Code(lastErr) == codes.InvalidArgument, status.Code(lastErr) == codes.Unimplemented:
			return false, lastErr
		default:
			return false, nil
		}
	})
	if ctx.Err() != nil && err != nil {
		return errors.Join(err, lastErr)
	}
	return err
}

func execNSRestore(ctx context.Context, log logr.Logger, req RestoreRequest, snap *types.RestoreContainerSnapshot, mp nsmount.MountPoint, checkpointPath string, gpu *pagebroker.CustomStorageExecution, kept *keptConnections) (*RestoreInNamespaceResult, error) {

	cmd, closeFiles, err := snapshotruntime.CommandInNamespaces(ctx, snap.PlaceholderPID, mp.NsFd(),
		snap.TargetRoot, filepath.Join(nsmount.SnapshotBinSrc, "nsrestore"))
	if err != nil {
		return nil, err
	}
	defer closeFiles()
	args := []string{"--checkpoint-path", checkpointPath, "--bundle-dir", nsmount.SnapshotBinDst}

	if snap.CUDADeviceMap != "" {
		args = append(args, "--cuda-device-map", snap.CUDADeviceMap)
	}
	if len(snap.GPUMountAliases) > 0 {
		paths, err := json.Marshal(snap.GPUMountAliases)
		if err != nil {
			return nil, err
		}
		args = append(args, "--gpu-mount-aliases", string(paths))
	}
	if snap.CgroupRoot != "" {
		args = append(args, "--cgroup-root", snap.CgroupRoot)
	}
	if snap.LSMProfile != "" {
		args = append(args, "--lsm-profile", snap.LSMProfile)
	}
	if snap.LSMMountContext != "" {
		args = append(args, "--lsm-mount-context", snap.LSMMountContext)
	}
	if req.TargetPodIP != "" {
		args = append(args, "--target-pod-ip", req.TargetPodIP)
	}

	cmd.Args = append(cmd.Args, args...)
	if req.RestoreLog != nil {
		inheritRestoreLogSocket(cmd, req.RestoreLog)
	}
	var relay *group.Relay
	if req.Group != nil {
		relay, err = req.Group.OpenRelay(ctx)
		if err != nil {
			return nil, err
		}
		if relay != nil {
			defer func() {
				if err := relay.Close(); err != nil {
					log.Error(err, "The cuInterpose relay's session socket failed")
				}
			}()
		}
	}
	var hostProc *os.File
	if gpu != nil {
		hostProc, err = os.Open(snapshotruntime.HostProcPath)
		if err != nil {
			return nil, fmt.Errorf("open host proc for GPU PID resolution: %w", err)
		}
		defer hostProc.Close()
	}
	closeExtra, err := addNSRestoreFiles(ctx, cmd, kept, relay, gpu, hostProc)
	if err != nil {
		return nil, err
	}
	defer closeExtra()
	log.V(1).Info("Executing nsenter + nsrestore", "cmd", cmd.String())

	output := newNSRestoreOutput(os.Stderr)
	output.Attach(cmd)
	if err := cmd.Run(); err != nil {
		return nil, output.failure(err, ctx.Err())
	}
	return output.result()
}

// firstExtraFileDescriptor is the number that a child process has for the
// first of its command's extra files. Every descriptor that nsrestore inherits
// is appended to the extra files and named to nsrestore by the number that
// follows from its place there, so no two can have the same number.
const firstExtraFileDescriptor = 3

// inheritRelay gives nsrestore, which cmd runs, the session socket of the
// member's cuInterpose relay, and the arguments that place the relay in its
// pod group. The relay runs inside nsrestore, which hands it the socket.
func inheritRelay(cmd *exec.Cmd, relay *group.Relay) {
	cmd.Args = append(cmd.Args, "--relay-session-fd", strconv.Itoa(firstExtraFileDescriptor+len(cmd.ExtraFiles)),
		"--relay-args", strings.Join(relay.Args, " "))
	cmd.ExtraFiles = append(cmd.ExtraFiles, relay.File)
}

// inheritRestoreLogSocket gives nsrestore, which cmd runs, the socket on which
// it sends the restore log.
func inheritRestoreLogSocket(cmd *exec.Cmd, socket *os.File) {
	cmd.Args = append(cmd.Args, "--restore-log-fd", strconv.Itoa(firstExtraFileDescriptor+len(cmd.ExtraFiles)))
	cmd.ExtraFiles = append(cmd.ExtraFiles, socket)
}

// addNSRestoreFiles adds nsrestore's descriptors after the namespace files.
// The caller owns the supplied files and closes the cancellation pipe with
// the returned function once nsrestore exits.
func addNSRestoreFiles(ctx context.Context, cmd *exec.Cmd, kept *keptConnections, relay *group.Relay,
	execution *pagebroker.CustomStorageExecution, hostProc *os.File,
) (func(), error) {
	if kept != nil {
		kept.inherit(cmd)
	}
	if relay != nil {
		inheritRelay(cmd, relay)
	}
	if execution == nil {
		return func() {}, nil
	}
	gpuContext, err := json.Marshal(execution.GPUContext)
	if err != nil {
		return nil, fmt.Errorf("encode GPU context: %w", err)
	}
	cancelRead, cancelWrite, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("create nsrestore cancellation pipe: %w", err)
	}
	// nsenter forks for PID namespace entry. Keep cancellation active even if
	// its wrapper exits while nsrestore still holds the stdout pipe open.
	stopCancel := context.AfterFunc(ctx, func() { _ = cancelWrite.Close() })
	cmd.Cancel = func() error {
		_ = cancelWrite.Close()
		return nil
	}
	// Cooperative cancellation lets nsrestore drain GPU work. Do not kill
	// it after the default wait delay.
	cmd.WaitDelay = 0
	inherited := []struct {
		flag string
		file *os.File
	}{
		{"--pagebroker-socket-directory-fd", execution.SocketDirectory},
		{"--host-proc-fd", hostProc},
		{"--pagebroker-execution-fd", execution.Socket},
		{"--cancel-fd", cancelRead},
		{"--pagebroker-process-fd", execution.BrokerProcess},
	}
	for _, item := range inherited {
		cmd.Args = append(cmd.Args, item.flag, strconv.Itoa(firstExtraFileDescriptor+len(cmd.ExtraFiles)))
		cmd.ExtraFiles = append(cmd.ExtraFiles, item.file)
	}
	cmd.Args = append(cmd.Args,
		"--pagebroker-transaction", execution.TransactionID,
		"--pagebroker-socket-name", execution.SocketName,
		"--gpu-context", string(gpuContext),
	)
	return func() {
		stopCancel()
		cancelRead.Close()
		cancelWrite.Close()
	}, nil
}
