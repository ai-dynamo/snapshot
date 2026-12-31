// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package types defines shared data types used across snapshot packages.
package types

import (
	"fmt"
	"math"
	"os"
	"strings"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// CheckpointBasePath is the fixed agent-side checkpoint mount. The privileged
// helper independently enforces the same path.
const CheckpointBasePath = "/checkpoints"

// ListedClaimsDirectory is the directory in CheckpointBasePath that holds the
// mounts of the listed claims.
const ListedClaimsDirectory = ".claims"

// NodeCacheBasePath is the fixed agent-side mount of the node cache. The
// privileged mount helper enforces the same path.
const NodeCacheBasePath = "/node-cache"

// RestoreLogsBasePath is the fixed agent-side mount of the node directory that
// keeps restore logs when restore.preserveLogs is enabled.
const RestoreLogsBasePath = "/restore-logs"

// AgentConfig holds static checkpoint settings plus runtime fields populated at startup.
type AgentConfig struct {
	NodeName               string          `yaml:"-"`
	HostKernelVersion      string          `yaml:"-"`
	HostCPUFeatures        []string        `yaml:"-"`
	CustomStorageAvailable bool            `yaml:"-"`
	Storage                StorageSpec     `yaml:"storage"`
	Overlay                OverlaySettings `yaml:"overlay"`
	PageBroker             PageBrokerSpec  `yaml:"pageBroker"`
	Checkpoint             CheckpointSpec  `yaml:"checkpoint"`
	Restore                RestoreSpec     `yaml:"restore"`
	CRIU                   CRIUSettings    `yaml:"criu"`
}

func (c *AgentConfig) LoadEnvOverrides() {
	if v := os.Getenv("NODE_NAME"); v != "" {
		c.NodeName = v
	}
}

func (c *AgentConfig) Validate() error {
	storageType := strings.TrimSpace(c.Storage.Type)
	if storageType == "" {
		storageType = "pvc"
	}
	if storageType != "pvc" {
		return &ConfigError{Field: "storage.type", Message: fmt.Sprintf("unsupported storage type %q; only pvc is implemented today", storageType)}
	}
	basePath := c.Storage.BasePath
	if basePath != CheckpointBasePath {
		return &ConfigError{Field: "storage.basePath", Message: fmt.Sprintf("storage.basePath must be %q", CheckpointBasePath)}
	}
	c.Storage.BasePath = basePath
	if err := c.Storage.validateClaimNames(); err != nil {
		return err
	}
	if strings.TrimSpace(c.PageBroker.ControlSocketPath) == "" {
		return &ConfigError{Field: "pageBroker.controlSocketPath", Message: "pageBroker.controlSocketPath is required"}
	}
	c.PageBroker.RestoreMode = strings.ToLower(strings.TrimSpace(c.PageBroker.RestoreMode))
	switch c.PageBroker.RestoreMode {
	case "":
		c.PageBroker.RestoreMode = "direct"
	case "staged", "direct":
	default:
		return &ConfigError{Field: "pageBroker.restoreMode", Message: "pageBroker.restoreMode must be staged or direct"}
	}
	if c.CRIU.TcpClose && c.CRIU.TcpEstablished {
		return &ConfigError{
			Field:   "criu",
			Message: "tcpClose and tcpEstablished cannot both be true",
		}
	}
	switch strings.ToLower(strings.TrimSpace(c.CRIU.ImageIoMode)) {
	case "", "writeback", "direct":
	default:
		return &ConfigError{
			Field:   "criu.imageIoMode",
			Message: fmt.Sprintf("unsupported imageIoMode %q; expected %q, %q, or empty", c.CRIU.ImageIoMode, "writeback", "direct"),
		}
	}
	if err := c.Checkpoint.Validate(); err != nil {
		return err
	}
	return c.Restore.Validate()
}

// StorageSpec holds snapshot storage settings that are local to the agent deployment.
type StorageSpec struct {
	Type     string `yaml:"type"`
	BasePath string `yaml:"basePath"`

	// NodeCacheEnabled turns on restores from the node cache, which is always
	// mounted at NodeCacheBasePath.
	NodeCacheEnabled bool `yaml:"nodeCacheEnabled"`

	// ClaimName is the claim mounted at BasePath. Empty when no claim is
	// mounted there.
	ClaimName string `yaml:"claimName"`

	// ClaimNames lists the claims mounted below ListedClaimsDirectory in
	// BasePath, each in a directory of its name.
	ClaimNames []string `yaml:"claimNames"`
}

func (s *StorageSpec) validateClaimNames() error {
	seen := map[string]bool{}
	for _, claim := range s.ClaimNames {
		if claim == "" || claim == "." || claim == ".." || strings.ContainsAny(claim, "/\\") {
			return &ConfigError{Field: "storage.claimNames", Message: fmt.Sprintf("claim name %q cannot be a directory name", claim)}
		}
		if seen[claim] {
			return &ConfigError{Field: "storage.claimNames", Message: fmt.Sprintf("claim name %q is listed twice", claim)}
		}
		seen[claim] = true
	}
	return nil
}

type PageBrokerSpec struct {
	// RestoreMode selects the restore source. Empty defaults to direct.
	RestoreMode       string `yaml:"restoreMode"`
	ControlSocketPath string `yaml:"controlSocketPath"`

	// StagingPath is the memory-backed volume CRIU writes the image into. The
	// agent measures it to reject a capture that provably cannot fit; empty
	// turns that check off, which is what a config predating the field does.
	StagingPath string `yaml:"stagingPath"`
}

// DefaultCheckpointTimeoutSeconds bounds a dump for a config written before the field existed.
const DefaultCheckpointTimeoutSeconds = 3600

// defaultCheckpointRetryLimit keeps retry opt-in, so upgrading changes no existing capture.
const defaultCheckpointRetryLimit = 0

// maxTimeoutSeconds is the largest value that survives conversion to a time.Duration, which counts
// nanoseconds in an int64. Past it the multiplication wraps negative, and a negative timeout reads
// as "no timeout" at every call site — so an absurd value would silently remove the bound it asked
// for. Roughly 292 years; nothing legitimate comes near it.
const maxTimeoutSeconds = int64(math.MaxInt64) / int64(time.Second)

// CheckpointSpec holds settings for the CRIU dump.
type CheckpointSpec struct {
	// A pointer so absent and zero are distinguishable: a config predating this field omits it,
	// as does one still spelling it checkpointTimeoutSeconds, and an agent upgraded ahead of its
	// ConfigMap has to start — with the guard on.
	TimeoutSeconds *int `yaml:"timeoutSeconds"`

	// DefaultRetryLimit is how many times a failed capture may be retried, beyond the first
	// attempt, for a request that asks for no particular number. It is the default a request
	// falls back to, not a ceiling on what one may ask for: a request may set its own up to
	// MaxCheckpointRetryLimit, and so may this. Absent is read as defaultCheckpointRetryLimit.
	DefaultRetryLimit *int `yaml:"defaultRetryLimit"`
}

// ResolveRetryLimit reports the retries a capture may take. The request's own value wins when it
// has one — including an explicit 0, which asks for no retry — and absent defers to the cluster
// default. Absent and zero are different answers, which is why the request's value is a pointer.
func (c *CheckpointSpec) ResolveRetryLimit(requested *int32) int {
	if requested != nil {
		return int(*requested)
	}
	if c.DefaultRetryLimit == nil {
		return defaultCheckpointRetryLimit
	}
	return *c.DefaultRetryLimit
}

// CheckpointTimeout bounds one dump, defaulting when the config omits it.
func (c *CheckpointSpec) CheckpointTimeout() time.Duration {
	if c.TimeoutSeconds == nil {
		return DefaultCheckpointTimeoutSeconds * time.Second
	}
	return time.Duration(*c.TimeoutSeconds) * time.Second
}

func (c *CheckpointSpec) Validate() error {
	// Bounded the same as the spec fields, so the cluster default cannot hand a
	// request more attempts than the request could have asked for itself.
	if c.DefaultRetryLimit != nil && (*c.DefaultRetryLimit < 0 || *c.DefaultRetryLimit > snapshotv1alpha1.MaxCheckpointRetryLimit) {
		return &ConfigError{
			Field:   "checkpoint.defaultRetryLimit",
			Message: fmt.Sprintf("checkpoint.defaultRetryLimit must be between 0 and %d", snapshotv1alpha1.MaxCheckpointRetryLimit),
		}
	}
	if c.TimeoutSeconds == nil {
		return nil
	}
	if *c.TimeoutSeconds <= 0 {
		return &ConfigError{Field: "checkpoint.timeoutSeconds", Message: "checkpoint.timeoutSeconds must be greater than zero"}
	}
	if int64(*c.TimeoutSeconds) > maxTimeoutSeconds {
		return &ConfigError{
			Field:   "checkpoint.timeoutSeconds",
			Message: fmt.Sprintf("checkpoint.timeoutSeconds must not exceed %d", maxTimeoutSeconds),
		}
	}
	return nil
}

// defaultRestoreRetryLimit keeps restore retry opt-in, so upgrading changes no existing restore.
const defaultRestoreRetryLimit = 0

// RestoreSpec holds settings for the CRIU restore process.
type RestoreSpec struct {
	// TimeoutSeconds bounds a destination container's restore, across all of its attempts.
	TimeoutSeconds int `yaml:"timeoutSeconds"`

	// DefaultRetryLimit is how many more attempts a destination container gets after its first
	// restore attempt fails. Absent is read as defaultRestoreRetryLimit. A restore Pod can override
	// it with podcontract.RestoreRetryLimitAnnotation.
	DefaultRetryLimit *int `yaml:"defaultRetryLimit"`

	// SkipCompatCheck turns the restore compatibility gate off for every
	// restore this agent handles. It is the per-node escape hatch, for a
	// cluster admin who would otherwise be stuck annotating pods one by one.
	SkipCompatCheck bool `yaml:"skipCompatCheck"`

	// SnapshotWaitSeconds bounds how long a restore waits for its PodSnapshot
	// and bound PodSnapshotContent to exist and become Ready, measured from
	// when the earliest destination container started. Zero waits indefinitely.
	SnapshotWaitSeconds int `yaml:"snapshotWaitSeconds"`

	// PreserveLogs keeps a copy of each restore attempt's log on the node,
	// under RestoreLogsBasePath, after the restore Pod is gone.
	PreserveLogs PreserveLogsSpec `yaml:"preserveLogs"`
}

// PreserveLogsSpec bounds the restore logs kept on a node. Both limits cover
// the whole directory; the oldest logs are removed to make room for a new one.
// The chart mounts the directory from the node, so its path is a chart value
// only.
type PreserveLogsSpec struct {
	Enabled       bool  `yaml:"enabled"`
	MaxTotalBytes int64 `yaml:"maxTotalBytes"`
	MaxFiles      int   `yaml:"maxFiles"`
}

func (c *PreserveLogsSpec) Validate() error {
	if !c.Enabled {
		return nil
	}
	if c.MaxTotalBytes <= 0 {
		return &ConfigError{Field: "restore.preserveLogs.maxTotalBytes", Message: "restore.preserveLogs.maxTotalBytes must be greater than zero"}
	}
	if c.MaxFiles <= 0 {
		return &ConfigError{Field: "restore.preserveLogs.maxFiles", Message: "restore.preserveLogs.maxFiles must be greater than zero"}
	}
	return nil
}

// ResolveRetryLimit reports the retries a restore may take, defaulting when the config omits it.
func (c *RestoreSpec) ResolveRetryLimit() int {
	if c.DefaultRetryLimit == nil {
		return defaultRestoreRetryLimit
	}
	return *c.DefaultRetryLimit
}

func (c *RestoreSpec) RestoreTimeout() time.Duration {
	if c.TimeoutSeconds <= 0 {
		return 0
	}
	return time.Duration(c.TimeoutSeconds) * time.Second
}

// SnapshotWait returns the maximum time a restore waits for its snapshot to
// exist and become Ready, or 0 when the wait is unbounded.
func (c *RestoreSpec) SnapshotWait() time.Duration {
	if c.SnapshotWaitSeconds <= 0 {
		return 0
	}
	return time.Duration(c.SnapshotWaitSeconds) * time.Second
}

func (c *RestoreSpec) Validate() error {
	if c.DefaultRetryLimit != nil && *c.DefaultRetryLimit < 0 {
		return &ConfigError{Field: "restore.defaultRetryLimit", Message: "restore.defaultRetryLimit must not be negative"}
	}
	if c.TimeoutSeconds <= 0 {
		return &ConfigError{Field: "restore.timeoutSeconds", Message: "restore.timeoutSeconds must be greater than zero"}
	}
	if int64(c.TimeoutSeconds) > maxTimeoutSeconds {
		return &ConfigError{
			Field:   "restore.timeoutSeconds",
			Message: fmt.Sprintf("restore.timeoutSeconds must not exceed %d", maxTimeoutSeconds),
		}
	}
	if c.SnapshotWaitSeconds < 0 {
		return &ConfigError{Field: "restore.snapshotWaitSeconds", Message: "restore.snapshotWaitSeconds must not be negative"}
	}
	if int64(c.SnapshotWaitSeconds) > maxTimeoutSeconds {
		return &ConfigError{
			Field:   "restore.snapshotWaitSeconds",
			Message: fmt.Sprintf("restore.snapshotWaitSeconds must not exceed %d", maxTimeoutSeconds),
		}
	}
	return c.PreserveLogs.Validate()
}

// CRIUSettings holds CRIU-specific configuration options.
type CRIUSettings struct {
	GhostLimit        uint32 `yaml:"ghostLimit"`
	LogLevel          int32  `yaml:"logLevel"`
	WorkDir           string `yaml:"workDir"`
	AutoDedup         bool   `yaml:"autoDedup"`
	LazyPages         bool   `yaml:"lazyPages"`
	ShellJob          bool   `yaml:"shellJob"`
	TcpClose          bool   `yaml:"tcpClose"`
	TcpEstablished    bool   `yaml:"tcpEstablished"`
	FileLocks         bool   `yaml:"fileLocks"`
	OrphanPtsMaster   bool   `yaml:"orphanPtsMaster"`
	ExtUnixSk         bool   `yaml:"extUnixSk"`
	LinkRemap         bool   `yaml:"linkRemap"`
	ExtMasters        bool   `yaml:"extMasters"`
	ManageCgroupsMode string `yaml:"manageCgroupsMode"`
	ImageIoMode       string `yaml:"imageIoMode"`
	RstSibling        bool   `yaml:"rstSibling"`
	MntnsCompatMode   bool   `yaml:"mntnsCompatMode"`
	EvasiveDevices    bool   `yaml:"evasiveDevices"`
	ForceIrmap        bool   `yaml:"forceIrmap"`
	BinaryPath        string `yaml:"binaryPath"`
	LibDir            string `yaml:"libDir"`
	AllowUprobes      bool   `yaml:"allowUprobes"`
	SkipInFlight      bool   `yaml:"skipInFlight"`
}

// OverlaySettings is the static config for rootfs exclusions.
type OverlaySettings struct {
	Exclusions []string `yaml:"exclusions"`
}

// ConfigError represents a configuration validation error.
type ConfigError struct {
	Field   string
	Message string
}

func (e *ConfigError) Error() string {
	return fmt.Sprintf("config error: %s: %s", e.Field, e.Message)
}
