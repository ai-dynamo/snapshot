// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package maintenance

import (
	"context"
	"strings"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/maintenance/backends"
	operatortypes "github.com/ai-dynamo/snapshot/operator/internal/types"
	"github.com/go-logr/logr"
)

// Backend performs maintenance storage operations for one configured store.
type Backend interface {
	Name() string
	// Delete is a no-op when contentUID has nothing to remove.
	Delete(ctx context.Context, contentUID string) error
	// DeleteHandles removes only the artifacts that the handles name below the
	// directory of contentUID. It leaves the markers and any other file.
	DeleteHandles(ctx context.Context, contentUID string, handles []string) error
	Candidates(ctx context.Context, logger logr.Logger) (map[string]struct{}, error)
	// ReadMarker returns a marker file of one content directory, or false
	// when it is absent.
	ReadMarker(ctx context.Context, contentUID, name string) ([]byte, bool, error)
	// WriteMarker creates a marker file and never changes one that exists. It
	// reports whether it created the file.
	WriteMarker(ctx context.Context, contentUID, name string, data []byte) (bool, error)
	// PublicationExists reports whether the store holds a complete
	// publication at the artifact handle. The handle can be below the
	// directory of any content. The error is ErrInvalidHandle for a handle
	// that does not name a publication.
	PublicationExists(ctx context.Context, handle string) (bool, error)
}

// ErrInvalidHandle means that an artifact handle does not name a publication.
// A retry does not help.
var ErrInvalidHandle = backends.ErrInvalidHandle

// PublicationChecker reports whether a SnapshotStore holds a publication. The
// Queue implements it for the controllers.
type PublicationChecker interface {
	PublicationExists(ctx context.Context, store *snapshotv1alpha1.SnapshotStore, handle string) (bool, error)
}

// NonTargetArtifactBackend adds failed SnapshotJob non-target artifact cleanup for stores that support
// the managed non-target artifact namespace. S3 artifact maintenance does not own it.
type NonTargetArtifactBackend interface {
	Backend
	DeleteNonTargetArtifacts(ctx context.Context, jobUID string) error
	NonTargetArtifactCandidates(ctx context.Context, logger logr.Logger) (map[string]struct{}, error)
}

// BackendRegistry looks up a Backend by Name(), case-insensitively.
type BackendRegistry struct {
	backends map[string]Backend
}

// Init registers the backend of the configured storage base path. Content with
// no store binding and failed SnapshotJob attempts live there. An S3 store has
// no base path; its content is bound, so the SnapshotStore that it names
// serves it.
func (r *BackendRegistry) Init(_ context.Context, cfg operatortypes.ArtifactCleanupConfig) error {
	configuredBackend := cfg.BackendType
	if configuredBackend == "" {
		configuredBackend = backends.NamePVC
	}
	if strings.EqualFold(configuredBackend, backends.NamePVC) {
		r.register(backends.NewPVCBackend(cfg.BasePath))
	}
	return nil
}

func (r *BackendRegistry) register(backend Backend) {
	if r.backends == nil {
		r.backends = make(map[string]Backend)
	}
	r.backends[strings.ToUpper(backend.Name())] = backend
}

func (r *BackendRegistry) Get(name string) (Backend, bool) {
	backend, ok := r.backends[strings.ToUpper(name)]
	return backend, ok
}
