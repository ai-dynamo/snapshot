// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package backends

import (
	"errors"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
)

const (
	// containersDirectory holds the publications of a content, one for each
	// container. PageBroker defines the layout; do not change it here alone.
	containersDirectory = "containers"
	// pvcPublicationMark is the file at the root of a publication in a
	// filesystem store. PageBroker treats a publication as complete when it
	// exists.
	pvcPublicationMark = "manifest.yaml"
	// s3PublicationMark is the index object of a publication in S3.
	// PageBroker writes it after every other object of the publication.
	s3PublicationMark = "index.json"
	// maxArtifactUIDBytes is the longest UID that PageBroker accepts in a
	// handle.
	maxArtifactUIDBytes = 256
)

// ErrInvalidHandle means that an artifact handle does not name a publication.
// A retry does not help.
var ErrInvalidHandle = errors.New("artifact handle does not name a publication")

// publicationHandle returns the content UID and the container that an
// artifact handle names. A handle has the form
// "artifacts/<uid>/containers/<container>" and no other, which is also the
// only form that PageBroker restores from. The UID can be the UID of any
// content: the handle of an imported snapshot names the content of the
// cluster that took it.
//
// The rules are not looser than those of PageBroker, so a handle that passes
// here is one that a restore accepts. The container is a DNS label, as in
// PageBroker. That also refuses the names that PageBroker gives to a
// publication that is not complete, such as "main.pagebroker-partial".
func publicationHandle(handle string) (uid, container string, err error) {
	segments := strings.Split(handle, "/")
	if len(segments) != 4 || segments[0] != artifact.DirectoryName || segments[2] != containersDirectory {
		return "", "", fmt.Errorf("%w: want artifacts/<uid>/containers/<container>", ErrInvalidHandle)
	}
	uid, container = segments[1], segments[3]
	if len(uid) > maxArtifactUIDBytes {
		return "", "", fmt.Errorf("%w: the UID is longer than %d bytes", ErrInvalidHandle, maxArtifactUIDBytes)
	}
	if err := artifact.ValidatePathElement("artifact owner UID", uid); err != nil {
		return "", "", fmt.Errorf("%w: %w", ErrInvalidHandle, err)
	}
	if problems := validation.IsDNS1123Label(container); len(problems) > 0 {
		return "", "", fmt.Errorf("%w: the container name is not a DNS label", ErrInvalidHandle)
	}
	return uid, container, nil
}

// handleSubpath returns the part of an artifact handle below the directory of
// the content, for example "containers/main" for
// "artifacts/<uid>/containers/main". It reports false for a handle that does
// not name a place below that directory, that has a "." or ".." segment, or
// that names a marker file. Such a handle is not the content's to delete.
func handleSubpath(contentUID, handle string) (string, bool) {
	rest, ok := strings.CutPrefix(handle, "artifacts/"+contentUID+"/")
	if !ok || rest == "" {
		return "", false
	}
	for _, segment := range strings.Split(rest, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return "", false
		}
	}
	if rest == MarkerOrigin || rest == MarkerRetained {
		return "", false
	}
	return rest, true
}
