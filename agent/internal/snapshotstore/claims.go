// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package snapshotstore

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path"
	"strconv"
	"strings"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// Claims maps a claim to its mount path in the agent pod: the default claim at
// BasePath, and each listed claim in a directory of its name below
// ListedDirectory.
type Claims struct {
	BasePath        string
	ListedDirectory string
	DefaultClaim    string
	Listed          []string
	// MountPoints returns the mount points of the agent.
	MountPoints func() (map[string]bool, error)
}

// StoreDirectory returns the directory of a PVC store: the mount path of its
// claim joined with its subPath. The mount path must be a mount point; a
// directory that only exists is refused, so a snapshot is never written into
// the claim that the directory belongs to.
func (c Claims) StoreDirectory(store *snapshotv1alpha1.PVCStoreSpec) (string, error) {
	mountPath, ok := c.mountPath(store.ClaimName)
	if !ok {
		return "", unavailable("claim %q is not mounted by the agent on this node", store.ClaimName)
	}
	if c.MountPoints == nil {
		return "", unavailable("the mount table of the agent cannot be read")
	}
	mountPoints, err := c.MountPoints()
	if err != nil {
		return "", unavailable("read the mount table of the agent: %v", err)
	}
	if !mountPoints[mountPath] {
		return "", unavailable("claim %q is not mounted at %s on this node", store.ClaimName, mountPath)
	}
	subPath := path.Clean("/" + store.SubPath)
	for _, segment := range strings.Split(store.SubPath, "/") {
		if segment == ".." {
			return "", unavailable("subPath %q leaves the claim", store.SubPath)
		}
	}
	return path.Join(mountPath, subPath), nil
}

func (c Claims) mountPath(claim string) (string, bool) {
	if claim == "" || c.BasePath == "" {
		return "", false
	}
	if claim == c.DefaultClaim {
		return c.BasePath, true
	}
	for _, listed := range c.Listed {
		if listed == claim {
			return path.Join(c.BasePath, c.ListedDirectory, claim), true
		}
	}
	return "", false
}

// ReadMountPoints returns the mount points in a mountinfo file, such as
// /proc/self/mountinfo.
func ReadMountPoints(file string) (map[string]bool, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return parseMountPoints(f)
}

func parseMountPoints(r io.Reader) (map[string]bool, error) {
	mountPoints := map[string]bool{}
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 5 {
			return nil, fmt.Errorf("mountinfo line has %d fields", len(fields))
		}
		mountPoints[unescapeMountPath(fields[4])] = true
	}
	return mountPoints, scanner.Err()
}

// unescapeMountPath decodes the octal escapes the kernel writes for space,
// tab, newline and backslash.
func unescapeMountPath(value string) string {
	if !strings.Contains(value, `\`) {
		return value
	}
	var out strings.Builder
	for i := 0; i < len(value); i++ {
		if value[i] == '\\' && i+3 < len(value) {
			if code, err := strconv.ParseUint(value[i+1:i+4], 8, 8); err == nil {
				out.WriteByte(byte(code))
				i += 3
				continue
			}
		}
		out.WriteByte(value[i])
	}
	return out.String()
}
