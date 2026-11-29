// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package snapshotstore

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func claims(mounted ...string) Claims {
	return Claims{
		BasePath: "/checkpoints", ListedDirectory: ".claims", DefaultClaim: "snapshot-pvc",
		Listed: []string{"team-a", "team-b"},
		MountPoints: func() (map[string]bool, error) {
			points := map[string]bool{"/": true}
			for _, mount := range mounted {
				points[mount] = true
			}
			return points, nil
		},
	}
}

func TestStoreDirectoryOfTheDefaultClaimAndAListedClaim(t *testing.T) {
	c := claims("/checkpoints", "/checkpoints/.claims/team-a")
	for _, tc := range []struct {
		claim, subPath, want string
	}{
		{"snapshot-pvc", "/", "/checkpoints"},
		{"snapshot-pvc", "", "/checkpoints"},
		{"snapshot-pvc", "/archive", "/checkpoints/archive"},
		{"team-a", "/", "/checkpoints/.claims/team-a"},
		{"team-a", "/prod/x", "/checkpoints/.claims/team-a/prod/x"},
		{"team-a", "/prod//x/", "/checkpoints/.claims/team-a/prod/x"},
	} {
		got, err := c.StoreDirectory(&snapshotv1alpha1.PVCStoreSpec{ClaimName: tc.claim, SubPath: tc.subPath})
		require.NoError(t, err, "%s %s", tc.claim, tc.subPath)
		assert.Equal(t, tc.want, got)
	}
}

func TestStoreDirectoryRefusesAClaimTheAgentDoesNotMount(t *testing.T) {
	_, err := claims("/checkpoints").StoreDirectory(&snapshotv1alpha1.PVCStoreSpec{ClaimName: "team-c", SubPath: "/"})

	requireUnavailable(t, err, `claim "team-c" is not mounted by the agent`)
}

func TestStoreDirectoryRefusesAListedClaimWithNothingMountedOnIt(t *testing.T) {
	_, err := claims("/checkpoints").StoreDirectory(&snapshotv1alpha1.PVCStoreSpec{ClaimName: "team-b", SubPath: "/prod"})

	requireUnavailable(t, err, `claim "team-b" is not mounted at /checkpoints/.claims/team-b`)
}

func TestStoreDirectoryRefusesTheDefaultClaimWithNothingMountedOnIt(t *testing.T) {
	_, err := claims().StoreDirectory(&snapshotv1alpha1.PVCStoreSpec{ClaimName: "snapshot-pvc", SubPath: "/"})

	requireUnavailable(t, err, "is not mounted at /checkpoints")
}

func TestStoreDirectoryRefusesASubPathThatLeavesTheClaim(t *testing.T) {
	_, err := claims("/checkpoints").StoreDirectory(&snapshotv1alpha1.PVCStoreSpec{ClaimName: "snapshot-pvc", SubPath: "/a/../../b"})

	requireUnavailable(t, err, "leaves the claim")
}

func TestStoreDirectoryRefusesWhenTheMountTableCannotBeRead(t *testing.T) {
	c := claims("/checkpoints")
	c.MountPoints = func() (map[string]bool, error) { return nil, errors.New("permission denied") }
	_, err := c.StoreDirectory(&snapshotv1alpha1.PVCStoreSpec{ClaimName: "snapshot-pvc"})
	requireUnavailable(t, err, "permission denied")

	c.MountPoints = nil
	_, err = c.StoreDirectory(&snapshotv1alpha1.PVCStoreSpec{ClaimName: "snapshot-pvc"})
	requireUnavailable(t, err, "cannot be read")
}

func TestStoreDirectoryKnowsNoDefaultClaimWithoutOne(t *testing.T) {
	c := claims("/checkpoints")
	c.DefaultClaim = ""

	_, err := c.StoreDirectory(&snapshotv1alpha1.PVCStoreSpec{ClaimName: "snapshot-pvc"})

	requireUnavailable(t, err, "is not mounted by the agent")
}

const mountinfo = `22 1 0:21 / / rw,relatime - overlay overlay rw
40 22 0:35 / /checkpoints rw,relatime shared:5 - nfs4 server:/export rw
41 40 0:36 / /checkpoints/.claims/team-a rw,relatime shared:6 - nfs4 server:/a rw
42 22 0:37 / /mnt/with\040space rw - tmpfs tmpfs rw
`

func TestParseMountPoints(t *testing.T) {
	points, err := parseMountPoints(strings.NewReader(mountinfo))

	require.NoError(t, err)
	assert.Equal(t, map[string]bool{
		"/": true, "/checkpoints": true, "/checkpoints/.claims/team-a": true, "/mnt/with space": true,
	}, points)
}

func TestParseMountPointsRefusesAShortLine(t *testing.T) {
	_, err := parseMountPoints(strings.NewReader("22 1 0:21 /\n"))

	require.Error(t, err)
}

func TestReadMountPointsReadsAFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "mountinfo")
	require.NoError(t, os.WriteFile(file, []byte(mountinfo), 0o600))

	points, err := ReadMountPoints(file)
	require.NoError(t, err)
	assert.True(t, points["/checkpoints"])

	_, err = ReadMountPoints(filepath.Join(t.TempDir(), "missing"))
	require.Error(t, err)
}
