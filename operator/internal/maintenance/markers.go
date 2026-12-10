// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package maintenance

import (
	"encoding/json"
	"time"
)

// markerVersion is the only version of the marker records that this release
// reads. A record with another version names no cluster.
const markerVersion = 1

// originRecord is the content of `.origin`. It names the cluster that created
// the directory of a content, and the PodSnapshot that asked for it.
type originRecord struct {
	Version   int       `json:"version"`
	ClusterID string    `json:"clusterID"`
	Time      time.Time `json:"time"`
	Namespace string    `json:"namespace"`
	Name      string    `json:"name"`
}

// retainedRecord is the content of `.retained`. The presence of the file is
// what counts; the fields tell an administrator where it came from.
type retainedRecord struct {
	Version   int       `json:"version"`
	ClusterID string    `json:"clusterID"`
	StoreName string    `json:"storeName,omitempty"`
	StoreID   string    `json:"storeID,omitempty"`
	Time      time.Time `json:"time"`
}

// namesCluster reports whether data is an origin record of clusterID. A
// record that cannot be read, or has another version, names no cluster.
func originNamesCluster(data []byte, clusterID string) bool {
	var record originRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return false
	}
	return record.Version == markerVersion && record.ClusterID != "" && record.ClusterID == clusterID
}
