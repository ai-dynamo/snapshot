// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package crds

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	utilyaml "k8s.io/apimachinery/pkg/util/yaml"

	"github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const (
	chartCRDDir       = "../../../charts/snapshot/crds"
	chartOperatorRBAC = "../../../charts/snapshot/templates/operator-rbac.yaml"
)

func readCRDDir(t *testing.T, dir string) map[string]string {
	t.Helper()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	manifests := make(map[string]string)
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".yaml" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", entry.Name(), err)
		}
		manifests[entry.Name()] = string(data)
	}
	return manifests
}

func TestAllCoversEveryGeneratedCRD(t *testing.T) {
	generated := readCRDDir(t, ".")
	if len(generated) == 0 {
		t.Fatal("no generated CRDs found; run 'make generate'")
	}

	all := All()
	if len(all) != len(generated) {
		t.Errorf("All() returns %d manifests but %d CRDs are generated", len(all), len(generated))
	}
	for name, manifest := range generated {
		if !slices.Contains(all, manifest) {
			t.Errorf("%s is generated but missing from All()", name)
		}
	}
}

func TestChartCopyMatchesGenerated(t *testing.T) {
	generated := readCRDDir(t, ".")
	chart := readCRDDir(t, chartCRDDir)

	for name, want := range generated {
		got, ok := chart[name]
		switch {
		case !ok:
			t.Errorf("%s is generated but absent from the chart; run 'make generate'", name)
		case got != want:
			t.Errorf("%s differs between the chart and this package; run 'make generate'", name)
		}
	}
	for name := range chart {
		if _, ok := generated[name]; !ok {
			t.Errorf("%s is in the chart but no longer generated; run 'make generate'", name)
		}
	}
}

func TestNamedAccessorsAreEmbedded(t *testing.T) {
	for name, manifest := range map[string]string{
		"podsnapshots.nvidia.com":           PodSnapshotCRD(),
		"podsnapshotcontents.nvidia.com":    PodSnapshotContentCRD(),
		"snapshotjobs.nvidia.com":           SnapshotJobCRD(),
		"snapshotstorageclasses.nvidia.com": SnapshotStorageClassCRD(),
	} {
		if !strings.Contains(manifest, "kind: CustomResourceDefinition") {
			t.Errorf("%s: not a CustomResourceDefinition", name)
		}
		if !strings.Contains(manifest, "name: "+name) {
			t.Errorf("%s: manifest does not declare that name", name)
		}
		if !slices.Contains(All(), manifest) {
			t.Errorf("%s: accessor returns a manifest that is not in All()", name)
		}
	}
}

// The group kinds have no named accessor: the crd-installer reaches them only
// through All().
func TestAllIncludesThePodGroupCRDs(t *testing.T) {
	for _, name := range []string{"podgroupsnapshots.nvidia.com", "podgroupsnapshotcontents.nvidia.com", "podgrouprestores.nvidia.com"} {
		if !slices.ContainsFunc(All(), func(manifest string) bool {
			return strings.Contains(manifest, "\n  name: "+name+"\n")
		}) {
			t.Errorf("All() has no CRD named %s; run 'make generate'", name)
		}
	}
}

// The crd-installer may get and patch only the CRDs that the chart names, so a
// CRD missing from that list stops the operator from starting.
func TestChartLetsTheInstallerApplyEveryCRD(t *testing.T) {
	rbac, err := os.ReadFile(chartOperatorRBAC)
	if err != nil {
		t.Fatalf("read %s: %v", chartOperatorRBAC, err)
	}
	for _, manifest := range All() {
		manifestJSON, err := utilyaml.ToJSON([]byte(manifest))
		if err != nil {
			t.Fatalf("convert CRD to JSON: %v", err)
		}
		var crd struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
		}
		if err := json.Unmarshal(manifestJSON, &crd); err != nil {
			t.Fatalf("decode CRD: %v", err)
		}
		if !strings.Contains(string(rbac), "- "+crd.Metadata.Name+"\n") {
			t.Errorf("%s does not let the crd-installer apply %s", chartOperatorRBAC, crd.Metadata.Name)
		}
	}
}

func TestAllReturnsACopy(t *testing.T) {
	first := All()
	if len(first) == 0 {
		t.Fatal("All() is empty")
	}
	first[0] = "mutated"

	if All()[0] == "mutated" {
		t.Error("All() exposes its backing array; callers can corrupt the embedded set")
	}
}

func TestSnapshotJobConditionsUseMapListSchema(t *testing.T) {
	schema := snapshotJobOpenAPISchema(t)
	conditions := nestedMap(t, schema, "properties", "status", "properties", "conditions")

	if got := conditions["x-kubernetes-list-type"]; got != "map" {
		t.Errorf("conditions x-kubernetes-list-type = %v, want map", got)
	}
	keys, ok := conditions["x-kubernetes-list-map-keys"].([]any)
	if !ok || len(keys) != 1 || keys[0] != "type" {
		t.Errorf("conditions x-kubernetes-list-map-keys = %v, want [type]", conditions["x-kubernetes-list-map-keys"])
	}
}

// A newer agent may publish a device vendor this CRD predates, and pruning it
// would silently drop values the object was told to carry.
func TestCheckpointSourceDevicesPreservesAVendorTheCRDPredates(t *testing.T) {
	manifestJSON, err := utilyaml.ToJSON([]byte(PodSnapshotContentCRD()))
	if err != nil {
		t.Fatalf("convert PodSnapshotContent CRD to JSON: %v", err)
	}
	var crd map[string]any
	if err := json.Unmarshal(manifestJSON, &crd); err != nil {
		t.Fatalf("decode PodSnapshotContent CRD: %v", err)
	}

	versions := nestedSlice(t, crd, "spec", "versions")
	if len(versions) == 0 {
		t.Fatal("PodSnapshotContent CRD has no versions")
	}
	version, ok := versions[0].(map[string]any)
	if !ok {
		t.Fatalf("PodSnapshotContent CRD version has type %T, want object", versions[0])
	}
	devices := nestedMap(t, version, "schema", "openAPIV3Schema",
		"properties", "status", "properties", "source", "properties", "devices")

	if devices["x-kubernetes-preserve-unknown-fields"] != true {
		t.Error("status.source.devices does not preserve unknown vendors")
	}
}

func TestSnapshotJobRejectsMissingSpecAndLongNamesAtAdmission(t *testing.T) {
	schema := snapshotJobOpenAPISchema(t)

	required := nestedSlice(t, schema, "required")
	if !slices.Contains(required, any("spec")) {
		t.Errorf("SnapshotJob required fields = %v, want spec", required)
	}

	const nameRule = "size(self.metadata.name) <= 63"
	validations := nestedSlice(t, schema, "x-kubernetes-validations")
	if !containsValidationRule(validations, nameRule) {
		t.Errorf("SnapshotJob root validations = %v, want rule %q", validations, nameRule)
	}
}

func TestSnapshotJobIncludesTemplateMetadataAdmissionRules(t *testing.T) {
	schema := snapshotJobOpenAPISchema(t)
	template := nestedMap(t, schema,
		"properties", "spec", "properties", "podSnapshotTemplate")
	metadata := nestedMap(t, template, "properties", "metadata")
	for _, field := range []string{"labels", "annotations"} {
		property := nestedMap(t, metadata, "properties", field)
		if got := property["maxProperties"]; got != float64(4096) {
			t.Errorf("PodSnapshot template metadata %s maxProperties = %v, want 4096", field, got)
		}
	}
	validations := nestedSlice(t, metadata, "x-kubernetes-validations")
	wantRules := []string{
		"!has(self.labels) || self.labels.all(k, !format.qualifiedName().validate(k).hasValue())",
		"!has(self.labels) || self.labels.all(k, size(self.labels[k]) <= 63)",
		"!has(self.annotations) || self.annotations.all(k, !format.qualifiedName().validate(k).hasValue())",
	}
	for _, rule := range wantRules {
		if !containsValidationRule(validations, rule) {
			t.Errorf("PodSnapshot template metadata validations = %v, want rule %q", validations, rule)
		}
	}

	templateValidations := nestedSlice(t, template, "x-kubernetes-validations")
	wantTemplateRules := []string{
		"!has(self.metadata) || !has(self.metadata.labels) || !('nvidia.com/snapshot-job' in self.metadata.labels)",
		"!has(self.metadata) || !has(self.metadata.labels) || !('nvidia.com/snapshot-job-uid' in self.metadata.labels)",
	}
	for _, rule := range wantTemplateRules {
		if !containsValidationRule(templateValidations, rule) {
			t.Errorf("PodSnapshot template validations = %v, want rule %q", templateValidations, rule)
		}
	}
}

func TestSnapshotJobPodTemplateRetainsHelperOptInMetadata(t *testing.T) {
	schema := snapshotJobOpenAPISchema(t)
	metadata := nestedMap(t, schema,
		"properties", "spec", "properties", "podTemplate", "properties", "metadata")
	for _, field := range []string{"labels", "annotations"} {
		property := nestedMap(t, metadata, "properties", field)
		if property["type"] != "object" {
			t.Errorf("podTemplate.metadata.%s must be an object", field)
		}
		values := nestedMap(t, property, "additionalProperties")
		if values["type"] != "string" {
			t.Errorf("podTemplate.metadata.%s must retain string map entries", field)
		}
	}
}

func snapshotJobOpenAPISchema(t *testing.T) map[string]any {
	t.Helper()
	manifestJSON, err := utilyaml.ToJSON([]byte(SnapshotJobCRD()))
	if err != nil {
		t.Fatalf("convert SnapshotJob CRD to JSON: %v", err)
	}
	var crd map[string]any
	if err := json.Unmarshal(manifestJSON, &crd); err != nil {
		t.Fatalf("decode SnapshotJob CRD: %v", err)
	}

	versions := nestedSlice(t, crd, "spec", "versions")
	if len(versions) == 0 {
		t.Fatal("SnapshotJob CRD has no versions")
	}
	version, ok := versions[0].(map[string]any)
	if !ok {
		t.Fatalf("SnapshotJob CRD version has type %T, want object", versions[0])
	}
	return nestedMap(t, version, "schema", "openAPIV3Schema")
}

func containsValidationRule(validations []any, rule string) bool {
	for _, validation := range validations {
		entry, ok := validation.(map[string]any)
		if ok && entry["rule"] == rule {
			return true
		}
	}
	return false
}

func TestPodSnapshotCRDsRequireExactlyOneContainer(t *testing.T) {
	for name, manifest := range map[string]string{
		"PodSnapshot":        PodSnapshotCRD(),
		"PodSnapshotContent": PodSnapshotContentCRD(),
	} {
		t.Run(name, func(t *testing.T) {
			manifestJSON, err := utilyaml.ToJSON([]byte(manifest))
			if err != nil {
				t.Fatalf("convert %s CRD to JSON: %v", name, err)
			}
			var crd map[string]any
			if err := json.Unmarshal(manifestJSON, &crd); err != nil {
				t.Fatalf("decode %s CRD: %v", name, err)
			}
			versions := nestedSlice(t, crd, "spec", "versions")
			if len(versions) == 0 {
				t.Fatalf("%s CRD has no versions", name)
			}
			version, ok := versions[0].(map[string]any)
			if !ok {
				t.Fatalf("%s CRD version has type %T, want object", name, versions[0])
			}
			containers := nestedMap(t, version, "schema", "openAPIV3Schema", "properties", "spec", "properties", "source", "properties", "podRef", "properties", "containers")
			if got := containers["minItems"]; got != float64(1) {
				t.Errorf("minItems = %v, want 1", got)
			}
			if got := containers["maxItems"]; got != float64(1) {
				t.Errorf("maxItems = %v, want 1", got)
			}
		})
	}
}

func nestedMap(t *testing.T, object map[string]any, fields ...string) map[string]any {
	t.Helper()
	current := object
	for _, field := range fields {
		next, ok := current[field].(map[string]any)
		if !ok {
			t.Fatalf("field %q in path %q has type %T, want object", field, strings.Join(fields, "."), current[field])
		}
		current = next
	}
	return current
}

func nestedSlice(t *testing.T, object map[string]any, fields ...string) []any {
	t.Helper()
	parent := nestedMap(t, object, fields[:len(fields)-1]...)
	field := fields[len(fields)-1]
	value, ok := parent[field].([]any)
	if !ok {
		t.Fatalf("field %q in path %q has type %T, want array", field, strings.Join(fields, "."), parent[field])
	}
	return value
}

// Kubebuilder markers cannot refer to the shared limit constant.
func TestDeadlineMaximumMatchesTheConstant(t *testing.T) {
	generated := readCRDDir(t, ".")
	for name, fields := range map[string][]string{
		"nvidia.com_podgroupsnapshots.yaml": {"deadlineSeconds"},
		"nvidia.com_podgrouprestores.yaml":  {"deadlineSeconds", "formationTimeoutSeconds"},
	} {
		manifestJSON, err := utilyaml.ToJSON([]byte(generated[name]))
		if err != nil {
			t.Fatalf("%s: convert to JSON: %v", name, err)
		}
		var crd map[string]any
		if err := json.Unmarshal(manifestJSON, &crd); err != nil {
			t.Fatalf("%s: decode: %v", name, err)
		}
		versions := nestedSlice(t, crd, "spec", "versions")
		if len(versions) == 0 {
			t.Fatalf("%s: no versions", name)
		}
		for _, version := range versions {
			schema := nestedMap(t, version.(map[string]any), "schema", "openAPIV3Schema", "properties")
			for _, field := range fields {
				limit := nestedMap(t, schema, "spec", "properties", field)["maximum"]
				if limit != float64(v1alpha1.PodGroupMaxDeadlineSeconds) {
					t.Errorf("%s: %s maximum = %v, want %d", name, field, limit, v1alpha1.PodGroupMaxDeadlineSeconds)
				}
			}
		}
	}
}

func TestRestoreMappingsAreKeyedBySource(t *testing.T) {
	manifestJSON, err := utilyaml.ToJSON([]byte(readCRDDir(t, ".")["nvidia.com_podgrouprestores.yaml"]))
	if err != nil {
		t.Fatal(err)
	}
	var crd map[string]any
	if err := json.Unmarshal(manifestJSON, &crd); err != nil {
		t.Fatal(err)
	}
	versions := nestedSlice(t, crd, "spec", "versions")
	if len(versions) == 0 {
		t.Fatal("PodGroupRestore CRD has no versions")
	}
	for _, version := range versions {
		status := nestedMap(t, version.(map[string]any), "schema", "openAPIV3Schema", "properties", "status", "properties")
		for _, field := range []string{"pods", "members"} {
			mappings := nestedMap(t, status, field, "items", "properties", "containerMappings")
			keys := nestedSlice(t, mappings, "x-kubernetes-list-map-keys")
			if mappings["x-kubernetes-list-type"] != "map" || !slices.Equal(keys, []any{"source"}) {
				t.Errorf("status.%s containerMappings must be keyed by source", field)
			}
		}
	}
}
