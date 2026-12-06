// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package podcontract

import (
	"math"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func groupTargetRequest() GroupTargetRequest {
	return GroupTargetRequest{
		SnapshotName: "prepared-model", GroupLabelKeys: []string{"example.com/replica", "example.com/zone"},
		MemberLabelKey: "example.com/member", DestinationContainer: "server", SourceContainer: "main",
	}
}

func groupTargetFixture() *corev1.Pod {
	pod := restorePodFixture()
	pod.Spec.Containers[0].Name = "server"
	pod.Labels = map[string]string{"example.com/replica": "1", "example.com/zone": "a", "example.com/member": "worker-0"}
	return pod
}

func builtGroupTarget(t *testing.T) *corev1.Pod {
	t.Helper()
	pod, err := BuildGroupTarget(groupTargetFixture(), groupTargetRequest(), Options{})
	if err != nil {
		t.Fatalf("BuildGroupTarget: %v", err)
	}
	return pod
}

func TestParseGroupRestoreDeclaration(t *testing.T) {
	pod := builtGroupTarget(t)
	want := GroupRestoreDeclaration{
		SnapshotName: "prepared-model", GroupKey: "example.com/replica=1,example.com/zone=a",
		MatchLabels: map[string]string{"example.com/replica": "1", "example.com/zone": "a"}, MemberID: "worker-0",
	}
	pod.Annotations[RestoreContainerMapAnnotation] = "not a mapping"
	for _, order := range []string{
		"example.com/replica,example.com/zone",
		"example.com/zone, example.com/replica,example.com/zone",
	} {
		pod.Annotations[RestoreGroupLabelsAnnotation] = order
		got, err := ParseGroupRestoreDeclaration(pod.Annotations, pod.Labels)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("ParseGroupRestoreDeclaration(%q) = %#v, %v, want %#v", order, got, err, want)
		}
	}
	pod.Annotations[RestoreGroupLabelsAnnotation] = "example.com/replica"
	pod.Annotations[RestoreMemberLabelAnnotation] = "example.com/alternate"
	pod.Labels["example.com/alternate"] = "worker-1"
	got, err := ParseGroupRestoreDeclaration(pod.Annotations, pod.Labels)
	if err != nil || got.GroupKey != "example.com/replica=1" || got.MemberID != "worker-1" {
		t.Fatalf("ParseGroupRestoreDeclaration with different label keys = %#v, %v", got, err)
	}
}

func TestGroupRestoreSnapshotNameLength(t *testing.T) {
	dottedName := strings.Repeat("a", 31) + "." + strings.Repeat("b", 31)
	request := groupTargetRequest()
	request.SnapshotName = dottedName
	pod, err := BuildGroupTarget(groupTargetFixture(), request, Options{})
	if err != nil {
		t.Fatalf("BuildGroupTarget rejected a 63-character dotted name: %v", err)
	}
	declaration, err := ParseGroupRestoreDeclaration(pod.Annotations, pod.Labels)
	if err != nil || declaration.SnapshotName != dottedName {
		t.Fatalf("ParseGroupRestoreDeclaration returned snapshot %q, %v, want %q", declaration.SnapshotName, err, dottedName)
	}

	request.SnapshotName = dottedName + "b"
	pod.Annotations[RestoreFromGroupAnnotation] = request.SnapshotName
	const refusal = RestoreFromGroupAnnotation + " must name a PodGroupSnapshot with at most 63 characters"
	_, err = ParseGroupRestoreDeclaration(pod.Annotations, pod.Labels)
	if err == nil || !strings.Contains(err.Error(), refusal) {
		t.Errorf("ParseGroupRestoreDeclaration error = %v, want %q", err, refusal)
	}
	_, err = BuildGroupTarget(groupTargetFixture(), request, Options{})
	if err == nil || !strings.Contains(err.Error(), refusal) {
		t.Errorf("BuildGroupTarget error = %v, want %q", err, refusal)
	}
}

func TestParseGroupRestoreDeclarationRejectsMalformedIdentity(t *testing.T) {
	for _, tc := range []struct {
		name    string
		change  func(*corev1.Pod)
		refusal string
	}{
		{"no snapshot", func(p *corev1.Pod) { delete(p.Annotations, RestoreFromGroupAnnotation) },
			RestoreFromGroupAnnotation + " must name a PodGroupSnapshot"},
		{"invalid snapshot name", func(p *corev1.Pod) { p.Annotations[RestoreFromGroupAnnotation] = "bad/name" },
			RestoreFromGroupAnnotation + " must name a PodGroupSnapshot"},
		{"standalone declaration", func(p *corev1.Pod) { p.Annotations[RestoreFromAnnotation] = "standalone" },
			"must not carry " + RestoreFromAnnotation},
		{"empty list", func(p *corev1.Pod) { p.Annotations[RestoreGroupLabelsAnnotation] = "" },
			RestoreGroupLabelsAnnotation + ` must name a label key, got ""`},
		{"empty key", func(p *corev1.Pod) { p.Annotations[RestoreGroupLabelsAnnotation] = "example.com/replica," },
			RestoreGroupLabelsAnnotation + ` must name a label key, got ""`},
		{"invalid key", func(p *corev1.Pod) { p.Annotations[RestoreGroupLabelsAnnotation] = "a/b/c" },
			RestoreGroupLabelsAnnotation + ` must name a label key, got "a/b/c"`},
		{"missing group label", func(p *corev1.Pod) { delete(p.Labels, "example.com/zone") },
			RestoreGroupLabelsAnnotation + ` names label "example.com/zone" with no value`},
		{"empty group value", func(p *corev1.Pod) { p.Labels["example.com/zone"] = "" },
			RestoreGroupLabelsAnnotation + ` names label "example.com/zone" with no value`},
		{"reserved label", func(p *corev1.Pod) {
			p.Annotations[RestoreGroupLabelsAnnotation] = v1alpha1.PodGroupSnapshotLabel
			p.Labels[v1alpha1.PodGroupSnapshotLabel] = "prepared-model"
		}, RestoreGroupLabelsAnnotation + " must not name reserved label " + v1alpha1.PodGroupSnapshotLabel},
		{"no member key", func(p *corev1.Pod) { delete(p.Annotations, RestoreMemberLabelAnnotation) },
			RestoreMemberLabelAnnotation + ` must name a label key, got ""`},
		{"invalid member key", func(p *corev1.Pod) { p.Annotations[RestoreMemberLabelAnnotation] = "a/b/c" },
			RestoreMemberLabelAnnotation + ` must name a label key, got "a/b/c"`},
		{"missing member label", func(p *corev1.Pod) { delete(p.Labels, "example.com/member") },
			`names label "example.com/member" with an invalid member ID ""`},
		{"empty member ID", func(p *corev1.Pod) { p.Labels["example.com/member"] = "" },
			`names label "example.com/member" with an invalid member ID ""`},
		{"invalid member ID", func(p *corev1.Pod) { p.Labels["example.com/member"] = "Worker_0" },
			`names label "example.com/member" with an invalid member ID "Worker_0"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := builtGroupTarget(t)
			tc.change(pod)
			_, err := ParseGroupRestoreDeclaration(pod.Annotations, pod.Labels)
			if err == nil || !strings.Contains(err.Error(), tc.refusal) {
				t.Fatalf("ParseGroupRestoreDeclaration error = %v, want %q", err, tc.refusal)
			}
		})
	}
}

func TestGroupRestoreRefusesMemberLabelInGroupKey(t *testing.T) {
	pod := builtGroupTarget(t)
	pod.Annotations[RestoreMemberLabelAnnotation] = "example.com/zone"
	request := groupTargetRequest()
	request.MemberLabelKey = "example.com/zone"
	const refusal = RestoreMemberLabelAnnotation + ` names label "example.com/zone", which is also a group label`
	_, err := ParseGroupRestoreDeclaration(pod.Annotations, pod.Labels)
	if err == nil || !strings.Contains(err.Error(), refusal) {
		t.Errorf("ParseGroupRestoreDeclaration error = %v, want %q", err, refusal)
	}
	_, err = BuildGroupTarget(groupTargetFixture(), request, Options{})
	if err == nil || !strings.Contains(err.Error(), refusal) {
		t.Errorf("BuildGroupTarget error = %v, want %q", err, refusal)
	}
}

func TestBuildGroupTargetShapesTheDestination(t *testing.T) {
	pod := groupTargetFixture()
	pod.Labels = nil // A template's controller supplies the labels on creation.
	pod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example.com/gang"}}
	before := pod.DeepCopy()
	options := Options{SeccompProfile: DefaultSeccompLocalhostProfile}
	request := groupTargetRequest()
	shaped, err := BuildGroupTarget(pod, request, options)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"example.com/team":         "inference",
		RestoreFromGroupAnnotation: "prepared-model", RestoreGroupLabelsAnnotation: "example.com/replica,example.com/zone",
		RestoreMemberLabelAnnotation: "example.com/member", RestoreContainerMapAnnotation: "main=server",
	}
	if !reflect.DeepEqual(shaped.Annotations, want) ||
		!reflect.DeepEqual(shaped.Spec.SchedulingGates, before.Spec.SchedulingGates) {
		t.Fatalf("unexpected annotations or scheduling gates: %#v, %#v", shaped.Annotations, shaped.Spec.SchedulingGates)
	}
	container := findContainer(&shaped.Spec, "server")
	if !reflect.DeepEqual(container.StartupProbe, canonicalRestoreStartupProbe(math.MaxInt32)) ||
		!matchesLocalhostSeccompProfile(container.SecurityContext.SeccompProfile, options.SeccompProfile) {
		t.Fatal("unexpected startup probe or seccomp profile")
	}
	if err := ValidateGroupTarget(shaped, ContainerMapping{Source: "main", Destination: "server"}); err != nil {
		t.Fatal(err)
	}
	again, err := BuildGroupTarget(shaped, request, options)
	if err != nil || !reflect.DeepEqual(shaped, again) {
		t.Fatalf("second BuildGroupTarget was not idempotent: %v", err)
	}
	if !reflect.DeepEqual(pod, before) {
		t.Fatal("builder mutated the input Pod")
	}
}

func TestBuildGroupTargetOmitsAnIdentityMap(t *testing.T) {
	for _, source := range []string{"", "server"} {
		request := groupTargetRequest()
		request.SourceContainer = source
		pod, err := BuildGroupTarget(groupTargetFixture(), request, Options{})
		if err != nil {
			t.Fatal(err)
		}
		if _, found := pod.Annotations[RestoreContainerMapAnnotation]; found {
			t.Fatalf("unexpected mapping for source %q", source)
		}
	}
}

func TestBuildGroupTargetKeepsMatchingMap(t *testing.T) {
	pod := groupTargetFixture()
	pod.Annotations[RestoreContainerMapAnnotation] = "main=server"
	shaped, err := BuildGroupTarget(pod, groupTargetRequest(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got := shaped.Annotations[RestoreContainerMapAnnotation]; got != "main=server" {
		t.Fatalf("existing %s = %q, want main=server", RestoreContainerMapAnnotation, got)
	}
}

func TestBuildGroupTargetRefusesConflictingAnnotations(t *testing.T) {
	for _, tc := range []struct {
		name, key, value, source string
	}{
		{"snapshot", RestoreFromGroupAnnotation, "other", "main"},
		{"group labels", RestoreGroupLabelsAnnotation, "example.com/other", "main"},
		{"member label", RestoreMemberLabelAnnotation, "example.com/other", "main"},
		{"map", RestoreContainerMapAnnotation, "other=server", "main"},
		{"map when none is needed", RestoreContainerMapAnnotation, "main=server", "server"},
		{"empty map when none is needed", RestoreContainerMapAnnotation, "", "server"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod, request := groupTargetFixture(), groupTargetRequest()
			pod.Annotations[tc.key] = tc.value
			request.SourceContainer = tc.source
			before := pod.DeepCopy()
			shaped, err := BuildGroupTarget(pod, request, Options{})
			want := tc.key + " conflicts"
			if shaped != nil || err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("BuildGroupTarget returned %#v, %v, want %q", shaped, err, want)
			}
			if !reflect.DeepEqual(pod, before) {
				t.Fatal("builder mutated the input Pod on failure")
			}
		})
	}
}

func TestBuildGroupTargetRefusesWithoutMutating(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*corev1.Pod, *GroupTargetRequest)
	}{
		{"standalone", func(p *corev1.Pod, _ *GroupTargetRequest) {
			p.Annotations = map[string]string{RestoreFromAnnotation: "plain"}
		}},
		{"claimed", func(p *corev1.Pod, _ *GroupTargetRequest) {
			p.Annotations = map[string]string{RestoreGroupUIDAnnotation: "uid"}
		}},
		{"unknown destination", func(_ *corev1.Pod, r *GroupTargetRequest) { r.DestinationContainer = "missing" }},
		{"invalid destination", func(_ *corev1.Pod, r *GroupTargetRequest) { r.DestinationContainer = "Server" }},
		{"invalid source", func(_ *corev1.Pod, r *GroupTargetRequest) { r.SourceContainer = "Main" }},
		{"no group keys", func(_ *corev1.Pod, r *GroupTargetRequest) { r.GroupLabelKeys = nil }},
		{"no member key", func(_ *corev1.Pod, r *GroupTargetRequest) { r.MemberLabelKey = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod, request := groupTargetFixture(), groupTargetRequest()
			tc.change(pod, &request)
			before := pod.DeepCopy()
			if shaped, err := BuildGroupTarget(pod, request, Options{}); shaped != nil || err == nil {
				t.Fatalf("BuildGroupTarget returned %#v, %v", shaped, err)
			}
			if !reflect.DeepEqual(pod, before) {
				t.Fatal("builder mutated the input Pod on failure")
			}
		})
	}
}

func TestResolveGroupRestoreMapping(t *testing.T) {
	for _, tc := range []struct {
		name   string
		raw    string
		source string
		want   ContainerMapping
		err    string
	}{
		{"default", "", "main", ContainerMapping{Source: "main", Destination: "main"}, ""},
		{"unresolved default", "", "", ContainerMapping{}, "needs the checkpointed container name"},
		{"explicit without lookup", "main=server", "", ContainerMapping{Source: "main", Destination: "server"}, ""},
		{"explicit known source", "main=server", "main", ContainerMapping{Source: "main", Destination: "server"}, ""},
		{"fan-out", "main=engine-0,main=engine-1", "main", ContainerMapping{}, "names 2 destinations (engine-0, engine-1)"},
		{"wrong source", "main=server", "other", ContainerMapping{}, "does not match captured container"},
		{"malformed pair", "main", "main", ContainerMapping{}, "expected source=destination"},
		{"invalid destination", "main=Server", "", ContainerMapping{}, "invalid restore destination"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			annotations := map[string]string{}
			if tc.raw != "" {
				annotations[RestoreContainerMapAnnotation] = tc.raw
			}
			got, err := ResolveGroupRestoreMapping(annotations, tc.source)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("ResolveGroupRestoreMapping error = %v, want %q", err, tc.err)
				}
			} else if got != tc.want || err != nil {
				t.Fatalf("ResolveGroupRestoreMapping = %#v, %v, want %#v", got, err, tc.want)
			}
		})
	}
}

func TestValidateGroupTargetRejectsInvalidPod(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*corev1.Pod)
	}{
		{"no volume", func(p *corev1.Pod) { p.Spec.Volumes = nil }},
		{"no mount", func(p *corev1.Pod) { p.Spec.Containers[0].VolumeMounts = nil }},
		{"no environment", func(p *corev1.Pod) { p.Spec.Containers[0].Env = nil }},
		{"no probe", func(p *corev1.Pod) { p.Spec.Containers[0].StartupProbe = nil }},
		{"short probe", func(p *corev1.Pod) { p.Spec.Containers[0].StartupProbe.FailureThreshold-- }},
		{"wrong probe interval", func(p *corev1.Pod) { p.Spec.Containers[0].StartupProbe.PeriodSeconds = 2 }},
		{"legacy readiness probe", func(p *corev1.Pod) {
			p.Spec.Containers[0].ReadinessProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
				Exec: &corev1.ExecAction{Command: []string{"cat", "/snapshot-control/restore-complete"}},
			}}
		}},
		{"no destination", func(p *corev1.Pod) { p.Spec.Containers = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := builtGroupTarget(t)
			tc.change(pod)
			if err := ValidateGroupTarget(pod, ContainerMapping{Source: "main", Destination: "server"}); err == nil {
				t.Fatal("accepted an invalid group restore Pod")
			}
		})
	}
}

func TestClaimGroupTargetOnlyWritesUID(t *testing.T) {
	pod := builtGroupTarget(t)
	before := pod.DeepCopy()
	want := pod.DeepCopy()
	want.Annotations[RestoreGroupUIDAnnotation] = "attempt"
	got, err := ClaimGroupTarget(pod, "attempt", ContainerMapping{Source: "main", Destination: "server"})
	if err != nil || !reflect.DeepEqual(got, want) || !reflect.DeepEqual(pod, before) {
		t.Fatalf("ClaimGroupTarget modified more than the returned claim annotation: %v", err)
	}
	if uid, found, err := RestoreGroupClaimOf(got.Annotations); uid != "attempt" || !found || err != nil {
		t.Fatalf("RestoreGroupClaimOf = %q, %t, %v", uid, found, err)
	}
}

func TestClaimGroupTargetRejectsInvalidInputs(t *testing.T) {
	mapping := ContainerMapping{Source: "main", Destination: "server"}
	pod := builtGroupTarget(t)
	if _, err := ClaimGroupTarget(pod, "", mapping); err == nil {
		t.Error("claim accepted an empty UID")
	}
	if _, err := ClaimGroupTarget(pod, "attempt", ContainerMapping{Source: "Main", Destination: "server"}); err == nil {
		t.Error("claim accepted an invalid source")
	}
	pod.Spec.Containers[0].StartupProbe = nil
	if _, err := ClaimGroupTarget(pod, "attempt", mapping); err == nil {
		t.Error("claim accepted a Pod without the group probe")
	}
	for _, annotation := range []string{RestoreFromAnnotation, RestoreGroupUIDAnnotation} {
		pod := builtGroupTarget(t)
		pod.Annotations[annotation] = ""
		if _, err := ClaimGroupTarget(pod, "attempt", mapping); err == nil || !strings.Contains(err.Error(), annotation) {
			t.Errorf("claim error = %v, want refusal for %s", err, annotation)
		}
	}
}

func TestRestoreGroupClaimOf(t *testing.T) {
	if uid, found, err := RestoreGroupClaimOf(nil); uid != "" || found || err != nil {
		t.Fatalf("missing claim = %q, %t, %v", uid, found, err)
	}
	ann := map[string]string{RestoreGroupUIDAnnotation: "attempt"}
	if uid, found, err := RestoreGroupClaimOf(ann); uid != "attempt" || !found || err != nil {
		t.Fatalf("claim without map = %q, %t, %v", uid, found, err)
	}
	ann[RestoreGroupUIDAnnotation] = ""
	if _, found, err := RestoreGroupClaimOf(ann); !found || err == nil {
		t.Fatal("empty claim was accepted")
	}
	ann[RestoreGroupUIDAnnotation] = "attempt"
	ann[RestoreFromAnnotation] = "standalone"
	if _, found, err := RestoreGroupClaimOf(ann); !found || err == nil {
		t.Fatal("claim was accepted alongside a standalone declaration")
	}
}
