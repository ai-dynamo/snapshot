// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package podcontract

import (
	"fmt"
	"math"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/validate/content"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// The API's largest startup probe failure threshold keeps the probe from
// expiring in practice. Snapshot's deadlines and the owner bound the wait.
const groupRestoreStartupFailureThreshold int32 = math.MaxInt32

// GroupRestoreDeclaration identifies the snapshot, group, and member of a
// restore Pod. MatchLabels holds the labels that give the GroupKey its value.
type GroupRestoreDeclaration struct {
	SnapshotName string
	// GroupKey joins key=value pairs with commas, sorted by key. A key listed
	// more than once contributes one pair. This format must stay stable:
	// the operator hashes it into the attempt name, and changing it would
	// split a forming group across two attempts.
	GroupKey    string
	MatchLabels map[string]string
	MemberID    string
}

// ParseGroupRestoreDeclaration reads the identity of a declared group restore
// Pod. The container mapping is resolved separately, so a Pod with an invalid
// mapping can still be recorded in its group.
func ParseGroupRestoreDeclaration(annotations, labels map[string]string) (GroupRestoreDeclaration, error) {
	if _, found := annotations[RestoreFromAnnotation]; found {
		return GroupRestoreDeclaration{}, fmt.Errorf("a group restore Pod must not carry %s", RestoreFromAnnotation)
	}
	snapshot, err := groupSnapshotName(annotations[RestoreFromGroupAnnotation])
	if err != nil {
		return GroupRestoreDeclaration{}, err
	}
	keys, err := groupLabelKeys(strings.Split(annotations[RestoreGroupLabelsAnnotation], ","))
	if err != nil {
		return GroupRestoreDeclaration{}, err
	}
	matchLabels := make(map[string]string, len(keys))
	pairs := make([]string, 0, len(keys))
	for _, key := range keys {
		value := labels[key]
		if value == "" {
			return GroupRestoreDeclaration{}, fmt.Errorf("%s names label %q with no value", RestoreGroupLabelsAnnotation, key)
		}
		matchLabels[key] = value
		pairs = append(pairs, key+"="+value)
	}
	memberLabel, err := groupMemberLabel(annotations[RestoreMemberLabelAnnotation], keys)
	if err != nil {
		return GroupRestoreDeclaration{}, err
	}
	memberID := labels[memberLabel]
	if err := validation.IsDNS1123Label(memberID); len(err) != 0 {
		return GroupRestoreDeclaration{}, fmt.Errorf("%s names label %q with an invalid member ID %q: %s",
			RestoreMemberLabelAnnotation, memberLabel, memberID, strings.Join(err, "; "))
	}
	return GroupRestoreDeclaration{
		SnapshotName: snapshot, GroupKey: strings.Join(pairs, ","),
		MatchLabels: matchLabels, MemberID: memberID,
	}, nil
}

func groupSnapshotName(value string) (string, error) {
	name := strings.TrimSpace(value)
	if errs := validation.IsDNS1123Subdomain(name); len(errs) != 0 {
		return "", fmt.Errorf("%s must name a PodGroupSnapshot: %s", RestoreFromGroupAnnotation, strings.Join(errs, "; "))
	}
	// The operator copies the snapshot name to a PodGroupRestore label.
	if len(name) > content.LabelValueMaxLength {
		return "", fmt.Errorf("%s must name a PodGroupSnapshot with at most %d characters",
			RestoreFromGroupAnnotation, content.LabelValueMaxLength)
	}
	return name, nil
}

func groupLabelKeys(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("%s must name at least one label", RestoreGroupLabelsAnnotation)
	}
	keys := make([]string, 0, len(raw))
	for _, rawKey := range raw {
		key := strings.TrimSpace(rawKey)
		if err := validateGroupLabelKey(RestoreGroupLabelsAnnotation, key); err != nil {
			return nil, err
		}
		if key == v1alpha1.PodGroupSnapshotLabel {
			return nil, fmt.Errorf("%s must not name reserved label %s", RestoreGroupLabelsAnnotation, key)
		}
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return slices.Compact(keys), nil
}

func groupMemberLabel(raw string, groupKeys []string) (string, error) {
	key := strings.TrimSpace(raw)
	if err := validateGroupLabelKey(RestoreMemberLabelAnnotation, key); err != nil {
		return "", err
	}
	if slices.Contains(groupKeys, key) {
		return "", fmt.Errorf("%s names label %q, which is also a group label", RestoreMemberLabelAnnotation, key)
	}
	return key, nil
}

func validateGroupLabelKey(annotation, key string) error {
	if errs := validation.IsQualifiedName(key); len(errs) != 0 {
		return fmt.Errorf("%s must name a label key, got %q: %s", annotation, key, strings.Join(errs, "; "))
	}
	return nil
}

// GroupTargetRequest describes a restore Pod template. SourceContainer may be
// empty when the destination has the checkpointed container's name.
type GroupTargetRequest struct {
	SnapshotName         string
	GroupLabelKeys       []string
	MemberLabelKey       string
	SourceContainer      string
	DestinationContainer string
}

// BuildGroupTarget declares a group restore and shapes its destination on a
// deep copy. The workload controller sets the labels on each Pod. The
// one-second startup probe uses the largest failure threshold so the operator
// can bound formation and restore.
func BuildGroupTarget(pod *corev1.Pod, request GroupTargetRequest, options Options) (*corev1.Pod, error) {
	if pod == nil {
		return nil, fmt.Errorf("restore pod is nil")
	}
	for _, key := range []string{RestoreFromAnnotation, RestoreGroupUIDAnnotation} {
		if _, found := pod.Annotations[key]; found {
			return nil, fmt.Errorf("a group restore Pod must not carry %s when it is created", key)
		}
	}
	snapshot, err := groupSnapshotName(request.SnapshotName)
	if err != nil {
		return nil, err
	}
	keys, err := groupLabelKeys(request.GroupLabelKeys)
	if err != nil {
		return nil, err
	}
	memberLabel, err := groupMemberLabel(request.MemberLabelKey, keys)
	if err != nil {
		return nil, err
	}
	source := strings.TrimSpace(request.SourceContainer)
	destination := strings.TrimSpace(request.DestinationContainer)
	if err := validateRestoreContainerName("destination", destination); err != nil {
		return nil, err
	}
	if source != "" {
		if err := validateRestoreContainerName("source", source); err != nil {
			return nil, err
		}
	}

	var containerMap string
	if source != "" && source != destination {
		containerMap = (ContainerMapping{Source: source, Destination: destination}).String()
	}

	result := pod.DeepCopy()
	if result.Annotations == nil {
		result.Annotations = make(map[string]string, 4)
	}
	for _, annotation := range []struct{ key, value string }{
		{RestoreFromGroupAnnotation, snapshot},
		{RestoreGroupLabelsAnnotation, strings.Join(keys, ",")},
		{RestoreMemberLabelAnnotation, memberLabel},
		{RestoreContainerMapAnnotation, containerMap},
	} {
		if existing, found := result.Annotations[annotation.key]; found &&
			(annotation.value == "" || existing != annotation.value) {
			return nil, fmt.Errorf("%s conflicts with the requested group restore", annotation.key)
		}
		if annotation.value != "" {
			result.Annotations[annotation.key] = annotation.value
		}
	}

	options.EnableStartupGate = true
	destinations := []string{destination}
	if err := ensureRestorePodSpec(&result.Spec, destinations, options, groupRestoreStartupFailureThreshold); err != nil {
		return nil, err
	}
	if err := validateCanonicalDestinations(&result.Spec, destinations, options,
		groupRestoreStartupFailureThreshold); err != nil {
		return nil, fmt.Errorf("validate shaped group restore Pod: %w", err)
	}
	return result, nil
}

// ResolveGroupRestoreMapping returns the single container mapping for a group
// member. Only the NRI plugin may pass an empty capturedSource with an
// explicit map, which skips the source check. Callers that store the mapping,
// such as the operator recording status.pods, must supply the captured
// container. Without an explicit map, that name is also the destination.
func ResolveGroupRestoreMapping(annotations map[string]string, capturedSource string) (ContainerMapping, error) {
	capturedSource = strings.TrimSpace(capturedSource)
	if _, explicit := annotations[RestoreContainerMapAnnotation]; !explicit && capturedSource == "" {
		return ContainerMapping{}, fmt.Errorf("a group restore without %s needs the checkpointed container name",
			RestoreContainerMapAnnotation)
	}
	mappings, err := ContainerMappingsFromAnnotations(annotations, capturedSource)
	if err != nil {
		return ContainerMapping{}, err
	}
	if len(mappings) != 1 {
		return ContainerMapping{}, fmt.Errorf("%s names %d destinations (%s); a group member restores into one",
			RestoreContainerMapAnnotation, len(mappings), strings.Join(destinationsOf(mappings), ", "))
	}
	mapping := mappings[0]
	if err := validateContainerMappingNames(mapping); err != nil {
		return ContainerMapping{}, err
	}
	if capturedSource != "" && mapping.Source != capturedSource {
		return ContainerMapping{}, fmt.Errorf("restore source container %q does not match captured container %q",
			mapping.Source, capturedSource)
	}
	return mapping, nil
}

// ValidateGroupTarget checks the mapping, control volume, mount, environment,
// and group restore startup probe on the destination. The caller supplies the
// resolved mapping. It performs no API read and never mutates the Pod.
func ValidateGroupTarget(pod *corev1.Pod, mapping ContainerMapping) error {
	if pod == nil {
		return fmt.Errorf("restore pod is nil")
	}
	if err := validateContainerMappingNames(mapping); err != nil {
		return err
	}
	destinations := []string{mapping.Destination}
	if err := validateRestoreDestinations(&pod.Spec, destinations); err != nil {
		return err
	}
	return validateCanonicalDestinations(&pod.Spec, destinations, Options{EnableStartupGate: true},
		groupRestoreStartupFailureThreshold)
}

// ClaimGroupTarget validates the destination and returns a deep copy with only
// RestoreGroupUIDAnnotation added. The operator sends the difference as a
// patch conditional on the Pod's resourceVersion. A patch preserves fields
// this API version does not know.
func ClaimGroupTarget(pod *corev1.Pod, uid types.UID, mapping ContainerMapping) (*corev1.Pod, error) {
	if pod == nil {
		return nil, fmt.Errorf("restore pod is nil")
	}
	for _, key := range []string{RestoreGroupUIDAnnotation, RestoreFromAnnotation} {
		if _, found := pod.Annotations[key]; found {
			return nil, fmt.Errorf("a group restore Pod to claim must not carry %s", key)
		}
	}
	if strings.TrimSpace(string(uid)) == "" {
		return nil, fmt.Errorf("a claim needs the UID of its PodGroupRestore")
	}
	if err := ValidateGroupTarget(pod, mapping); err != nil {
		return nil, err
	}
	result := pod.DeepCopy()
	if result.Annotations == nil {
		result.Annotations = make(map[string]string)
	}
	result.Annotations[RestoreGroupUIDAnnotation] = string(uid)
	return result, nil
}

// RestoreGroupClaimOf reads the attempt UID from a Pod's annotations. A
// missing claim returns found=false. An invalid claim returns found=true and
// an error.
func RestoreGroupClaimOf(annotations map[string]string) (types.UID, bool, error) {
	uid, found := annotations[RestoreGroupUIDAnnotation]
	if !found {
		return "", false, nil
	}
	if _, standalone := annotations[RestoreFromAnnotation]; standalone {
		return "", true, fmt.Errorf("a claimed group restore Pod must not carry %s", RestoreFromAnnotation)
	}
	if strings.TrimSpace(uid) == "" {
		return "", true, fmt.Errorf("%s is empty", RestoreGroupUIDAnnotation)
	}
	return types.UID(uid), true, nil
}
