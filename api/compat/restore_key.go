// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package compat

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// Target is what a restore target offers a container before the container
// exists: the machine it runs on, and the GPUs allocated to the container. An
// integrator fills it from the Node object and its labels, or from its own
// description of a node pool. CPUArch is required. Any other field left empty
// is unknown: the key then groups targets that differ in it, and the agent
// refuses the restores that do not match.
type Target struct {
	// CPUArch as Go spells it, such as amd64 or arm64.
	CPUArch       string
	KernelVersion string
	// CPUFeatures are the /proc/cpuinfo flags, such as avx2. Only the
	// instruction-set ones are keyed. Node Feature Discovery labels, such as
	// AVX512F, are not accepted.
	CPUFeatures []string

	// GPU is the container's allocation: the driver, and the GPUs the container
	// will see, not every GPU on the node. Device UUIDs are not keyed: they
	// name a physical card, not what a restore needs from one.
	GPU GPUInfo
}

// restoreKeyVersion starts every key. Keys with the same version are
// comparable. Change it whenever a key for the same spec and target changes.
const restoreKeyVersion = "v1-"

// restoreKeyLength is the number of hex digits RestoreKey keeps after the
// version: 128 bits, and short enough for a label value.
const restoreKeyLength = 32

// RestoreKey returns a key for restoring one container of a pod spec onto a
// target. Two specs and targets with the same key give two promises:
//
//   - A snapshot of one passes, for the other, the compatibility checks on CPU
//     architecture, instruction sets, kernel, pinned image digest, CPU and
//     memory limits, mount paths, GPU model and count, and driver.
//   - The two run the same workload: the same command, args, working
//     directory, environment, resources, resource claims, AppArmor profile and
//     SELinux options.
//
// The key reads values through the same reductions as the checks. It leaves
// out metadata, the other containers, probes, scheduling, and what
// podcontract.Build adds, so a template and the restore pod built from it have
// the same key. It is stricter than the checks, which admit a target with more
// memory, CPU or instruction sets than the source.
//
// RestoreKey returns an error when no snapshot can restore into the spec on
// the target, or when the key cannot read the spec or target: a target below
// the kernel or driver floor, a pod with hostUsers: false, a control variable
// that podcontract.Build refuses or a control reference in command or args, an
// empty CPUArch, CPU flags spelled as Node Feature Discovery labels, or a
// valueFrom or envFrom source the key does not know. The returned key starts
// with a version, and only keys with the same version are comparable.
func RestoreKey(spec *corev1.PodSpec, containerName string, target Target) (string, error) {
	if spec == nil {
		return "", fmt.Errorf("pod spec is nil")
	}
	container := findContainer(spec, containerName)
	if container == nil {
		return "", fmt.Errorf("pod spec has no container named %q", containerName)
	}
	if spec.HostUsers != nil && !*spec.HostUsers {
		return "", fmt.Errorf("pod spec sets hostUsers: false, and Snapshot restores only into the node's user namespace")
	}
	// keyedEnv leaves the control variables out, so one that Build refuses
	// would otherwise share a key with a template that restores.
	if err := podcontract.CheckControlEnvironment(container); err != nil {
		return "", err
	}
	// Kubernetes expands command and args against the whole environment, so a
	// control reference in them differs between a template and its restore pod.
	for _, arg := range slices.Concat(container.Command, container.Args) {
		if expandControl(arg, podcontract.IsControlEnvironment) != arg {
			return "", fmt.Errorf("command or args %q refer to a control variable", arg)
		}
	}
	if target.CPUArch == "" {
		return "", fmt.Errorf("target CPU architecture is empty")
	}
	cpuFeatures := InstructionSetFeatures(target.CPUFeatures)
	if len(target.CPUFeatures) > 0 && cpuFeatures == nil {
		return "", fmt.Errorf("target CPU features %v name no instruction set; give /proc/cpuinfo flags, such as avx2",
			target.CPUFeatures)
	}

	env := restoreKeyEnvironment(container, target)
	// A spec compared with itself fails only the rules that refuse the target
	// on its own, such as the kernel and driver floors.
	restored := env
	restored.ExistingMountPaths = env.ExternalizedMounts
	for _, gate := range []Gate{GatePreflight, GateInspect} {
		if mismatches := Compare(gate, env, restored); len(mismatches) > 0 {
			return "", NewIncompatibleError(gate, mismatches)
		}
	}

	envVars, err := keyedEnv(spec, container)
	if err != nil {
		return "", err
	}
	envFrom, err := keyedEnvFrom(container.EnvFrom)
	if err != nil {
		return "", err
	}
	claims, err := keyedResourceClaims(spec, container)
	if err != nil {
		return "", err
	}
	gpuModelSummary, _ := gpuModels(keyedGPUDevices(env.GPUDevices))
	// A pinned digest and a reference go in separate fields, so a reference
	// spelled like a digest never keys as a pin.
	image := env.Image
	if env.ImageID != "" {
		image = ""
	}
	appArmor, seLinux := keyedSecurity(spec, container)
	input := restoreKeyInput{
		CPUArch:       env.CPUArch,
		KernelVersion: env.KernelVersion,
		CPUFeatures:   cpuFeatures,
		Image:         image,
		ImageDigest:   env.ImageID,
		Mounts:        env.ExternalizedMounts,
		DriverVersion: env.DriverVersion,
		GPUModels:     gpuModelSummary,
		GPUCount:      len(env.GPUDevices),

		Command:         container.Command,
		Args:            container.Args,
		WorkingDir:      container.WorkingDir,
		Env:             envVars,
		EnvFrom:         envFrom,
		Limits:          canonicalQuantities(container.Resources.Limits),
		Requests:        canonicalQuantities(container.Resources.Requests),
		ResourceClaims:  claims,
		AppArmorProfile: appArmor,
		SELinuxOptions:  seLinux,
	}
	data, err := json.Marshal(input)
	if err != nil {
		return "", fmt.Errorf("encode restore key: %w", err)
	}
	sum := sha256.Sum256(data)
	return restoreKeyVersion + hex.EncodeToString(sum[:])[:restoreKeyLength], nil
}

// restoreKeyEnvironment is the Environment a container and target describe
// before the pod runs. The image digest is known only when the image reference
// pins one. The checkpointed mounts are the container's mount paths, without
// the control mount that podcontract.Build adds and the mounts the mount check
// ignores. The limits are keyed with the other resources instead.
func restoreKeyEnvironment(container *corev1.Container, target Target) Environment {
	env := Environment{
		KernelVersion: target.KernelVersion,
		CPUArch:       target.CPUArch,
		CPUFeatures:   target.CPUFeatures,
		Image:         container.Image,
		ImageID:       pinnedDigest(container.Image),
		DriverVersion: target.GPU.DriverVersion,
		GPUDevices:    target.GPU.Devices,
	}
	mounts := sets.New[string]()
	for _, mount := range container.VolumeMounts {
		if mount.MountPath != podcontract.SnapshotControlMountPath && !criuHandledMounts[mount.MountPath] {
			mounts.Insert(mount.MountPath)
		}
	}
	if mounts.Len() > 0 {
		env.ExternalizedMounts = sets.List(mounts)
	}
	return env
}

// keyedEnv keys the variables in order, because a variable can refer to an
// earlier one as $(NAME). It leaves out the ones podcontract.Build sets, and
// keys a reference to one of them as the value it expands to: Build appends
// them, so only a reference after one that the template sets expands.
func keyedEnv(spec *corev1.PodSpec, container *corev1.Container) ([]keyedEnvVar, error) {
	var keyed []keyedEnvVar
	set := make(map[string]bool)
	for _, v := range container.Env {
		if podcontract.IsControlEnvironment(v.Name) {
			set[v.Name] = true
			continue
		}
		valueFrom, err := keyedEnvVarSource(spec, container, v.ValueFrom)
		if err != nil {
			return nil, fmt.Errorf("env %s: %w", v.Name, err)
		}
		value := expandControl(v.Value, func(name string) bool { return set[name] })
		keyed = append(keyed, keyedEnvVar{Name: v.Name, Value: value, ValueFrom: valueFrom})
	}
	return keyed, nil
}

// expandControl replaces each $(NAME) for which isControl is true with the
// value Build requires. It leaves $$ escapes and every other text as it is.
func expandControl(value string, isControl func(name string) bool) string {
	var expanded strings.Builder
	for i := 0; i < len(value); i++ {
		if strings.HasPrefix(value[i:], "$$") {
			expanded.WriteString("$$")
			i++
			continue
		}
		// Kubernetes reads a reference through its first ")" and leaves one it
		// cannot resolve as it is, references inside it included.
		if strings.HasPrefix(value[i:], "$(") {
			if end := strings.IndexByte(value[i:], ')'); end > 0 {
				if isControl(value[i+2 : i+end]) {
					expanded.WriteString(podcontract.SnapshotControlMountPath)
				} else {
					expanded.WriteString(value[i : i+end+1])
				}
				i += end
				continue
			}
		}
		expanded.WriteByte(value[i])
	}
	return expanded.String()
}

// keyedEnvVarSource keys a valueFrom by reference, and adds the value when the
// pod spec decides it: the service account, or a container's resource. The
// metadata and status fields, and spec.nodeName, resolve only once the pod
// runs, and a restored process keeps the values of the source anyway. A
// source this function does not know fails, rather than keying as no source.
func keyedEnvVarSource(
	spec *corev1.PodSpec, container *corev1.Container, source *corev1.EnvVarSource,
) ([]string, error) {
	switch {
	case source == nil:
		return nil, nil
	case source.FieldRef != nil:
		keyed := []string{"fieldRef", source.FieldRef.FieldPath}
		if source.FieldRef.FieldPath == "spec.serviceAccountName" {
			keyed = append(keyed, spec.ServiceAccountName)
		}
		return keyed, nil
	case source.ResourceFieldRef != nil:
		ref := source.ResourceFieldRef
		value, err := selectedResource(spec, container, ref)
		if err != nil {
			return nil, err
		}
		return []string{"resourceFieldRef", ref.ContainerName, ref.Resource, canonicalQuantity(ref.Divisor), value}, nil
	case source.ConfigMapKeyRef != nil:
		ref := source.ConfigMapKeyRef
		return []string{"configMapKeyRef", ref.Name, ref.Key, optional(ref.Optional)}, nil
	case source.SecretKeyRef != nil:
		ref := source.SecretKeyRef
		return []string{"secretKeyRef", ref.Name, ref.Key, optional(ref.Optional)}, nil
	case source.FileKeyRef != nil:
		ref := source.FileKeyRef
		return []string{"fileKeyRef", ref.VolumeName, ref.Path, ref.Key, optional(ref.Optional)}, nil
	}
	return nil, fmt.Errorf("valueFrom has no source that RestoreKey reads")
}

// selectedResource is the canonical quantity a resourceFieldRef selects, such
// as limits.memory of the named container, resolved as Kubernetes resolves it.
// An unset request selects empty. A limit that resolves to the node's
// allocatable resources is an error, because the key doesn't read them.
func selectedResource(
	spec *corev1.PodSpec, container *corev1.Container, ref *corev1.ResourceFieldSelector,
) (string, error) {
	selected := container
	if ref.ContainerName != "" && ref.ContainerName != container.Name {
		// Kubernetes looks the name up among the init containers too.
		selected = findContainer(spec, ref.ContainerName)
		if selected == nil {
			selected = findInitContainer(spec, ref.ContainerName)
		}
		if selected == nil {
			return "", fmt.Errorf("resourceFieldRef names no container %q", ref.ContainerName)
		}
	}
	list, resourceName, _ := strings.Cut(ref.Resource, ".")
	name := corev1.ResourceName(resourceName)
	if list == "requests" {
		if quantity, ok := selected.Resources.Requests[name]; ok {
			return canonicalQuantity(quantity), nil
		}
		// Kubernetes defaults an absent request to the container's limit.
		if quantity, ok := selected.Resources.Limits[name]; ok {
			return canonicalQuantity(quantity), nil
		}
		return "", nil
	}
	if quantity, ok := selected.Resources.Limits[name]; ok && !quantity.IsZero() {
		return canonicalQuantity(quantity), nil
	}
	// The kubelet resolves an absent container limit from the pod's limit,
	// and failing that from the node's allocatable resources.
	if spec.Resources != nil {
		if quantity, ok := spec.Resources.Limits[name]; ok && !quantity.IsZero() {
			return canonicalQuantity(quantity), nil
		}
	}
	return "", fmt.Errorf("resourceFieldRef %s of container %q resolves to the node's allocatable resources",
		ref.Resource, selected.Name)
}

func keyedEnvFrom(sources []corev1.EnvFromSource) ([][]string, error) {
	var keyed [][]string
	for _, source := range sources {
		switch {
		case source.ConfigMapRef != nil:
			ref := source.ConfigMapRef
			keyed = append(keyed, []string{"configMapRef", source.Prefix, ref.Name, optional(ref.Optional)})
		case source.SecretRef != nil:
			ref := source.SecretRef
			keyed = append(keyed, []string{"secretRef", source.Prefix, ref.Name, optional(ref.Optional)})
		default:
			return nil, fmt.Errorf("envFrom has no source that RestoreKey reads")
		}
	}
	return keyed, nil
}

// keyedResourceClaims keys each pod resource claim the container uses by the
// claim or template behind it, so DRA allocations of different sizes differ.
func keyedResourceClaims(spec *corev1.PodSpec, container *corev1.Container) ([][]string, error) {
	var keyed [][]string
	for _, claim := range container.Resources.Claims {
		i := slices.IndexFunc(spec.ResourceClaims, func(c corev1.PodResourceClaim) bool { return c.Name == claim.Name })
		if i < 0 {
			return nil, fmt.Errorf("container claim %q names no pod resource claim", claim.Name)
		}
		var source []string
		switch podClaim := spec.ResourceClaims[i]; {
		case podClaim.ResourceClaimName != nil:
			source = []string{"resourceClaimName", *podClaim.ResourceClaimName}
		case podClaim.ResourceClaimTemplateName != nil:
			source = []string{"resourceClaimTemplateName", *podClaim.ResourceClaimTemplateName}
		default:
			return nil, fmt.Errorf("pod resource claim %q names no claim or template", claim.Name)
		}
		keyed = append(keyed, append([]string{claim.Name, claim.Request}, source...))
	}
	return keyed, nil
}

// keyedSecurity keys the AppArmor profile and SELinux options the container
// runs with: its own where it sets them, and the pod's otherwise.
func keyedSecurity(spec *corev1.PodSpec, container *corev1.Container) (appArmor, seLinux []string) {
	var profile *corev1.AppArmorProfile
	var options *corev1.SELinuxOptions
	if pod := spec.SecurityContext; pod != nil {
		profile, options = pod.AppArmorProfile, pod.SELinuxOptions
	}
	if own := container.SecurityContext; own != nil {
		if own.AppArmorProfile != nil {
			profile = own.AppArmorProfile
		}
		if own.SELinuxOptions != nil {
			options = own.SELinuxOptions
		}
	}
	if profile != nil {
		appArmor = []string{string(profile.Type), ptr.Deref(profile.LocalhostProfile, "")}
	}
	if options != nil {
		seLinux = []string{options.User, options.Role, options.Type, options.Level}
	}
	return appArmor, seLinux
}

// keyedGPUDevices spells each product name with dashes for spaces. The agent
// records NVML's "NVIDIA L4", and the GPU Operator's nvidia.com/gpu.product
// label spells it "NVIDIA-L4", so a target built from either has one key.
func keyedGPUDevices(devices []GPUDevice) []GPUDevice {
	keyed := make([]GPUDevice, len(devices))
	for i, device := range devices {
		keyed[i] = GPUDevice{ProductName: strings.Join(strings.Fields(device.ProductName), "-")}
	}
	return keyed
}

func optional(value *bool) string {
	return strconv.FormatBool(ptr.Deref(value, false))
}

// canonicalQuantities spells each quantity one way, because the limit checks
// compare values: 1 and 1000m are the same CPU limit, and 1Gi and 1073741824
// the same memory limit.
func canonicalQuantities(list corev1.ResourceList) map[corev1.ResourceName]string {
	if len(list) == 0 {
		return nil
	}
	canonical := make(map[corev1.ResourceName]string, len(list))
	for name, quantity := range list {
		canonical[name] = canonicalQuantity(quantity)
	}
	return canonical
}

func canonicalQuantity(quantity resource.Quantity) string {
	return resource.NewDecimalQuantity(*quantity.AsDec(), resource.DecimalSI).String()
}

// pinnedDigest is the digest that a name@digest reference pins. A bare
// digest pins nothing: Kubernetes reads it as a name and a tag, and the
// runtime as a local image ID, so the image ID the restore check compares can
// carry another digest.
func pinnedDigest(image string) string {
	if !strings.Contains(image, "@") {
		return ""
	}
	return ImageDigest(image)
}

func findContainer(spec *corev1.PodSpec, name string) *corev1.Container {
	return containerNamed(spec.Containers, name)
}

func findInitContainer(spec *corev1.PodSpec, name string) *corev1.Container {
	return containerNamed(spec.InitContainers, name)
}

func containerNamed(containers []corev1.Container, name string) *corev1.Container {
	for i := range containers {
		if containers[i].Name == name {
			return &containers[i]
		}
	}
	return nil
}

// restoreKeyInput is what RestoreKey hashes. It holds only types this package
// owns, so a change to the Kubernetes types does not change a key. Its field
// names are part of the key.
type restoreKeyInput struct {
	// Compared by the compatibility checks. Limits below holds the CPU and
	// memory limits.
	CPUArch       string   `json:"cpuArch"`
	KernelVersion string   `json:"kernelVersion,omitempty"`
	CPUFeatures   []string `json:"cpuFeatures,omitempty"`
	Image         string   `json:"image,omitempty"`
	ImageDigest   string   `json:"imageDigest,omitempty"`
	Mounts        []string `json:"mounts,omitempty"`
	DriverVersion string   `json:"driverVersion,omitempty"`
	GPUModels     string   `json:"gpuModels,omitempty"`
	GPUCount      int      `json:"gpuCount,omitempty"`

	// Not compared by the checks.
	Command         []string                       `json:"command,omitempty"`
	Args            []string                       `json:"args,omitempty"`
	WorkingDir      string                         `json:"workingDir,omitempty"`
	Env             []keyedEnvVar                  `json:"env,omitempty"`
	EnvFrom         [][]string                     `json:"envFrom,omitempty"`
	Limits          map[corev1.ResourceName]string `json:"limits,omitempty"`
	Requests        map[corev1.ResourceName]string `json:"requests,omitempty"`
	ResourceClaims  [][]string                     `json:"resourceClaims,omitempty"`
	AppArmorProfile []string                       `json:"appArmorProfile,omitempty"`
	SELinuxOptions  []string                       `json:"seLinuxOptions,omitempty"`
}

type keyedEnvVar struct {
	Name      string   `json:"name"`
	Value     string   `json:"value,omitempty"`
	ValueFrom []string `json:"valueFrom,omitempty"`
}
