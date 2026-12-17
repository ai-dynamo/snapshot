// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package compat

import (
	"errors"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

const gpuResource corev1.ResourceName = "nvidia.com/gpu"

func restoreKeySpec() *corev1.PodSpec {
	return &corev1.PodSpec{
		SecurityContext: &corev1.PodSecurityContext{
			SELinuxOptions: &corev1.SELinuxOptions{Type: "container_t", Level: "s0:c1,c2"},
		},
		Containers: []corev1.Container{
			{
				Name:       "main",
				Image:      "nvcr.io/nvidia/tritonserver:24.09-py3",
				Command:    []string{"tritonserver"},
				Args:       []string{"--model-repository=/models"},
				WorkingDir: "/opt/tritonserver",
				Env: []corev1.EnvVar{
					{Name: "HF_HUB_OFFLINE", Value: "1"},
					{Name: "MODEL_DIR", Value: "/models/$(MODEL)"},
					{Name: "HF_TOKEN", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: "hf"}, Key: "token",
					}}},
				},
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("8"),
					corev1.ResourceMemory: resource.MustParse("32Gi"),
					gpuResource:           resource.MustParse("1"),
				}},
				VolumeMounts: []corev1.VolumeMount{{Name: "models", MountPath: "/models"}},
				ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
					HTTPGet: &corev1.HTTPGetAction{Path: "/v2/health/ready"},
				}},
			},
			{Name: "sidecar", Image: "sidecar:1.0"},
		},
		Volumes: []corev1.Volume{{Name: "models"}},
	}
}

func restoreKeyTarget() Target {
	return Target{
		KernelVersion: "6.8.0-45-generic",
		CPUArch:       "amd64",
		CPUFeatures:   []string{"avx2", "avx512f", "sse2"},
		GPU: GPUInfo{
			DriverVersion: "580.82.07",
			Devices:       []GPUDevice{{UUID: "GPU-1111", ProductName: "NVIDIA L4"}},
		},
	}
}

func mustRestoreKey(t *testing.T, spec *corev1.PodSpec, target Target) string {
	t.Helper()
	key, err := RestoreKey(spec, "main", target)
	if err != nil {
		t.Fatalf("RestoreKey() failed: %v", err)
	}
	return key
}

// The key of the fixture must not change while the version stays the same. If
// this fails, change restoreKeyVersion and then the key here.
// The second case takes the paths that real inputs use: a pinned digest, a
// mount CRIU restores itself, DRA, a divisor, envFrom, AppArmor, more
// instruction sets and the label spelling of a GPU product.
func TestRestoreKeyIsStable(t *testing.T) {
	tests := []struct {
		name   string
		spec   func() *corev1.PodSpec
		target func() Target
		want   string
	}{
		{
			name:   "fixture",
			spec:   restoreKeySpec,
			target: restoreKeyTarget,
			want:   "v1-32abba15284872e75a3613c3a3616edf",
		},
		{
			name: "pinned image, DRA and a labeled node",
			spec: func() *corev1.PodSpec {
				spec := restoreKeySpec()
				main := &spec.Containers[0]
				main.Image = "nvcr.io/nvidia/tritonserver@sha256:" +
					"1111111111111111111111111111111111111111111111111111111111111111"
				main.VolumeMounts = append(main.VolumeMounts, corev1.VolumeMount{Name: "shm", MountPath: "/dev/shm"})
				main.Env = append(main.Env, corev1.EnvVar{Name: "MEMORY_MB", ValueFrom: &corev1.EnvVarSource{
					ResourceFieldRef: &corev1.ResourceFieldSelector{Resource: "limits.memory", Divisor: resource.MustParse("1Mi")},
				}})
				main.EnvFrom = []corev1.EnvFromSource{{Prefix: "ENGINE_", ConfigMapRef: &corev1.ConfigMapEnvSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: "engine"},
				}}}
				delete(main.Resources.Limits, gpuResource)
				main.Resources.Claims = []corev1.ResourceClaim{{Name: "gpus", Request: "gpu"}}
				main.SecurityContext = &corev1.SecurityContext{AppArmorProfile: &corev1.AppArmorProfile{
					Type: corev1.AppArmorProfileTypeLocalhost, LocalhostProfile: ptr.To("engine"),
				}}
				spec.ResourceClaims = []corev1.PodResourceClaim{{Name: "gpus", ResourceClaimTemplateName: ptr.To("two-l4")}}
				return spec
			},
			target: func() Target {
				target := restoreKeyTarget()
				target.CPUFeatures = append(target.CPUFeatures, "amx_tile", "avx512_bf16", "constant_tsc")
				target.GPU.Devices = []GPUDevice{
					{UUID: "GPU-1111", ProductName: "NVIDIA-L4"},
					{UUID: "GPU-2222", ProductName: "NVIDIA-L4"},
				}
				return target
			},
			want: "v1-64ca4fedd632b25b737b41b8d447caf8",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := mustRestoreKey(t, tc.spec(), tc.target()); got != tc.want {
				t.Errorf("RestoreKey() = %s, want %s", got, tc.want)
			}
		})
	}
}

// keyCase changes a spec or target, after from, if set, prepares both the
// baseline and the case.
type keyCase struct {
	name   string
	field  string
	from   func(spec *corev1.PodSpec, target *Target)
	mutate func(spec *corev1.PodSpec, target *Target)
}

func runKeyCases(t *testing.T, tests []keyCase, same bool) {
	t.Helper()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			spec, target := restoreKeySpec(), restoreKeyTarget()
			if tc.from != nil {
				tc.from(spec, &target)
			}
			base := mustRestoreKey(t, spec, target)
			tc.mutate(spec, &target)
			if got := mustRestoreKey(t, spec, target); (got == base) != same {
				t.Errorf("RestoreKey() = %s, base key %s, want same = %t", got, base, same)
			}
		})
	}
}

const (
	digestA = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	digestB = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
)

func mainOf(spec *corev1.PodSpec) *corev1.Container { return &spec.Containers[0] }

func setImage(image string) func(*corev1.PodSpec, *Target) {
	return func(spec *corev1.PodSpec, _ *Target) { mainOf(spec).Image = image }
}

func setEnv(env ...corev1.EnvVar) func(*corev1.PodSpec, *Target) {
	return func(spec *corev1.PodSpec, _ *Target) { mainOf(spec).Env = env }
}

func setGPUs(devices ...GPUDevice) func(*corev1.PodSpec, *Target) {
	return func(_ *corev1.PodSpec, target *Target) { target.GPU.Devices = devices }
}

// setClaim moves the container's GPUs from the device plugin to a DRA claim.
func setClaim(podClaim corev1.PodResourceClaim) func(*corev1.PodSpec, *Target) {
	return func(spec *corev1.PodSpec, _ *Target) {
		delete(mainOf(spec).Resources.Limits, gpuResource)
		mainOf(spec).Resources.Claims = []corev1.ResourceClaim{{Name: "gpus"}}
		spec.ResourceClaims = []corev1.PodResourceClaim{podClaim}
	}
}

func claimTemplate(name string) corev1.PodResourceClaim {
	return corev1.PodResourceClaim{Name: "gpus", ResourceClaimTemplateName: ptr.To(name)}
}

// setSelected makes the third variable read source, and gives the values it
// can select: the service account, and a sidecar and init container limit.
func setSelected(source *corev1.EnvVarSource) func(*corev1.PodSpec, *Target) {
	return func(spec *corev1.PodSpec, _ *Target) {
		spec.ServiceAccountName = "reader"
		spec.InitContainers = []corev1.Container{{Name: "setup", Image: "setup:1.0"}}
		for _, container := range []*corev1.Container{&spec.Containers[1], &spec.InitContainers[0]} {
			container.Resources.Limits = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}
		}
		mainOf(spec).Env[2].ValueFrom = source
	}
}

func memoryOf(container string) *corev1.EnvVarSource {
	return &corev1.EnvVarSource{ResourceFieldRef: &corev1.ResourceFieldSelector{
		ContainerName: container, Resource: "limits.memory", Divisor: resource.MustParse("1Mi"),
	}}
}

func requestOf(container string) *corev1.EnvVarSource {
	return &corev1.EnvVarSource{ResourceFieldRef: &corev1.ResourceFieldSelector{
		ContainerName: container, Resource: "requests.memory", Divisor: resource.MustParse("1Mi"),
	}}
}

// setPodLimit makes the third variable read a sidecar limit that the sidecar
// leaves to the pod-level limit.
func setPodLimit(limit string) func(*corev1.PodSpec, *Target) {
	return func(spec *corev1.PodSpec, target *Target) {
		setSelected(memoryOf("sidecar"))(spec, target)
		delete(spec.Containers[1].Resources.Limits, corev1.ResourceMemory)
		spec.Resources = &corev1.ResourceRequirements{
			Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(limit)},
		}
	}
}

func env(name, value string) corev1.EnvVar { return corev1.EnvVar{Name: name, Value: value} }

var (
	controlDir    = env(podcontract.SnapshotControlDirEnv, podcontract.SnapshotControlMountPath)
	controlRef    = "$(" + podcontract.SnapshotControlDirEnv + ")"
	legacyControl = env("DYN_SNAPSHOT_CONTROL_DIR", podcontract.SnapshotControlMountPath)
)

// A template and every pod made from it must share a key, or an integrator
// starts cold the replicas a snapshot could have restored.
func TestRestoreKeyIgnoresWhatARestoreDoesNotDependOn(t *testing.T) {
	runKeyCases(t, []keyCase{
		{
			name: "the restore pod podcontract.Build makes",
			mutate: func(spec *corev1.PodSpec, _ *Target) {
				restored, err := podcontract.Build(&corev1.Pod{Spec: *spec},
					podcontract.Request{SnapshotName: "snapshot-a", SourceContainer: "main"},
					podcontract.Options{SeccompProfile: podcontract.DefaultSeccompLocalhostProfile, EnableStartupGate: true})
				if err != nil {
					t.Fatalf("Build() failed: %v", err)
				}
				*spec = restored.Spec
			},
		},
		{name: "another container", mutate: func(spec *corev1.PodSpec, _ *Target) {
			spec.Containers[1].Image = "sidecar:2.0"
		}},
		{name: "probes", mutate: func(spec *corev1.PodSpec, _ *Target) { mainOf(spec).ReadinessProbe = nil }},
		{name: "scheduling", mutate: func(spec *corev1.PodSpec, _ *Target) {
			spec.NodeSelector = map[string]string{"pool": "l4"}
			spec.Tolerations = []corev1.Toleration{{Key: "nvidia.com/gpu", Operator: corev1.TolerationOpExists}}
		}},
		{name: "the same quantities spelled differently", mutate: func(spec *corev1.PodSpec, _ *Target) {
			mainOf(spec).Resources.Limits[corev1.ResourceCPU] = resource.MustParse("8000m")
			mainOf(spec).Resources.Limits[corev1.ResourceMemory] = resource.MustParse("34359738368")
		}},
		{name: "a mount CRIU restores itself", mutate: func(spec *corev1.PodSpec, _ *Target) {
			mainOf(spec).VolumeMounts = append(mainOf(spec).VolumeMounts, corev1.VolumeMount{Name: "shm", MountPath: "/dev/shm"})
		}},
		{name: "the volume behind a mount", mutate: func(spec *corev1.PodSpec, _ *Target) {
			spec.Volumes[0].EmptyDir = &corev1.EmptyDirVolumeSource{}
		}},
		{name: "a service account no variable reads", mutate: func(spec *corev1.PodSpec, _ *Target) {
			spec.ServiceAccountName = "writer"
		}},
		{name: "the pod's SELinux options set on the container", mutate: func(spec *corev1.PodSpec, _ *Target) {
			mainOf(spec).SecurityContext = &corev1.SecurityContext{SELinuxOptions: spec.SecurityContext.SELinuxOptions}
			spec.SecurityContext = nil
		}},
		{name: "the same pinned digest under another reference", from: setImage("nvcr.io/nvidia/tritonserver@" + digestA),
			mutate: setImage("mirror.example.com/triton:24.09@" + digestA)},
		{name: "another card of the same model", mutate: setGPUs(GPUDevice{UUID: "GPU-2222", ProductName: "NVIDIA L4"})},
		// The GPU Operator's nvidia.com/gpu.product label spells NVML's
		// product name with dashes.
		{name: "the label spelling of the GPU product", mutate: setGPUs(GPUDevice{ProductName: "NVIDIA-L4"})},
		{name: "extra spaces in the GPU product", mutate: setGPUs(GPUDevice{ProductName: " NVIDIA  L4 "})},
		{name: "another unnamed card", from: setGPUs(GPUDevice{UUID: "GPU-1111"}),
			mutate: setGPUs(GPUDevice{UUID: "GPU-2222"})},
		{name: "CPU flags in another order, and flags that are not instruction sets",
			mutate: func(_ *corev1.PodSpec, target *Target) {
				target.CPUFeatures = []string{"sse2", "constant_tsc", "avx512f", "avx2", "hypervisor"}
			}},
		// Build appends the control variables, so a reference to one expands
		// only after an entry that the template sets itself.
		{name: "a control reference before the variable", from: setEnv(env("DATA", controlRef)),
			mutate: setEnv(env("DATA", controlRef), controlDir)},
		{name: "a control reference after the variable, as its value",
			from:   setEnv(env("DATA", podcontract.SnapshotControlMountPath)),
			mutate: setEnv(controlDir, env("DATA", controlRef))},
	}, true)
}

// A spec or target that a snapshot of the other may not restore into, or that
// describes another workload, must get its own key. A case that changes a
// value the checks compare names its Environment field.
func TestRestoreKeyChangesWithWhatARestoreDependsOn(t *testing.T) {
	tests := []keyCase{
		{name: "kernel", field: "KernelVersion", mutate: func(_ *corev1.PodSpec, target *Target) {
			target.KernelVersion = "6.8.0-47-generic"
		}},
		{name: "CPU architecture", field: "CPUArch", mutate: func(_ *corev1.PodSpec, target *Target) {
			target.CPUArch = "arm64"
		}},
		{name: "instruction sets", field: "CPUFeatures", mutate: func(_ *corev1.PodSpec, target *Target) {
			target.CPUFeatures = []string{"avx2", "sse2"}
		}},
		{name: "image", field: "Image", mutate: setImage("nvcr.io/nvidia/tritonserver:24.10-py3")},
		{name: "pinned image digest", field: "ImageID", from: setImage("nvcr.io/nvidia/tritonserver@" + digestA),
			mutate: setImage("nvcr.io/nvidia/tritonserver@" + digestB)},
		// Kubernetes reads a bare digest as a name and a tag, not a pin.
		{name: "the same digest bare", from: setImage("nvcr.io/nvidia/tritonserver@" + digestA), mutate: setImage(digestA)},
		{name: "CPU limit", field: "CPULimit", mutate: func(spec *corev1.PodSpec, _ *Target) {
			mainOf(spec).Resources.Limits[corev1.ResourceCPU] = resource.MustParse("4")
		}},
		{name: "memory limit", field: "MemoryLimit", mutate: func(spec *corev1.PodSpec, _ *Target) {
			mainOf(spec).Resources.Limits[corev1.ResourceMemory] = resource.MustParse("16Gi")
		}},
		{name: "driver", field: "DriverVersion", mutate: func(_ *corev1.PodSpec, target *Target) {
			target.GPU.DriverVersion = "580.95.05"
		}},
		{name: "GPU model", field: "GPUDevices",
			mutate: setGPUs(GPUDevice{UUID: "GPU-1111", ProductName: "NVIDIA A100-SXM4-40GB"})},
		{name: "GPU count", field: "GPUDevices", mutate: setGPUs(
			GPUDevice{UUID: "GPU-1111", ProductName: "NVIDIA L4"}, GPUDevice{UUID: "GPU-2222", ProductName: "NVIDIA L4"})},
		{name: "unnamed GPU count", from: setGPUs(GPUDevice{UUID: "GPU-1111"}),
			mutate: setGPUs(GPUDevice{UUID: "GPU-1111"}, GPUDevice{UUID: "GPU-2222"})},
		{name: "mount path", field: "ExternalizedMounts", mutate: func(spec *corev1.PodSpec, _ *Target) {
			mainOf(spec).VolumeMounts[0].MountPath = "/model-cache"
		}},
		{name: "command", mutate: func(spec *corev1.PodSpec, _ *Target) { mainOf(spec).Command = []string{"python3"} }},
		{name: "args", mutate: func(spec *corev1.PodSpec, _ *Target) {
			mainOf(spec).Args = append(mainOf(spec).Args, "--strict")
		}},
		{name: "working directory", mutate: func(spec *corev1.PodSpec, _ *Target) { mainOf(spec).WorkingDir = "/workspace" }},
		{name: "environment", mutate: func(spec *corev1.PodSpec, _ *Target) { mainOf(spec).Env[0].Value = "0" }},
		// A variable refers to the ones before it, so order changes values.
		{name: "environment order", mutate: func(spec *corev1.PodSpec, _ *Target) {
			mainOf(spec).Env[0], mainOf(spec).Env[1] = mainOf(spec).Env[1], mainOf(spec).Env[0]
		}},
		{name: "environment from another Secret", mutate: func(spec *corev1.PodSpec, _ *Target) {
			mainOf(spec).Env[2].ValueFrom.SecretKeyRef.Name = "hf-2"
		}},
		{name: "environment from a ConfigMap", mutate: func(spec *corev1.PodSpec, _ *Target) {
			mainOf(spec).EnvFrom = []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: "engine"},
			}}}
		}},
		{name: "a control reference after the variable", from: setEnv(env("DATA", controlRef)),
			mutate: setEnv(controlDir, env("DATA", controlRef))},
		{name: "a legacy control reference after the variable", from: setEnv(env("DATA", "$(DYN_SNAPSHOT_CONTROL_DIR)")),
			mutate: setEnv(legacyControl, env("DATA", "$(DYN_SNAPSHOT_CONTROL_DIR)"))},
		{name: "an escaped control reference", from: setEnv(env("DATA", podcontract.SnapshotControlMountPath)),
			mutate: setEnv(controlDir, env("DATA", "$"+controlRef))},
		// Kubernetes reads $(X$(SNAPSHOT_CONTROL_DIR) as one unknown reference
		// and keeps it, so the reference inside it does not expand.
		{name: "a control reference inside an unknown one",
			from:   setEnv(env("DATA", "$(X"+podcontract.SnapshotControlMountPath+")")),
			mutate: setEnv(controlDir, env("DATA", "$(X"+controlRef+")"))},
		// Each selected value keeps its selector and changes only the value.
		{name: "the service account a variable reads",
			from: setSelected(&corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "spec.serviceAccountName"},
			}),
			mutate: func(spec *corev1.PodSpec, _ *Target) { spec.ServiceAccountName = "writer" }},
		{name: "the sidecar limit a variable reads", from: setSelected(memoryOf("sidecar")),
			mutate: func(spec *corev1.PodSpec, _ *Target) {
				spec.Containers[1].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("2Gi")
			}},
		{name: "the init container limit a variable reads", from: setSelected(memoryOf("setup")),
			mutate: func(spec *corev1.PodSpec, _ *Target) {
				spec.InitContainers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("2Gi")
			}},
		{name: "the limit behind a request a variable reads", from: setSelected(requestOf("sidecar")),
			mutate: func(spec *corev1.PodSpec, _ *Target) {
				spec.Containers[1].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("2Gi")
			}},
		{name: "the pod limit a variable reads", from: setPodLimit("1Gi"), mutate: setPodLimit("2Gi")},
		{name: "GPU resources", mutate: func(spec *corev1.PodSpec, _ *Target) {
			mainOf(spec).Resources.Limits[gpuResource] = resource.MustParse("2")
		}},
		{name: "no limits", mutate: func(spec *corev1.PodSpec, _ *Target) {
			mainOf(spec).Resources = corev1.ResourceRequirements{}
		}},
		{name: "another DRA claim template", from: setClaim(claimTemplate("one-gpu")),
			mutate: setClaim(claimTemplate("two-gpus"))},
		{name: "a DRA claim of the template's name", from: setClaim(claimTemplate("one-gpu")),
			mutate: setClaim(corev1.PodResourceClaim{Name: "gpus", ResourceClaimName: ptr.To("one-gpu")})},
		{name: "AppArmor profile of the pod", mutate: func(spec *corev1.PodSpec, _ *Target) {
			spec.SecurityContext.AppArmorProfile = &corev1.AppArmorProfile{Type: corev1.AppArmorProfileTypeRuntimeDefault}
		}},
		{name: "AppArmor profile of the container", mutate: func(spec *corev1.PodSpec, _ *Target) {
			mainOf(spec).SecurityContext = &corev1.SecurityContext{AppArmorProfile: &corev1.AppArmorProfile{
				Type: corev1.AppArmorProfileTypeLocalhost, LocalhostProfile: ptr.To("engine"),
			}}
		}},
		{name: "SELinux options of the container over the pod's", mutate: func(spec *corev1.PodSpec, _ *Target) {
			mainOf(spec).SecurityContext = &corev1.SecurityContext{
				SELinuxOptions: &corev1.SELinuxOptions{Type: "container_t", Level: "s0:c3,c4"},
			}
		}},
	}
	runKeyCases(t, tests, false)

	// The key must read every value the checks compare. A field added to
	// Environment fails here until a case above changes it.
	covered := make(map[string]bool)
	for _, tc := range tests {
		covered[tc.field] = true
	}
	fields := reflect.TypeOf(Environment{})
	for i := 0; i < fields.NumField(); i++ {
		// ExistingMountPaths is resolved under the target's rootfs once the
		// container exists, so the checks still compare it at restore.
		if name := fields.Field(i).Name; name != "ExistingMountPaths" && !covered[name] {
			t.Errorf("no case changes Environment.%s", name)
		}
	}
}

func TestRestoreKeyRejectsWhatCannotRestore(t *testing.T) {
	tests := []struct {
		name         string
		spec         func() *corev1.PodSpec
		container    string
		target       func(*Target)
		incompatible bool
	}{
		{name: "nil spec", spec: func() *corev1.PodSpec { return nil }},
		{name: "no such container", container: "absent"},
		{name: "an init container is not a restore target", spec: func() *corev1.PodSpec {
			return &corev1.PodSpec{InitContainers: []corev1.Container{{Name: "main"}}}
		}},
		{name: "a user namespace of the pod's own", spec: func() *corev1.PodSpec {
			spec := restoreKeySpec()
			spec.HostUsers = ptr.To(false)
			return spec
		}},
		{name: "an empty target", target: func(target *Target) { *target = Target{} }},
		{name: "CPU flags spelled as Node Feature Discovery labels", target: func(target *Target) {
			target.CPUFeatures = []string{"AVX2", "AVX512F"}
		}},
		{name: "a kernel below the floor", incompatible: true, target: func(target *Target) {
			target.KernelVersion = "5.10.0-28-cloud-amd64"
		}},
		{name: "a driver below the floor", incompatible: true, target: func(target *Target) {
			target.GPU.DriverVersion = "570.172.08"
		}},
		{name: "a container claim with no pod claim", spec: func() *corev1.PodSpec {
			spec := restoreKeySpec()
			spec.Containers[0].Resources.Claims = []corev1.ResourceClaim{{Name: "gpus"}}
			return spec
		}},
		{name: "a valueFrom with no source", spec: func() *corev1.PodSpec {
			spec := restoreKeySpec()
			spec.Containers[0].Env[2].ValueFrom = &corev1.EnvVarSource{}
			return spec
		}},
		{name: "a resourceFieldRef to no container", spec: func() *corev1.PodSpec {
			spec := restoreKeySpec()
			spec.Containers[0].Env[2].ValueFrom = &corev1.EnvVarSource{ResourceFieldRef: &corev1.ResourceFieldSelector{
				ContainerName: "absent", Resource: "limits.memory",
			}}
			return spec
		}},
		{name: "a resourceFieldRef to a limit no one sets", spec: func() *corev1.PodSpec {
			spec := restoreKeySpec()
			spec.Containers[0].Env[2].ValueFrom = memoryOf("sidecar")
			return spec
		}},
		{name: "a control reference in args", spec: func() *corev1.PodSpec {
			spec := restoreKeySpec()
			spec.Containers[0].Args = append(spec.Containers[0].Args, "--cache="+controlRef)
			return spec
		}},
		{name: "a control variable with another value", spec: func() *corev1.PodSpec {
			spec := restoreKeySpec()
			spec.Containers[0].Env = append(spec.Containers[0].Env,
				corev1.EnvVar{Name: podcontract.SnapshotControlDirEnv, Value: "/elsewhere"})
			return spec
		}},
		{name: "a control variable set twice", spec: func() *corev1.PodSpec {
			spec := restoreKeySpec()
			control := corev1.EnvVar{Name: podcontract.SnapshotControlDirEnv, Value: podcontract.SnapshotControlMountPath}
			spec.Containers[0].Env = append(spec.Containers[0].Env, control, control)
			return spec
		}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			spec, container, target := restoreKeySpec(), "main", restoreKeyTarget()
			if tc.spec != nil {
				spec = tc.spec()
			}
			if tc.container != "" {
				container = tc.container
			}
			if tc.target != nil {
				tc.target(&target)
			}
			_, err := RestoreKey(spec, container, target)
			if err == nil {
				t.Fatal("RestoreKey() succeeded, want an error")
			}
			var incompatible *IncompatibleError
			if errors.As(err, &incompatible) != tc.incompatible {
				t.Errorf("RestoreKey() error = %v, want an IncompatibleError = %t", err, tc.incompatible)
			}
		})
	}
}
