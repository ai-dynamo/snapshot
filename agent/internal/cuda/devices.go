// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cuda

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/api/compat"
)

// resolveSelectedGPUs resolves host indices (not CUDA ordinals) and GPU UUIDs,
// preserving list order. One deadline covers all lookups, including model/driver
// metadata.
//
// A list of GPU UUIDs only resolves against the container's GPU listing from
// visible, which DiscoverGPUs reads anyway, and runs no nvidia-smi of its own:
// nvidia-smi brings up NVML on every GPU of the node, and NVML can stall while
// other processes create or tear down GPU contexts. Any other list runs one
// nvidia-smi listing of the node's GPUs and resolves every entry against it in
// memory, instead of one nvidia-smi run per entry.
//
// The result stays what the serial lookups returned: same GPUs, same order,
// same duplicate check, same error messages, same partial result on a failure.
// A UUID the container does not list is passed through as named, so
// describeGPUs refuses it as before. visible is only consulted for a UUID-only
// list, and may be nil when the list names a host index.
func resolveSelectedGPUs(ctx context.Context, value string, visible VisibleGPULister) (compat.GPUInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, nvidiaSMITimeout)
	defer cancel()

	selections := strings.Split(value, ",")
	for i, selection := range selections {
		selections[i] = strings.TrimSpace(selection)
	}
	// The first entry that is neither a host index nor a GPU UUID ends the
	// list, as before. Entries after it are never resolved, and a list starting
	// with one runs no nvidia-smi at all.
	unsupported := len(selections)
	for i, selection := range selections {
		if _, err := strconv.ParseUint(selection, 10, 32); err != nil && !gpuUUIDPattern.MatchString(selection) {
			unsupported = i
			break
		}
	}
	resolve := selections[:unsupported]
	if unsupported == 0 {
		return compat.GPUInfo{}, fmt.Errorf("unsupported NVIDIA_VISIBLE_DEVICES selection %q", selections[0])
	}

	var gpus compat.GPUInfo
	seen := map[string]bool{}
	// appendResolved records one resolved GPU, keeping the duplicate check and
	// the partial result the serial lookups returned.
	appendResolved := func(device compat.GPUDevice) error {
		if !gpuUUIDPattern.MatchString(device.UUID) || seen[strings.ToUpper(device.UUID)] {
			return fmt.Errorf("invalid or duplicate resolved GPU UUID %q", device.UUID)
		}
		seen[strings.ToUpper(device.UUID)] = true
		gpus.Devices = append(gpus.Devices, device)
		return nil
	}

	hasIndex := false
	for _, selection := range resolve {
		if _, err := strconv.ParseUint(selection, 10, 32); err == nil {
			hasIndex = true
			break
		}
	}
	if !hasIndex {
		// A UUID-only list is answered by the container's listing, which
		// DiscoverGPUs reads anyway. Match case-insensitively and take the
		// listing's spelling, model and driver version.
		listed, err := listInBusOrder(visible)
		if err != nil {
			return gpus, fmt.Errorf("list selected GPUs in bus order: %w", err)
		}
		byUUID := make(map[string]compat.GPUDevice, len(listed.Devices))
		for _, device := range listed.Devices {
			if _, ok := byUUID[strings.ToUpper(device.UUID)]; !ok {
				byUUID[strings.ToUpper(device.UUID)] = device
			}
		}
		gpus.DriverVersion = listed.DriverVersion
		for _, selection := range resolve {
			device, ok := byUUID[strings.ToUpper(selection)]
			if !ok {
				// A UUID the container does not list is passed through as
				// named, so describeGPUs refuses it as before.
				device = compat.GPUDevice{UUID: selection}
			}
			if err := appendResolved(device); err != nil {
				return gpus, err
			}
		}
	} else {
		output, err := exec.CommandContext(ctx, "nvidia-smi",
			"--query-gpu=index,uuid,name,driver_version", "--format=csv,noheader").Output()
		if err != nil {
			// The listing stands in for the first per-entry lookup, so its
			// failure names the first selection, as that lookup's failure did.
			return gpus, fmt.Errorf("resolve NVIDIA_VISIBLE_DEVICES selection %q: %w", selections[0], err)
		}
		listing := parseNvidiaSmiGPUList(string(output))
		gpus.DriverVersion = listing.driverVersion
		for _, selection := range resolve {
			var device compat.GPUDevice
			var ok bool
			if index, err := strconv.ParseUint(selection, 10, 32); err == nil {
				device, ok = listing.byIndex[uint32(index)]
			} else {
				device, ok = listing.byUUID[strings.ToUpper(selection)]
			}
			if !ok {
				// A selection the listing does not answer did not resolve one
				// GPU, the error the per-entry lookup returned when
				// nvidia-smi printed no row for it.
				return gpus, fmt.Errorf("NVIDIA_VISIBLE_DEVICES selection %q did not resolve one GPU", selection)
			}
			if err := appendResolved(device); err != nil {
				return gpus, err
			}
		}
	}

	if unsupported < len(selections) {
		return gpus, fmt.Errorf("unsupported NVIDIA_VISIBLE_DEVICES selection %q", selections[unsupported])
	}
	return gpus, nil
}

// VisibleDevicesValue distinguishes absent from explicitly empty. Scan backwards
// to match the last-assignment-wins convention used for process environments.
func VisibleDevicesValue(env []string) *string {
	for i := len(env) - 1; i >= 0; i-- {
		if value, ok := strings.CutPrefix(env[i], "NVIDIA_VISIBLE_DEVICES="); ok {
			return &value
		}
	}
	return nil
}

// ResolveDevicePaths associates physical UUIDs with host minor numbers and
// verifies that those exact devices are exposed in the workload namespace.
func ResolveDevicePaths(hostProc string, pid int, uuids []string) (map[string]string, error) {
	if len(uuids) == 0 {
		return nil, nil
	}
	inventory := map[string]uint32{}
	// The NVIDIA kernel driver publishes each physical GPU's UUID and device
	// minor here. The minor names /dev/nvidiaN; it is not a CUDA ordinal.
	files, err := filepath.Glob(filepath.Join(hostProc, "driver/nvidia/gpus/*/information"))
	if err != nil {
		return nil, err
	}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		var uuid, minor string
		for _, line := range strings.Split(string(data), "\n") {
			key, value, _ := strings.Cut(line, ":")
			switch strings.TrimSpace(key) {
			case "GPU UUID":
				uuid = strings.TrimSpace(value)
			case "Device Minor":
				minor = strings.TrimSpace(value)
			}
		}
		n, err := strconv.ParseUint(minor, 10, 32)
		if err != nil {
			return nil, fmt.Errorf("parse device minor in %s: %w", file, err)
		}
		inventory[uuid] = uint32(n)
	}
	paths := map[string]string{}
	for _, uuid := range uuids {
		minor, ok := inventory[uuid]
		if !ok {
			return nil, fmt.Errorf("no physical device minor for GPU %s", uuid)
		}
		path := fmt.Sprintf("/dev/nvidia%d", minor)
		if err := validateGPUDevice(filepath.Join(hostProc, strconv.Itoa(pid), "root", path), minor); err != nil {
			return nil, fmt.Errorf("GPU %s at %s: %w", uuid, path, err)
		}
		paths[uuid] = path
	}
	return paths, nil
}

// NVIDIA's Linux /dev/nvidiaN character devices use major 195. Checking rdev in
// the workload root prevents a same-named file or another device from qualifying.
// See https://docs.kernel.org/admin-guide/devices.html (195 char).
const nvidiaDeviceMajor = 195

func validateGPUDevice(path string, minor uint32) error {
	var stat unix.Stat_t
	if err := unix.Stat(path, &stat); err != nil {
		return err
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFCHR || unix.Major(stat.Rdev) != nvidiaDeviceMajor || unix.Minor(stat.Rdev) != minor {
		return fmt.Errorf("expected NVIDIA character device %d:%d", nvidiaDeviceMajor, minor)
	}
	return nil
}
