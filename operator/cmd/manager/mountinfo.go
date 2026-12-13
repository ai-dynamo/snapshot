// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// mountInfoPath is the mount table of the operator process.
const mountInfoPath = "/proc/self/mountinfo"

// processMountPointChecker reports whether a path is a mount point of the operator process. A host
// with no mount table, such as a development machine, cannot be checked, and every path passes.
func processMountPointChecker() func(string) (bool, error) {
	return func(path string) (bool, error) {
		file, err := os.Open(mountInfoPath)
		if errors.Is(err, fs.ErrNotExist) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		defer func() { _ = file.Close() }()
		points, err := parseMountPoints(file)
		if err != nil {
			return false, fmt.Errorf("read %s: %w", mountInfoPath, err)
		}
		return points[filepath.Clean(path)], nil
	}
}

// parseMountPoints returns the mount points that a mountinfo file lists.
func parseMountPoints(r io.Reader) (map[string]bool, error) {
	points := map[string]bool{}
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 5 {
			return nil, fmt.Errorf("mountinfo line has %d fields", len(fields))
		}
		points[unescapeMountPath(fields[4])] = true
	}
	return points, scanner.Err()
}

// unescapeMountPath decodes the octal escapes that the kernel writes for a space, a tab, a newline
// and a backslash.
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
