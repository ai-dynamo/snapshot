// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

func TestCheckRestoreProxy(t *testing.T) {
	cases := map[string]struct {
		cmdline string
		readErr error
		wantErr string
	}{
		"the proxy":                      {cmdline: podcontract.RestoreProxyPath},
		"the proxy with a command":       {cmdline: podcontract.RestoreProxyPath + " -- python -m server"},
		"the image's command":            {cmdline: "sleep infinity", wantErr: "NRI plugin did not set up this container"},
		"another program in that folder": {cmdline: podcontract.RestoreProxyPath + "-other -- sleep", wantErr: "NRI plugin"},
		"PID 1 cannot be read":           {readErr: errors.New("no such process"), wantErr: "no such process"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var readPID int
			original := readInitCmdline
			readInitCmdline = func(pid int) (string, error) {
				readPID = pid
				return tc.cmdline, tc.readErr
			}
			t.Cleanup(func() { readInitCmdline = original })

			err := CheckRestoreProxy(4242)

			assert.Equal(t, 4242, readPID, "it reads the PID it is given")
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}
