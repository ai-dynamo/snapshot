// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package relaytest writes and reads the frames of a cuInterpose relay's
// session socket as a relay does, for the tests of the agent that serves it.
package relaytest

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"

	"github.com/vmihailenco/msgpack/v5"
)

// WriteFrame writes request as one frame, in a single write: its body's
// length, a u32 little-endian, and then its body, a MessagePack map.
func WriteFrame(w io.Writer, request map[string]any) error {
	body, err := msgpack.Marshal(request)
	if err != nil {
		return err
	}
	_, err = w.Write(append(binary.LittleEndian.AppendUint32(nil, uint32(len(body))), body...))
	return err
}

// ReadFrame reads one frame, and decodes the answer it carries: only the
// fields the agent sent.
func ReadFrame(r io.Reader) (map[string]any, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	body := make([]byte, binary.LittleEndian.Uint32(header[:]))
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	var answer map[string]any
	payload := bytes.NewReader(body)
	if err := msgpack.NewDecoder(payload).Decode(&answer); err != nil {
		return nil, err
	}
	if payload.Len() != 0 {
		return nil, errors.New("trailing bytes in relay answer")
	}
	return answer, nil
}
