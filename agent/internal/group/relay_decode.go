// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package group

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

// relayDecoder reads a relay request or an inspection record from its complete
// body. It checks lengths against the unread bytes before allocating.
type relayDecoder struct {
	*msgpack.Decoder
	body *bytes.Buffer
	// members bounds the ranks in an inspection record.
	members int
}

func newRelayDecoder(data []byte) *relayDecoder {
	body := bytes.NewBuffer(data)
	return &relayDecoder{Decoder: msgpack.NewDecoder(body), body: body}
}

func (d *relayDecoder) bytes(matches func(byte) bool) ([]byte, error) {
	code, err := d.PeekCode()
	if err != nil {
		return nil, err
	}
	if !matches(code) {
		return nil, fmt.Errorf("unexpected MessagePack type %#x for a byte field", code)
	}
	n, err := d.DecodeBytesLen()
	if err != nil {
		return nil, err
	}
	if n < 0 || n > d.body.Len() {
		return nil, fmt.Errorf("field declares %d bytes with %d left in the frame", n, d.body.Len())
	}
	return d.body.Next(n)[:n:n], nil
}

// Each map entry takes at least one byte each for its key and value.
func (d *relayDecoder) mapLen() (int, error) {
	code, err := d.PeekCode()
	if err != nil {
		return 0, err
	}
	if !msgpcode.IsFixedMap(code) && code != msgpcode.Map16 && code != msgpcode.Map32 {
		return 0, errors.New("expected a MessagePack map")
	}
	n, err := d.DecodeMapLen()
	if err == nil && n > d.body.Len()/2 {
		return 0, fmt.Errorf("map declares %d entries with %d bytes remaining", n, d.body.Len())
	}
	return n, err
}

// fields accepts the named fields of one map and refuses an unknown name
// before reading its value. Keys and values use the same bounded byte reader.
func (d *relayDecoder) fields(fields map[string]any) (map[string]bool, error) {
	n, err := d.mapLen()
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(fields))
	for range n {
		raw, err := d.bytes(msgpcode.IsString)
		if err != nil {
			return nil, err
		}
		name := string(raw)
		if seen[name] {
			return nil, fmt.Errorf("duplicate field %.80q", name)
		}
		switch dst := fields[name].(type) {
		case *string:
			var b []byte
			b, err = d.bytes(msgpcode.IsString)
			*dst = string(b)
		case *[]byte:
			*dst, err = d.bytes(msgpcode.IsBin)
		case *uint64:
			*dst, err = d.unsigned()
		case *[]int:
			err = d.ranks(dst)
		default:
			return nil, fmt.Errorf("unknown field %.80q", name)
		}
		if err != nil {
			return nil, err
		}
		seen[name] = true
	}
	return seen, nil
}

// DecodeUint64 also accepts nil and wraps signed negatives. Only an unsigned
// wire type needs the full uint64 range. Decode other integers with their sign.
func (d *relayDecoder) unsigned() (uint64, error) {
	code, err := d.PeekCode()
	if err != nil {
		return 0, err
	}
	if code >= msgpcode.Uint8 && code <= msgpcode.Uint64 {
		return d.DecodeUint64()
	}
	if code == msgpcode.Nil {
		return 0, errors.New("expected a nonnegative integer")
	}
	n, err := d.DecodeInt64()
	if n < 0 {
		return 0, errors.New("expected a nonnegative integer")
	}
	return uint64(n), err
}

func (d *relayDecoder) ranks(dst *[]int) error {
	n, err := d.DecodeArrayLen()
	if err != nil {
		return err
	}
	if n < 0 {
		return errors.New("expected an array of ranks")
	}
	if n > d.members || n > d.body.Len() {
		return fmt.Errorf("array declares %d ranks for %d members (remaining bytes %d)", n, d.members, d.body.Len())
	}
	ranks := make([]int, n)
	for i := range ranks {
		ranks[i], err = d.rank()
		if err != nil {
			return err
		}
	}
	*dst = ranks
	return nil
}

// DecodeInt treats nil as zero. A rank must be an integer, including rank zero.
func (d *relayDecoder) rank() (int, error) {
	code, err := d.PeekCode()
	if err != nil {
		return 0, err
	}
	if code == msgpcode.Nil {
		return 0, errors.New("expected an integer rank")
	}
	return d.DecodeInt()
}

func decodeFabricPeers(data []byte, rank, members int) (own FabricPeers, found bool, err error) {
	d := newRelayDecoder(data)
	d.members = members
	n, err := d.mapLen()
	if err != nil {
		return own, false, err
	}
	if n > members {
		return own, false, fmt.Errorf("map declares %d ranks for %d members", n, members)
	}
	seen := make(map[int]bool)
	for range n {
		r, err := d.rank()
		if err != nil {
			return own, false, err
		}
		if r < 0 || r >= members {
			return own, false, fmt.Errorf("rank %d is outside the group of %d members", r, members)
		}
		if seen[r] {
			return own, false, fmt.Errorf("duplicate inspection entry for rank %d", r)
		}
		seen[r] = true
		var entry FabricPeers
		if _, err := d.fields(map[string]any{
			"peers": &entry.Peers, "multicast": &entry.Multicast,
		}); err != nil {
			return own, false, err
		}
		if entry.Peers == nil || entry.Multicast == nil {
			return own, false, fmt.Errorf("rank %d must report both peers and multicast arrays", r)
		}
		if r == rank {
			own, found = entry, true
		}
	}
	if d.body.Len() != 0 {
		return own, false, fmt.Errorf("inspection record has %d trailing bytes", d.body.Len())
	}
	return own, found, nil
}
