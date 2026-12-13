// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package group

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/vmihailenco/msgpack/v5"
	"golang.org/x/sync/semaphore"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

// A relay's session socket carries frames, each a u32 little-endian body
// length, then a MessagePack map with named fields, as on cuInterpose's control
// socket. A body is exactly one map: both ends refuse a frame with bytes after
// it.
//
// The relay asks for four operations, each with an id unique among its pending
// requests: insert {op, id, key, value}, get {op, id, key, wait_ms}, where a
// zero wait_ms does not wait, delete {op, id, key}, and fail {op, id}.
// Values are bin. Keys are the relay's own: the agent places them in the
// session's cuinterpose namespace, so a relay reaches nothing else. A fail ends
// the attempt as the member's own failure would, with the member's reason:
// Refused until the member calls the admitted barrier, and MemberFailed after.
// From the session's deadline on, it ends nothing, and is answered once the
// coordinator's DeadlineExceeded has ended the session. The agent answers each
// request once, in any order, with {id, ok}, a value on a successful get, and
// on a failure a code, such as NOT_YET, with the session's reason for ABORTED.
// An insert answered OUTCOME_UNKNOWN may have been stored: its write may have
// landed before the agent's connection broke, and the key was deleted before
// the agent could read it back. When the session ends, the agent answers
// pending store requests with ABORTED or CLOSED, even if a change already
// took effect, and closes its end. A fail that observed the end is acknowledged.
//
// A get's wait starts once the coordinator has answered that the key is
// absent, so while the agent cannot reach the coordinator, the answer can come
// later than wait_ms, though never after the session's end. The agent caps no
// wait, so a relay past the deadline learns how the session ended from a get
// of a key nobody inserts, with a wait that outlasts the session.

// maxRelayBody is the largest frame body either end accepts: a value of the
// session's largest, with its key and the rest of the message.
const maxRelayBody = 33 << 20

// The agent reads a relay's next request only while the relay has room for it
// in flight, so a relay that sends faster than the session answers waits,
// rather than the agent holding all it sends. The room is a get for each other
// member, as a round's leader waits for every other relay's reply at once,
// relayRequestsBesideGets more requests, and maxRelayBytes of frames, two of
// the largest. A waiting get holds only its own small frame, so the gets of a
// relay that keeps to the protocol never keep out an insert that would end
// their wait. An insert by another relay comes through that relay's own room.
const (
	relayRequestsBesideGets = 4
	maxRelayBytes           = 2 * maxRelayBody
)

// The operations a relay asks for.
const (
	opInsert = "insert"
	opGet    = "get"
	opDelete = "delete"
	opFail   = "fail"
)

// relayRequest is one message from the relay. Fields an operation does not
// use are absent and keep their zero values.
type relayRequest struct {
	Op     string
	ID     uint64
	Key    string
	Value  []byte
	WaitMS uint64
}

// relayAnswer is one message to the relay, answering the request with its id.
// A field the answer does not carry is absent.
type relayAnswer struct {
	ID uint64 `msgpack:"id"`
	OK bool   `msgpack:"ok"`
	// Value is set on a successful get, and only then, so the relay can tell
	// a get of an empty value from any other answer. It points to a slice
	// that is not nil, since a nil one would encode as nil, not as an empty
	// bin.
	Value  *[]byte `msgpack:"value,omitempty"`
	Code   string  `msgpack:"code,omitempty"`
	Reason string  `msgpack:"reason,omitempty"`
}

// The codes a relay reads for a failed request.
const (
	codeAborted  = "ABORTED"
	codeInvalid  = "INVALID"
	codeInternal = "INTERNAL"
)

// codes maps the session's errors to the codes a relay reads.
var codes = []struct {
	err  error
	code string
}{
	{session.ErrNotYet, "NOT_YET"},
	{session.ErrNotFound, "NOT_FOUND"},
	{session.ErrExists, "EXISTS"},
	{session.ErrClosed, "CLOSED"},
	{session.ErrInsertOutcomeUnknown, "OUTCOME_UNKNOWN"},
	{session.ErrTooLarge, "TOO_LARGE"},
	{session.ErrTooMany, "TOO_MANY"},
	{session.ErrInvalid, codeInvalid},
	{session.ErrForbidden, "FORBIDDEN"},
	{context.Canceled, "CANCELLED"},
	{context.DeadlineExceeded, "CANCELLED"},
}

// relayAnswerTimeout bounds how long the agent keeps writing a relay's
// pending answers once it stops serving the relay, so a relay that stopped
// reading cannot hold the agent. A var so a test does not have to wait out the
// real bound.
var relayAnswerTimeout = 5 * time.Second

// serveRelay answers the relay on conn, the agent's end of the relay's socket,
// from the cuinterpose namespace of m's session. Requests run concurrently and
// are answered as they complete, so a waiting get never holds up a later
// request. A request whose id is already pending is answered INVALID.
//
// serveRelay stops once the relay closes its end, which cancels the requests
// it has pending and leaves the session as it is, once the session ends, or
// once ctx ends. It then stops reading, answers every pending request, with
// the session's end if the session ended, and closes conn. The relay has
// relayAnswerTimeout to take those answers.
func serveRelay(ctx context.Context, conn relayConn, m *Member) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	p := newRelayProxy(conn, m)
	var readErr error
	reading := make(chan struct{})
	go func() {
		defer close(reading)
		readErr = p.read(ctx)
	}()

	var err error
	select {
	case <-reading:
		// The relay is gone, or broke the protocol: nothing it asked for is
		// wanted any more.
		cancel()
	case <-m.session.Done():
		// Every pending request returns with the session's end now.
	case <-ctx.Done():
		err = ctx.Err()
	}
	now := time.Now()
	_ = conn.SetReadDeadline(now)
	_ = conn.SetWriteDeadline(now.Add(relayAnswerTimeout))
	// The reader starts every request, so it returns before the wait for them.
	<-reading
	p.running.Wait()
	_ = conn.Close()
	// The reader may have received a malformed frame just as shutdown began.
	// A clean EOF, our read deadline, or a writer closing the socket ends the read normally.
	if readErr != io.EOF && !errors.Is(readErr, os.ErrDeadlineExceeded) && !errors.Is(readErr, net.ErrClosed) {
		return readErr
	}
	return err
}

// relayConn is a Unix stream socket whose nonblocking writes use Go's poller.
type relayConn interface {
	net.Conn
	syscall.Conn
}

// relayProxy is the agent's end of one relay's socket.
type relayProxy struct {
	conn   relayConn
	member *Member
	store  coordinator.Store

	// writer serializes answers, so frames never interleave.
	writer chan struct{}

	// mu guards pending, the ids of the relay's requests not answered yet.
	mu      sync.Mutex
	pending map[uint64]bool

	running sync.WaitGroup

	// requests and bytes are the relay's room in flight. A request takes its
	// room before the agent reads its body, and gives it back once its answer
	// is written. A get's answer, at most the session's largest value, is bounded
	// separately: the store holds a delivery slot until the socket write ends.
	requests, bytes *semaphore.Weighted
}

func newRelayProxy(conn relayConn, m *Member) *relayProxy {
	return &relayProxy{
		conn:     conn,
		member:   m,
		store:    m.session.CuInterpose(),
		pending:  make(map[uint64]bool),
		writer:   make(chan struct{}, 1),
		requests: semaphore.NewWeighted(int64(len(m.session.Meta().Members) - 1 + relayRequestsBesideGets)),
		bytes:    semaphore.NewWeighted(maxRelayBytes),
	}
}

// read starts every request the relay sends, each once the relay has room for
// it in flight, until reading fails.
func (p *relayProxy) read(ctx context.Context) error {
	for {
		size, err := readRelayHeader(p.conn)
		if err != nil {
			return err
		}
		if err := p.hold(ctx, size); err != nil {
			return err
		}
		var req relayRequest
		if err := readRelayBody(p.conn, size, &req); err != nil {
			return err
		}
		p.start(ctx, req, size)
	}
}

// hold waits until the relay has room in flight for a request of size bytes,
// and takes it.
func (p *relayProxy) hold(ctx context.Context, size int64) error {
	if err := p.requests.Acquire(ctx, 1); err != nil {
		return err
	}
	if err := p.bytes.Acquire(ctx, size); err != nil {
		p.requests.Release(1)
		return err
	}
	return nil
}

// release gives back the room of a request of size bytes.
func (p *relayProxy) release(size int64) {
	p.bytes.Release(size)
	p.requests.Release(1)
}

// start forwards one request of size bytes in a goroutine of its own.
func (p *relayProxy) start(ctx context.Context, req relayRequest, size int64) {
	p.mu.Lock()
	duplicate := p.pending[req.ID]
	p.pending[req.ID] = true
	p.mu.Unlock()
	p.running.Go(func() {
		defer p.release(size)
		send := func(answer relayAnswer) {
			p.writer <- struct{}{}
			defer func() { <-p.writer }()
			p.answer(req.Op, answer, duplicate)
		}
		if duplicate {
			send(relayAnswer{ID: req.ID, Code: codeInvalid})
			return
		}
		p.forward(ctx, req, send)
	})
}

// forward runs one request in the relay's namespace and sends its answer.
func (p *relayProxy) forward(ctx context.Context, req relayRequest, send func(relayAnswer)) {
	var err error
	switch req.Op {
	case opInsert:
		err = p.store.Insert(ctx, req.Key, req.Value)
	case opGet:
		err = p.store.GetTo(ctx, req.Key, waitOf(req.WaitMS), func(value []byte) {
			if value == nil {
				value = []byte{}
			}
			send(relayAnswer{ID: req.ID, OK: true, Value: &value})
		})
		if err == nil {
			return
		}
	case opDelete:
		err = p.store.Delete(ctx, req.Key)
	case opFail:
		err = p.member.failAttempt(ctx)
	default:
		send(relayAnswer{ID: req.ID, Code: codeInvalid})
		return
	}
	if err != nil {
		send(failure(req.ID, err))
		return
	}
	send(relayAnswer{ID: req.ID, OK: true})
}

// answer writes one answer while the caller owns the writer.
func (p *relayProxy) answer(op string, a relayAnswer, duplicate bool) {
	// A store operation may have finished before the session ended, then
	// queued behind another writer. It must report the observed ending.
	switch op {
	case opGet, opInsert, opDelete:
		if err := p.member.session.Err(); err != nil {
			a = failure(a.ID, err)
		}
	}
	frame, err := encodeRelayFrame(&a)
	if err == nil {
		err = p.writeAnswer(frame, a.ID, duplicate)
	}
	if err != nil {
		// A partial frame cannot be followed by another answer.
		_ = p.conn.Close()
	}
}

// writeAnswer releases the id in the same critical section as the send that
// completes its frame. A reader can reuse the id immediately. Backpressure
// leaves it pending and lets the reader start requests with other ids.
func (p *relayProxy) writeAnswer(frame []byte, id uint64, duplicate bool) error {
	raw, err := p.conn.SyscallConn()
	if err != nil {
		return err
	}
	var sendErr error
	err = raw.Write(func(fd uintptr) bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		for len(frame) > 0 {
			n, err := unix.SendmsgN(int(fd), frame, nil, nil, unix.MSG_DONTWAIT|unix.MSG_NOSIGNAL)
			switch err {
			case unix.EINTR:
				continue
			case unix.EAGAIN:
				return false // The poller waits with mu unlocked.
			case nil:
				frame = frame[n:]
			default:
				sendErr = err
				return true
			}
		}
		if !duplicate {
			delete(p.pending, id)
		}
		return true
	})
	return errors.Join(err, sendErr)
}

// failure translates a failed request into its answer: the session's end with
// its reason, the code of a session error, or INTERNAL for anything else, such
// as a connection that closed.
func failure(id uint64, err error) relayAnswer {
	var abort *session.AbortError
	if errors.As(err, &abort) {
		return relayAnswer{ID: id, Code: codeAborted, Reason: abort.Reason}
	}
	for _, c := range codes {
		if errors.Is(err, c.err) {
			return relayAnswer{ID: id, Code: c.code}
		}
	}
	return relayAnswer{ID: id, Code: codeInternal}
}

// waitOf converts a relay's wait, saturating one too long for a Duration.
func waitOf(ms uint64) time.Duration {
	if ms > uint64(math.MaxInt64/int64(time.Millisecond)) {
		return math.MaxInt64
	}
	return time.Duration(ms) * time.Millisecond
}

// readRelayHeader reads a frame's header, and returns the size of its body. A
// clean end of the stream before a frame is io.EOF.
func readRelayHeader(r io.Reader) (int64, error) {
	var header [4]byte
	if n, err := io.ReadFull(r, header[:]); err != nil {
		// A Unix peer that closes with unread answers resets the stream.
		// Between requests, that is the same departure as a clean EOF.
		if n == 0 && errors.Is(err, unix.ECONNRESET) {
			return 0, io.EOF
		}
		return 0, err
	}
	size := binary.LittleEndian.Uint32(header[:])
	if size > maxRelayBody {
		return 0, fmt.Errorf("a frame of %d bytes is over the limit of %d", size, maxRelayBody)
	}
	return int64(size), nil
}

// readRelayBody reads exactly one request from a frame of size bytes.
func readRelayBody(r io.Reader, size int64, req *relayRequest) error {
	body := make([]byte, size)
	if _, err := io.ReadFull(r, body); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return err
	}
	dec := newRelayDecoder(body)
	seen, err := dec.fields(map[string]any{
		"op": &req.Op, "id": &req.ID, "key": &req.Key, "value": &req.Value, "wait_ms": &req.WaitMS,
	})
	if err != nil {
		return fmt.Errorf("decode a frame: %w", err)
	}
	if dec.body.Len() > 0 {
		return fmt.Errorf("a frame has %d bytes after its message", dec.body.Len())
	}
	required := []string{"op", "id"}
	switch req.Op {
	case opGet:
		required = append(required, "key", "wait_ms")
	case opInsert:
		required = append(required, "key", "value")
	case opDelete:
		required = append(required, "key")
	}
	for _, name := range required {
		if !seen[name] {
			return fmt.Errorf("relay request is missing %q", name)
		}
	}
	if len(seen) != len(required) {
		return fmt.Errorf("unexpected fields for relay operation %.80q", req.Op)
	}
	return nil
}

// encodeRelayFrame prefixes the MessagePack body with its length.
func encodeRelayFrame(v any) ([]byte, error) {
	frame := bytes.NewBuffer(make([]byte, 4))
	if err := msgpack.NewEncoder(frame).Encode(v); err != nil {
		return nil, fmt.Errorf("encode a frame: %w", err)
	}
	bodySize := frame.Len() - 4
	if bodySize > maxRelayBody {
		return nil, fmt.Errorf("a frame of %d bytes is over the limit of %d", bodySize, maxRelayBody)
	}
	binary.LittleEndian.PutUint32(frame.Bytes(), uint32(bodySize))
	return frame.Bytes(), nil
}
