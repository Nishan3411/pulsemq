// Package rpc is the client side of the binary protocol: one connection that
// carries many concurrent requests, matched to replies by correlation ID.
package rpc

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Nishan3411/pulsemq/internal/proto"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

// ErrClosed means the connection is gone. The outcome of requests that were in
// flight is unknown.
var ErrClosed = errors.New("connection closed")

type reply struct {
	payload []byte
	err     error
}

// Conn is safe for concurrent use.
type Conn struct {
	Broker int32
	Role   string

	c       net.Conn
	wmu     sync.Mutex
	w       *bufio.Writer
	writers atomic.Int32

	mu      sync.Mutex
	pending map[uint32]chan reply
	next    uint32
	err     error
}

// Dial connects and introduces the client.
func Dial(ctx context.Context, addr string, hello proto.Hello) (*Conn, error) {
	d := net.Dialer{Timeout: 5 * time.Second}
	nc, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	c := &Conn{c: nc, w: bufio.NewWriterSize(nc, 64<<10), pending: map[uint32]chan reply{}}
	go c.readLoop()
	hello.Version = wire.ProtocolVersion
	b, err := c.Call(ctx, wire.APIHello, 0, hello.Encode())
	if err != nil {
		c.Close()
		return nil, fmt.Errorf("%s: %w", addr, err)
	}
	h, err := proto.DecodeHelloReply(b)
	if err != nil {
		c.Close()
		return nil, err
	}
	c.Broker, c.Role = h.Broker, h.Role
	return c, nil
}

func (c *Conn) readLoop() {
	r := bufio.NewReaderSize(c.c, 64<<10)
	for {
		corr, code, payload, err := wire.ReadResponse(r)
		if err != nil {
			c.shutdown(fmt.Errorf("%w: %v", ErrClosed, err))
			return
		}
		c.mu.Lock()
		ch := c.pending[corr]
		delete(c.pending, corr)
		c.mu.Unlock()
		if ch == nil {
			continue // the caller gave up
		}
		if code != wire.OK {
			ch <- reply{err: &wire.Error{Code: code, Msg: string(payload)}}
		} else {
			ch <- reply{payload: payload}
		}
	}
}

func (c *Conn) shutdown(err error) {
	c.c.Close()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return
	}
	c.err = err
	for _, ch := range c.pending {
		ch <- reply{err: err}
	}
	c.pending = nil
}

// Close closes the connection and fails outstanding requests.
func (c *Conn) Close() { c.shutdown(ErrClosed) }

// Err is non-nil once the connection is unusable.
func (c *Conn) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

// Call sends one request and waits for its reply.
func (c *Conn) Call(ctx context.Context, api wire.API, flags uint8, payload []byte) ([]byte, error) {
	ch := make(chan reply, 1)
	c.mu.Lock()
	if c.err != nil {
		defer c.mu.Unlock()
		return nil, c.err
	}
	c.next++
	corr := c.next
	c.pending[corr] = ch
	c.mu.Unlock()
	if err := c.write(api, flags, corr, payload); err != nil {
		c.shutdown(fmt.Errorf("%w: %v", ErrClosed, err))
		return nil, err
	}
	select {
	case r := <-ch:
		return r.payload, r.err
	case <-ctx.Done():
		c.mu.Lock()
		delete(c.pending, corr)
		c.mu.Unlock()
		return nil, ctx.Err()
	}
}

// write coalesces frames from concurrent callers into one system call: only the
// last writer in line flushes.
func (c *Conn) write(api wire.API, flags uint8, corr uint32, payload []byte) error {
	c.writers.Add(1)
	c.wmu.Lock()
	defer c.wmu.Unlock()
	var hdr [10]byte
	h := wire.AppendRequest(hdr[:0], api, flags, corr, nil)
	wire.SetFrameLength(h, len(payload))
	_ = c.c.SetWriteDeadline(time.Now().Add(10 * time.Second))
	_, err := c.w.Write(h)
	if err == nil {
		_, err = c.w.Write(payload)
	}
	if c.writers.Add(-1) == 0 && err == nil {
		err = c.w.Flush()
	}
	return err
}
