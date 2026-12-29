// Package client is the Go client for PulseMQ.
//
// Any broker accepts any request and relays it to the responsible broker, so a
// client needs a single connection and no knowledge of the cluster's layout. If
// the connection breaks, the client moves on to the next address in the list.
package client

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/Nishan3411/pulsemq/internal/proto"
	"github.com/Nishan3411/pulsemq/internal/record"
	"github.com/Nishan3411/pulsemq/internal/rpc"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

type (
	// Record is a message: key, value and headers. A nil key means "no key".
	Record = record.Record
	// Header is a record header.
	Header = record.Header
	// Placement is the partition and offset of a stored record.
	Placement = proto.Placement
	// Error is an error reported by a broker.
	Error = wire.Error
	// Metadata describes brokers and topics.
	Metadata = proto.Metadata
	// TopicConfig describes a topic to create. Zero fields use broker defaults.
	TopicConfig = proto.CreateTopic
	// Fetched is the result of reading a partition directly.
	Fetched = proto.Fetched
)

// Acknowledgement levels for producing.
const (
	AcksLeader = proto.AcksLeader // written by the leader only; lost if it dies before replicating
	AcksQuorum = proto.AcksQuorum // committed: held by a majority of the replicas
)

// AnyPartition lets the broker choose a partition by key.
const AnyPartition = proto.AnyPartition

// Config configures a Client.
type Config struct {
	Brokers  []string // one or more host:port addresses
	ClientID string
	Token    string
	// RequestTimeout bounds one operation including retries. Default 30 s.
	RequestTimeout time.Duration
}

// Client is safe for concurrent use.
type Client struct {
	cfg Config

	mu     sync.Mutex
	conn   *rpc.Conn
	next   int
	closed bool
}

var ErrClosed = errors.New("client is closed")

// New creates a client. Connections are opened on first use.
func New(cfg Config) (*Client, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("at least one broker address is required")
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 30 * time.Second
	}
	cfg.ClientID = cmp.Or(cfg.ClientID, "go-client")
	return &Client{cfg: cfg, next: rand.IntN(len(cfg.Brokers))}, nil
}

// Close closes the connection.
func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	if c.conn != nil {
		c.conn.Close()
	}
}

func (c *Client) connect(ctx context.Context) (*rpc.Conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	if c.conn != nil && c.conn.Err() == nil {
		return c.conn, nil
	}
	var errs []error
	for range c.cfg.Brokers {
		addr := c.cfg.Brokers[c.next%len(c.cfg.Brokers)]
		c.next++
		dctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		conn, err := rpc.Dial(dctx, addr, proto.Hello{ClientID: c.cfg.ClientID, Token: c.cfg.Token})
		cancel()
		if err == nil {
			c.conn = conn
			return conn, nil
		}
		if code := wire.CodeOf(err); code == wire.CodeUnauthorized || code == wire.CodeBadRequest {
			return nil, err
		}
		errs = append(errs, err)
	}
	return nil, fmt.Errorf("no broker is reachable: %w", errors.Join(errs...))
}

func retriable(err error) bool {
	var we *wire.Error
	if errors.As(err, &we) {
		return we.Retriable()
	}
	return !errors.Is(err, ErrClosed) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
}

// call sends a request, retrying until it succeeds, fails for good or the
// request timeout expires. It is used only for requests that are safe to repeat.
func (c *Client) call(ctx context.Context, api wire.API, payload []byte) (out []byte, attempts int, err error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RequestTimeout)
	defer cancel()
	wait := 20 * time.Millisecond
	var last error
	for attempts = 1; ; attempts++ {
		var conn *rpc.Conn
		if conn, err = c.connect(ctx); err == nil {
			if out, err = conn.Call(ctx, api, 0, payload); err == nil {
				return out, attempts, nil
			}
		}
		if !retriable(err) {
			if last != nil && ctx.Err() != nil {
				err = fmt.Errorf("%w (last error: %v)", ctx.Err(), last)
			}
			return nil, attempts, err
		}
		last = err
		select {
		case <-time.After(wait + rand.N(wait)):
			wait = min(2*wait, 500*time.Millisecond)
		case <-ctx.Done():
			return nil, attempts, fmt.Errorf("%w (last error: %v)", ctx.Err(), last)
		}
	}
}

// Ping checks that a broker is reachable and the token is valid.
func (c *Client) Ping(ctx context.Context) error {
	_, err := c.connect(ctx)
	return err
}

// Metadata describes the named topics, or all topics.
func (c *Client) Metadata(ctx context.Context, topics ...string) (*Metadata, error) {
	var w wire.Writer
	w.Strs(topics)
	out, _, err := c.call(ctx, wire.APIMetadata, w.B)
	if err != nil {
		return nil, err
	}
	return proto.DecodeMetadata(out)
}

// CreateTopic creates a topic.
func (c *Client) CreateTopic(ctx context.Context, cfg TopicConfig) error {
	_, attempts, err := c.call(ctx, wire.APICreateTopic, cfg.Encode())
	if attempts > 1 && wire.CodeOf(err) == wire.CodeTopicExists {
		return nil // an earlier attempt succeeded but its reply was lost
	}
	return err
}

// EnsureTopic creates a topic unless it already exists.
func (c *Client) EnsureTopic(ctx context.Context, cfg TopicConfig) error {
	if err := c.CreateTopic(ctx, cfg); wire.CodeOf(err) != wire.CodeTopicExists {
		return err
	}
	return nil
}

// DeleteTopic deletes a topic and its data.
func (c *Client) DeleteTopic(ctx context.Context, name string) error {
	var w wire.Writer
	w.Str(name)
	_, attempts, err := c.call(ctx, wire.APIDeleteTopic, w.B)
	if attempts > 1 && wire.CodeOf(err) == wire.CodeUnknownTopic {
		return nil
	}
	return err
}

// Fetch reads committed records of one partition without a consumer group,
// waiting up to wait for new ones.
func (c *Client) Fetch(ctx context.Context, topic string, partition int32, offset int64, maxBytes int, wait time.Duration) (*Fetched, error) {
	q := proto.Fetch{Topic: topic, Partition: partition, Offset: offset, MaxBytes: int32(min(maxBytes, 1<<30)), WaitMs: uint32(wait.Milliseconds())}
	out, _, err := c.call(ctx, wire.APIFetch, q.Encode())
	if err != nil {
		return nil, err
	}
	return proto.DecodeFetched(out)
}

// Admin runs a management operation with a JSON body; see docs/PROTOCOL.md.
func (c *Client) Admin(ctx context.Context, op string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	raw, _, err := c.call(ctx, wire.APIAdmin, (&proto.Admin{Op: op, Body: body}).Encode())
	if err != nil || out == nil {
		return err
	}
	return json.Unmarshal(raw, out)
}
