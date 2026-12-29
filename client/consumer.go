package client

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/Nishan3411/pulsemq/internal/proto"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

// Group modes.
const (
	// Ordered gives each partition to one consumer and preserves its order.
	Ordered = "ordered"
	// Shared is a work queue: consumers compete for records.
	Shared = "shared"
)

// ConsumerConfig describes a group member. The delivery policy belongs to the
// group: fields left at zero keep the group's current value.
type ConsumerConfig struct {
	Group          string
	Topics         []string
	Mode           string        // Ordered (default) or Shared
	Start          string        // "earliest" (default) or "latest", for a new group
	SessionTimeout time.Duration // how long the group waits for a silent member; default 10 s
	AckTimeout     time.Duration // how long a delivery may stay unsettled; default 30 s
	MaxAttempts    int           // deliveries before dead-lettering; default 5, -1 for no limit
	BackoffInitial time.Duration // default 500 ms
	BackoffMax     time.Duration // default 60 s
	BackoffFactor  float64       // default 2
}

// Message is a record delivered to a consumer.
type Message struct {
	Topic     string
	Partition int32
	Attempt   int // 1 for the first delivery
	Record
	tag    uint64
	member string
}

// TopicPartition names a partition.
type TopicPartition = proto.TopicPartition

// Consumer is a member of a consumer group. A background goroutine sends
// heartbeats; if the group forgets the member it joins again by itself.
type Consumer struct {
	c      *Client
	cfg    ConsumerConfig
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu       sync.Mutex
	member   string
	assigned []TopicPartition
}

// NewConsumer joins a group.
func (c *Client) NewConsumer(ctx context.Context, cfg ConsumerConfig) (*Consumer, error) {
	s := &Consumer{c: c, cfg: cfg}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	session, err := s.join(ctx)
	if err != nil {
		s.cancel()
		return nil, err
	}
	s.wg.Add(1)
	go s.heartbeats(session / 3)
	return s, nil
}

func (s *Consumer) join(ctx context.Context) (time.Duration, error) {
	cfg := s.cfg
	q := proto.Join{Group: cfg.Group, ClientID: s.c.cfg.ClientID, Topics: cfg.Topics, SessionTimeoutMs: uint32(cfg.SessionTimeout.Milliseconds()),
		Mode: cfg.Mode, Start: cfg.Start, MaxAttempts: int32(cfg.MaxAttempts), AckTimeoutMs: cfg.AckTimeout.Milliseconds(),
		BackoffInitialMs: cfg.BackoffInitial.Milliseconds(), BackoffMaxMs: cfg.BackoffMax.Milliseconds(), BackoffPermille: uint32(cfg.BackoffFactor * 1000)}
	out, _, err := s.c.call(ctx, wire.APIJoin, q.Encode())
	if err != nil {
		return 0, err
	}
	m, err := proto.DecodeMembership(out)
	if err != nil {
		return 0, err
	}
	s.mu.Lock()
	s.member, s.assigned = m.Member, m.Assigned
	s.mu.Unlock()
	return time.Duration(m.SessionTimeoutMs) * time.Millisecond, nil
}

// Member returns the current member ID. It changes when the consumer rejoins.
func (s *Consumer) Member() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.member
}

// Assigned returns the partitions assigned at the last heartbeat.
func (s *Consumer) Assigned() []TopicPartition {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.assigned)
}

func (s *Consumer) heartbeats(every time.Duration) {
	defer s.wg.Done()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-t.C:
		}
		id := s.Member()
		if id == "" {
			continue
		}
		ctx, cancel := context.WithTimeout(s.ctx, every)
		out, _, err := s.c.call(ctx, wire.APIHeartbeat, (&proto.MemberRef{Group: s.cfg.Group, Member: id}).Encode())
		cancel()
		if err != nil {
			continue // Poll notices an expired membership and rejoins
		}
		if m, err := proto.DecodeMembership(out); err == nil {
			s.mu.Lock()
			if s.member == id {
				s.assigned = m.Assigned
			}
			s.mu.Unlock()
		}
	}
}

func (s *Consumer) leave(ctx context.Context, id string) {
	if id != "" {
		_, _, _ = s.c.call(ctx, wire.APILeave, (&proto.MemberRef{Group: s.cfg.Group, Member: id}).Encode())
	}
}

// Close leaves the group. Deliveries that were not settled go to other members
// at once and do not count as failed attempts.
func (s *Consumer) Close() {
	s.cancel()
	s.wg.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	s.leave(ctx, s.Member())
}

// Poll waits up to wait for deliveries and returns at most max of them.
func (s *Consumer) Poll(ctx context.Context, max int, wait time.Duration) ([]*Message, error) {
	for {
		if s.ctx.Err() != nil {
			return nil, ErrClosed
		}
		id := s.Member()
		if id == "" {
			if _, err := s.join(ctx); err != nil {
				return nil, err
			}
			continue
		}
		conn, err := s.c.connect(ctx)
		var out []byte
		if err == nil {
			q := proto.Poll{Group: s.cfg.Group, Member: id, Max: int32(min(max, 10000)), MaxBytes: 4 << 20, WaitMs: uint32(wait.Milliseconds())}
			out, err = conn.Call(ctx, wire.APIPoll, 0, q.Encode())
		}
		if err == nil {
			p, err := proto.DecodePolled(out)
			if err != nil {
				return nil, err
			}
			msgs := make([]*Message, len(p.Deliveries))
			for i := range p.Deliveries {
				d := &p.Deliveries[i]
				msgs[i] = &Message{Topic: d.Topic, Partition: d.Partition, Attempt: int(d.Attempt), Record: d.Record, tag: d.Tag, member: id}
			}
			return msgs, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		switch code := wire.CodeOf(err); {
		case code == wire.CodeUnknownMember:
			s.forget(id)
			continue
		case code == wire.CodeNotLeader || code == wire.CodeNotReady: // nothing was delivered
		case retriable(err):
			// The reply was lost and may have carried deliveries. Leaving hands
			// them back at once instead of letting them time out.
			lctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			s.leave(lctx, id)
			cancel()
			s.forget(id)
		default:
			return nil, err
		}
		select {
		case <-time.After(100 * time.Millisecond):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (s *Consumer) forget(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.member == id {
		s.member, s.assigned = "", nil
	}
}

// ErrStale means at least one delivery was no longer valid when it was settled:
// it had timed out or been revoked, and is or will be delivered again.
var ErrStale = errors.New("delivery is no longer valid and will be repeated")

func (s *Consumer) settle(ctx context.Context, action uint8, delay time.Duration, reason string, msgs []*Message) error {
	if len(msgs) == 0 {
		return nil
	}
	q := proto.Settle{Group: s.cfg.Group, Member: msgs[0].member}
	ms := delay.Milliseconds()
	if delay < 0 {
		ms = -1
	}
	for _, m := range msgs {
		q.Items = append(q.Items, proto.Settlement{Topic: m.Topic, Partition: m.Partition, Offset: m.Offset, Tag: m.tag, Action: action, DelayMs: ms, Reason: reason})
	}
	out, _, err := s.c.call(ctx, wire.APISettle, q.Encode())
	if err != nil {
		return err
	}
	r, err := proto.DecodeSettled(out)
	if err != nil {
		return err
	}
	stale := 0
	for _, ok := range r.OK {
		if !ok {
			stale++
		}
	}
	if stale > 0 {
		return fmt.Errorf("%w (%d of %d)", ErrStale, stale, len(msgs))
	}
	return nil
}

// Ack marks messages as processed. When it returns nil the acknowledgement is
// committed and survives a broker failure.
func (s *Consumer) Ack(ctx context.Context, msgs ...*Message) error {
	return s.settle(ctx, proto.ActionAck, 0, "", msgs)
}

// Nack reports a failure. The message is retried after the group's backoff.
func (s *Consumer) Nack(ctx context.Context, m *Message, reason string) error {
	return s.settle(ctx, proto.ActionNack, -1, reason, []*Message{m})
}

// Retry reports a failure and asks for redelivery after delay.
func (s *Consumer) Retry(ctx context.Context, m *Message, delay time.Duration, reason string) error {
	return s.settle(ctx, proto.ActionNack, max(delay, 0), reason, []*Message{m})
}

// Reject sends a message to the dead-letter queue without further attempts.
func (s *Consumer) Reject(ctx context.Context, m *Message, reason string) error {
	return s.settle(ctx, proto.ActionReject, 0, reason, []*Message{m})
}

// Extend allows more time to process a message.
func (s *Consumer) Extend(ctx context.Context, m *Message, by time.Duration) error {
	return s.settle(ctx, proto.ActionExtend, by, "", []*Message{m})
}

// Permanent wraps a handler error that retrying cannot fix. Run dead-letters
// the message at once.
func Permanent(err error) error { return permanent{err} }

type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

// Handler processes one message. Returning nil acknowledges it.
type Handler func(ctx context.Context, m *Message) error

// Run polls and processes messages until ctx ends. Partitions are handled
// concurrently, messages of one partition one after another. A message can be
// handled more than once, so handlers must tolerate repeats.
func (s *Consumer) Run(ctx context.Context, h Handler) error {
	for {
		msgs, err := s.Poll(ctx, 100, 5*time.Second)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		byPart := map[TopicPartition][]*Message{}
		for _, m := range msgs {
			k := TopicPartition{Topic: m.Topic, Partition: m.Partition}
			byPart[k] = append(byPart[k], m)
		}
		var wg sync.WaitGroup
		for _, part := range byPart {
			wg.Add(1)
			go func() { defer wg.Done(); s.work(ctx, part, h) }()
		}
		wg.Wait()
	}
}

func (s *Consumer) work(ctx context.Context, msgs []*Message, h Handler) {
	var done []*Message
	last := time.Now()
	flush := func() error {
		// Work that is finished is acknowledged even while shutting down.
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		err := s.Ack(fctx, done...)
		done, last = nil, time.Now()
		return err
	}
	for _, m := range msgs {
		if ctx.Err() != nil {
			break
		}
		if err := h(ctx, m); err != nil {
			_ = flush()
			fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			var p permanent
			if errors.As(err, &p) {
				_ = s.Reject(fctx, m, err.Error())
			} else if ctx.Err() == nil {
				_ = s.Nack(fctx, m, err.Error())
			}
			cancel()
			if s.cfg.Mode != Shared {
				return // later records of the partition were revoked and will come again
			}
			continue
		}
		done = append(done, m)
		if time.Since(last) > 200*time.Millisecond {
			if err := flush(); err != nil && s.cfg.Mode != Shared {
				return // lost the partition: stop before processing it out of order
			}
		}
	}
	_ = flush()
}
