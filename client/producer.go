package client

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"sync"
	"time"

	"github.com/Nishan3411/pulsemq/internal/proto"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

// ProducerConfig tunes a Producer. Zero values use the defaults.
type ProducerConfig struct {
	Acks uint8 // default AcksQuorum
	// Linger waits for more records before sending a batch that is not full.
	Linger       time.Duration
	BatchRecords int // default 5000
	BatchBytes   int // default 1 MiB
	// MaxBuffered bounds the memory held by unsent records; Send blocks when it
	// is reached. Default 64 MiB.
	MaxBuffered int
}

// Producer batches records per topic. It sends one batch at a time per topic
// and retries it with the same sequence number, so records sent from one
// goroutine keep their order within a partition and a retry is not stored twice.
type Producer struct {
	c   *Client
	cfg ProducerConfig
	id  uint64
	ctx context.Context
	end context.CancelFunc

	mu       sync.Mutex
	cond     *sync.Cond
	topics   map[string]*topicQueue
	buffered int
	pending  int
	closed   bool
	wg       sync.WaitGroup
}

type queued struct {
	rec  Record
	size int
	done func(Placement, error)
}

type topicQueue struct {
	name  string
	seq   uint64
	items []queued
	bytes int
	wake  chan struct{}
}

var ErrProducerClosed = errors.New("producer is closed")

// NewProducer creates a producer. Close it to flush.
func (c *Client) NewProducer(cfg ProducerConfig) *Producer {
	if cfg.Acks == 0 {
		cfg.Acks = AcksQuorum
	}
	if cfg.BatchRecords <= 0 {
		cfg.BatchRecords = 5000
	}
	if cfg.BatchBytes <= 0 {
		cfg.BatchBytes = 1 << 20
	}
	if cfg.MaxBuffered <= 0 {
		cfg.MaxBuffered = 64 << 20
	}
	var b [8]byte
	_, _ = crand.Read(b[:])
	p := &Producer{c: c, cfg: cfg, id: binary.BigEndian.Uint64(b[:]) | 1, topics: map[string]*topicQueue{}}
	p.ctx, p.end = context.WithCancel(context.Background())
	p.cond = sync.NewCond(&p.mu)
	return p
}

// Send queues a record. done, if not nil, is called once from another goroutine
// when the record is acknowledged or has failed.
//
// After an error the record may still have been stored: the last reply could
// have been lost.
func (p *Producer) Send(topic string, rec Record, done func(Placement, error)) error {
	size := rec.Size()
	p.mu.Lock()
	defer p.mu.Unlock()
	for !p.closed && p.buffered > 0 && p.buffered+size > p.cfg.MaxBuffered {
		p.cond.Wait()
	}
	if p.closed {
		return ErrProducerClosed
	}
	q := p.topics[topic]
	if q == nil {
		q = &topicQueue{name: topic, wake: make(chan struct{}, 1)}
		p.topics[topic] = q
		p.wg.Add(1)
		go p.run(q)
	}
	if rec.Timestamp == 0 {
		rec.Timestamp = time.Now().UnixMilli()
	}
	q.items = append(q.items, queued{rec, size, done})
	q.bytes += size
	p.buffered += size
	p.pending++
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return nil
}

// SendSync sends one record and waits for its acknowledgement.
func (p *Producer) SendSync(ctx context.Context, topic string, rec Record) (Placement, error) {
	type result struct {
		at  Placement
		err error
	}
	ch := make(chan result, 1)
	if err := p.Send(topic, rec, func(at Placement, err error) { ch <- result{at, err} }); err != nil {
		return Placement{}, err
	}
	select {
	case r := <-ch:
		return r.at, r.err
	case <-ctx.Done():
		return Placement{}, ctx.Err()
	}
}

// Flush waits until every queued record is acknowledged or has failed.
func (p *Producer) Flush() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for p.pending > 0 {
		p.cond.Wait()
	}
}

// Close flushes and stops the producer.
func (p *Producer) Close() {
	p.mu.Lock()
	p.closed = true
	p.cond.Broadcast()
	p.mu.Unlock()
	p.Flush()
	p.end()
	p.wg.Wait()
}

func (p *Producer) run(q *topicQueue) {
	defer p.wg.Done()
	for {
		select {
		case <-q.wake:
		case <-p.ctx.Done():
			return
		}
		for {
			batch := p.take(q)
			if len(batch) == 0 {
				break
			}
			p.send(q, batch)
		}
	}
}

// take removes the next batch, lingering if it is not full.
func (p *Producer) take(q *topicQueue) []queued {
	full := func() bool { return len(q.items) >= p.cfg.BatchRecords || q.bytes >= p.cfg.BatchBytes || p.closed }
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(q.items) == 0 {
		return nil
	}
	if p.cfg.Linger > 0 && !full() {
		deadline := time.NewTimer(p.cfg.Linger)
		defer deadline.Stop()
		for waiting := true; waiting && !full(); {
			p.mu.Unlock()
			select {
			case <-q.wake:
			case <-deadline.C:
				waiting = false
			}
			p.mu.Lock()
		}
	}
	n, size := 0, 0
	for n < len(q.items) && n < p.cfg.BatchRecords && (n == 0 || size+q.items[n].size <= p.cfg.BatchBytes) {
		size += q.items[n].size
		n++
	}
	batch := q.items[:n:n]
	q.items = q.items[n:]
	q.bytes -= size
	return batch
}

func (p *Producer) send(q *topicQueue, batch []queued) {
	recs := make([]Record, len(batch))
	size := 0
	for i := range batch {
		recs[i] = batch[i].rec
		size += batch[i].size
	}
	q.seq++
	req := proto.Produce{Topic: q.name, Partition: AnyPartition, Acks: p.cfg.Acks, ProducerID: p.id, Sequence: q.seq, Records: recs}
	out, _, err := p.c.call(p.ctx, wire.APIProduce, req.Encode())
	var at []Placement
	if err == nil {
		if at, err = proto.DecodePlacements(out); err == nil && len(at) != len(batch) {
			err = errors.New("the broker returned a malformed reply")
		}
	}
	for i := range batch {
		if batch[i].done == nil {
			continue
		}
		if err != nil {
			batch[i].done(Placement{}, err)
		} else {
			batch[i].done(at[i], nil)
		}
	}
	p.mu.Lock()
	p.buffered -= size
	p.pending -= len(batch)
	p.cond.Broadcast()
	p.mu.Unlock()
}
