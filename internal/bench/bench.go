// Package bench measures a running cluster from the outside, through the same
// client library an application would use.
package bench

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Nishan3411/pulsemq/client"
)

// Options describes a run.
type Options struct {
	Records, Size, Producers, Consumers, Partitions, ReplicationFactor, BatchRecords, Rate int
	LatencyFor                                                                             time.Duration
	Acks                                                                                   uint8
	Keep                                                                                   bool
}

type summary []time.Duration

func (s summary) String() string {
	if len(s) == 0 {
		return "no samples"
	}
	slices.Sort(s)
	q := func(p float64) time.Duration {
		return s[min(len(s)-1, int(p*float64(len(s))))].Round(10 * time.Microsecond)
	}
	return fmt.Sprintf("p50 %v  p95 %v  p99 %v  max %v  (%d samples)", q(.5), q(.95), q(.99), s[len(s)-1].Round(10*time.Microsecond), len(s))
}

// Run executes the benchmark: produce at full speed, then drain with a group,
// then measure latency at a fixed rate.
func Run(ctx context.Context, connect func() (*client.Client, error), o Options, out io.Writer) error {
	if o.Records < 1 || o.Producers < 1 || o.Consumers < 1 || o.Rate < 1 || o.Size < 8 {
		return errors.New("records, producers, consumers and rate must be positive and size at least 8")
	}
	admin, err := connect()
	if err != nil {
		return err
	}
	defer admin.Close()
	topic := fmt.Sprintf("bench-%d", time.Now().UnixNano())
	create := func(name string) error {
		return admin.CreateTopic(ctx, client.TopicConfig{Name: name, Partitions: int32(o.Partitions), ReplicationFactor: int32(o.ReplicationFactor)})
	}
	if err := create(topic); err != nil {
		return err
	}
	defer func() {
		if !o.Keep {
			dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			_ = admin.Admin(dctx, "group.delete", map[string]string{"group": topic}, nil)
			_ = admin.DeleteTopic(dctx, topic)
		}
	}()
	md, err := admin.Metadata(ctx, topic)
	if err != nil {
		return err
	}
	acks := map[uint8]string{client.AcksLeader: "leader", client.AcksQuorum: "quorum"}[o.Acks]
	fmt.Fprintf(out, "%s/%s, %d CPUs, %d broker(s)\n%d records of %d bytes, %d partitions, %d replica(s), acks=%s, %d producers, %d consumers, batch %d\n\n",
		runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), len(md.Brokers), o.Records, o.Size, o.Partitions, len(md.Topics[0].Partitions[0].Replicas), acks, o.Producers, o.Consumers, o.BatchRecords)

	if err := produce(ctx, connect, topic, o, out); err != nil {
		return fmt.Errorf("produce: %w", err)
	}
	if err := consume(ctx, connect, topic, o, out); err != nil {
		return fmt.Errorf("consume: %w", err)
	}
	if o.LatencyFor > 0 {
		if err := latency(ctx, connect, topic, o, out); err != nil {
			return fmt.Errorf("latency: %w", err)
		}
	}
	return nil
}

func report(out io.Writer, name string, n int, size int, d time.Duration) {
	fmt.Fprintf(out, "%-8s %d records in %v: %.0f records/s, %.1f MB/s of values\n", name, n, d.Round(time.Millisecond), float64(n)/d.Seconds(), float64(n)*float64(size)/d.Seconds()/1e6)
}

func produce(ctx context.Context, connect func() (*client.Client, error), topic string, o Options, out io.Writer) error {
	value := make([]byte, o.Size)
	for i := range value {
		value[i] = byte(rand.IntN(256))
	}
	var mu sync.Mutex
	var firstErr error
	var lat summary
	var wg sync.WaitGroup
	start := time.Now()
	for w := 0; w < o.Producers; w++ {
		n := o.Records / o.Producers
		if w < o.Records%o.Producers {
			n++
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := connect()
			if err != nil {
				mu.Lock()
				firstErr = err
				mu.Unlock()
				return
			}
			defer c.Close()
			// A small buffer keeps the sample honest: time in a long client-side
			// queue would otherwise dominate the acknowledgement latency.
			p := c.NewProducer(client.ProducerConfig{Acks: o.Acks, BatchRecords: o.BatchRecords, MaxBuffered: 4 * o.BatchRecords * (o.Size + 40)})
			for i := 0; i < n && ctx.Err() == nil; i++ {
				key := binary.BigEndian.AppendUint64(nil, uint64(w)<<32|uint64(i%1000))
				var done func(client.Placement, error)
				sent := time.Now()
				if i%100 == 0 {
					done = func(_ client.Placement, err error) {
						mu.Lock()
						defer mu.Unlock()
						if err != nil && firstErr == nil {
							firstErr = err
						}
						lat = append(lat, time.Since(sent))
					}
				} else {
					done = func(_ client.Placement, err error) {
						if err != nil {
							mu.Lock()
							firstErr = err
							mu.Unlock()
						}
					}
				}
				if err := p.Send(topic, client.Record{Key: key, Value: value}, done); err != nil {
					break
				}
			}
			p.Close()
		}()
	}
	wg.Wait()
	d := time.Since(start)
	if firstErr != nil {
		return firstErr
	}
	report(out, "produce", o.Records, o.Size, d)
	fmt.Fprintf(out, "         send to acknowledgement at full load: %v\n", lat)
	return ctx.Err()
}

func consume(ctx context.Context, connect func() (*client.Client, error), topic string, o Options, out io.Writer) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var got, stale atomic.Int64
	errs := make(chan error, o.Consumers)
	start := time.Now()
	var finished atomic.Int64
	for i := 0; i < o.Consumers; i++ {
		go func() {
			errs <- func() error {
				c, err := connect()
				if err != nil {
					return err
				}
				defer c.Close()
				s, err := c.NewConsumer(ctx, client.ConsumerConfig{Group: topic, Topics: []string{topic}})
				if err != nil {
					return err
				}
				defer s.Close()
				for ctx.Err() == nil {
					msgs, err := s.Poll(ctx, 2000, time.Second)
					if ctx.Err() != nil {
						return nil
					}
					if err != nil {
						return err
					}
					if err := s.Ack(ctx, msgs...); errors.Is(err, client.ErrStale) {
						stale.Add(int64(len(msgs))) // delivered again; do not count it
						continue
					} else if err != nil {
						if ctx.Err() != nil {
							return nil
						}
						return err
					}
					if got.Add(int64(len(msgs))) >= int64(o.Records) {
						finished.CompareAndSwap(0, int64(time.Since(start)))
						cancel()
					}
				}
				return nil
			}()
		}()
	}
	var err error
	for i := 0; i < o.Consumers; i++ {
		err = errors.Join(err, <-errs)
	}
	if err != nil {
		return err
	}
	if finished.Load() == 0 {
		return ctx.Err()
	}
	if n := stale.Load(); n > 0 {
		fmt.Fprintf(out, "consume  up to %d deliveries were revoked and repeated (consumer group failover)\n", n)
	}
	report(out, "consume", int(got.Load()), o.Size, time.Duration(finished.Load()))
	return nil
}

// latency produces at a fixed rate while a consumer is waiting. Times are
// measured from when a record was due, not when it was sent, so a stall is not
// hidden by the generator slowing down (coordinated omission).
func latency(ctx context.Context, connect func() (*client.Client, error), topic string, o Options, out io.Writer) error {
	c, err := connect()
	if err != nil {
		return err
	}
	defer c.Close()
	s, err := c.NewConsumer(ctx, client.ConsumerConfig{Group: topic, Topics: []string{topic}})
	if err != nil {
		return err
	}
	defer s.Close()
	total := int(o.LatencyFor.Seconds() * float64(o.Rate))
	p := c.NewProducer(client.ProducerConfig{Acks: o.Acks})
	var mu sync.Mutex
	var ack, e2e summary
	start := time.Now().Add(100 * time.Millisecond)
	var sendErr error
	go func() {
		value := make([]byte, max(o.Size, 8))
		for i := 0; i < total && ctx.Err() == nil; i++ {
			due := start.Add(time.Duration(i) * time.Second / time.Duration(o.Rate))
			time.Sleep(time.Until(due))
			v := slices.Clone(value)
			binary.BigEndian.PutUint64(v, uint64(due.UnixNano()))
			_ = p.Send(topic, client.Record{Key: binary.BigEndian.AppendUint32(nil, uint32(i)), Value: v}, func(_ client.Placement, err error) {
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					sendErr = err
					return
				}
				ack = append(ack, time.Since(due))
			})
		}
		p.Close()
	}()
	for len(e2e) < total {
		msgs, err := s.Poll(ctx, 500, 5*time.Second)
		if err != nil {
			return err
		}
		now := time.Now()
		for _, m := range msgs {
			e2e = append(e2e, now.Sub(time.Unix(0, int64(binary.BigEndian.Uint64(m.Value)))))
		}
		if err := s.Ack(ctx, msgs...); err != nil {
			return err
		}
		mu.Lock()
		err = sendErr
		mu.Unlock()
		if err != nil {
			return err
		}
	}
	mu.Lock()
	defer mu.Unlock()
	fmt.Fprintf(out, "latency  at %d records/s for %v\n         acknowledged: %v\n         delivered:    %v\n", o.Rate, o.LatencyFor, ack, e2e)
	return nil
}
