package broker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Nishan3411/pulsemq/client"
	"github.com/Nishan3411/pulsemq/internal/broker"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

type testLog struct{ t testing.TB }

func (w testLog) Write(b []byte) (int, error) {
	w.t.Log(strings.TrimSpace(string(b)))
	return len(b), nil
}

var (
	portMu   sync.Mutex
	nextPort = 7149
)

// freeAddr returns a free address in 7150-7169. The end-to-end tests use the
// ports above. Going round the range keeps two callers from getting the same one.
func freeAddr(t testing.TB) string {
	t.Helper()
	portMu.Lock()
	defer portMu.Unlock()
	for range 20 {
		if nextPort++; nextPort > 7169 {
			nextPort = 7150
		}
		addr := fmt.Sprintf("127.0.0.1:%d", nextPort)
		if l, err := net.Listen("tcp", addr); err == nil {
			l.Close()
			return addr
		}
	}
	t.Fatal("no free port in 7150-7169")
	return ""
}

type cluster struct {
	t       testing.TB
	cfgs    []broker.Config
	brokers []*broker.Broker
}

func start(t testing.TB, n int, tweak func(*broker.Config)) *cluster {
	t.Helper()
	c := &cluster{t: t, brokers: make([]*broker.Broker, n)}
	peers := map[int32]string{}
	for i := 1; i <= n; i++ {
		peers[int32(i)] = freeAddr(t)
	}
	for i := 1; i <= n; i++ {
		cfg := broker.Config{ID: int32(i), Listen: peers[int32(i)], HTTP: freeAddr(t), DataDir: t.TempDir(), Peers: peers,
			ElectionTimeout: 400 * time.Millisecond, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
		if testing.Verbose() {
			cfg.Logger = slog.New(slog.NewTextHandler(testLog{t}, &slog.HandlerOptions{Level: slog.LevelWarn}))
		}
		if tweak != nil {
			tweak(&cfg)
		}
		c.cfgs = append(c.cfgs, cfg)
	}
	for i := range c.cfgs {
		c.start(i)
	}
	t.Cleanup(func() {
		for i := range c.brokers {
			c.stop(i)
		}
	})
	return c
}

func (c *cluster) start(i int) {
	c.t.Helper()
	b, err := broker.Start(c.cfgs[i])
	if err != nil {
		c.t.Fatal(err)
	}
	c.brokers[i] = b
}

func (c *cluster) stop(i int) {
	if c.brokers[i] != nil {
		if err := c.brokers[i].Close(); err != nil {
			c.t.Errorf("closing broker %d: %v", i+1, err)
		}
		c.brokers[i] = nil
	}
}

func (c *cluster) client(token string, only ...int) *client.Client {
	c.t.Helper()
	var addrs []string
	for i, cfg := range c.cfgs {
		if len(only) == 0 || only[0] == i {
			addrs = append(addrs, cfg.Listen)
		}
	}
	cl, err := client.New(client.Config{Brokers: addrs, Token: token, RequestTimeout: 15 * time.Second})
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(cl.Close)
	return cl
}

func ctxT(t testing.TB) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func ok(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func produceN(t testing.TB, cl *client.Client, topic string, n, keys int) {
	t.Helper()
	p := cl.NewProducer(client.ProducerConfig{BatchRecords: 50})
	defer p.Close()
	var mu sync.Mutex
	var firstErr error
	for i := 0; i < n; i++ {
		ok(t, p.Send(topic, client.Record{Key: []byte(fmt.Sprintf("k%d", i%keys)), Value: []byte(fmt.Sprintf("%d", i))}, func(_ client.Placement, err error) {
			mu.Lock()
			defer mu.Unlock()
			if err != nil && firstErr == nil {
				firstErr = err
			}
		}))
	}
	p.Flush()
	mu.Lock()
	defer mu.Unlock()
	ok(t, firstErr)
}

// drain consumes until n distinct values were acknowledged.
func drain(t testing.TB, s *client.Consumer, n int) map[string]int {
	t.Helper()
	ctx := ctxT(t)
	got := map[string]int{}
	for len(got) < n {
		msgs, err := s.Poll(ctx, 100, time.Second)
		ok(t, err)
		for _, m := range msgs {
			got[string(m.Value)]++
		}
		if err := s.Ack(ctx, msgs...); err != nil && !errors.Is(err, client.ErrStale) {
			t.Fatal(err)
		}
	}
	return got
}

func view(t testing.TB, cl *client.Client) *broker.ClusterView {
	t.Helper()
	var v broker.ClusterView
	ok(t, cl.Admin(ctxT(t), "cluster", struct{}{}, &v))
	return &v
}

func groupOf(v *broker.ClusterView, name string) *broker.GroupView {
	for i := range v.Groups {
		if v.Groups[i].Name == name {
			return &v.Groups[i]
		}
	}
	return nil
}

func topicOf(v *broker.ClusterView, name string) *broker.TopicView {
	for i := range v.Topics {
		if v.Topics[i].Name == name {
			return &v.Topics[i]
		}
	}
	return nil
}

func eventually(t testing.TB, what string, f func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if f() {
			return
		}
	}
	t.Fatalf("timed out waiting for: %s", what)
}

func TestProduceConsumeAcrossClusterSizes(t *testing.T) {
	for _, n := range []int{1, 3} {
		t.Run(fmt.Sprintf("%d brokers", n), func(t *testing.T) {
			c := start(t, n, nil)
			cl := c.client("")
			ctx := ctxT(t)
			ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "orders", Partitions: 4}))
			produceN(t, cl, "orders", 1000, 20)
			s, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"orders"}})
			ok(t, err)
			defer s.Close()
			if got := drain(t, s, 1000); len(got) != 1000 {
				t.Fatalf("received %d distinct messages", len(got))
			}
			eventually(t, "lag 0", func() bool { g := groupOf(view(t, cl), "g"); return g != nil && g.Lag == 0 && g.InFlight == 0 })
			// Control records take offsets but are not messages.
			if n := topicOf(view(t, cl), "orders").Records; n != 1000 {
				t.Errorf("the topic reports %d messages, want 1000", n)
			}
		})
	}
}

// Every broker must serve every request, whether or not it leads or even hosts
// the partition.
func TestAnyBrokerServesAnyRequest(t *testing.T) {
	c := start(t, 3, nil)
	ctx := ctxT(t)
	ok(t, c.client("").CreateTopic(ctx, client.TopicConfig{Name: "single", Partitions: 3, ReplicationFactor: 1}))
	for i := range c.brokers {
		cl := c.client("", i)
		produceN(t, cl, "single", 60, 60)
		s, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: fmt.Sprintf("g%d", i), Topics: []string{"single"}})
		ok(t, err)
		drain(t, s, 60)
		s.Close()
		if md, err := cl.Metadata(ctx, "single"); err != nil || len(md.Topics) != 1 || md.Topics[0].Partitions[0].Leader == 0 {
			t.Fatalf("metadata from broker %d: %+v %v", i+1, md, err)
		}
	}
}

func TestKeyOrderWithinPartition(t *testing.T) {
	c := start(t, 1, nil)
	cl := c.client("")
	ctx := ctxT(t)
	ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "t", Partitions: 3}))
	produceN(t, cl, "t", 900, 7)
	s, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"t"}})
	ok(t, err)
	defer s.Close()
	last := map[string]int{}
	home := map[string]int32{}
	for n := 0; n < 900; {
		msgs, err := s.Poll(ctx, 50, time.Second)
		ok(t, err)
		for _, m := range msgs {
			k := string(m.Key)
			var v int
			fmt.Sscan(string(m.Value), &v)
			if prev, seen := last[k]; seen && v <= prev {
				t.Fatalf("key %s: %d after %d", k, v, prev)
			}
			if p, seen := home[k]; seen && p != m.Partition {
				t.Fatalf("key %s moved from partition %d to %d", k, p, m.Partition)
			}
			last[k], home[k] = v, m.Partition
			n++
		}
		ok(t, s.Ack(ctx, msgs...))
	}
}

func TestRetryThenDeadLetterInspectRedriveDiscard(t *testing.T) {
	c := start(t, 3, nil)
	cl := c.client("")
	ctx := ctxT(t)
	ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "jobs", Partitions: 2}))
	p := cl.NewProducer(client.ProducerConfig{})
	defer p.Close()
	for i := 0; i < 6; i++ {
		_, err := p.SendSync(ctx, "jobs", client.Record{Key: []byte(fmt.Sprint(i)), Value: []byte(fmt.Sprintf("job-%d", i)), Headers: []client.Header{{Key: "trace", Value: []byte("abc")}}})
		ok(t, err)
	}
	other, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "audit", Topics: []string{"jobs"}})
	ok(t, err)
	defer other.Close()
	drain(t, other, 6)

	s, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "worker", Topics: []string{"jobs"}, Mode: client.Shared, MaxAttempts: 3, BackoffInitial: 20 * time.Millisecond, BackoffFactor: 2})
	ok(t, err)
	defer s.Close()
	attempts := []int{}
	var times []time.Time
	acked := 0
	for acked < 5 || len(attempts) < 3 {
		msgs, err := s.Poll(ctx, 10, time.Second)
		ok(t, err)
		for _, m := range msgs {
			if string(m.Value) == "job-3" {
				attempts = append(attempts, m.Attempt)
				times = append(times, time.Now())
				ok(t, s.Nack(ctx, m, "cannot parse"))
			} else {
				ok(t, s.Ack(ctx, m))
				acked++
			}
		}
	}
	if fmt.Sprint(attempts) != "[1 2 3]" {
		t.Fatalf("attempts %v", attempts)
	}
	if d := times[2].Sub(times[1]); d < 40*time.Millisecond {
		t.Fatalf("second backoff was only %v", d)
	}
	const dlq = "jobs.worker.dlq"
	var list broker.DLQList
	eventually(t, "a dead letter", func() bool {
		err := cl.Admin(ctx, "dlq.list", broker.DLQRequest{Topic: dlq}, &list)
		return err == nil && list.Pending == 1
	})
	d := list.Letters[0]
	if d.Message.Value != "job-3" || *d.Message.Key != "3" || d.Attempts != 3 || d.Reason != "cannot parse" || d.Message.Headers["trace"] != "abc" {
		t.Fatalf("dead letter: %+v", d)
	}
	eventually(t, "the source position to pass the dead record", func() bool { return groupOf(view(t, cl), "worker").Lag == 0 })

	// Redrive: only the failing group gets the message again.
	var res map[string]int
	ok(t, cl.Admin(ctx, "dlq.redrive", broker.DLQRequest{Topic: dlq, All: true}, &res))
	if res["resolved"] != 1 {
		t.Fatalf("resolved %v", res)
	}
	msgs, err := s.Poll(ctx, 10, 5*time.Second)
	ok(t, err)
	if len(msgs) != 1 || string(msgs[0].Value) != "job-3" || msgs[0].Attempt != 1 {
		t.Fatalf("redriven: %+v", msgs)
	}
	ok(t, s.Reject(ctx, msgs[0], "still broken"))
	if extra, err := other.Poll(ctx, 10, 700*time.Millisecond); err != nil || len(extra) != 0 {
		t.Fatalf("another group received the redriven message: %v %v", extra, err)
	}
	eventually(t, "the audit group to pass the redriven record", func() bool { return groupOf(view(t, cl), "audit").Lag == 0 })
	eventually(t, "second dead letter", func() bool {
		return cl.Admin(ctx, "dlq.list", broker.DLQRequest{Topic: dlq}, &list) == nil && list.Pending == 1
	})
	if list.Letters[0].Redriven != 1 || list.Letters[0].Reason != "still broken" || list.Letters[0].Message.Headers["trace"] != "abc" {
		t.Fatalf("%+v", list.Letters[0])
	}
	ok(t, cl.Admin(ctx, "dlq.discard", broker.DLQRequest{Topic: dlq, Offsets: []int64{list.Letters[0].Offset}}, nil))
	if err := cl.Admin(ctx, "dlq.discard", broker.DLQRequest{Topic: dlq, Offsets: []int64{list.Letters[0].Offset}}, nil); err == nil {
		t.Fatal("a resolved dead letter was accepted again")
	}
	eventually(t, "an empty queue", func() bool {
		v := topicOf(view(t, cl), dlq)
		return v != nil && v.DLQ.Pending == 0
	})
}

func TestOrderedGroupBlocksOnFailure(t *testing.T) {
	c := start(t, 1, nil)
	cl := c.client("")
	ctx := ctxT(t)
	ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "t", Partitions: 1}))
	produceN(t, cl, "t", 10, 1)
	s, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"t"}, MaxAttempts: 4, BackoffInitial: 10 * time.Millisecond})
	ok(t, err)
	defer s.Close()
	var order []string
	rctx, cancel := context.WithCancel(ctx)
	fails := 0
	err = s.Run(rctx, func(_ context.Context, m *client.Message) error {
		v := string(m.Value)
		if v == "4" && fails < 2 {
			fails++
			return errors.New("temporary")
		}
		order = append(order, v)
		if v == "9" {
			cancel()
		}
		return nil
	})
	ok(t, err)
	if strings.Join(order, "") != "0123456789" {
		t.Fatalf("processed in order %v", order)
	}
}

func TestGracefulRebalance(t *testing.T) {
	c := start(t, 1, nil)
	cl := c.client("")
	ctx := ctxT(t)
	ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "t", Partitions: 6}))
	const total = 3000
	produceN(t, cl, "t", total, 100)
	var mu sync.Mutex
	seen := map[string]int{}
	lastPerKey := map[string]int{}
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	handler := func(_ context.Context, m *client.Message) error {
		time.Sleep(200 * time.Microsecond)
		var v int
		fmt.Sscan(string(m.Value), &v)
		mu.Lock()
		defer mu.Unlock()
		seen[string(m.Value)]++
		if prev, ok := lastPerKey[string(m.Key)]; ok && v <= prev {
			t.Errorf("key %s: %d processed after %d", m.Key, v, prev)
		}
		lastPerKey[string(m.Key)] = v
		if len(seen) == total {
			cancel()
		}
		return nil
	}
	var wg sync.WaitGroup
	join := func(ctx context.Context) {
		s, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"t"}})
		if err != nil {
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer s.Close()
			_ = s.Run(ctx, handler)
		}()
	}
	join(rctx)
	time.Sleep(100 * time.Millisecond)
	join(rctx)
	tmp, leave := context.WithCancel(rctx)
	defer leave()
	join(tmp)
	time.Sleep(150 * time.Millisecond)
	leave()
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != total {
		t.Fatalf("processed %d of %d", len(seen), total)
	}
	repeats := 0
	for _, n := range seen {
		repeats += n - 1
	}
	if repeats != 0 {
		t.Fatalf("%d messages were processed twice in a planned rebalance", repeats)
	}
}

func TestConsumerCrashIsRedelivered(t *testing.T) {
	c := start(t, 1, nil)
	ctx := ctxT(t)
	admin := c.client("")
	ok(t, admin.CreateTopic(ctx, client.TopicConfig{Name: "t", Partitions: 1}))
	produceN(t, admin, "t", 5, 1)
	doomed, err := client.New(client.Config{Brokers: []string{c.cfgs[0].Listen}})
	ok(t, err)
	s1, err := doomed.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"t"}, SessionTimeout: 600 * time.Millisecond, BackoffInitial: 10 * time.Millisecond})
	ok(t, err)
	msgs, err := s1.Poll(ctx, 10, time.Second)
	ok(t, err)
	if len(msgs) != 5 {
		t.Fatalf("got %d", len(msgs))
	}
	ok(t, s1.Ack(ctx, msgs[0]))
	doomed.Close() // vanishes without leaving: no more heartbeats
	s2, err := admin.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"t"}})
	ok(t, err)
	defer s2.Close()
	var got []string
	var attempts []int
	for len(got) < 4 {
		ms, err := s2.Poll(ctx, 10, time.Second)
		ok(t, err)
		for _, m := range ms {
			got, attempts = append(got, string(m.Value)), append(attempts, m.Attempt)
		}
		ok(t, s2.Ack(ctx, ms...))
	}
	if fmt.Sprint(got) != "[1 2 3 4]" || fmt.Sprint(attempts) != "[2 1 1 1]" {
		t.Fatalf("redelivered %v with attempts %v", got, attempts)
	}
}

func TestSharedQueueServesMoreConsumersThanPartitions(t *testing.T) {
	c := start(t, 1, nil)
	cl := c.client("")
	ctx := ctxT(t)
	ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "q", Partitions: 1}))
	produceN(t, cl, "q", 400, 400)
	var mu sync.Mutex
	seen, workers := map[string]int{}, map[int]int{}
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		s, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"q"}, Mode: client.Shared})
		ok(t, err)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer s.Close()
			for rctx.Err() == nil {
				msgs, err := s.Poll(rctx, 5, time.Second)
				if err != nil {
					return
				}
				time.Sleep(time.Millisecond)
				if s.Ack(ctx, msgs...) != nil {
					t.Error("ack failed")
				}
				mu.Lock()
				for _, m := range msgs {
					seen[string(m.Value)]++
				}
				workers[w] += len(msgs)
				if len(seen) == 400 {
					cancel()
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	for v, n := range seen {
		if n != 1 {
			t.Errorf("message %s delivered %d times", v, n)
		}
	}
	if len(seen) != 400 || len(workers) != 4 {
		t.Fatalf("%d messages over workers %v", len(seen), workers)
	}
	for w, n := range workers {
		if n < 20 {
			t.Errorf("worker %d processed only %d messages", w, n)
		}
	}
}

func TestStateSurvivesRestart(t *testing.T) {
	c := start(t, 1, func(c *broker.Config) { c.SnapshotEvery = 20 })
	cl := c.client("")
	ctx := ctxT(t)
	for i := 0; i < 30; i++ { // enough metadata commands to force a snapshot
		ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: fmt.Sprintf("t%d", i), Partitions: 1}))
	}
	ok(t, cl.DeleteTopic(ctx, "t29"))
	produceN(t, cl, "t0", 100, 10)
	s, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"t0"}, MaxAttempts: 9, Mode: client.Shared, BackoffInitial: time.Hour})
	ok(t, err)
	msgs, err := s.Poll(ctx, 60, time.Second)
	ok(t, err)
	ok(t, s.Nack(ctx, msgs[5], "later"))
	ok(t, s.Ack(ctx, append(msgs[:5:5], msgs[6:40]...)...))
	s.Close()
	for round := 0; round < 2; round++ {
		c.stop(0)
		c.start(0)
	}
	// Clients must see the restored catalogue at once: the broker makes them wait
	// until it has caught up instead of denying a topic that exists.
	fresh := c.client("").NewProducer(client.ProducerConfig{})
	defer fresh.Close()
	_, err = fresh.SendSync(ctx, "t28", client.Record{Value: []byte("after restart")})
	ok(t, err)
	if _, err = fresh.SendSync(ctx, "t29", client.Record{Value: []byte("x")}); err == nil {
		t.Fatal("a deleted topic came back")
	}
	// The overview is a summary and may lag behind until the metadata leader is elected.
	eventually(t, "topic catalogue", func() bool {
		v := view(t, c.client(""))
		return topicOf(v, "t28") != nil && topicOf(v, "t29") == nil
	})
	eventually(t, "group state", func() bool { g := groupOf(view(t, cl), "g"); return g != nil && g.Lag == 61 })
	g := groupOf(view(t, cl), "g")
	if g.Config.MaxAttempts != 9 || g.Partitions[0].Committed != 6 { // offset 0 is the epoch record, offsets 1-5 are done
		t.Fatalf("restored group: %+v", g)
	}
	s, err = cl.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"t0"}})
	ok(t, err)
	defer s.Close()
	got := drain(t, s, 60)
	if got[string(msgs[5].Value)] != 0 || got["0"] != 0 {
		t.Fatal("a delayed or finished record was delivered again")
	}
}

func TestFailoverKeepsAcknowledgedRecords(t *testing.T) {
	c := start(t, 3, nil)
	cl := c.client("")
	ctx := ctxT(t)
	ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "t", Partitions: 3}))
	s, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"t"}, SessionTimeout: time.Second})
	ok(t, err)
	defer s.Close()
	p := cl.NewProducer(client.ProducerConfig{BatchRecords: 20})
	acked := map[string]bool{}
	var mu sync.Mutex
	stop := make(chan struct{})
	go func() {
		defer close(stop)
		for i := 0; i < 3000; i++ {
			v := fmt.Sprint(i)
			_ = p.Send("t", client.Record{Key: []byte(v), Value: []byte(v)}, func(_ client.Placement, err error) {
				if err == nil {
					mu.Lock()
					acked[v] = true
					mu.Unlock()
				}
			})
			time.Sleep(time.Millisecond)
		}
		p.Close()
	}()
	got := map[string]int{}
	for i := 0; i < 3; i++ {
		time.Sleep(300 * time.Millisecond)
		c.stop(i)
		time.Sleep(500 * time.Millisecond)
		c.start(i)
	}
	finished := false
	for !finished || len(got) < 3000 {
		msgs, err := s.Poll(ctx, 200, 500*time.Millisecond)
		ok(t, err)
		for _, m := range msgs {
			got[string(m.Value)]++
		}
		if err := s.Ack(ctx, msgs...); err != nil && !errors.Is(err, client.ErrStale) {
			t.Fatal(err)
		}
		select {
		case <-stop:
			finished = true
		default:
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(acked) != 3000 {
		t.Fatalf("only %d of 3000 sends were acknowledged", len(acked))
	}
	// Idempotent retries: every record is stored exactly once.
	count := map[string]int{}
	for part := int32(0); part < 3; part++ {
		for off := int64(0); ; {
			f, err := cl.Fetch(ctx, "t", part, off, 1<<20, 0)
			ok(t, err)
			for _, r := range f.Records {
				count[string(r.Value)]++
			}
			if f.Next == off {
				break
			}
			off = f.Next
		}
	}
	for v := range acked {
		if count[v] != 1 {
			t.Errorf("record %s is stored %d times", v, count[v])
		}
	}
}

func TestAuthentication(t *testing.T) {
	c := start(t, 3, func(c *broker.Config) { c.AdminToken, c.ClientToken, c.ClusterToken = "adm", "cli", "clu" })
	ctx := ctxT(t)
	for _, bad := range []string{"", "nope", "clu"} {
		if err := c.client(bad).Ping(ctx); wire.CodeOf(err) != wire.CodeUnauthorized {
			t.Fatalf("token %q: %v", bad, err)
		}
	}
	adm, cli := c.client("adm"), c.client("cli")
	ok(t, adm.CreateTopic(ctx, client.TopicConfig{Name: "t"}))
	produceN(t, cli, "t", 10, 3)
	if err := cli.CreateTopic(ctx, client.TopicConfig{Name: "u"}); wire.CodeOf(err) != wire.CodeForbidden {
		t.Fatalf("client role created a topic: %v", err)
	}
	for _, op := range []string{"group.reset", "group.delete", "dlq.redrive", "leaders.balance", "offset", "dlq.ensure"} {
		if err := cli.Admin(ctx, op, struct{}{}, nil); wire.CodeOf(err) != wire.CodeForbidden {
			t.Errorf("client role may run %s: %v", op, err)
		}
	}
	url := "http://" + c.brokers[0].HTTPAddr()
	for _, x := range []struct {
		method, path, token string
		want                int
	}{{"GET", "/api/cluster", "", 401}, {"GET", "/api/cluster", "cli", 200}, {"GET", "/metrics", "", 401}, {"GET", "/healthz", "", 200},
		{"DELETE", "/api/topics/t", "cli", 403}, {"DELETE", "/api/topics/t", "adm", 200}} {
		req, _ := http.NewRequest(x.method, url+x.path, nil)
		if x.token != "" {
			req.Header.Set("Authorization", "Bearer "+x.token)
		}
		resp, err := http.DefaultClient.Do(req)
		ok(t, err)
		resp.Body.Close()
		if resp.StatusCode != x.want {
			t.Errorf("%s %s with token %q: status %d, want %d", x.method, x.path, x.token, resp.StatusCode, x.want)
		}
	}
}

func TestRefusesUnsafeConfiguration(t *testing.T) {
	base := broker.Config{ID: 1, Listen: "0.0.0.0:0", DataDir: t.TempDir()}
	if _, err := broker.Start(base); err == nil {
		t.Fatal("started on all interfaces without a token")
	}
	base.Listen = "127.0.0.1:0"
	b, err := broker.Start(base)
	ok(t, err)
	if _, err := broker.Start(base); err == nil || !strings.Contains(err.Error(), "in use") {
		t.Fatalf("two brokers share a data directory: %v", err)
	}
	ok(t, b.Close())
	base.ID = 2
	if _, err := broker.Start(base); err == nil {
		t.Fatal("a data directory was opened under another broker ID")
	}
}

func post(t testing.TB, url string, body any, ctype string) (int, map[string]any) {
	t.Helper()
	b, _ := json.Marshal(body)
	resp, err := http.Post(url, ctype, bytes.NewReader(b))
	ok(t, err)
	defer resp.Body.Close()
	out := map[string]any{}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func TestHTTPProduceConsume(t *testing.T) {
	c := start(t, 3, nil)
	for i := range c.brokers { // through each broker, so forwarding is covered
		url := "http://" + c.brokers[i].HTTPAddr()
		topic := fmt.Sprintf("web%d", i)
		const js = "application/json"
		if st, out := post(t, url+"/api/topics", map[string]any{"name": topic, "partitions": 2}, js); st != 200 {
			t.Fatal(st, out)
		}
		st, out := post(t, url+"/api/topics/"+topic+"/messages", map[string]any{"messages": []map[string]any{
			{"key": "a", "value": "hello", "headers": map[string]string{"h": "1"}}, {"value": "/w==", "valueBase64": true}}}, js)
		if st != 200 || len(out["stored"].([]any)) != 2 {
			t.Fatal(st, out)
		}
		_, out = post(t, url+"/api/groups/h"+topic+"/members", map[string]any{"topics": []string{topic}}, js)
		base := url + "/api/groups/h" + topic + "/members/" + out["member"].(string)
		var values []string
		for len(values) < 2 {
			st, out = post(t, base+"/poll", map[string]any{"max": 10, "waitMs": 3000}, js)
			if st != 200 {
				t.Fatal(st, out)
			}
			var items []map[string]any
			for _, d := range out["deliveries"].([]any) {
				m := d.(map[string]any)
				values = append(values, m["value"].(string))
				items = append(items, map[string]any{"topic": m["topic"], "partition": m["partition"], "offset": m["offset"], "tag": m["tag"], "action": "ack"})
			}
			if st, out := post(t, base+"/settle", map[string]any{"items": items}, js); st != 200 || out["ok"].([]any)[0] != true {
				t.Fatal(st, out)
			}
		}
		sort.Strings(values)
		if fmt.Sprint(values) != "[/w== hello]" {
			t.Fatal(values)
		}
		// Cross-site form posts and DNS rebinding are refused.
		if st, _ := post(t, url+"/api/topics", map[string]any{"name": "evil"}, "text/plain"); st != 400 {
			t.Fatalf("text/plain post: %d", st)
		}
		req, _ := http.NewRequest("GET", url+"/api/cluster", nil)
		req.Host = "evil.example"
		resp, err := http.DefaultClient.Do(req)
		ok(t, err)
		resp.Body.Close()
		if resp.StatusCode != http.StatusMisdirectedRequest {
			t.Fatalf("foreign Host header: %d", resp.StatusCode)
		}
	}
}

func TestMetricsAreWellFormed(t *testing.T) {
	c := start(t, 1, nil)
	cl := c.client("")
	ctx := ctxT(t)
	ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "t", Partitions: 1}))
	produceN(t, cl, "t", 10, 1)
	s, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"t"}})
	ok(t, err)
	msgs, err := s.Poll(ctx, 4, time.Second)
	ok(t, err)
	ok(t, s.Ack(ctx, msgs...))
	s.Close()
	time.Sleep(500 * time.Millisecond)
	resp, err := http.Get("http://" + c.brokers[0].HTTPAddr() + "/metrics")
	ok(t, err)
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	text := string(b)
	for _, want := range []string{`pulsemq_topic_messages_in_total{topic="t"} 10`, `pulsemq_group_acked_total{group="g"} 4`,
		`pulsemq_group_lag{group="g",topic="t",partition="0"} 6`, `pulsemq_partition_is_leader{topic="t",partition="0"} 1`} {
		if !strings.Contains(text, want+"\n") {
			t.Errorf("missing %q", want)
		}
	}
	typed := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
		if f := strings.Fields(line); strings.HasPrefix(line, "# TYPE") {
			if typed[f[2]] {
				t.Errorf("metric %s is declared twice", f[2])
			}
			typed[f[2]] = true
		} else if !strings.HasPrefix(line, "#") {
			name := strings.FieldsFunc(f[0], func(r rune) bool { return r == '{' })[0]
			base := name
			for _, s := range []string{"_bucket", "_sum", "_count"} {
				base = strings.TrimSuffix(base, s)
			}
			if !typed[name] && !typed[base] {
				t.Errorf("sample without a type: %s", line)
			}
		}
	}
	if t.Failed() {
		t.Log(text)
	}
}

func TestGroupReset(t *testing.T) {
	c := start(t, 1, nil)
	cl := c.client("")
	ctx := ctxT(t)
	ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "t", Partitions: 1}))
	produceN(t, cl, "t", 20, 1)
	open := func() *client.Consumer {
		s, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"t"}})
		ok(t, err)
		return s
	}
	s := open()
	drain(t, s, 20)
	reset := broker.ResetRequest{Group: "g", Topic: "t", To: "earliest"}
	if err := cl.Admin(ctx, "group.reset", reset, nil); wire.CodeOf(err) != wire.CodeConflict {
		t.Fatalf("reset of an active group: %v", err)
	}
	s.Close()
	ok(t, cl.Admin(ctx, "group.reset", reset, nil))
	s = open()
	drain(t, s, 20)
	s.Close()
	reset.To, reset.Value = "offset", 16 // offset 0 is the epoch record
	ok(t, cl.Admin(ctx, "group.reset", reset, nil))
	s = open()
	if got := drain(t, s, 5); got["15"] != 1 {
		t.Fatalf("got %v", got)
	}
	s.Close()
	ok(t, cl.Admin(ctx, "group.delete", map[string]string{"group": "g"}, nil))
	if groupOf(view(t, cl), "g") != nil {
		time.Sleep(500 * time.Millisecond)
		if groupOf(view(t, cl), "g") != nil {
			t.Fatal("group still exists")
		}
	}
}

func TestLatestStartsAtTheEnd(t *testing.T) {
	c := start(t, 1, nil)
	cl := c.client("")
	ctx := ctxT(t)
	ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "t", Partitions: 1}))
	produceN(t, cl, "t", 20, 1)
	s, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"t"}, Start: "latest"})
	ok(t, err)
	defer s.Close()
	if msgs, err := s.Poll(ctx, 10, 500*time.Millisecond); err != nil || len(msgs) != 0 {
		t.Fatal(len(msgs), err)
	}
	p := cl.NewProducer(client.ProducerConfig{})
	defer p.Close()
	_, err = p.SendSync(ctx, "t", client.Record{Value: []byte("new")})
	ok(t, err)
	if got := drain(t, s, 1); got["new"] != 1 {
		t.Fatal(got)
	}
}

func TestRetentionSkipsUnreadRecords(t *testing.T) {
	c := start(t, 1, func(c *broker.Config) { c.RetentionEvery = 100 * time.Millisecond })
	cl := c.client("")
	ctx := ctxT(t)
	ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "t", Partitions: 1, SegmentBytes: 2048, RetentionBytes: 6000}))
	produceN(t, cl, "t", 2000, 1)
	eventually(t, "old segments to be deleted", func() bool { return topicOf(view(t, cl), "t").Partitions[0].Start > 1000 })
	s, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"t"}})
	ok(t, err)
	defer s.Close()
	first := ""
	for last := ""; last != "1999"; {
		msgs, err := s.Poll(ctx, 100, time.Second)
		ok(t, err)
		for _, m := range msgs {
			if first == "" {
				first = string(m.Value)
			}
			last = string(m.Value)
		}
		ok(t, s.Ack(ctx, msgs...))
	}
	if first == "0" {
		t.Fatal("expected the group to start at the first retained record")
	}
}
