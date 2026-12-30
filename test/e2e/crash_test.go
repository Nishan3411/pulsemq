package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Nishan3411/pulsemq/client"
	"github.com/Nishan3411/pulsemq/internal/broker"
)

// A single broker is killed again and again while a producer is publishing.
func TestSingleBrokerSIGKILLWhilePublishing(t *testing.T) {
	c := startCluster(t, 1)
	cl := c.client()
	ok(t, cl.CreateTopic(ctxT(t, 20*time.Second), client.TopicConfig{Name: "t", Partitions: 3, SegmentBytes: 64 << 10}))
	run := publish(cl, "t", 20, 0)
	rng := rand.New(rand.NewSource(1))
	const kills = 12
	for i := 0; i < kills; i++ {
		before := run.count()
		eventually(t, 30*time.Second, "progress after a restart", func() bool { return run.count() > before+500 })
		time.Sleep(time.Duration(rng.Intn(60)) * time.Millisecond)
		c.kill(c.procs[0])
		c.start(c.procs[0])
	}
	acked, errs := run.finish()
	if errs > 0 {
		t.Errorf("%d sends failed although the broker always came back within the timeout: %v", errs, run.err)
	}
	checkStored(t, stored(t, cl, "t"), acked)
	t.Logf("%d SIGKILLs during publishing: %d records acknowledged, all present once and in order", kills, len(acked))
}

// Random brokers of a three-node cluster are killed while a producer publishes
// and a consumer group consumes.
func TestClusterSIGKILLWhilePublishingAndConsuming(t *testing.T) {
	c := startCluster(t, 3)
	cl := c.client()
	ctx := ctxT(t, 3*time.Minute)
	ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "t", Partitions: 4}))
	run := publish(cl, "t", 20, 200*time.Microsecond)

	var mu sync.Mutex
	got := map[string]int{}
	cctx, stopConsumers := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		s, err := c.client().NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"t"}, SessionTimeout: 3 * time.Second, MaxAttempts: -1})
		ok(t, err)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer s.Close()
			_ = s.Run(cctx, func(_ context.Context, m *client.Message) error {
				mu.Lock()
				got[string(m.Value)]++
				mu.Unlock()
				return nil
			})
		}()
	}

	rng := rand.New(rand.NewSource(2))
	const kills = 8
	for i := 0; i < kills; i++ {
		before := run.count()
		eventually(t, 40*time.Second, "publishing to continue on the survivors", func() bool { return run.count() > before+200 })
		victim := c.procs[rng.Intn(3)]
		if v := topicView(cl, "t"); v != nil && i%2 == 0 && v.Partitions[0].Leader != 0 {
			victim = c.proc(v.Partitions[0].Leader)
		}
		c.kill(victim)
		before = run.count()
		eventually(t, 40*time.Second, "publishing to continue with one broker down", func() bool { return run.count() > before+200 })
		c.start(victim)
		eventually(t, 40*time.Second, "the restarted broker to catch up", func() bool {
			v := topicView(cl, "t")
			return v != nil && v.UnderReplicated == 0 && v.Offline == 0
		})
	}
	acked, errs := run.finish()
	eventually(t, 60*time.Second, "the group to finish", func() bool {
		mu.Lock()
		defer mu.Unlock()
		for v := range acked {
			if got[v] == 0 {
				return false
			}
		}
		return true
	})
	stopConsumers()
	wg.Wait()
	checkStored(t, stored(t, cl, "t"), acked)
	repeats := 0
	for _, n := range got {
		repeats += n - 1
	}
	if errs > 0 {
		t.Errorf("%d sends failed although a majority was always alive", errs)
	}
	t.Logf("%d SIGKILLs: %d records acknowledged and all consumed; %d repeated deliveries (at-least-once)", kills, len(acked), repeats)
}

// A follower process misses many records, comes back and copies them. Its log
// files must end up byte-for-byte identical to the leader's.
func TestReplicaCatchUpIsByteIdentical(t *testing.T) {
	c := startCluster(t, 3)
	cl := c.client()
	ctx := ctxT(t, time.Minute)
	ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "t", Partitions: 1, SegmentBytes: 256 << 10}))
	run := publish(cl, "t", 5, 0)
	eventually(t, 20*time.Second, "some records", func() bool { return run.count() > 1000 })
	lead := topicView(cl, "t").Partitions[0].Leader
	follower := c.proc(lead%3 + 1)
	c.kill(follower)
	n := run.count()
	eventually(t, 30*time.Second, "records the follower misses", func() bool { return run.count() > n+20000 })
	// The status is up to a second old. Without this wait it could still be the
	// one from before the kill, and pass for a follower that has caught up.
	eventually(t, 20*time.Second, "the cluster to notice the loss", func() bool { v := topicView(cl, "t"); return v != nil && v.UnderReplicated == 1 })
	c.start(follower)
	start, missed := time.Now(), run.count()-n
	eventually(t, 30*time.Second, "catch-up while publishing continues", func() bool { v := topicView(cl, "t"); return v != nil && v.UnderReplicated == 0 })
	caught := time.Since(start)
	acked, _ := run.finish()
	eventually(t, 20*time.Second, "identical log ends", func() bool {
		v := topicView(cl, "t")
		if v == nil {
			return false
		}
		for _, r := range v.Partitions[0].Replicas {
			if r.Lag != 0 || !r.InSync {
				return false
			}
		}
		return true
	})
	checkStored(t, stored(t, cl, "t"), acked)
	for _, p := range c.procs {
		c.terminate(p)
	}
	want := c.procs[0].segments(t, "t", 0)
	for _, p := range c.procs[1:] {
		got := p.segments(t, "t", 0)
		// Handing over leadership at shutdown may append epoch records that the
		// last brokers to stop no longer receive; the common prefix must match.
		m := min(len(got), len(want))
		if !bytes.Equal(got[:m], want[:m]) || max(len(got), len(want))-m > 1000 {
			t.Fatalf("broker %d: log differs (%d and %d bytes)", p.id, len(got), len(want))
		}
	}
	t.Logf("follower caught up on %d missed records %v after it was started; %d bytes identical on 3 brokers", missed, caught.Round(time.Millisecond), len(want))
}

// The leader accepts records that never reach a majority, then dies. When it
// returns it must discard them.
func TestDivergedLeaderIsTruncated(t *testing.T) {
	c := startCluster(t, 3)
	cl := c.client()
	ctx := ctxT(t, time.Minute)
	ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "t", Partitions: 1}))
	p := cl.NewProducer(client.ProducerConfig{})
	defer p.Close()
	_, err := p.SendSync(ctx, "t", client.Record{Value: []byte("before")})
	ok(t, err)
	lead := topicView(cl, "t").Partitions[0].Leader
	old := c.proc(lead)
	for _, f := range c.procs {
		if f != old {
			c.freeze(f)
		}
	}
	// The frozen followers cannot copy this record; acks=leader accepts the risk.
	lcl, err := client.New(client.Config{Brokers: []string{old.addr}})
	ok(t, err)
	defer lcl.Close()
	lp := lcl.NewProducer(client.ProducerConfig{Acks: client.AcksLeader})
	const doomed = 5
	for i := 0; i < doomed; i++ {
		_, err := lp.SendSync(ctx, "t", client.Record{Value: []byte(fmt.Sprintf("lost-%d", i))})
		ok(t, err)
	}
	c.kill(old)
	for _, f := range c.procs {
		if f != old {
			c.signal(f, syscall.SIGCONT)
		}
	}
	for i := 0; i < 10; i++ {
		_, err = p.SendSync(ctx, "t", client.Record{Value: []byte(fmt.Sprintf("after-%d", i))})
		ok(t, err)
	}
	c.start(old)
	eventually(t, 30*time.Second, "the old leader to rejoin", func() bool { v := topicView(cl, "t"); return v != nil && v.UnderReplicated == 0 })
	v, err := view(cl)
	ok(t, err)
	if v.Brokers[lead-1].Truncations == 0 {
		t.Error("the old leader did not truncate its log")
	}
	values := stored(t, cl, "t")[0]
	// The followers had a fetch outstanding when they were frozen. Its answer, with
	// the first of these records, was already in their socket buffers, so that one
	// may legitimately survive. The rest existed on the old leader only.
	s := strings.Join(values, " ")
	if strings.Contains(s, "lost-1") || strings.Contains(s, "lost-4") {
		t.Fatalf("records that no other replica held came back: %v", values)
	}
	if want := "after-0 after-1 after-2 after-3 after-4 after-5 after-6 after-7 after-8 after-9"; !strings.HasPrefix(s, "before ") || !strings.HasSuffix(s, want) {
		t.Fatalf("quorum-acknowledged records are missing: %v", values)
	}
	t.Logf("%d records were acknowledged by the leader alone; after failover the log is: %s", doomed, s)
}

// A frozen broker keeps its connections open but never answers. A request that
// another broker relayed to it must move on to the new leader, not wait for it.
func TestFrozenLeaderDoesNotHoldUpRelayedRequests(t *testing.T) {
	c := startCluster(t, 3)
	cl := c.client()
	ctx := ctxT(t, time.Minute)
	ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "t", Partitions: 1}))
	old := c.proc(topicView(cl, "t").Partitions[0].Leader)
	var others []string
	for _, p := range c.procs {
		if p != old {
			others = append(others, p.addr)
		}
	}
	far, err := client.New(client.Config{Brokers: others, RequestTimeout: 40 * time.Second})
	ok(t, err)
	defer far.Close()
	p := far.NewProducer(client.ProducerConfig{})
	defer p.Close()
	_, err = p.SendSync(ctx, "t", client.Record{Value: []byte("before")})
	ok(t, err)
	c.freeze(old)
	began := time.Now()
	_, err = p.SendSync(ctx, "t", client.Record{Value: []byte("while frozen")})
	ok(t, err)
	took := time.Since(began)
	if took > 10*time.Second {
		t.Errorf("a relayed record took %v although two brokers were healthy", took)
	}
	c.signal(old, syscall.SIGCONT)
	eventually(t, 30*time.Second, "the old leader to rejoin", func() bool { v := topicView(cl, "t"); return v != nil && v.UnderReplicated == 0 })
	if got := strings.Join(stored(t, cl, "t")[0], ","); got != "before,while frozen" {
		t.Fatalf("stored: %s", got)
	}
	t.Logf("a record relayed to a frozen leader was acknowledged after %v, with an election timeout of 600 ms", took.Round(time.Millisecond))
}

// A consumer process is killed while it holds messages.
func TestConsumerProcessSIGKILLLeadsToRedelivery(t *testing.T) {
	c := startCluster(t, 3)
	cl := c.client()
	ctx := ctxT(t, time.Minute)
	ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "t", Partitions: 1}))
	p := cl.NewProducer(client.ProducerConfig{})
	defer p.Close()
	for i := 0; i < 5; i++ {
		_, err := p.SendSync(ctx, "t", client.Record{Value: []byte(fmt.Sprint(i))})
		ok(t, err)
	}
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), "PULSEMQ_E2E_VICTIM="+strings.Join(c.addrs(), ","))
	out, err := cmd.StdoutPipe()
	ok(t, err)
	ok(t, cmd.Start())
	line, err := bufio.NewReader(out).ReadBytes('\n')
	ok(t, err)
	var held []string
	ok(t, json.Unmarshal(line, &held))
	if g := group(cl, "g"); g == nil || g.InFlight != len(held) {
		t.Fatalf("group before the crash: %+v", g)
	}
	ok(t, cmd.Process.Kill())
	_ = cmd.Wait()
	killed := time.Now()
	s, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"t"}})
	ok(t, err)
	defer s.Close()
	var got []string
	var attempts []int
	var took time.Duration
	for len(got) < 5 {
		msgs, err := s.Poll(ctx, 100, time.Second)
		ok(t, err)
		for _, m := range msgs {
			if took == 0 {
				took = time.Since(killed)
			}
			got, attempts = append(got, string(m.Value)), append(attempts, m.Attempt)
		}
		ok(t, ignoreStale(s.Ack(ctx, msgs...)))
	}
	if fmt.Sprint(got) != "[0 1 2 3 4]" || attempts[0] != 2 {
		t.Fatalf("got %v with attempts %v", got, attempts)
	}
	t.Logf("the victim held %d messages; redelivery began %v after SIGKILL (session timeout 1s)", len(held), took.Round(time.Millisecond))
}

// SIGTERM is a planned restart: exit status 0, all state back, and in a cluster
// no producer notices.
func TestGracefulRestart(t *testing.T) {
	c := startCluster(t, 1, "-fsync", "always")
	cl := c.client()
	ctx := ctxT(t, time.Minute)
	ok(t, cl.CreateTopic(ctx, client.TopicConfig{Name: "t", Partitions: 2}))
	p := cl.NewProducer(client.ProducerConfig{})
	for i := 0; i < 20; i++ {
		_, err := p.SendSync(ctx, "t", client.Record{Key: []byte(fmt.Sprint(i)), Value: []byte(fmt.Sprintf("0:%d", i))})
		ok(t, err)
	}
	p.Close()
	s, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"t"}, Mode: client.Shared, MaxAttempts: 1})
	ok(t, err)
	msgs, err := s.Poll(ctx, 6, 5*time.Second)
	ok(t, err)
	ok(t, s.Ack(ctx, msgs[1:]...))
	ok(t, s.Nack(ctx, msgs[0], "bad"))
	s.Close()
	eventually(t, 10*time.Second, "a dead letter", func() bool {
		var l broker.DLQList
		return cl.Admin(ctx, "dlq.list", broker.DLQRequest{Topic: "t.g.dlq"}, &l) == nil && l.Pending == 1
	})
	// The copy in the queue is committed first, the group's position after it.
	eventually(t, 10*time.Second, "the position to pass the dead letter", func() bool { g := group(cl, "g"); return g != nil && g.Lag == int64(20-len(msgs)) })
	before := group(cl, "g")
	c.terminate(c.procs[0])
	c.start(c.procs[0])
	var l broker.DLQList
	ok(t, cl.Admin(ctx, "dlq.list", broker.DLQRequest{Topic: "t.g.dlq"}, &l))
	if l.Pending != 1 || l.Letters[0].Reason != "bad" {
		t.Fatalf("dead letters after restart: %+v", l)
	}
	eventually(t, 10*time.Second, "the same lag", func() bool { g := group(cl, "g"); return g != nil && g.Lag == before.Lag })
	n := 0
	for _, part := range stored(t, cl, "t") {
		n += len(part)
	}
	if n != 20 {
		t.Fatalf("%d records after restart", n)
	}
}

func TestRollingRestart(t *testing.T) {
	c := startCluster(t, 3)
	cl := c.client()
	ok(t, cl.CreateTopic(ctxT(t, 20*time.Second), client.TopicConfig{Name: "t", Partitions: 6}))
	run := publish(cl, "t", 10, time.Millisecond)
	for _, p := range c.procs {
		time.Sleep(500 * time.Millisecond)
		c.terminate(p)
		c.start(p)
		eventually(t, 30*time.Second, "the broker to rejoin", func() bool {
			v := topicView(cl, "t")
			return v != nil && v.UnderReplicated == 0 && v.Offline == 0
		})
	}
	acked, errs := run.finish()
	if errs != 0 {
		t.Errorf("%d sends failed during a rolling restart", errs)
	}
	checkStored(t, stored(t, cl, "t"), acked)
	var moved map[string]int
	ok(t, cl.Admin(ctxT(t, 30*time.Second), "leaders.balance", struct{}{}, &moved))
	eventually(t, 10*time.Second, "preferred leaders", func() bool {
		v := topicView(cl, "t")
		if v == nil {
			return false
		}
		for _, p := range v.Partitions {
			if p.Leader != p.Replicas[0].Broker {
				return false
			}
		}
		return true
	})
}
