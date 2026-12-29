package replication

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Nishan3411/pulsemq/internal/record"
	"github.com/Nishan3411/pulsemq/internal/storage"
)

// simNet is an in-memory network with links that can be cut in one direction,
// random loss and random delay.
type simNet struct {
	mu    sync.Mutex
	nodes map[int32]*Node
	cut   map[[2]int32]bool
	loss  float64
	delay time.Duration
	rng   *rand.Rand
}

var errNet = errors.New("simulated network failure")

func (s *simNet) route(from, to int32) (*Node, time.Duration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.nodes[to]
	if n == nil || s.cut[[2]int32{from, to}] || s.rng.Float64() < s.loss {
		return nil, 0, errNet
	}
	var d time.Duration
	if s.delay > 0 {
		d = time.Duration(s.rng.Int63n(int64(s.delay)))
	}
	return n, d, nil
}

type simTransport struct {
	net  *simNet
	self int32
}

func call[T any](t simTransport, ctx context.Context, to int32, f func(*Node) (T, error)) (T, error) {
	var zero T
	n, d, err := t.net.route(t.self, to)
	if err != nil {
		return zero, err
	}
	time.Sleep(d)
	out, err := f(n)
	if err != nil {
		return zero, err
	}
	if _, _, err := t.net.route(to, t.self); err != nil { // the reply can be lost too
		return zero, err
	}
	return out, ctx.Err()
}

// Messages pass through their encoding so the codecs are exercised as well.
func (t simTransport) Vote(ctx context.Context, p int32, r *VoteRequest) (*VoteResponse, error) {
	return call(t, ctx, p, func(n *Node) (*VoteResponse, error) {
		q, err := DecodeVoteRequest(r.Encode())
		if err != nil {
			return nil, err
		}
		a, err := n.HandleVote(q)
		if err != nil {
			return nil, err
		}
		return DecodeVoteResponse(a.Encode())
	})
}
func (t simTransport) Heartbeat(ctx context.Context, p int32, r *HeartbeatRequest) (*HeartbeatResponse, error) {
	return call(t, ctx, p, func(n *Node) (*HeartbeatResponse, error) {
		q, err := DecodeHeartbeatRequest(r.Encode())
		if err != nil {
			return nil, err
		}
		return DecodeHeartbeatResponse(n.HandleHeartbeat(q).Encode())
	})
}
func (t simTransport) Fetch(ctx context.Context, p int32, r *FetchRequest) (*FetchResponse, error) {
	return call(t, ctx, p, func(n *Node) (*FetchResponse, error) {
		q, err := DecodeFetchRequest(r.Encode())
		if err != nil {
			return nil, err
		}
		return DecodeFetchResponse(n.HandleFetch(ctx, q).Encode())
	})
}
func (t simTransport) Snapshot(ctx context.Context, p int32, g GroupID) (*Snapshot, error) {
	return call(t, ctx, p, func(n *Node) (*Snapshot, error) {
		s, err := n.HandleSnapshot(g)
		if err != nil {
			return nil, err
		}
		return DecodeSnapshot(s.Encode())
	})
}
func (t simTransport) TimeoutNow(ctx context.Context, p int32, g GroupID, e uint32) error {
	_, err := call(t, ctx, p, func(n *Node) (struct{}, error) { return struct{}{}, n.HandleTimeoutNow(g, e) })
	return err
}

type cluster struct {
	t     testing.TB
	net   *simNet
	dir   string
	ids   []int32
	group GroupID
	fsync FsyncPolicy
	snaps map[int32]*fakeSnap

	verbose bool
}

func newCluster(t testing.TB, n int, seed int64) *cluster {
	c := &cluster{t: t, dir: t.TempDir(), group: GroupID{1, 0}, fsync: FsyncNever,
		net: &simNet{nodes: map[int32]*Node{}, cut: map[[2]int32]bool{}, rng: rand.New(rand.NewSource(seed))}}
	for i := 1; i <= n; i++ {
		c.ids = append(c.ids, int32(i))
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.stop(id)
		}
	})
	return c
}

func (c *cluster) start(id int32) *Replica {
	c.t.Helper()
	var peers []int32
	for _, p := range c.ids {
		if p != id {
			peers = append(peers, p)
		}
	}
	n := NewNode(Config{Self: id, Peers: peers, ElectionTimeout: 120 * time.Millisecond, Heartbeat: 20 * time.Millisecond, Fsync: c.fsync, Logf: c.logf}, simTransport{c.net, id})
	var snap Snapshotter
	if s := c.snaps[id]; s != nil {
		snap = s
	}
	r, err := n.Add(c.group, filepath.Join(c.dir, fmt.Sprint(id)), c.ids, storage.Options{SegmentBytes: 4096, IndexInterval: 256}, snap)
	if err != nil {
		c.t.Fatal(err)
	}
	c.net.mu.Lock()
	c.net.nodes[id] = n
	c.net.mu.Unlock()
	return r
}

func (c *cluster) logf(f string, a ...any) {
	if c.verbose {
		fmt.Printf(time.Now().Format("05.000 ")+f+"\n", a...)
	}
}

func (c *cluster) startAll() {
	for _, id := range c.ids {
		c.start(id)
	}
}

func (c *cluster) stop(id int32) {
	c.net.mu.Lock()
	n := c.net.nodes[id]
	delete(c.net.nodes, id)
	c.net.mu.Unlock()
	if n != nil {
		_ = n.Close()
	}
}

func (c *cluster) isolate(id int32, on bool) {
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	for _, p := range c.ids {
		if p != id {
			c.net.cut[[2]int32{id, p}] = on
			c.net.cut[[2]int32{p, id}] = on
		}
	}
}

func (c *cluster) heal() {
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	c.net.cut = map[[2]int32]bool{}
	c.net.loss, c.net.delay = 0, 0
}

func (c *cluster) replicas() map[int32]*Replica {
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	out := map[int32]*Replica{}
	for id, n := range c.net.nodes {
		out[id] = n.Get(c.group)
	}
	return out
}

func eventually(t testing.TB, d time.Duration, what string, f func() bool) {
	t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if f() {
			return
		}
	}
	t.Fatalf("timed out waiting for: %s", what)
}

// leader waits for a leader whose first record is committed, ignoring brokers in not.
func (c *cluster) leader(not ...int32) (int32, *Replica) {
	c.t.Helper()
	var id int32
	var rep *Replica
	eventually(c.t, 10*time.Second, "a leader", func() bool {
	next:
		for i, r := range c.replicas() {
			for _, x := range not {
				if i == x {
					continue next
				}
			}
			if lead, _, start := r.LeaderTerm(); lead && r.HW() > start {
				id, rep = i, r
				return true
			}
		}
		return false
	})
	return id, rep
}

func value(s string, pid, seq uint64) []byte {
	return record.NewBatch([]record.Record{{Value: []byte(s)}}, 0, pid, seq, time.Now().UnixMilli())
}

func (c *cluster) commit(r *Replica, s string) Appended {
	c.t.Helper()
	a, err := r.Append(value(s, 0, 0))
	if err != nil {
		c.t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Wait(ctx, a, true); err != nil {
		c.t.Fatal(err)
	}
	return a
}

func dump(t testing.TB, l *storage.Log, from, to int64) map[int64]string {
	out := map[int64]string{}
	for off := from; off < to; {
		raw, err := l.Read(off, 1<<20, to)
		if err != nil {
			t.Fatal(err)
		}
		if raw == nil {
			break
		}
		bs, err := record.ParseAll(raw)
		if err != nil {
			t.Fatal(err)
		}
		for i := range bs {
			rs, _ := bs[i].Records()
			for _, r := range rs {
				v := string(r.Value)
				if bs[i].Control() {
					v = fmt.Sprintf("<epoch %d>", bs[i].Epoch)
				}
				out[r.Offset] = v
				off = r.Offset + 1
			}
		}
	}
	return out
}

func (c *cluster) converge() {
	c.t.Helper()
	defer func() {
		if c.t.Failed() {
			for id, r := range c.replicas() {
				c.t.Logf("broker %d: %+v", id, r.Status())
			}
		}
	}()
	eventually(c.t, 20*time.Second, "identical logs on all replicas", func() bool {
		rs := c.replicas()
		if len(rs) != len(c.ids) {
			return false
		}
		_, lead := c.leader()
		for _, r := range rs {
			if r.Log().End() != lead.Log().End() || r.HW() != lead.Log().End() {
				return false
			}
		}
		return true
	})
	rs := c.replicas()
	ref := rs[c.ids[0]].Log()
	want := dump(c.t, ref, ref.Start(), ref.End())
	for id, r := range rs {
		got := dump(c.t, r.Log(), ref.Start(), ref.End())
		for off, v := range want {
			if got[off] != v {
				c.t.Fatalf("broker %d offset %d: %q, broker %d has %q", id, off, got[off], c.ids[0], v)
			}
		}
	}
}

func TestSingleReplicaCommitsAlone(t *testing.T) {
	c := newCluster(t, 1, 1)
	c.startAll()
	_, r := c.leader()
	c.commit(r, "a")
}

func TestReplicationAndCatchUp(t *testing.T) {
	c := newCluster(t, 3, 1)
	c.startAll()
	id, r := c.leader()
	down := c.ids[int(id)%3]
	for i := 0; i < 20; i++ {
		c.commit(r, fmt.Sprint(i))
	}
	c.stop(down)
	for i := 0; i < 500; i++ {
		c.commit(r, fmt.Sprint("while down ", i))
	}
	c.start(down)
	c.converge()
}

func TestNoCommitWithoutMajority(t *testing.T) {
	c := newCluster(t, 3, 1)
	c.startAll()
	id, r := c.leader()
	c.isolate(id, true)
	a, err := r.Append(value("lonely", 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := r.Wait(ctx, a, true); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("an isolated leader must step down, got %v", err)
	}
	if _, err := r.Append(value("later", 0, 0)); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("append after stepping down: %v", err)
	}
	// The majority side elects a new leader and overwrites the lonely record.
	_, r2 := c.leader(id)
	c.commit(r2, "winner")
	c.heal()
	c.converge()
	for off, v := range dump(t, r.Log(), 0, r.Log().End()) {
		if v == "lonely" {
			t.Fatalf("uncommitted record survived at %d", off)
		}
	}
	if r.node.Truncations() == 0 {
		t.Fatal("expected the old leader to truncate its diverged log")
	}
}

func TestLongDivergenceAcrossEpochs(t *testing.T) {
	c := newCluster(t, 3, 1)
	c.startAll()
	for round := 0; round < 4; round++ {
		id, r := c.leader()
		c.commit(r, fmt.Sprint("committed ", round))
		c.isolate(id, true)
		for i := 0; i < 50; i++ {
			_, _ = r.Append(value(fmt.Sprint("lost ", round, i), 0, 0))
		}
		_, r2 := c.leader(id)
		for i := 0; i < 10; i++ {
			c.commit(r2, fmt.Sprint("new ", round, i))
		}
		c.heal()
		c.converge()
	}
}

func TestIsolatedFollowerDoesNotDisruptLeader(t *testing.T) {
	c := newCluster(t, 3, 1)
	c.startAll()
	id, r := c.leader()
	_, before, _ := r.LeaderTerm()
	f := c.ids[int(id)%3]
	c.isolate(f, true)
	time.Sleep(time.Second) // many election timeouts
	c.heal()
	c.commit(r, "still leading")
	time.Sleep(300 * time.Millisecond)
	if lead, after, _ := r.LeaderTerm(); !lead || after != before {
		t.Fatalf("pre-vote should keep the leader in place: leading=%v epoch %d -> %d", lead, before, after)
	}
}

func TestRetryAfterFailoverIsNotDuplicated(t *testing.T) {
	c := newCluster(t, 3, 1)
	c.startAll()
	id, r := c.leader()
	a, err := r.Append(value("once", 42, 7))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Wait(context.Background(), a, true); err != nil {
		t.Fatal(err)
	}
	c.stop(id)
	_, r2 := c.leader()
	b, err := r2.Append(value("once", 42, 7)) // the producer never saw the first reply
	if err != nil {
		t.Fatal(err)
	}
	if !b.Duplicate || b.Base != a.Base {
		t.Fatalf("retry on the new leader was appended again: %+v", b)
	}
}

func TestLeadershipTransfer(t *testing.T) {
	c := newCluster(t, 3, 1)
	c.startAll()
	id, r := c.leader()
	c.commit(r, "x")
	target := c.ids[int(id)%3]
	if err := r.Transfer(context.Background(), target); err != nil {
		t.Fatal(err)
	}
	if now, _ := c.leader(); now != target {
		t.Fatalf("leader is %d, want %d", now, target)
	}
	c.converge()
}

func TestFsyncAlways(t *testing.T) {
	c := newCluster(t, 3, 1)
	c.fsync = FsyncAlways
	c.startAll()
	_, r := c.leader()
	for i := 0; i < 5; i++ {
		c.commit(r, fmt.Sprint(i))
	}
	c.converge()
}

func TestFollowerBehindRetentionRestarts(t *testing.T) {
	c := newCluster(t, 3, 1)
	c.startAll()
	id, r := c.leader()
	down := c.ids[int(id)%3]
	c.commit(r, "old")
	c.stop(down)
	for i := 0; i < 300; i++ {
		c.commit(r, fmt.Sprintf("%0100d", i))
	}
	if n, err := r.Log().DeletePrefix(200); err != nil || n == 0 {
		t.Fatal(n, err)
	}
	c.start(down)
	eventually(t, 10*time.Second, "catch-up", func() bool {
		x := c.replicas()[down]
		return x.HW() == r.Log().End() && x.Log().Start() >= r.Log().Start()
	})
}

type fakeSnap struct {
	mu        sync.Mutex
	s         Snapshot
	installed int
}

func (f *fakeSnap) Latest() (Snapshot, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.s, f.s.Data != nil
}
func (f *fakeSnap) Install(s Snapshot) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.s = s
	f.installed++
	return nil
}

func TestSnapshotCatchUp(t *testing.T) {
	c := newCluster(t, 3, 1)
	c.snaps = map[int32]*fakeSnap{1: {}, 2: {}, 3: {}}
	c.startAll()
	id, r := c.leader()
	down := c.ids[int(id)%3]
	c.stop(down)
	for i := 0; i < 300; i++ {
		c.commit(r, fmt.Sprintf("%0100d", i))
	}
	c.snaps[id].s = Snapshot{LastOffset: 250, LastEpoch: r.Log().EpochAt(250), Data: []byte("state")}
	if n, err := r.Log().DeletePrefix(251); err != nil || n == 0 {
		t.Fatal(n, err)
	}
	c.start(down)
	eventually(t, 10*time.Second, "snapshot install and catch-up", func() bool {
		return c.replicas()[down].HW() == r.Log().End()
	})
	if c.snaps[down].installed != 1 || c.replicas()[down].Log().Start() != 251 {
		t.Fatalf("installed %d times, log starts at %d", c.snaps[down].installed, c.replicas()[down].Log().Start())
	}
	// Restarting from the installed snapshot works too.
	c.stop(down)
	c.start(down)
	c.commit(r, "after")
	eventually(t, 10*time.Second, "catch-up after restart", func() bool { return c.replicas()[down].HW() == r.Log().End() })
}

// TestChaos runs producers against a cluster whose brokers are isolated and
// restarted and whose network drops and delays messages. It checks the promises
// the broker makes: an acknowledged record is never lost or moved, committed
// data never changes, and no epoch has two leaders.
func TestChaos(t *testing.T) {
	for _, size := range []int{3, 5} {
		t.Run(fmt.Sprintf("%d replicas", size), func(t *testing.T) { chaos(t, size, int64(size)) })
	}
}

func chaos(t *testing.T, size int, seed int64) {
	c := newCluster(t, size, seed)
	c.net.loss, c.net.delay = 0.03, 4*time.Millisecond
	c.startAll()
	var mu sync.Mutex
	acked := map[int64]string{}
	seen := map[int64]string{}
	leaders := map[uint32]int32{}
	stop := make(chan struct{})
	var wg sync.WaitGroup

	for p := 0; p < 3; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seq := uint64(1); ; seq++ {
				v := fmt.Sprintf("p%d-%d", p, seq)
				for done := false; !done; { // retry with the same sequence until acknowledged
					select {
					case <-stop:
						return
					default:
					}
					for _, r := range c.replicas() {
						a, err := r.Append(value(v, uint64(p+1), seq))
						if err != nil {
							continue
						}
						ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
						err = r.Wait(ctx, a, true)
						cancel()
						if err == nil {
							mu.Lock()
							acked[a.Base] = v
							mu.Unlock()
							done = true
							break
						}
					}
					time.Sleep(time.Millisecond)
				}
			}
		}()
	}
	wg.Add(1)
	go func() { // observer: committed reads and leadership claims
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(3 * time.Millisecond):
			}
			for id, r := range c.replicas() {
				lead, epoch, _ := r.LeaderTerm()
				if !lead {
					continue
				}
				mu.Lock()
				if prev, ok := leaders[epoch]; ok && prev != id {
					t.Errorf("epoch %d has two leaders: %d and %d", epoch, prev, id)
				}
				leaders[epoch] = id
				hw := r.HW()
				from := max(0, hw-20)
				if raw, _, err := r.ReadCommitted(from, 1<<20); err == nil && raw != nil {
					bs, _ := record.ParseAll(raw)
					for i := range bs {
						rs, _ := bs[i].Records()
						for _, x := range rs {
							v := string(x.Value)
							if old, ok := seen[x.Offset]; ok && old != v {
								t.Errorf("committed offset %d changed from %q to %q", x.Offset, old, v)
							}
							seen[x.Offset] = v
						}
					}
				}
				mu.Unlock()
			}
		}
	}()

	rng := rand.New(rand.NewSource(seed))
	for i := 0; i < 14; i++ {
		id := c.ids[rng.Intn(size)]
		if i%2 == 0 { // aim at the leader half of the time
			for l, r := range c.replicas() {
				if lead, _, _ := r.LeaderTerm(); lead {
					id = l
				}
			}
		}
		if rng.Intn(2) == 0 {
			c.isolate(id, true)
			time.Sleep(time.Duration(150+rng.Intn(400)) * time.Millisecond)
			c.isolate(id, false)
		} else {
			c.stop(id)
			time.Sleep(time.Duration(50+rng.Intn(400)) * time.Millisecond)
			c.start(id)
		}
		time.Sleep(time.Duration(50+rng.Intn(200)) * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	c.heal()
	c.converge()
	_, r := c.leader()
	final := dump(t, r.Log(), 0, r.Log().End())
	for off, v := range acked {
		if final[off] != v {
			t.Errorf("acknowledged record %q at offset %d was replaced by %q", v, off, final[off])
		}
	}
	for off, v := range seen {
		if f := final[off]; v != "" && f != v {
			t.Errorf("record %q served at offset %d is now %q", v, off, f)
		}
	}
	count := map[string]int{}
	for _, v := range final {
		count[v]++
	}
	for v, n := range count {
		if n > 1 {
			t.Errorf("record %q was written %d times despite sequence numbers", v, n)
		}
	}
	var trunc int64
	for _, r := range c.replicas() {
		trunc += r.node.Truncations()
	}
	t.Logf("%d acknowledged records, %d epochs with a leader, %d truncations on running brokers", len(acked), len(leaders), trunc)
	if len(acked) < 100 || len(leaders) < 3 {
		t.Errorf("the scenario was too quiet to mean anything")
	}
}
