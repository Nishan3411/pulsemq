package replication

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Nishan3411/pulsemq/internal/storage"
)

// FsyncPolicy decides when appended data is flushed to the disk.
type FsyncPolicy string

const (
	// FsyncAlways flushes before a replica counts a record as held. Records
	// survive power loss on a majority of brokers.
	FsyncAlways FsyncPolicy = "always"
	// FsyncInterval flushes in the background. Records survive a killed process,
	// because the data is in the page cache, but not a power failure that hits a
	// majority of the replicas within the interval.
	FsyncInterval FsyncPolicy = "interval"
	// FsyncNever leaves flushing to the operating system.
	FsyncNever FsyncPolicy = "never"
)

// Config configures a Node.
type Config struct {
	Self            int32
	Peers           []int32 // every other broker
	ElectionTimeout time.Duration
	Heartbeat       time.Duration
	Fsync           FsyncPolicy
	FsyncEvery      time.Duration
	Logf            func(format string, args ...any)
}

const (
	fetchWait         = 500 * time.Millisecond
	fetchMaxPartition = 1 << 20
	fetchMaxTotal     = 8 << 20
)

// Node hosts this broker's replicas and exchanges messages with its peers.
type Node struct {
	cfg         Config
	transport   Transport
	ctx         context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	truncations atomic.Int64

	mu       sync.RWMutex
	replicas map[GroupID]*Replica
	closed   bool

	fetchKick map[int32]chan struct{}
	beatKick  map[int32]chan struct{}
}

func NewNode(cfg Config, t Transport) *Node {
	if cfg.ElectionTimeout <= 0 {
		cfg.ElectionTimeout = time.Second
	}
	if cfg.Heartbeat <= 0 {
		cfg.Heartbeat = cfg.ElectionTimeout / 8
	}
	if cfg.Fsync == "" {
		cfg.Fsync = FsyncInterval
	}
	if cfg.FsyncEvery <= 0 {
		cfg.FsyncEvery = 100 * time.Millisecond
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	n := &Node{cfg: cfg, transport: t, replicas: map[GroupID]*Replica{}, fetchKick: map[int32]chan struct{}{}, beatKick: map[int32]chan struct{}{}}
	n.ctx, n.cancel = context.WithCancel(context.Background())
	for _, p := range cfg.Peers {
		n.fetchKick[p] = make(chan struct{}, 1)
		n.beatKick[p] = make(chan struct{}, 1)
	}
	n.goRun(n.tickLoop)
	if cfg.Fsync == FsyncInterval {
		n.goRun(n.flushLoop)
	}
	for _, p := range cfg.Peers {
		n.goRun(func() { n.heartbeatLoop(p) })
		n.goRun(func() { n.fetchLoop(p) })
	}
	return n
}

// goRun starts f unless the node is closing. It must not be called with n.mu held.
func (n *Node) goRun(f func()) {
	if n.ctx.Err() != nil {
		return
	}
	n.wg.Add(1)
	go func() { defer n.wg.Done(); f() }()
}

func kick(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (n *Node) kickFetcher(peer int32) {
	if ch := n.fetchKick[peer]; ch != nil {
		kick(ch)
	}
}

func (n *Node) kickHeartbeats() {
	for _, ch := range n.beatKick {
		kick(ch)
	}
}

// Add opens (or creates) the replica stored in dir. The first voter stands for
// election early on a brand-new partition, which spreads initial leadership in
// the order the controller chose.
func (n *Node) Add(id GroupID, dir string, voters []int32, opts storage.Options, snap Snapshotter) (*Replica, error) {
	if !slices.Contains(voters, n.cfg.Self) {
		return nil, fmt.Errorf("broker %d is not a replica of %s", n.cfg.Self, id)
	}
	log, err := storage.Open(dir, opts)
	if err != nil {
		return nil, err
	}
	r := &Replica{ID: id, Voters: slices.Clone(voters), node: n, log: log, dir: dir, snap: snap,
		peers: map[int32]*progress{}, subs: map[chan struct{}]struct{}{}, syncCh: make(chan struct{}, 1), syncDone: make(chan struct{})}
	if err := r.loadVote(); err != nil {
		log.Close()
		return nil, err
	}
	if snap != nil {
		// A crash between saving a snapshot and resetting the log leaves a log
		// that ends before the snapshot does. The snapshot wins.
		if s, ok := snap.Latest(); ok && log.End() <= s.LastOffset {
			if err := log.ResetTo(s.LastOffset+1, s.LastEpoch); err != nil {
				log.Close()
				return nil, err
			}
		}
	}
	// A vote file older than the log would let this replica vote twice.
	if _, last := log.Tail(); last > r.epoch {
		if err := r.setEpoch(last, 0); err != nil {
			log.Close()
			return nil, err
		}
	}
	r.hw, r.durable = log.Start(), log.End()
	if snap != nil {
		if s, ok := snap.Latest(); ok {
			r.hw = max(r.hw, s.LastOffset+1)
		}
	}
	now := time.Now()
	r.resetDeadline(now)
	if len(voters) == 1 {
		r.deadline = now
	} else if r.epoch == 0 && voters[0] == n.cfg.Self {
		r.deadline = now.Add(n.cfg.ElectionTimeout / 10)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed || n.replicas[id] != nil {
		log.Close()
		return nil, fmt.Errorf("replica %s cannot be added", id)
	}
	n.replicas[id] = r
	if n.cfg.Fsync == FsyncAlways {
		go r.syncLoop()
	} else {
		close(r.syncDone)
	}
	return r, nil
}

func (n *Node) Get(id GroupID) *Replica {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.replicas[id]
}

func (n *Node) list() []*Replica {
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make([]*Replica, 0, len(n.replicas))
	for _, r := range n.replicas {
		out = append(out, r)
	}
	return out
}

func (r *Replica) stop() {
	r.mu.Lock()
	if !r.removed {
		r.removed = true
		r.becomeFollower(0)
		for _, w := range r.waiters {
			w.ch <- ErrRemoved
		}
		r.waiters = nil
		if r.node.cfg.Fsync == FsyncAlways {
			close(r.syncCh)
		}
	}
	r.mu.Unlock()
	<-r.syncDone
}

// Remove stops a replica and deletes its data.
func (n *Node) Remove(id GroupID) error {
	n.mu.Lock()
	r := n.replicas[id]
	delete(n.replicas, id)
	n.mu.Unlock()
	if r == nil {
		return nil
	}
	r.stop()
	return errors.Join(r.log.Remove(), os.RemoveAll(r.dir))
}

// Close stops all replicas and flushes their logs.
func (n *Node) Close() error {
	n.mu.Lock()
	n.closed = true
	n.mu.Unlock()
	n.cancel()
	var err error
	rs := n.list()
	for _, r := range rs {
		r.stop()
	}
	n.wg.Wait()
	for _, r := range rs {
		err = errors.Join(err, r.log.Close())
	}
	return err
}

// Truncations counts how often a replica here discarded a diverged log suffix.
func (n *Node) Truncations() int64 { return n.truncations.Load() }

func (n *Node) tickLoop() {
	t := time.NewTicker(max(n.cfg.ElectionTimeout/40, 5*time.Millisecond))
	defer t.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case now := <-t.C:
			for _, r := range n.list() {
				r.tick(now)
			}
		}
	}
}

func (n *Node) flushLoop() {
	t := time.NewTicker(n.cfg.FsyncEvery)
	defer t.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-t.C:
		}
		for _, r := range n.list() {
			r.mu.Lock()
			dirty := r.dirty && !r.removed
			r.dirty = false
			r.mu.Unlock()
			if !dirty {
				continue
			}
			if _, err := r.log.Sync(false); err != nil && !errors.Is(err, storage.ErrClosed) {
				r.mu.Lock()
				r.fail(fmt.Errorf("fsync: %w", err))
				r.mu.Unlock()
			}
		}
	}
}

func (n *Node) heartbeatLoop(peer int32) {
	t := time.NewTicker(n.cfg.Heartbeat)
	defer t.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-t.C:
		case <-n.beatKick[peer]:
		}
		req := &HeartbeatRequest{From: n.cfg.Self}
		var rs []*Replica
		for _, r := range n.list() {
			r.mu.Lock()
			if r.role == Leader && r.peers[peer] != nil {
				req.Items = append(req.Items, HeartbeatItem{r.ID, r.epoch})
				rs = append(rs, r)
			}
			r.mu.Unlock()
		}
		if len(rs) == 0 {
			continue
		}
		ctx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeout)
		resp, err := n.transport.Heartbeat(ctx, peer, req)
		cancel()
		if err != nil || len(resp.Epochs) != len(rs) {
			continue
		}
		now := time.Now()
		for i, r := range rs {
			switch e := resp.Epochs[i]; {
			case e == req.Items[i].Epoch:
				r.mu.Lock()
				if p := r.peers[peer]; p != nil && r.role == Leader && r.epoch == e {
					p.lastContact = now
				}
				r.mu.Unlock()
			case e > req.Items[i].Epoch:
				r.higherEpoch(e)
			}
		}
	}
}

// fetchLoop replicates every partition that peer leads, in one long-polling
// request at a time.
func (n *Node) fetchLoop(peer int32) {
	for n.ctx.Err() == nil {
		req := &FetchRequest{From: n.cfg.Self, MaxWaitMs: uint32(min(fetchWait, n.cfg.ElectionTimeout/2).Milliseconds())}
		var rs []*Replica
		for _, r := range n.list() {
			if it, ok := r.fetchItem(peer); ok {
				req.Items = append(req.Items, it)
				rs = append(rs, r)
			}
		}
		if len(rs) == 0 {
			select {
			case <-n.ctx.Done():
				return
			case <-n.fetchKick[peer]:
			}
			continue
		}
		resp, err := n.fetchOnce(peer, req)
		if err != nil || len(resp.Items) != len(rs) {
			n.sleep(n.cfg.Heartbeat)
			continue
		}
		idle := false
		for i, r := range rs {
			res := &resp.Items[i]
			if res.Group != r.ID {
				continue
			}
			if r.applyFetch(peer, req.Items[i], res) {
				if err := n.fetchSnapshot(peer, r, req.Items[i].Epoch); err != nil {
					n.cfg.Logf("partition %s: snapshot from broker %d: %v", r.ID, peer, err)
					idle = true
				}
			}
			idle = idle || res.Status == FetchNotLeader || res.Status == FetchUnknown
		}
		if idle { // wait for leadership to settle instead of spinning
			n.sleep(n.cfg.Heartbeat / 2)
		}
	}
}

// fetchOnce abandons the long poll when a new partition starts following peer,
// so the new partition does not wait for the old poll to finish.
func (n *Node) fetchOnce(peer int32, req *FetchRequest) (*FetchResponse, error) {
	ctx, cancel := context.WithTimeout(n.ctx, time.Duration(req.MaxWaitMs)*time.Millisecond+3*n.cfg.ElectionTimeout)
	defer cancel()
	type out struct {
		resp *FetchResponse
		err  error
	}
	ch := make(chan out, 1)
	go func() {
		resp, err := n.transport.Fetch(ctx, peer, req)
		ch <- out{resp, err}
	}()
	select {
	case o := <-ch:
		return o.resp, o.err
	case <-n.fetchKick[peer]:
		return &FetchResponse{Items: make([]FetchResult, len(req.Items))}, nil // zero groups are skipped
	}
}

func (n *Node) fetchSnapshot(peer int32, r *Replica, epoch uint32) error {
	ctx, cancel := context.WithTimeout(n.ctx, 30*time.Second)
	defer cancel()
	s, err := n.transport.Snapshot(ctx, peer, r.ID)
	if err != nil {
		return err
	}
	return r.installSnapshot(peer, epoch, s)
}

func (n *Node) sleep(d time.Duration) {
	select {
	case <-time.After(d):
	case <-n.ctx.Done():
	}
}

// HandleVote answers a peer's vote request.
func (n *Node) HandleVote(req *VoteRequest) (*VoteResponse, error) {
	r := n.Get(req.Group)
	if r == nil {
		return nil, fmt.Errorf("unknown partition %s", req.Group)
	}
	return r.handleVote(req)
}

// HandleHeartbeat answers a peer's leadership claims.
func (n *Node) HandleHeartbeat(req *HeartbeatRequest) *HeartbeatResponse {
	resp := &HeartbeatResponse{Epochs: make([]uint32, len(req.Items))}
	for i, it := range req.Items {
		if r := n.Get(it.Group); r != nil {
			resp.Epochs[i] = r.observeLeader(req.From, it.Epoch)
		}
	}
	return resp
}

// HandleFetch serves a follower, waiting up to MaxWaitMs for news.
func (n *Node) HandleFetch(ctx context.Context, req *FetchRequest) *FetchResponse {
	ch := make(chan struct{}, 1)
	rs := make([]*Replica, len(req.Items))
	for i := range req.Items {
		if rs[i] = n.Get(req.Items[i].Group); rs[i] != nil {
			rs[i].Subscribe(ch)
			defer rs[i].Unsubscribe(ch)
		}
	}
	timer := time.NewTimer(min(time.Duration(req.MaxWaitMs)*time.Millisecond, 5*time.Second))
	defer timer.Stop()
	resp := &FetchResponse{Items: make([]FetchResult, len(rs))}
	for {
		ready, budget := false, fetchMaxTotal
		for i, r := range rs {
			if r == nil {
				resp.Items[i] = FetchResult{Group: req.Items[i].Group, Status: FetchUnknown}
				ready = true
				continue
			}
			var ok bool
			resp.Items[i], ok = r.serveFetch(req.From, &req.Items[i], min(fetchMaxPartition, max(budget, 1)))
			budget -= len(resp.Items[i].Data)
			ready = ready || ok
		}
		if ready {
			return resp
		}
		select {
		case <-ch:
		case <-timer.C:
			return resp
		case <-ctx.Done():
			return resp
		case <-n.ctx.Done():
			return resp
		}
	}
}

// HandleSnapshot returns the latest snapshot of an internal partition.
func (n *Node) HandleSnapshot(g GroupID) (*Snapshot, error) {
	r := n.Get(g)
	if r == nil || r.snap == nil {
		return nil, fmt.Errorf("no snapshot for partition %s", g)
	}
	s, ok := r.snap.Latest()
	if !ok {
		return nil, fmt.Errorf("no snapshot for partition %s yet", g)
	}
	return &s, nil
}

// HandleTimeoutNow makes this replica stand for election at once, as asked by a
// leader that is handing over. It returns when the election is decided.
func (n *Node) HandleTimeoutNow(g GroupID, epoch uint32) error {
	r := n.Get(g)
	if r == nil {
		return fmt.Errorf("unknown partition %s", g)
	}
	r.mu.Lock()
	if r.epoch != epoch || r.electing || r.removed || r.role == Leader {
		r.mu.Unlock()
		return errors.New("leadership changed")
	}
	r.electing = true
	r.mu.Unlock()
	r.stand(true)
	if lead, _, _ := r.LeaderTerm(); !lead {
		return errors.New("election was not won")
	}
	return nil
}

// IDs lists the hosted partitions.
func (n *Node) IDs() []GroupID {
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make([]GroupID, 0, len(n.replicas))
	for id := range n.replicas {
		out = append(out, id)
	}
	return out
}
