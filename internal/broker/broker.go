// Package broker ties storage, replication and delivery together into a server:
// topic management, producing, consumer groups, dead-letter queues, the TCP and
// HTTP interfaces and metrics.
package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Nishan3411/pulsemq/internal/replication"
	"github.com/Nishan3411/pulsemq/internal/storage"
)

const (
	metaTopicID  = 1
	groupTopicID = 2
	groupShards  = 4 // fixed: a group's coordinator is chosen by hash(group) % groupShards
)

// Broker is a running server.
type Broker struct {
	cfg       Config
	log       *slog.Logger
	brokerIDs []int32
	started   time.Time
	lock      *os.File

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	peers   map[int32]*peer
	node    *replication.Node
	meta    *metaSM
	metaFSM *fsm
	shards  []*shard
	metrics *metrics
	views   viewCache
	leaders leaderCache

	roundRobin atomic.Uint32
	producers  producerBook

	reconcileCh chan struct{}

	listener net.Listener
	httpLn   net.Listener
	httpSrv  *http.Server
	connMu   sync.Mutex
	conns    map[net.Conn]struct{}
}

// Start opens the data directory and starts serving.
func Start(cfg Config) (_ *Broker, err error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.DataDir, 0o750); err != nil {
		return nil, err
	}
	lock, err := lockDir(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	b := &Broker{cfg: cfg, log: cfg.Logger.With("broker", cfg.ID), started: time.Now(), lock: lock,
		brokerIDs: slices.Sorted(maps.Keys(cfg.Peers)), peers: map[int32]*peer{}, conns: map[net.Conn]struct{}{},
		reconcileCh: make(chan struct{}, 1), leaders: leaderCache{m: map[leaderKey]leaderEntry{}}}
	b.ctx, b.cancel = context.WithCancel(context.Background())
	b.metrics = newMetrics(b)
	defer func() {
		if err != nil {
			b.Close()
		}
	}()
	if err := checkIdentity(cfg.DataDir, cfg.ID, cfg.Peers); err != nil {
		return nil, err
	}
	var others []int32
	for id, addr := range cfg.Peers {
		if id != cfg.ID {
			others = append(others, id)
			b.peers[id] = &peer{id: id, control: link{b: b, addr: addr}, data: link{b: b, addr: addr}}
		}
	}
	// Listen before joining elections so peers can answer us from the start.
	if b.listener, err = net.Listen("tcp", cfg.Listen); err != nil {
		return nil, err
	}
	b.node = replication.NewNode(replication.Config{Self: cfg.ID, Peers: others, ElectionTimeout: cfg.ElectionTimeout,
		Fsync: cfg.Fsync, FsyncEvery: cfg.FsyncEvery, Logf: func(f string, a ...any) { b.log.Info(fmt.Sprintf(f, a...)) }}, transport{b})

	b.meta = newMetaSM(func() { signal(b.reconcileCh) })
	if b.metaFSM, err = b.openInternal(metaTopicID, 0, "__meta", b.meta); err != nil {
		return nil, err
	}
	for i := int32(0); i < groupShards; i++ {
		s := &shard{b: b, index: int(i), sm: newGroupSM()}
		if s.f, err = b.openInternal(groupTopicID, i, "__groups", s.sm); err != nil {
			return nil, err
		}
		b.shards = append(b.shards, s)
	}
	b.reconcile()
	b.run(b.reconcileLoop)
	b.run(b.retentionLoop)
	b.run(b.coordinatorLoop)
	b.run(b.metrics.sampleLoop)
	if cfg.HTTP != "" {
		if b.httpLn, err = net.Listen("tcp", cfg.HTTP); err != nil {
			return nil, err
		}
		b.httpSrv = &http.Server{Handler: b.httpHandler(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 2 * time.Minute, MaxHeaderBytes: 64 << 10}
		b.run(func() { _ = b.httpSrv.Serve(b.httpLn) })
	}
	b.run(b.acceptLoop)
	b.log.Info("broker started", "listen", b.listener.Addr().String(), "http", cfg.HTTP, "data", cfg.DataDir, "fsync", string(cfg.Fsync), "cluster", b.brokerIDs)
	return b, nil
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func lockDir(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0o640)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("data directory %s is in use by another process", dir)
	}
	return f, nil
}

func (b *Broker) run(f func()) {
	b.wg.Add(1)
	go func() { defer b.wg.Done(); f() }()
}

func (b *Broker) partitionsDir() string { return filepath.Join(b.cfg.DataDir, "partitions") }

func (b *Broker) openInternal(topic uint64, p int32, name string, sm stateMachine) (*fsm, error) {
	dir := filepath.Join(b.partitionsDir(), fmt.Sprintf("%d-%s-%d", topic, name, p))
	f, err := newFSM(b, fmt.Sprintf("%s-%d", name, p), dir, sm)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	f.r, err = b.node.Add(replication.GroupID{Topic: topic, Partition: p}, dir, b.brokerIDs,
		storage.Options{SegmentBytes: 4 << 20, Logf: b.logf}, f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	b.run(func() { f.run(b.ctx) })
	return f, nil
}

func (b *Broker) logf(f string, a ...any) { b.log.Warn(fmt.Sprintf(f, a...)) }

// reconcileLoop opens and removes local replicas so they match the metadata.
func (b *Broker) reconcileLoop() {
	swept := false
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-b.reconcileCh:
			b.reconcile()
		case <-time.After(2 * time.Second):
			if !swept && b.metaFSM.r.LeaderID() != 0 {
				b.metaFSM.mu.Lock()
				caughtUp := b.metaFSM.applied == b.metaFSM.r.HW() && b.metaFSM.applied > 0
				b.metaFSM.mu.Unlock()
				if caughtUp {
					b.sweep()
					swept = true
				}
			}
		}
	}
}

func (b *Broker) reconcile() {
	topics, _ := b.meta.all()
	want := map[replication.GroupID]bool{}
	for _, t := range topics {
		for p, voters := range t.Assignments {
			if !slices.Contains(voters, b.cfg.ID) {
				continue
			}
			id := replication.GroupID{Topic: t.ID, Partition: int32(p)}
			want[id] = true
			if b.node.Get(id) != nil {
				continue
			}
			dir := filepath.Join(b.partitionsDir(), t.dirName(int32(p)))
			if _, err := b.node.Add(id, dir, voters, storage.Options{SegmentBytes: t.SegmentBytes, Logf: b.logf}, nil); err != nil {
				b.log.Error("cannot open partition", "topic", t.Name, "partition", p, "err", err)
			}
		}
	}
	for _, id := range b.node.IDs() {
		if id.Topic >= firstTopicID && !want[id] {
			if err := b.node.Remove(id); err != nil {
				b.log.Error("cannot remove partition", "partition", id.String(), "err", err)
			}
		}
	}
}

// sweep deletes directories left over from a crash during topic deletion. Topic
// IDs are never reused, so a directory whose ID was allocated but no longer
// exists in committed metadata is garbage.
func (b *Broker) sweep() {
	topics, _ := b.meta.all()
	live := map[uint64]bool{}
	for _, t := range topics {
		live[t.ID] = true
	}
	next := b.meta.nextID()
	ents, err := os.ReadDir(b.partitionsDir())
	if err != nil {
		return
	}
	for _, e := range ents {
		idStr, _, _ := strings.Cut(e.Name(), "-")
		id, err := strconv.ParseUint(idStr, 10, 64)
		if err != nil || id < firstTopicID || id >= next || live[id] {
			continue
		}
		b.log.Info("removing data of a deleted topic", "dir", e.Name())
		if err := os.RemoveAll(filepath.Join(b.partitionsDir(), e.Name())); err != nil {
			b.log.Error("cannot remove directory", "dir", e.Name(), "err", err)
		}
	}
}

func (b *Broker) retentionLoop() {
	t := time.NewTicker(b.cfg.RetentionEvery)
	defer t.Stop()
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-t.C:
		}
		topics, _ := b.meta.all()
		for _, tp := range topics {
			r := storage.Retention{MaxAgeMs: max(tp.RetentionMs, 0), MaxBytes: max(tp.RetentionBytes, 0)}
			for p := range tp.Assignments {
				rep := b.node.Get(replication.GroupID{Topic: tp.ID, Partition: int32(p)})
				if rep == nil {
					continue
				}
				n, err := rep.Log().ApplyRetention(r, time.Now().UnixMilli(), rep.HW())
				if err != nil && !errors.Is(err, storage.ErrClosed) {
					b.log.Error("retention failed", "topic", tp.Name, "partition", p, "err", err)
				}
				b.metrics.segmentsDeleted.Add(int64(n))
			}
		}
	}
}

func (b *Broker) replica(t *Topic, p int32) *replication.Replica {
	return b.node.Get(replication.GroupID{Topic: t.ID, Partition: p})
}

// partitionLeader finds who leads a partition. If this broker holds a replica it
// knows; otherwise it asks the replicas.
func (b *Broker) partitionLeader(ctx context.Context, t *Topic, p int32) int32 {
	if r := b.replica(t, p); r != nil {
		return r.LeaderID()
	}
	return b.remoteLeader(ctx, t, p)
}

func (b *Broker) leaderOf(ctx context.Context, t *Topic, p int32) func() int32 {
	return func() int32 { return b.partitionLeader(ctx, t, p) }
}

// Addr is the bound TCP address.
func (b *Broker) Addr() string { return b.listener.Addr().String() }

// HTTPAddr is the bound HTTP address.
func (b *Broker) HTTPAddr() string {
	if b.httpLn == nil {
		return ""
	}
	return b.httpLn.Addr().String()
}

// Shutdown hands leadership to other brokers where possible, then closes. A
// planned restart therefore does not wait for election timeouts.
func (b *Broker) Shutdown(ctx context.Context) error {
	if len(b.brokerIDs) > 1 && b.node != nil {
		var wg sync.WaitGroup
		sem := make(chan struct{}, 8)
		for _, id := range b.node.IDs() {
			r := b.node.Get(id)
			if r == nil {
				continue
			}
			st := r.Status()
			i := slices.IndexFunc(st.Peers, func(p replication.PeerStatus) bool { return p.InSync })
			if st.Role != "leader" || i < 0 {
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				if err := r.Transfer(ctx, st.Peers[i].ID); err != nil {
					b.log.Info("leadership transfer failed; peers will elect", "partition", id.String(), "err", err)
				}
			}()
		}
		wg.Wait()
	}
	return b.Close()
}

// Close stops the broker and flushes all logs.
func (b *Broker) Close() error {
	b.cancel()
	if b.listener != nil {
		b.listener.Close()
	}
	if b.httpSrv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		if b.httpSrv.Shutdown(ctx) != nil {
			b.httpSrv.Close()
		}
		cancel()
	}
	b.connMu.Lock()
	for c := range b.conns {
		c.Close()
	}
	b.connMu.Unlock()
	var err error
	if b.node != nil {
		err = b.node.Close()
	}
	for _, p := range b.peers {
		p.control.close()
		p.data.close()
	}
	b.wg.Wait()
	if b.lock != nil {
		b.lock.Close()
	}
	b.log.Info("broker stopped")
	return err
}
