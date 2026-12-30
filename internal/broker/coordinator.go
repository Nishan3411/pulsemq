package broker

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Nishan3411/pulsemq/internal/delivery"
	"github.com/Nishan3411/pulsemq/internal/proto"
	"github.com/Nishan3411/pulsemq/internal/record"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

const (
	windowRecords = 2000    // records in memory per group and partition
	windowBytes   = 8 << 20 // likewise, in bytes
	pumpBytes     = 512 << 10
	tickEvery     = 25 * time.Millisecond

	defaultSession = 10 * time.Second
	minSession     = 500 * time.Millisecond
	maxSession     = 5 * time.Minute

	// targetHeader restricts a record to one group. Redriving a dead letter
	// writes it back to its topic with this header, so groups that processed the
	// original are not given it a second time.
	targetHeader = "pulse-target-group"
)

// shard is one partition of the internal groups topic. Its leader coordinates
// the groups that hash to it.
type shard struct {
	b     *Broker
	index int
	sm    *groupSM
	f     *fsm

	mu  sync.Mutex
	cur *coordinator
}

func (b *Broker) shardFor(group string) *shard {
	return b.shards[partitionFor([]byte(group), groupShards)]
}

// coordinator returns the coordinator for the present leadership term.
func (s *shard) coordinator(ctx context.Context) (*coordinator, error) {
	term, err := s.f.waitLeading(ctx)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cur != nil && s.cur.term == term {
		return s.cur, nil
	}
	if s.cur != nil {
		if s.cur.term > term {
			return nil, errNotLeader()
		}
		s.cur.stop()
	}
	c := &coordinator{b: s.b, s: s, term: term, groups: map[string]*group{}, dlqs: map[string]*dlqQueue{}}
	c.ctx, c.cancel = context.WithCancel(s.b.ctx)
	c.tags.Store(uint64(term) << 40) // tags of different terms never collide
	s.cur = c
	return c, nil
}

// onCoordinator runs fn on the broker that coordinates group.
func (b *Broker) onCoordinator(ctx context.Context, group string, fwd bool, api wire.API, payload func() []byte, fn func(*coordinator) ([]byte, error)) ([]byte, error) {
	s := b.shardFor(group)
	return b.route(ctx, s.f.r.LeaderID, fwd, api, payload, func() ([]byte, error) {
		c, err := s.coordinator(ctx)
		if err != nil {
			return nil, err
		}
		return fn(c)
	})
}

// coordinatorLoop drives timeouts and retires coordinators whose term ended.
func (b *Broker) coordinatorLoop() {
	t := time.NewTicker(tickEvery)
	defer t.Stop()
	for {
		select {
		case <-b.ctx.Done():
			return
		case now := <-t.C:
			for _, s := range b.shards {
				s.mu.Lock()
				c := s.cur
				if c != nil {
					if term, ok := s.f.leading(); !ok || term != c.term {
						c.stop()
						s.cur, c = nil, nil
					}
				}
				s.mu.Unlock()
				if c != nil {
					c.tick(now)
				}
			}
		}
	}
}

// coordinator owns the live state of its groups for one leadership term:
// members, assignments and in-flight deliveries. Everything here can be lost;
// what must survive is written to the groups topic before it is confirmed.
type coordinator struct {
	b      *Broker
	s      *shard
	term   uint32
	ctx    context.Context
	cancel context.CancelFunc
	tags   atomic.Uint64

	mu     sync.Mutex
	groups map[string]*group
	closes int // groups closed so far
	dlqs   map[string]*dlqQueue
}

func (c *coordinator) stop() { c.cancel() }

type member struct {
	id       string
	topics   []string
	session  time.Duration
	lastSeen time.Time
	joined   time.Time
	cursor   int // rotates the partition a poll starts with
	polling  int // long polls in progress; a waiting member is alive
}

type group struct {
	c    *coordinator
	name string

	mu          sync.Mutex
	closed      bool
	closedAt    int // coordinator.closes right after closing
	cfg         delivery.Config
	members     map[string]*member
	generation  uint32
	parts       map[proto.TopicPartition]*groupPart
	saved       map[string]*savedPosition // last known positions of closed parts
	metaVersion uint64
	changed     chan struct{} // closed and replaced when there may be something to deliver
	lastFlush   time.Time
}

type groupPart struct {
	g      *group
	tp     proto.TopicPartition
	topic  *Topic
	cancel context.CancelFunc

	// Guarded by g.mu.
	win   *delivery.Window // nil until the starting position is known
	owner string           // ordered mode: the only member that receives records
	heir  string           // takes over once the owner has nothing in flight
	room  chan struct{}    // signals the pump that the window has space
	dirty bool             // committed moved without being persisted
}

func (g *group) wakeAll() {
	close(g.changed)
	g.changed = make(chan struct{})
}

func (c *coordinator) lookup(name string) *group {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.groups[name]
}

func errUnknownMember() error {
	return wire.Errf(wire.CodeUnknownMember, "member is not in the group (expired, or the coordinator moved); join again")
}

// locked returns the group locked, with the member marked as alive.
func (c *coordinator) locked(name, id string) (*group, *member, error) {
	g := c.lookup(name)
	if g == nil {
		return nil, nil, errUnknownMember()
	}
	g.mu.Lock()
	m := g.members[id]
	if m == nil || c.ctx.Err() != nil {
		g.mu.Unlock()
		return nil, nil, errUnknownMember()
	}
	m.lastSeen = time.Now()
	return g, m, nil
}

func mergeConfig(base delivery.Config, q *proto.Join) (delivery.Config, error) {
	switch delivery.Mode(q.Mode) {
	case "":
	case delivery.Ordered, delivery.Shared:
		base.Mode = delivery.Mode(q.Mode)
	default:
		return base, badRequest("mode must be %q or %q", delivery.Ordered, delivery.Shared)
	}
	switch q.Start {
	case "":
	case "earliest", "latest":
		base.Start = q.Start
	default:
		return base, badRequest("start must be \"earliest\" or \"latest\"")
	}
	if q.MaxAttempts < -1 || q.AckTimeoutMs < 0 || q.BackoffInitialMs < 0 || q.BackoffMaxMs < 0 {
		return base, badRequest("negative delivery settings")
	}
	if q.MaxAttempts != 0 {
		base.MaxAttempts = int(max(q.MaxAttempts, 0)) // -1 on the wire is unlimited, stored as 0
	}
	const day = 24 * 60 * 60 * 1000
	set := func(p *int64, v, lo int64) {
		if v != 0 {
			*p = min(max(v, lo), day)
		}
	}
	set(&base.AckTimeoutMs, q.AckTimeoutMs, 100)
	set(&base.BackoffInitialMs, q.BackoffInitialMs, 1)
	set(&base.BackoffMaxMs, q.BackoffMaxMs, 1)
	if q.BackoffPermille != 0 {
		if q.BackoffPermille < 1000 || q.BackoffPermille > 100000 {
			return base, badRequest("the backoff factor must be between 1 and 100")
		}
		base.BackoffFactor = float64(q.BackoffPermille) / 1000
	}
	base.BackoffMaxMs = max(base.BackoffMaxMs, base.BackoffInitialMs)
	return base, nil
}

func (c *coordinator) join(ctx context.Context, q *proto.Join) (*proto.Membership, error) {
	if len(q.Topics) == 0 || len(q.Topics) > 100 {
		return nil, badRequest("subscribe to between 1 and 100 topics")
	}
	if len(q.ClientID) > 200 {
		return nil, badRequest("the client ID is longer than 200 bytes")
	}
	topics := slices.Compact(slices.Sorted(slices.Values(q.Topics)))
	for _, name := range topics {
		t, err := c.b.topicOrErr(name)
		if err != nil {
			return nil, err
		}
		if t.DLQ != nil {
			return nil, badRequest("%q is a dead-letter queue; inspect it with the dlq operations and redrive it instead of consuming it", name)
		}
	}
	for {
		g, isNew, err := c.open(ctx, q.Group)
		if err != nil {
			return nil, err
		}
		g.mu.Lock()
		if g.closed {
			g.mu.Unlock()
			continue
		}
		res, wait, err := g.join(q, topics, isNew)
		g.mu.Unlock()
		if err != nil {
			return nil, err
		}
		if wait != nil {
			if err := wait(ctx); err != nil {
				return nil, err
			}
		}
		return res, nil
	}
}

// open returns the live group, loading it from its durable state if it has no
// members at the moment.
func (c *coordinator) open(ctx context.Context, name string) (g *group, isNew bool, err error) {
	for {
		c.mu.Lock()
		g, closes := c.groups[name], c.closes
		c.mu.Unlock()
		if g != nil {
			return g, false, nil
		}
		// The previous members may have written positions that are not applied yet.
		if err := c.s.f.barrier(ctx); err != nil {
			return nil, false, err
		}
		saved, exists := c.s.sm.get(name)
		if !exists {
			saved.Config = delivery.DefaultConfig()
			saved.Positions = map[string]*savedPosition{}
		}
		c.mu.Lock()
		if c.ctx.Err() != nil {
			c.mu.Unlock()
			return nil, false, errNotLeader()
		}
		if c.groups[name] == nil && c.closes == closes {
			g = &group{c: c, name: name, cfg: saved.Config, saved: saved.Positions, members: map[string]*member{},
				parts: map[proto.TopicPartition]*groupPart{}, changed: make(chan struct{})}
			c.groups[name] = g
			c.mu.Unlock()
			return g, !exists, nil
		}
		c.mu.Unlock()
	}
}

func (g *group) join(q *proto.Join, topics []string, isNew bool) (*proto.Membership, func(context.Context) error, error) {
	cfg, err := mergeConfig(g.cfg, q)
	if err != nil {
		return nil, nil, err
	}
	if cfg.Mode != g.cfg.Mode && len(g.members) > 0 {
		return nil, nil, wire.Errf(wire.CodeConflict, "group %q is running in %s mode; all members must leave before the mode can change", g.name, g.cfg.Mode)
	}
	var wait func(context.Context) error
	if isNew || cfg != g.cfg {
		if wait, err = g.c.s.f.append(g.c.term, groupCmd{Op: "config", Group: g.name, Config: &cfg}); err != nil {
			return nil, nil, err
		}
		g.cfg = cfg
		for _, p := range g.parts {
			if p.win != nil {
				p.win.SetConfig(cfg)
			}
		}
	}
	session := time.Duration(q.SessionTimeoutMs) * time.Millisecond
	if session == 0 {
		session = defaultSession
	}
	var id [8]byte
	_, _ = rand.Read(id[:])
	now := time.Now()
	m := &member{id: cmp.Or(q.ClientID, "consumer") + "-" + hex.EncodeToString(id[:]), topics: topics, lastSeen: now, joined: now,
		session: min(max(session, minSession), maxSession)}
	g.members[m.id] = m
	g.c.b.log.Info("member joined", "group", g.name, "member", m.id, "members", len(g.members))
	g.rebalance()
	return g.membership(m), wait, nil
}

func (g *group) membership(m *member) *proto.Membership {
	res := &proto.Membership{Member: m.id, Generation: g.generation, SessionTimeoutMs: uint32(m.session.Milliseconds()), Assigned: []proto.TopicPartition{}}
	for tp, p := range g.parts {
		if (g.cfg.Mode == delivery.Shared && slices.Contains(m.topics, tp.Topic)) || (p.owner == m.id && p.heir == "") || p.heir == m.id {
			res.Assigned = append(res.Assigned, tp)
		}
	}
	slices.SortFunc(res.Assigned, func(a, b proto.TopicPartition) int {
		return cmp.Or(cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
	})
	return res
}

func (c *coordinator) heartbeat(name, id string) (*proto.Membership, error) {
	g, m, err := c.locked(name, id)
	if err != nil {
		return nil, err
	}
	defer g.mu.Unlock()
	return g.membership(m), nil
}

func (c *coordinator) leave(name, id string) error {
	g, _, err := c.locked(name, id)
	if err != nil {
		return err
	}
	defer g.mu.Unlock()
	g.drop(id, false, time.Now())
	c.b.log.Info("member left", "group", name, "member", id, "members", len(g.members))
	return nil
}

// drop removes a member and gives its work to the others.
func (g *group) drop(id string, crashed bool, now time.Time) {
	var touched []*groupPart
	for _, p := range g.parts {
		if p.win != nil && p.win.Release(id, crashed, now) > 0 && crashed {
			touched = append(touched, p) // failures were counted
		}
	}
	delete(g.members, id)
	_, _ = g.persist(touched...) // losing this forgets a failed attempt, not a record
	g.rebalance()
}

// rebalance recomputes which partitions the group consumes and who owns them.
// A partition whose owner still has deliveries in flight changes hands only
// once those are settled or time out, so a planned rebalance neither repeats
// nor reorders work.
func (g *group) rebalance() {
	g.generation++
	eligible := map[string][]string{}
	for id, m := range g.members {
		for _, t := range m.topics {
			eligible[t] = append(eligible[t], id)
		}
	}
	_, g.metaVersion = g.c.b.meta.all()
	var all []proto.TopicPartition
	live := map[proto.TopicPartition]bool{}
	for name := range eligible {
		t := g.c.b.meta.topic(name)
		if t == nil {
			continue
		}
		for p := int32(0); p < t.partitions(); p++ {
			tp := proto.TopicPartition{Topic: name, Partition: p}
			if gp := g.parts[tp]; gp != nil && gp.topic.ID != t.ID { // deleted and created again
				g.closePart(gp)
			}
			if g.parts[tp] == nil {
				g.openPart(tp, t)
			}
			all = append(all, tp)
			live[tp] = true
		}
	}
	for tp, p := range g.parts {
		if !live[tp] {
			g.closePart(p)
		}
	}
	if g.cfg.Mode == delivery.Ordered {
		current := map[proto.TopicPartition]string{}
		for tp, p := range g.parts {
			current[tp] = cmp.Or(p.heir, p.owner)
		}
		next := balance(all, eligible, current)
		for tp, p := range g.parts {
			switch to := next[tp]; {
			case to == p.owner:
				p.heir = ""
			case p.owner == "" || g.members[p.owner] == nil || p.win == nil || p.win.InFlight() == 0:
				p.owner, p.heir = to, ""
			default:
				p.heir = to
			}
		}
	}
	if len(g.members) == 0 {
		g.closed = true
		g.c.mu.Lock()
		delete(g.c.groups, g.name)
		g.c.closes++
		g.closedAt = g.c.closes
		g.c.mu.Unlock()
	}
	g.wakeAll()
}

func (g *group) openPart(tp proto.TopicPartition, t *Topic) {
	p := &groupPart{g: g, tp: tp, topic: t, room: make(chan struct{}, 1)}
	var ctx context.Context
	ctx, p.cancel = context.WithCancel(g.c.ctx)
	if s := g.saved[posKey(tp.Topic, tp.Partition)]; s != nil && s.TopicID == t.ID {
		p.win = delivery.NewWindow(g.cfg, s.Pos, g.c.nextTag)
	}
	g.parts[tp] = p
	g.c.b.run(func() { p.pump(ctx) })
}

func (g *group) closePart(p *groupPart) {
	if p.win != nil {
		if p.dirty {
			_, _ = g.persist(p) // best effort: it would only repeat skipped records
		}
		g.saved[posKey(p.tp.Topic, p.tp.Partition)] = &savedPosition{p.tp.Topic, p.topic.ID, p.tp.Partition, p.win.Position()}
	}
	p.cancel()
	delete(g.parts, p.tp)
}

func (c *coordinator) nextTag() uint64 { return c.tags.Add(1) }

// persist appends the positions of parts to the groups topic. The returned
// function (nil if there is nothing to do) waits for the commit. Callers hold
// g.mu, so records reach the log in the order the state changed.
func (g *group) persist(parts ...*groupPart) (func(context.Context) error, error) {
	if len(parts) == 0 {
		return nil, nil
	}
	cmds := make([]any, len(parts))
	for i, p := range parts {
		cmds[i] = groupCmd{Op: "position", Group: g.name, Pos: &savedPosition{p.tp.Topic, p.topic.ID, p.tp.Partition, p.win.Position()}}
	}
	wait, err := g.c.s.f.append(g.c.term, cmds...)
	for _, p := range parts {
		p.dirty = err != nil
	}
	return wait, err
}

// persistClosed records progress made after the group closed: a dead letter
// that was being copied when the last consumer left. It gives up if another
// group closed since, because this one may have been reopened in between; then
// the record is dead-lettered a second time.
func (g *group) persistClosed(p *groupPart) {
	c := g.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if !g.closed || c.groups[g.name] != nil || c.closes != g.closedAt {
		return
	}
	if _, err := g.persist(p); err == nil {
		c.closes++ // a join that already read the old position must read again
		g.closedAt = c.closes
	}
}

// settled runs after deliveries of p changed state: it completes a pending
// handover, dispatches dead letters and wakes whoever may proceed.
func (g *group) settled(p *groupPart) {
	if p.heir != "" && p.win.InFlight() == 0 {
		p.owner, p.heir = p.heir, ""
	}
	for _, d := range p.win.TakeDead() {
		g.c.b.run(func() { p.deadLetter(d) })
	}
	signal(p.room)
}

// pump keeps the window of one partition filled from the partition leader.
func (p *groupPart) pump(ctx context.Context) {
	g, b := p.g, p.g.c.b
	pause := func(err error) {
		if ctx.Err() == nil && !wireRetriable(err) {
			b.log.Warn("cannot read partition for group", "group", g.name, "topic", p.tp.Topic, "partition", p.tp.Partition, "err", err)
		}
		select {
		case <-time.After(100 * time.Millisecond):
		case <-ctx.Done():
		}
	}
	for ctx.Err() == nil {
		g.mu.Lock()
		win, start := p.win, g.cfg.Start
		g.mu.Unlock()
		if win == nil { // the group has never committed on this partition
			at, err := b.resolveOffset(ctx, p.topic, p.tp.Partition, start, 0)
			if err != nil {
				pause(err)
				continue
			}
			g.mu.Lock()
			if ctx.Err() == nil {
				p.win = delivery.NewWindow(g.cfg, delivery.Position{Committed: at}, g.c.nextTag)
				// Written down at once: "latest" must keep its meaning if the
				// coordinator moves before the first acknowledgement.
				if _, err := g.persist(p); err != nil {
					p.win = nil
				}
			}
			g.mu.Unlock()
			continue
		}
		g.mu.Lock()
		full := win.Len() >= windowRecords || win.Bytes() >= windowBytes
		next := win.Next()
		g.mu.Unlock()
		if full {
			select {
			case <-p.room:
			case <-ctx.Done():
			}
			continue
		}
		f, err := b.fetch(ctx, &proto.Fetch{Topic: p.tp.Topic, Partition: p.tp.Partition, Offset: next, MaxBytes: pumpBytes, WaitMs: 10000, TopicID: p.topic.ID}, false)
		if err != nil {
			pause(err)
			continue
		}
		if f.Next == next {
			continue
		}
		g.mu.Lock()
		if ctx.Err() == nil {
			if next < f.Start {
				if skipped, ok := win.Jump(f.Start); ok {
					p.dirty = true
					b.metrics.group(g.name).expired.Add(skipped)
					b.log.Warn("group fell behind retention; records were deleted before it read them", "group", g.name, "topic", p.tp.Topic, "partition", p.tp.Partition, "records", skipped)
				}
			} else {
				p.add(f)
			}
			g.wakeAll()
		}
		g.mu.Unlock()
		if next < f.Start && win.Len() > 0 { // must drain before jumping
			pause(errNotReady("draining"))
		}
	}
}

func (p *groupPart) add(f *proto.Fetched) {
	before := p.win.Committed()
	recs, control := f.Records, f.Control
	for p.win.Next() < f.Next {
		switch next := p.win.Next(); {
		case len(control) > 0 && control[0] == next:
			p.win.Add(record.Record{Offset: next}, true)
			control = control[1:]
		case len(recs) > 0 && recs[0].Offset == next:
			target, ok := recs[0].Header(targetHeader)
			p.win.Add(recs[0], ok && string(target) != p.g.name)
			recs = recs[1:]
		default:
			return // cannot happen: the leader returns every offset once
		}
	}
	if p.win.Committed() != before {
		p.dirty = true
	}
}

func (c *coordinator) poll(ctx context.Context, q *proto.Poll) (*proto.Polled, error) {
	limit := int(min(max(q.Max, 1), 10000))
	maxBytes := int(min(max(q.MaxBytes, 1<<10), 16<<20))
	timer := time.NewTimer(min(time.Duration(q.WaitMs)*time.Millisecond, 30*time.Second))
	defer timer.Stop()
	for {
		g, m, err := c.locked(q.Group, q.Member)
		if err != nil {
			return nil, err
		}
		if ctx.Err() != nil { // nobody is left to receive the records
			g.mu.Unlock()
			return nil, wireErr(ctx.Err())
		}
		res := &proto.Polled{Generation: g.generation}
		g.take(m, limit, maxBytes, res)
		if len(res.Deliveries) > 0 {
			g.mu.Unlock()
			c.b.metrics.group(q.Group).delivered.Add(int64(len(res.Deliveries)))
			return res, nil
		}
		changed := g.changed
		m.polling++
		g.mu.Unlock()
		timeout := false
		select {
		case <-changed:
		case <-timer.C:
			timeout = true
		case <-c.ctx.Done():
		case <-ctx.Done():
		}
		g.mu.Lock()
		m.polling--
		m.lastSeen = time.Now()
		g.mu.Unlock()
		if timeout {
			return res, nil
		}
		if c.ctx.Err() != nil {
			return nil, errNotLeader()
		}
	}
}

// pollGroup long-polls through this broker. When the coordinator is elsewhere
// the wait is cut into slices, so that a consumer that vanished stops looking
// alive to the coordinator within a second.
func (b *Broker) pollGroup(ctx context.Context, q *proto.Poll, fwd bool) ([]byte, error) {
	const slice = 1000
	left := q.WaitMs
	for {
		sub := *q
		sub.WaitMs = left
		if !fwd && b.shardFor(q.Group).f.r.LeaderID() != b.cfg.ID {
			sub.WaitMs = min(left, slice)
		}
		var res *proto.Polled
		raw, err := b.onCoordinator(ctx, q.Group, fwd, wire.APIPoll, sub.Encode, func(c *coordinator) (_ []byte, err error) {
			res, err = c.poll(ctx, &sub)
			return nil, err
		})
		if err != nil {
			return nil, err
		}
		if res != nil {
			return res.Encode(), nil
		}
		left -= sub.WaitMs
		if p, err := proto.DecodePolled(raw); err != nil || len(p.Deliveries) > 0 || left == 0 {
			return raw, err
		}
	}
}

func (g *group) take(m *member, limit, maxBytes int, res *proto.Polled) {
	var mine []*groupPart
	for _, p := range g.parts {
		if p.win == nil {
			continue
		}
		if g.cfg.Mode == delivery.Shared && slices.Contains(m.topics, p.tp.Topic) || g.cfg.Mode == delivery.Ordered && p.owner == m.id && p.heir == "" {
			mine = append(mine, p)
		}
	}
	if len(mine) == 0 {
		return
	}
	slices.SortFunc(mine, func(a, b *groupPart) int {
		return cmp.Or(cmp.Compare(a.tp.Topic, b.tp.Topic), cmp.Compare(a.tp.Partition, b.tp.Partition))
	})
	m.cursor++
	now := time.Now()
	for i := range mine {
		p := mine[(m.cursor+i)%len(mine)]
		// Each partition gets a fair share of what is left, the last one all of it.
		share := (limit - len(res.Deliveries) + len(mine) - i - 1) / (len(mine) - i)
		if share == 0 || maxBytes <= 0 {
			break
		}
		for _, d := range p.win.Take(m.id, share, maxBytes, now) {
			maxBytes -= d.Record.Size()
			res.Deliveries = append(res.Deliveries, proto.Delivery{Topic: p.tp.Topic, Partition: p.tp.Partition, Tag: d.Tag, Attempt: uint32(d.Attempt), Record: d.Record})
		}
	}
}

// settle applies acknowledgements. It answers only after the new positions are
// committed, so an acknowledged record is not delivered again after a failover.
func (c *coordinator) settle(ctx context.Context, q *proto.Settle) (*proto.Settled, error) {
	res := &proto.Settled{OK: make([]bool, len(q.Items))}
	g := c.lookup(q.Group)
	if g == nil {
		return res, nil
	}
	now := time.Now()
	gm := c.b.metrics.group(q.Group)
	g.mu.Lock()
	if m := g.members[q.Member]; m != nil {
		m.lastSeen = now
	}
	touched := map[*groupPart]bool{}
	for i, it := range q.Items {
		p := g.parts[proto.TopicPartition{Topic: it.Topic, Partition: it.Partition}]
		if p == nil || p.win == nil {
			continue
		}
		reason := strings.ToValidUTF8(it.Reason[:min(len(it.Reason), 1000)], "")
		ok, persist := false, true
		switch it.Action {
		case proto.ActionAck:
			if ok = p.win.Ack(it.Offset, it.Tag, now); ok {
				gm.acked.Add(1)
			}
		case proto.ActionNack:
			delay := time.Duration(-1)
			if it.DelayMs >= 0 {
				delay = time.Duration(min(it.DelayMs, math.MaxInt32)) * time.Millisecond
			}
			if ok = p.win.Nack(it.Offset, it.Tag, delay, reason, now); ok {
				gm.nacked.Add(1)
			}
		case proto.ActionReject:
			if ok = p.win.Reject(it.Offset, it.Tag, reason); ok {
				gm.nacked.Add(1)
			}
		case proto.ActionExtend:
			ok = p.win.Extend(it.Offset, it.Tag, time.Duration(min(max(it.DelayMs, 0), math.MaxInt32))*time.Millisecond, now)
			persist = false
		default:
			g.mu.Unlock()
			return nil, badRequest("unknown settlement action %d", it.Action)
		}
		res.OK[i] = ok
		if ok && persist {
			touched[p] = true
		} else if !ok {
			gm.stale.Add(1)
		}
	}
	parts := make([]*groupPart, 0, len(touched))
	for p := range touched {
		parts = append(parts, p)
	}
	wait, err := g.persist(parts...)
	for _, p := range parts {
		g.settled(p)
	}
	if len(parts) > 0 {
		g.wakeAll()
	}
	g.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if wait != nil {
		ctx, cancel := context.WithTimeout(ctx, produceTimeout)
		defer cancel()
		if err := wait(ctx); err != nil {
			return nil, err
		}
	}
	return res, nil
}

// tick handles everything that happens with time: dead sessions, unacknowledged
// deliveries, elapsed backoffs and changed topics.
func (c *coordinator) tick(now time.Time) {
	c.mu.Lock()
	groups := make([]*group, 0, len(c.groups))
	for _, g := range c.groups {
		groups = append(groups, g)
	}
	c.mu.Unlock()
	version := c.b.meta.currentVersion()
	for _, g := range groups {
		g.mu.Lock()
		if !g.closed {
			g.tick(now, version)
		}
		g.mu.Unlock()
	}
}

func (g *group) tick(now time.Time, version uint64) {
	for id, m := range g.members {
		if m.polling == 0 && now.Sub(m.lastSeen) > m.session {
			g.c.b.log.Warn("member expired", "group", g.name, "member", id, "silent", now.Sub(m.lastSeen).Round(time.Millisecond).String())
			g.c.b.metrics.group(g.name).sessionsLost.Add(1)
			g.drop(id, true, now)
		}
	}
	if g.closed {
		return
	}
	if version != g.metaVersion {
		g.rebalance()
	}
	flush := now.Sub(g.lastFlush) > time.Second
	if flush {
		g.lastFlush = now
	}
	wake := false
	var save []*groupPart
	for _, p := range g.parts {
		if p.win == nil {
			continue
		}
		if n := p.win.Expire(now); n > 0 {
			g.c.b.metrics.group(g.name).timeouts.Add(int64(n))
			save = append(save, p)
			wake = true
		} else if p.dirty && flush {
			save = append(save, p)
		}
		wake = p.win.Promote(now) || wake
		g.settled(p)
	}
	_, _ = g.persist(save...)
	if wake {
		g.wakeAll()
	}
}

func wireRetriable(err error) bool {
	c := wire.CodeOf(err)
	return c == wire.CodeNotLeader || c == wire.CodeNotReady || c == wire.CodeTimeout
}
