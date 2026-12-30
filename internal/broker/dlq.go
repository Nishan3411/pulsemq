package broker

import (
	"context"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Nishan3411/pulsemq/internal/delivery"
	"github.com/Nishan3411/pulsemq/internal/proto"
	"github.com/Nishan3411/pulsemq/internal/record"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

// Headers added to a dead-lettered record. The record's own key, value and
// headers are kept.
const (
	dlqSuffix      = ".dlq"
	hdrDLQPart     = "pulse-dlq-partition"
	hdrDLQOffset   = "pulse-dlq-offset"
	hdrDLQAttempts = "pulse-dlq-attempts"
	hdrDLQReason   = "pulse-dlq-reason"
	hdrDLQTime     = "pulse-dlq-time"
	hdrRedriven    = "pulse-redriven"

	dlqGroupPrefix = "__dlq/"
)

// dlqName finds the dead-letter topic for a group. Topic and group names may
// contain dots, so two pairs can map to the same readable name; the second one,
// like a name that is too long, gets a hash.
func (b *Broker) dlqName(topic, group string) string {
	name := topic + "." + group + dlqSuffix
	t := b.meta.topic(name)
	if len(name) <= 200 && (t == nil || t.DLQ != nil && *t.DLQ == DLQInfo{topic, group}) {
		return name
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(topic + "/" + group))
	return fmt.Sprintf("%.170s-%016x%s", topic+"."+group, h.Sum64(), dlqSuffix)
}

// ensureDLQ creates the dead-letter topic on the controller if needed.
func (b *Broker) ensureDLQ(ctx context.Context, topic, group string) (string, error) {
	name := b.dlqName(topic, group)
	if b.meta.topic(name) != nil {
		return name, nil
	}
	src, err := b.topicOrErr(topic)
	if err != nil {
		return "", err
	}
	q := &proto.CreateTopic{Name: name, Partitions: 1, ReplicationFactor: int32(len(src.Assignments[0])),
		RetentionMs: (14 * 24 * time.Hour).Milliseconds(), RetentionBytes: -1}
	_, err = b.createTopic(ctx, q, &DLQInfo{topic, group})
	if err != nil && wire.CodeOf(err) != wire.CodeTopicExists {
		return "", err
	}
	return name, nil
}

// deadLetter moves one record to the dead-letter queue. The group's position
// moves past the record only after the copy is committed, so a crash in between
// can duplicate a dead letter but never lose one.
func (p *groupPart) deadLetter(d delivery.Dead) {
	g, b := p.g, p.g.c.b
	ctx, cancel := context.WithTimeout(g.c.ctx, produceTimeout)
	defer cancel()
	err := b.writeDeadLetter(ctx, p.tp, g.name, d)
	if err != nil {
		b.log.Warn("dead-lettering failed; will retry", "group", g.name, "topic", p.tp.Topic, "partition", p.tp.Partition, "offset", d.Record.Offset, "err", err)
		select {
		case <-time.After(500 * time.Millisecond):
		case <-g.c.ctx.Done():
		}
	} else {
		b.metrics.group(g.name).deadLettered.Add(1)
		b.log.Warn("record dead-lettered", "group", g.name, "topic", p.tp.Topic, "partition", p.tp.Partition, "offset", d.Record.Offset, "attempts", d.Attempts, "reason", d.Reason)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	p.win.DeadDone(d.Record.Offset, err == nil, time.Now())
	if g.parts[p.tp] != p { // the last member left meanwhile
		if err == nil {
			g.persistClosed(p)
		}
		return
	}
	if err == nil {
		_, _ = g.persist(p)
	}
	g.settled(p)
	g.wakeAll()
}

func (b *Broker) writeDeadLetter(ctx context.Context, tp proto.TopicPartition, group string, d delivery.Dead) error {
	var name string
	if err := b.adminCall(ctx, b.metaFSM.r.LeaderID, "dlq.ensure", DLQInfo{tp.Topic, group}, &name); err != nil {
		return err
	}
	b.waitLeaders(ctx, name) // it may have been created a moment ago
	t := b.meta.topic(name)
	if t == nil {
		return errNotReady("dead-letter topic is not known here yet")
	}
	r := d.Record
	r.Headers = append(slices.Clone(stripHeaders(r.Headers)),
		record.Header{Key: hdrDLQPart, Value: strconv.AppendInt(nil, int64(tp.Partition), 10)},
		record.Header{Key: hdrDLQOffset, Value: strconv.AppendInt(nil, r.Offset, 10)},
		record.Header{Key: hdrDLQAttempts, Value: strconv.AppendInt(nil, int64(d.Attempts), 10)},
		record.Header{Key: hdrDLQReason, Value: []byte(d.Reason)},
		record.Header{Key: hdrDLQTime, Value: strconv.AppendInt(nil, time.Now().UnixMilli(), 10)})
	_, err := b.store(ctx, t, &proto.Produce{Topic: name, Partition: 0, Acks: proto.AcksQuorum, Records: []record.Record{r}}, false)
	return err
}

// stripHeaders removes broker headers except the redrive count.
func stripHeaders(hs []record.Header) []record.Header {
	var out []record.Header
	for _, h := range hs {
		if !strings.HasPrefix(h.Key, headerPrefix) || h.Key == hdrRedriven {
			out = append(out, h)
		}
	}
	return out
}

// dlqQueue tracks which records of a dead-letter topic are still unresolved.
// Its position is stored like a consumer group's, under a reserved name.
type dlqQueue struct {
	c     *coordinator
	topic *Topic

	mu      sync.Mutex
	loaded  bool
	done    delivery.Position // persisted state at load time
	scanned int64
	pending []int64
}

func (c *coordinator) dlq(name string) (*dlqQueue, error) {
	t, err := c.b.topicOrErr(name)
	if err != nil {
		return nil, err
	}
	if t.DLQ == nil {
		return nil, badRequest("%q is not a dead-letter queue", name)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	q := c.dlqs[name]
	if q == nil || q.topic.ID != t.ID {
		q = &dlqQueue{c: c, topic: t}
		c.dlqs[name] = q
	}
	return q, nil
}

// refresh reads records added since the last call. Callers hold q.mu.
func (q *dlqQueue) refresh(ctx context.Context) error {
	if !q.loaded {
		if err := q.c.s.f.barrier(ctx); err != nil {
			return err
		}
		q.scanned, q.pending, q.done = 0, nil, delivery.Position{}
		if s, ok := q.c.s.sm.get(dlqGroupPrefix + q.topic.Name); ok {
			if p := s.Positions[posKey(q.topic.Name, 0)]; p != nil && p.TopicID == q.topic.ID {
				q.done, q.scanned = p.Pos, p.Pos.Committed
			}
		}
		q.loaded = true
	}
	for {
		f, err := q.c.b.fetch(ctx, &proto.Fetch{Topic: q.topic.Name, Partition: 0, Offset: q.scanned, MaxBytes: maxFetchBytes, TopicID: q.topic.ID}, false)
		if err != nil {
			return err
		}
		for _, r := range f.Records {
			i, _ := slices.BinarySearchFunc(q.done.Done, r.Offset, func(d [2]int64, off int64) int {
				if d[1] <= off {
					return -1
				}
				return 1
			})
			if i < len(q.done.Done) && q.done.Done[i][0] <= r.Offset {
				continue
			}
			q.pending = append(q.pending, r.Offset)
		}
		i, _ := slices.BinarySearch(q.pending, f.Start)
		q.pending = q.pending[i:] // deleted by retention
		if f.Next == q.scanned {
			return nil
		}
		q.scanned = f.Next
	}
}

// save persists the set of resolved records and waits for the commit.
func (q *dlqQueue) save(ctx context.Context) error {
	pos := delivery.Position{Committed: q.scanned}
	if len(q.pending) > 0 {
		pos.Committed = q.pending[0]
	}
	at := pos.Committed
	for _, off := range q.pending {
		if off > at {
			pos.Done = append(pos.Done, [2]int64{at, off})
		}
		at = off + 1
	}
	if q.scanned > at {
		pos.Done = append(pos.Done, [2]int64{at, q.scanned})
	}
	wait, err := q.c.s.f.append(q.c.term, groupCmd{Op: "position", Group: dlqGroupPrefix + q.topic.Name,
		Pos: &savedPosition{q.topic.Name, q.topic.ID, 0, pos}})
	if err != nil {
		return err
	}
	return wait(ctx)
}

func (q *dlqQueue) count(ctx context.Context) (int, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	err := q.refresh(ctx)
	return len(q.pending), err
}

func (q *dlqQueue) read(ctx context.Context, off int64) (*record.Record, error) {
	f, err := q.c.b.fetch(ctx, &proto.Fetch{Topic: q.topic.Name, Partition: 0, Offset: off, MaxBytes: 1, TopicID: q.topic.ID}, false)
	if err != nil {
		return nil, err
	}
	if len(f.Records) == 0 || f.Records[0].Offset != off {
		return nil, wire.Errf(wire.CodeOffsetRange, "dead letter %d no longer exists", off)
	}
	return &f.Records[0], nil
}

// DeadLetter is a dead-lettered record as shown to operators.
type DeadLetter struct {
	Offset          int64       `json:"offset"`
	SourcePartition int32       `json:"sourcePartition"`
	SourceOffset    int64       `json:"sourceOffset"`
	Attempts        int         `json:"attempts"`
	Reason          string      `json:"reason"`
	FailedAt        int64       `json:"failedAt"`
	Redriven        int         `json:"redriven"`
	Message         MessageJSON `json:"message"`
}

func toDeadLetter(r *record.Record) DeadLetter {
	num := func(k string) int64 {
		v, _ := r.Header(k)
		n, _ := strconv.ParseInt(string(v), 10, 64)
		return n
	}
	why, _ := r.Header(hdrDLQReason)
	d := DeadLetter{Offset: r.Offset, SourcePartition: int32(num(hdrDLQPart)), SourceOffset: num(hdrDLQOffset),
		Attempts: int(num(hdrDLQAttempts)), Reason: string(why), FailedAt: num(hdrDLQTime), Redriven: int(num(hdrRedriven))}
	clean := *r
	clean.Headers = nil
	for _, h := range r.Headers {
		if !strings.HasPrefix(h.Key, headerPrefix) {
			clean.Headers = append(clean.Headers, h)
		}
	}
	d.Message = messageJSON(&clean, d.SourcePartition)
	return d
}

func (q *dlqQueue) list(ctx context.Context, from int64, limit int) ([]DeadLetter, int, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.refresh(ctx); err != nil {
		return nil, 0, err
	}
	out := []DeadLetter{}
	i, _ := slices.BinarySearch(q.pending, from)
	for _, off := range q.pending[i:min(len(q.pending), i+limit)] {
		r, err := q.read(ctx, off)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, toDeadLetter(r))
	}
	return out, len(q.pending), nil
}

const redriveBatch = 100

// resolve removes dead letters, publishing them to their source topic first if
// redrive is set. A crash between publishing and saving repeats up to
// redriveBatch records; it never drops one.
func (q *dlqQueue) resolve(ctx context.Context, offsets []int64, all, redrive bool) (int, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.refresh(ctx); err != nil {
		return 0, err
	}
	if all {
		offsets = slices.Clone(q.pending)
	}
	slices.Sort(offsets)
	offsets = slices.Compact(offsets)
	for _, off := range offsets {
		if _, ok := slices.BinarySearch(q.pending, off); !ok {
			return 0, wire.Errf(wire.CodeOffsetRange, "dead letter %d does not exist or was already resolved", off)
		}
	}
	src := q.c.b.meta.topic(q.topic.DLQ.Topic)
	if redrive && src == nil {
		return 0, errUnknownTopic(q.topic.DLQ.Topic)
	}
	done := 0
	for chunk := range slices.Chunk(offsets, redriveBatch) {
		if redrive {
			byPart := map[int32][]record.Record{}
			for _, off := range chunk {
				r, err := q.read(ctx, off)
				if err != nil {
					return done, err
				}
				info := toDeadLetter(r)
				out := *r
				out.Headers = nil
				for _, h := range stripHeaders(r.Headers) {
					if h.Key != hdrRedriven {
						out.Headers = append(out.Headers, h)
					}
				}
				out.Headers = append(out.Headers, record.Header{Key: targetHeader, Value: []byte(q.topic.DLQ.Group)},
					record.Header{Key: hdrRedriven, Value: strconv.AppendInt(nil, int64(info.Redriven+1), 10)})
				p := min(info.SourcePartition, src.partitions()-1)
				byPart[p] = append(byPart[p], out)
			}
			for p, recs := range byPart {
				if _, err := q.c.b.store(ctx, src, &proto.Produce{Topic: src.Name, Partition: p, Acks: proto.AcksQuorum, Records: recs}, false); err != nil {
					return done, err
				}
			}
		}
		q.pending = slices.DeleteFunc(q.pending, func(off int64) bool { _, ok := slices.BinarySearch(chunk, off); return ok })
		if err := q.save(ctx); err != nil {
			q.loaded = false // re-read the committed truth next time
			return done, err
		}
		done += len(chunk)
	}
	return done, nil
}
