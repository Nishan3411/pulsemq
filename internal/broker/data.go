package broker

import (
	"context"
	"hash/fnv"
	"strings"
	"sync"
	"time"

	"github.com/Nishan3411/pulsemq/internal/proto"
	"github.com/Nishan3411/pulsemq/internal/record"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

const (
	produceTimeout = 10 * time.Second
	maxFetchBytes  = 8 << 20
	maxBatchCount  = 100000

	// headerPrefix is reserved for headers written by the broker.
	headerPrefix = "pulse-"
)

// partitionFor hashes a key (FNV-1a with a murmur3 finaliser, because the low
// bits of plain FNV are weak). Hashing happens on the broker, so producers in
// every language agree.
func partitionFor(key []byte, n int32) int32 {
	h := fnv.New32a()
	_, _ = h.Write(key)
	return int32(mix(h.Sum32()) % uint32(n))
}

func mix(x uint32) uint32 {
	x ^= x >> 16
	x *= 0x85ebca6b
	x ^= x >> 13
	x *= 0xc2b2ae35
	return x ^ x>>16
}

func (b *Broker) metadata(ctx context.Context, names []string) (*proto.Metadata, error) {
	m := &proto.Metadata{Controller: b.metaFSM.r.LeaderID()}
	for _, id := range b.brokerIDs {
		m.Brokers = append(m.Brokers, proto.BrokerInfo{ID: id, Addr: b.cfg.Peers[id]})
	}
	var topics []*Topic
	if len(names) == 0 {
		topics, _ = b.meta.all()
	}
	for _, n := range names {
		t, err := b.topicOrErr(n)
		if err != nil {
			return nil, err
		}
		topics = append(topics, t)
	}
	for _, t := range topics {
		ti := proto.TopicInfo{Name: t.Name, ID: t.ID}
		for p, voters := range t.Assignments {
			ti.Partitions = append(ti.Partitions, proto.PartitionInfo{Leader: b.partitionLeader(ctx, t, int32(p)), Replicas: voters})
		}
		m.Topics = append(m.Topics, ti)
	}
	return m, nil
}

func (b *Broker) checkRecords(recs []record.Record) error {
	if len(recs) == 0 {
		return badRequest("a batch needs at least one record")
	}
	if len(recs) > maxBatchCount {
		return badRequest("a batch may hold at most %d records", maxBatchCount)
	}
	now := time.Now().UnixMilli()
	for i := range recs {
		r := &recs[i]
		if n := r.Size(); n > b.cfg.MaxMessageBytes {
			return wire.Errf(wire.CodeTooLarge, "record of %d bytes exceeds the limit of %d", n, b.cfg.MaxMessageBytes)
		}
		for _, h := range r.Headers {
			if strings.HasPrefix(h.Key, headerPrefix) {
				return badRequest("header names starting with %q are reserved", headerPrefix)
			}
		}
		if r.Timestamp <= 0 {
			r.Timestamp = now
		}
	}
	return nil
}

// produce validates a client batch, splits it by partition and stores each part
// on that partition's leader.
func (b *Broker) produce(ctx context.Context, q *proto.Produce, fwd bool) ([]proto.Placement, error) {
	t, err := b.topicByID(q.Topic, q.TopicID)
	if err != nil {
		return nil, err
	}
	if !fwd { // a relayed batch was checked by the broker that received it
		if t.DLQ != nil {
			return nil, badRequest("topic %q is a dead-letter queue; it is written only by the broker", t.Name)
		}
		if err := b.checkRecords(q.Records); err != nil {
			return nil, err
		}
	}
	return b.store(ctx, t, q, fwd)
}

func (b *Broker) store(ctx context.Context, t *Topic, q *proto.Produce, fwd bool) ([]proto.Placement, error) {
	if q.Acks != proto.AcksLeader && q.Acks != proto.AcksQuorum {
		return nil, badRequest("acks must be %d (leader) or %d (quorum)", proto.AcksLeader, proto.AcksQuorum)
	}
	ctx, cancel := context.WithTimeout(ctx, produceTimeout)
	defer cancel()
	out := make([]proto.Placement, len(q.Records))
	if q.Partition != proto.AnyPartition {
		if err := t.check(q.Partition); err != nil {
			return nil, err
		}
		base, err := b.storePartition(ctx, t, q, fwd)
		for i := range out {
			out[i] = proto.Placement{Partition: q.Partition, Offset: base + int64(i)}
		}
		return out, err
	}

	n := t.partitions()
	// Records without a key share one partition per batch. It is derived from the
	// producer sequence so that a retried batch lands where the first attempt did.
	sticky := int32(mix(uint32(q.ProducerID)^uint32(q.ProducerID>>32)^uint32(q.Sequence)) % uint32(n))
	if q.ProducerID == 0 {
		sticky = int32(b.roundRobin.Add(1) % uint32(n))
	}
	parts := map[int32][]int{}
	for i := range q.Records {
		p := sticky
		if k := q.Records[i].Key; k != nil {
			p = partitionFor(k, n)
		}
		parts[p] = append(parts[p], i)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	stored := false
	for p, idx := range parts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sub := &proto.Produce{Topic: q.Topic, Partition: p, Acks: q.Acks, ProducerID: q.ProducerID, Sequence: q.Sequence, Records: make([]record.Record, len(idx))}
			for i, j := range idx {
				sub.Records[i] = q.Records[j]
			}
			base, err := b.storePartition(ctx, t, sub, false)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if firstErr == nil || wire.CodeOf(err) == wire.CodeTimeout {
					firstErr = err
				}
				return
			}
			stored = true
			for i, j := range idx {
				out[j] = proto.Placement{Partition: p, Offset: base + int64(i)}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil && stored {
		// NotLeader would claim that nothing was written.
		return nil, wire.Errf(wire.CodeTimeout, "part of the batch was stored; retry with the same producer sequence (%v)", firstErr)
	}
	return out, firstErr
}

// storePartition appends to one partition and returns the first offset.
func (b *Broker) storePartition(ctx context.Context, t *Topic, q *proto.Produce, fwd bool) (int64, error) {
	base := int64(-1)
	exact := *q
	exact.TopicID = t.ID
	raw, err := b.route(ctx, b.leaderOf(ctx, t, q.Partition), fwd, wire.APIProduce, exact.Encode, func() ([]byte, error) {
		r := b.replica(t, q.Partition)
		if r == nil {
			return nil, errNotReady("partition is not open yet")
		}
		batch := record.NewBatch(q.Records, 0, q.ProducerID, q.Sequence, time.Now().UnixMilli())
		a, err := r.Append(batch)
		if err != nil {
			return nil, wireErr(err)
		}
		if int(a.Last-a.Base)+1 != len(q.Records) {
			return nil, badRequest("sequence %d of producer %d was already used for a different batch", q.Sequence, q.ProducerID)
		}
		if err := r.Wait(ctx, a, q.Acks == proto.AcksQuorum); err != nil {
			return nil, unknownOutcome(err)
		}
		if a.Duplicate {
			b.metrics.duplicates.Add(1)
		} else {
			b.metrics.topic(t.Name).produced(len(q.Records), len(batch))
		}
		base = a.Base
		return nil, nil
	})
	if err != nil || base >= 0 {
		return base, err
	}
	ps, err := proto.DecodePlacements(raw)
	if err != nil || len(ps) == 0 {
		return 0, wire.Errf(wire.CodeInternal, "malformed reply from partition leader")
	}
	return ps[0].Offset, nil
}

// fetch reads committed records from the partition leader, waiting up to WaitMs
// if there are none yet. If Offset precedes the retained log, nothing is
// returned and Next points at the first retained offset.
func (b *Broker) fetch(ctx context.Context, q *proto.Fetch, fwd bool) (*proto.Fetched, error) {
	t, err := b.topicByID(q.Topic, q.TopicID)
	if err != nil {
		return nil, err
	}
	if err := t.check(q.Partition); err != nil {
		return nil, err
	}
	var res *proto.Fetched
	exact := *q
	exact.TopicID = t.ID
	raw, err := b.route(ctx, b.leaderOf(ctx, t, q.Partition), fwd, wire.APIFetch, exact.Encode, func() ([]byte, error) {
		res, err = b.fetchLocal(ctx, t, q)
		return nil, err
	})
	if err != nil || res != nil {
		return res, err
	}
	return proto.DecodeFetched(raw)
}

func (b *Broker) fetchLocal(ctx context.Context, t *Topic, q *proto.Fetch) (*proto.Fetched, error) {
	r := b.replica(t, q.Partition)
	if r == nil {
		return nil, errNotReady("partition is not open yet")
	}
	maxBytes := int(min(max(q.MaxBytes, 1), maxFetchBytes))
	ch := make(chan struct{}, 1)
	r.Subscribe(ch)
	defer r.Unsubscribe(ch)
	timer := time.NewTimer(min(time.Duration(q.WaitMs)*time.Millisecond, 30*time.Second))
	defer timer.Stop()
	// A new leader learns what is committed only when the first record of its
	// epoch is. Before that its high watermark may be far too low, and an empty
	// answer would be wrong.
	settled := time.NewTimer(electionPatience)
	defer settled.Stop()
	for {
		lead, _, start := r.LeaderTerm()
		if !lead {
			return nil, errNotLeader()
		}
		if r.HW() > start {
			break
		}
		select {
		case <-ch:
		case <-settled.C:
			return nil, errNotReady("the partition leader is still starting")
		case <-ctx.Done():
			return nil, wireErr(ctx.Err())
		}
	}
	for {
		f := &proto.Fetched{Start: r.Log().Start(), Next: q.Offset}
		if q.Offset < f.Start {
			f.HW, f.Next = r.HW(), f.Start
			return f, nil
		}
		raw, hw, err := r.ReadCommitted(q.Offset, maxBytes)
		if err != nil {
			return nil, wireErr(err)
		}
		f.HW = hw
		batches, err := record.ParseAll(raw)
		if err != nil {
			b.metrics.corruption.Add(1)
			b.log.Error("stored batch is corrupt", "topic", t.Name, "partition", q.Partition, "offset", q.Offset, "err", err)
			return nil, wireErr(err)
		}
		for i := range batches {
			bt := &batches[i]
			if bt.Control() {
				for o := max(bt.BaseOffset, q.Offset); o < bt.NextOffset(); o++ {
					f.Control = append(f.Control, o)
				}
			} else {
				recs, err := bt.Records()
				if err != nil {
					return nil, wireErr(err)
				}
				if skip := q.Offset - bt.BaseOffset; skip > 0 {
					recs = recs[skip:]
				}
				f.Records = append(f.Records, recs...)
			}
			f.Next = bt.NextOffset()
		}
		if f.Next > q.Offset {
			return f, nil
		}
		select {
		case <-ch:
		case <-timer.C:
			return f, nil
		case <-ctx.Done():
			return nil, wireErr(ctx.Err())
		}
	}
}

func (b *Broker) doCreateTopic(ctx context.Context, q *proto.CreateTopic, fwd bool) error {
	_, err := b.route(ctx, b.metaFSM.r.LeaderID, fwd, wire.APICreateTopic, q.Encode, func() ([]byte, error) {
		_, err := b.createTopic(ctx, q, nil)
		return nil, err
	})
	if err != nil || fwd {
		return err
	}
	b.waitLeaders(ctx, q.Name)
	b.waitKnown(ctx, q.Name)
	return nil
}

// waitKnown gives the other brokers a moment to learn about a new topic. If its
// name was used before, one that has not would still take a message for the old
// topic. A broker that is down does not hold this up, one that hangs does so for
// a second.
func (b *Broker) waitKnown(ctx context.Context, name string) {
	t := b.meta.topic(name)
	if t == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for _, id := range b.brokerIDs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for known := false; !known && ctx.Err() == nil; {
				if err := b.adminCall(ctx, fixed(id), "topic.known", offsetRequest{Topic: name, TopicID: t.ID}, &known); err != nil {
					return
				}
				if !known {
					time.Sleep(5 * time.Millisecond)
				}
			}
		}()
	}
	wg.Wait()
}

// waitLeaders gives a new topic a moment to elect its leaders, so the first
// produce after a create usually succeeds without a retry.
func (b *Broker) waitLeaders(ctx context.Context, name string) {
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end) && ctx.Err() == nil; time.Sleep(10 * time.Millisecond) {
		t := b.meta.topic(name)
		if t == nil {
			continue
		}
		ready := true
		for p := range t.Assignments {
			ready = ready && b.partitionLeader(ctx, t, int32(p)) != 0
		}
		if ready {
			return
		}
	}
}

func (b *Broker) doDeleteTopic(ctx context.Context, name string, fwd bool) error {
	var w wire.Writer
	w.Str(name)
	_, err := b.route(ctx, b.metaFSM.r.LeaderID, fwd, wire.APIDeleteTopic, func() []byte { return w.B }, func() ([]byte, error) {
		return nil, b.deleteTopic(ctx, name)
	})
	return err
}
