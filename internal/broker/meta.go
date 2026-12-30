package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Nishan3411/pulsemq/internal/proto"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

// Topic is the replicated description of a topic.
type Topic struct {
	ID             uint64    `json:"id"`
	Name           string    `json:"name"`
	Assignments    [][]int32 `json:"assignments"` // replica brokers per partition
	RetentionMs    int64     `json:"retentionMs"` // -1 is unlimited
	RetentionBytes int64     `json:"retentionBytes"`
	SegmentBytes   int64     `json:"segmentBytes"`
	CreatedAt      int64     `json:"createdAt"`
	DLQ            *DLQInfo  `json:"dlq,omitempty"`
}

// DLQInfo marks a topic as the dead-letter queue of one group on one topic.
type DLQInfo struct {
	Topic string `json:"topic"`
	Group string `json:"group"`
}

func (t *Topic) partitions() int32 { return int32(len(t.Assignments)) }

type metaCmd struct {
	Op    string `json:"op"` // create, delete
	Topic *Topic `json:"topic,omitempty"`
	Name  string `json:"name,omitempty"`
}

type metaState struct {
	NextID uint64            `json:"nextId"`
	Topics map[string]*Topic `json:"topics"`
}

// metaSM is the cluster's topic catalogue. Topics are immutable once published,
// so readers may hold on to a *Topic without copying it.
type metaSM struct {
	mu       sync.RWMutex
	s        metaState
	version  uint64 // increases with every change, for cheap change detection
	onChange func()
}

const firstTopicID = 16 // lower IDs belong to internal topics

func newMetaSM(onChange func()) *metaSM {
	return &metaSM{s: metaState{NextID: firstTopicID, Topics: map[string]*Topic{}}, onChange: onChange}
}

func (m *metaSM) Apply(_ int64, cmd []byte) any {
	var c metaCmd
	if err := json.Unmarshal(cmd, &c); err != nil {
		return wire.Errf(wire.CodeInternal, "undecodable metadata command: %v", err)
	}
	m.mu.Lock()
	defer m.onChange()
	defer m.mu.Unlock()
	switch c.Op {
	case "create":
		if m.s.Topics[c.Topic.Name] != nil {
			return wire.Errf(wire.CodeTopicExists, "topic %q already exists", c.Topic.Name)
		}
		t := *c.Topic
		t.ID = m.s.NextID
		m.s.NextID++
		m.s.Topics[t.Name] = &t
		m.version++
		return &t
	case "delete":
		if m.s.Topics[c.Name] == nil {
			return errUnknownTopic(c.Name)
		}
		delete(m.s.Topics, c.Name)
		m.version++
		return nil
	}
	return wire.Errf(wire.CodeInternal, "unknown metadata command %q", c.Op)
}

func (m *metaSM) Snapshot() ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return json.Marshal(m.s)
}

func (m *metaSM) Restore(b []byte) error {
	s := metaState{Topics: map[string]*Topic{}}
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	m.mu.Lock()
	m.s = s
	m.version++
	m.mu.Unlock()
	m.onChange()
	return nil
}

func (m *metaSM) topic(name string) *Topic {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.s.Topics[name]
}

func (m *metaSM) all() ([]*Topic, uint64) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.SortedFunc(maps.Values(m.s.Topics), func(a, b *Topic) int { return strings.Compare(a.Name, b.Name) }), m.version
}

func (m *metaSM) nextID() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.s.NextID
}

func errUnknownTopic(name string) error {
	return wire.Errf(wire.CodeUnknownTopic, "topic %q does not exist", name)
}

var nameRE = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,199}$`)

func checkName(kind, name string) error {
	if !nameRE.MatchString(name) {
		return badRequest("invalid %s name %q: use 1-200 letters, digits, '.', '_' or '-', starting with a letter or digit", kind, name)
	}
	return nil
}

const maxPartitions = 256

// createTopic runs on the controller.
func (b *Broker) createTopic(ctx context.Context, q *proto.CreateTopic, dlq *DLQInfo) (*Topic, error) {
	if err := checkName("topic", q.Name); err != nil {
		return nil, err
	}
	if dlq == nil && strings.HasSuffix(q.Name, dlqSuffix) {
		return nil, badRequest("topic names ending in %s are reserved for dead-letter queues", dlqSuffix)
	}
	setDefault(&q.Partitions, b.cfg.DefaultPartitions)
	setDefault(&q.ReplicationFactor, b.cfg.DefaultRF)
	setDefault(&q.RetentionMs, b.cfg.RetentionMs)
	setDefault(&q.RetentionBytes, b.cfg.RetentionBytes)
	setDefault(&q.SegmentBytes, b.cfg.SegmentBytes)
	switch {
	case q.Partitions < 1 || q.Partitions > maxPartitions:
		return nil, badRequest("partitions must be between 1 and %d", maxPartitions)
	case q.ReplicationFactor < 1 || int(q.ReplicationFactor) > len(b.brokerIDs):
		return nil, badRequest("replication factor must be between 1 and %d, the number of brokers", len(b.brokerIDs))
	case q.RetentionMs < -1 || q.RetentionBytes < -1:
		return nil, badRequest("retention must be positive, or -1 for unlimited")
	case q.SegmentBytes < 1<<10 || q.SegmentBytes > 1<<30:
		return nil, badRequest("segment size must be between 1 KiB and 1 GiB")
	}
	if _, err := b.metaFSM.waitLeading(ctx); err != nil {
		return nil, err
	}
	t := &Topic{Name: q.Name, RetentionMs: q.RetentionMs, RetentionBytes: q.RetentionBytes, SegmentBytes: q.SegmentBytes,
		CreatedAt: time.Now().UnixMilli(), DLQ: dlq, Assignments: b.assign(int(q.Partitions), int(q.ReplicationFactor))}
	res, err := b.metaFSM.propose(ctx, metaCmd{Op: "create", Topic: t})
	if err != nil {
		return nil, err
	}
	if err, ok := res.(error); ok {
		return nil, err
	}
	return res.(*Topic), nil
}

// assign spreads replicas over the brokers that currently host the fewest.
// Ties follow broker order from a rotating start, so leaders spread as well: the
// first replica listed is the preferred leader.
func (b *Broker) assign(partitions, rf int) [][]int32 {
	replicas, leaders := map[int32]int{}, map[int32]int{}
	topics, _ := b.meta.all()
	for _, t := range topics {
		for _, a := range t.Assignments {
			leaders[a[0]]++
			for _, id := range a {
				replicas[id]++
			}
		}
	}
	out := make([][]int32, partitions)
	for p := range out {
		ids := slices.Clone(b.brokerIDs)
		slices.SortStableFunc(ids, func(x, y int32) int { return replicas[x] - replicas[y] })
		ids = ids[:rf]
		slices.SortStableFunc(ids, func(x, y int32) int { return leaders[x] - leaders[y] })
		leaders[ids[0]]++
		for _, id := range ids {
			replicas[id]++
		}
		out[p] = ids
	}
	return out
}

// deleteTopic runs on the controller.
func (b *Broker) deleteTopic(ctx context.Context, name string) error {
	if _, err := b.metaFSM.waitLeading(ctx); err != nil {
		return err
	}
	res, err := b.metaFSM.propose(ctx, metaCmd{Op: "delete", Name: name})
	if err != nil {
		return err
	}
	if err, ok := res.(error); ok && err != nil {
		return err
	}
	return nil
}

// topicOrErr looks a topic up. "Does not exist" is a final answer to a client, so
// it is given only by a controller that has applied all committed metadata; this
// broker's own copy may be behind, for example right after a restart.
func (b *Broker) topicOrErr(name string) (*Topic, error) {
	if t := b.meta.topic(name); t != nil {
		return t, nil
	}
	ctx, cancel := context.WithTimeout(b.ctx, 2*electionPatience)
	defer cancel()
	var exists bool
	if _, ok := b.metaFSM.leading(); ok {
		exists = b.meta.topic(name) != nil
	} else if err := b.adminCall(ctx, b.metaFSM.r.LeaderID, "topic.exists", name, &exists); err != nil {
		return nil, errNotReady("cannot confirm whether topic %q exists: %v", name, err)
	}
	if !exists {
		return nil, errUnknownTopic(name)
	}
	for ctx.Err() == nil {
		if t := b.meta.topic(name); t != nil {
			return t, nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return nil, errNotReady("this broker has not learned about topic %q yet", name)
}

// topicByID looks up one particular topic. A topic that was deleted and created
// again has the same name but another ID, and for a moment the brokers disagree
// about which one the name means. Brokers therefore tell each other the ID; the
// name alone would read from, or write to, a topic that no longer exists.
func (b *Broker) topicByID(name string, id uint64) (*Topic, error) {
	if id == 0 {
		return b.topicOrErr(name)
	}
	if t := b.meta.topic(name); t != nil && t.ID == id {
		return t, nil
	}
	return nil, errNotReady("the brokers do not agree yet on which topic %q is; retry", name)
}

func (t *Topic) check(p int32) error {
	if p < 0 || p >= t.partitions() {
		return badRequest("topic %q has partitions 0 to %d, not %d", t.Name, t.partitions()-1, p)
	}
	return nil
}

func (t *Topic) dirName(p int32) string { return fmt.Sprintf("%d-%s-%d", t.ID, t.Name, p) }

func (m *metaSM) currentVersion() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.version
}
