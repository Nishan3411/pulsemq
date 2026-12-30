package broker

import (
	"context"
	"encoding/json"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/Nishan3411/pulsemq/internal/delivery"
	"github.com/Nishan3411/pulsemq/internal/proto"
	"github.com/Nishan3411/pulsemq/internal/storage"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

// Read-only views for operators. They are collected on request, not once per
// second like the cluster view.

// BrokerDetail is what a broker says about itself on the configuration,
// performance and producer pages. It never contains a token.
type BrokerDetail struct {
	ID        int32            `json:"id"`
	Up        bool             `json:"up"`
	Go        string           `json:"go,omitempty"`
	Config    *ConfigView      `json:"config,omitempty"`
	Counters  map[string]int64 `json:"counters,omitempty"`
	Bounds    []float64        `json:"bounds,omitempty"` // seconds; the last bucket has no upper bound
	Requests  []RequestStat    `json:"requests,omitempty"`
	Groups    []GroupCounters  `json:"groups,omitempty"`
	Producers []ProducerView   `json:"producers,omitempty"`
}

type ConfigView struct {
	Listen            string `json:"listen"`
	Advertise         string `json:"advertise"`
	HTTP              string `json:"http"`
	DataDir           string `json:"dataDir"`
	Fsync             string `json:"fsync"`
	FsyncEveryMs      int64  `json:"fsyncEveryMs"`
	ElectionTimeoutMs int64  `json:"electionTimeoutMs"`
	DefaultPartitions int32  `json:"defaultPartitions"`
	DefaultRF         int32  `json:"defaultReplicationFactor"`
	RetentionMs       int64  `json:"retentionMs"`
	RetentionBytes    int64  `json:"retentionBytes"`
	SegmentBytes      int64  `json:"segmentBytes"`
	RetentionEveryMs  int64  `json:"retentionEveryMs"`
	MaxMessageBytes   int    `json:"maxMessageBytes"`
	MaxRequestBytes   int    `json:"maxRequestBytes"`
	MaxConnections    int    `json:"maxConnections"`
	SnapshotEvery     int64  `json:"snapshotEvery"`
	Auth              bool   `json:"auth"`
	ClusterAuth       bool   `json:"clusterAuth"`
}

type RequestStat struct {
	API    string   `json:"api"`
	Count  uint64   `json:"count"`
	Errors int64    `json:"errors"`
	SumMs  float64  `json:"sumMs"`
	Counts []uint64 `json:"counts"` // per bucket, not cumulative
}

type GroupCounters struct {
	Name         string `json:"name"`
	Delivered    int64  `json:"delivered"`
	Acked        int64  `json:"acked"`
	Nacked       int64  `json:"nacked"`
	Timeouts     int64  `json:"timeouts"`
	Stale        int64  `json:"stale"`
	DeadLettered int64  `json:"deadLettered"`
	Expired      int64  `json:"expired"`
	SessionsLost int64  `json:"sessionsLost"`
}

func (b *Broker) detail() *BrokerDetail {
	c, m := &b.cfg, b.metrics
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	d := &BrokerDetail{ID: c.ID, Up: true, Go: runtime.Version() + " " + runtime.GOOS + "/" + runtime.GOARCH, Bounds: buckets[:], Producers: b.producers.list(),
		Config: &ConfigView{Listen: c.Listen, Advertise: c.Advertise, HTTP: c.HTTP, DataDir: c.DataDir, Fsync: string(c.Fsync), FsyncEveryMs: c.FsyncEvery.Milliseconds(),
			ElectionTimeoutMs: c.ElectionTimeout.Milliseconds(), DefaultPartitions: c.DefaultPartitions, DefaultRF: c.DefaultRF, RetentionMs: c.RetentionMs,
			RetentionBytes: c.RetentionBytes, SegmentBytes: c.SegmentBytes, RetentionEveryMs: c.RetentionEvery.Milliseconds(), MaxMessageBytes: c.MaxMessageBytes,
			MaxRequestBytes: c.MaxRequestBytes, MaxConnections: c.MaxConnections, SnapshotEvery: c.SnapshotEvery, Auth: c.authEnabled(), ClusterAuth: c.ClusterToken != ""},
		Counters: map[string]int64{"connections": m.connections.Load(), "forwarded": m.forwarded.Load(), "duplicates": m.duplicates.Load(), "corruptReads": m.corruption.Load(),
			"authFailures": m.authFailures.Load(), "segmentsDeleted": m.segmentsDeleted.Load(), "truncations": b.node.Truncations(),
			"goroutines": int64(runtime.NumGoroutine()), "heapBytes": int64(ms.HeapInuse)}}
	for i := range m.apis {
		r := RequestStat{API: wire.API(i).String(), Counts: make([]uint64, len(buckets)+1)}
		for j := range r.Counts {
			r.Counts[j] = m.apis[i].latency.counts[j].Load()
			r.Count += r.Counts[j]
		}
		if r.Count == 0 {
			continue
		}
		r.SumMs = float64(m.apis[i].latency.sumNs.Load()) / 1e6
		m.apis[i].errors.Range(func(_, v any) bool { r.Errors += v.(interface{ Load() int64 }).Load(); return true })
		d.Requests = append(d.Requests, r)
	}
	m.mu.Lock()
	for name, g := range m.groups {
		d.Groups = append(d.Groups, GroupCounters{name, g.delivered.Load(), g.acked.Load(), g.nacked.Load(), g.timeouts.Load(), g.stale.Load(), g.deadLettered.Load(), g.expired.Load(), g.sessionsLost.Load()})
	}
	m.mu.Unlock()
	return d
}

// askAll runs an admin operation on several brokers at once. Results of brokers
// that do not answer stay as they are.
func askAll[T any](ctx context.Context, b *Broker, ids []int32, op string, in any, out []T) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var v T
			if b.adminCall(ctx, fixed(id), op, in, &v) == nil {
				out[i] = v
			}
		}()
	}
	wg.Wait()
}

func (b *Broker) details(ctx context.Context) []BrokerDetail {
	out := make([]BrokerDetail, len(b.brokerIDs))
	for i, id := range b.brokerIDs {
		out[i].ID = id
	}
	askAll(ctx, b, b.brokerIDs, "broker.detail", struct{}{}, out)
	return out
}

// ReplicaDetail is one broker's copy of a partition.
type ReplicaDetail struct {
	Broker   int32                 `json:"broker"`
	Role     string                `json:"role"`
	Epoch    uint32                `json:"epoch"`
	Start    int64                 `json:"start"`
	HW       int64                 `json:"hw"`
	End      int64                 `json:"end"`
	Error    string                `json:"error,omitempty"`
	Segments []storage.SegmentInfo `json:"segments"`
	Epochs   []storage.EpochInfo   `json:"epochs"`
}

func (b *Broker) replicaDetail(q *offsetRequest) (*ReplicaDetail, error) {
	t, err := b.topicByID(q.Topic, q.TopicID)
	if err != nil {
		return nil, err
	}
	r := b.replica(t, q.Partition)
	if r == nil {
		return nil, errNotReady("broker %d holds no copy of this partition", b.cfg.ID)
	}
	s := r.Status()
	d := &ReplicaDetail{Broker: b.cfg.ID, Role: s.Role, Epoch: s.Epoch, Start: s.Start, HW: s.HW, End: s.End, Error: s.Error}
	d.Segments, d.Epochs = r.Log().Layout()
	return d, nil
}

func (b *Broker) partitionDetail(ctx context.Context, tp proto.TopicPartition) (any, error) {
	t, err := b.topicOrErr(tp.Topic)
	if err != nil {
		return nil, err
	}
	if err := t.check(tp.Partition); err != nil {
		return nil, err
	}
	ids := t.Assignments[tp.Partition]
	out := make([]ReplicaDetail, len(ids))
	for i, id := range ids {
		out[i] = ReplicaDetail{Broker: id, Role: "offline", Segments: []storage.SegmentInfo{}, Epochs: []storage.EpochInfo{}}
	}
	askAll(ctx, b, ids, "partition.replica", offsetRequest{Topic: tp.Topic, Partition: tp.Partition, TopicID: t.ID}, out)
	return map[string]any{"topic": tp.Topic, "partition": tp.Partition, "replicas": out}, nil
}

type windowRequest struct {
	Group     string `json:"group"`
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Limit     int    `json:"limit"`
}

// WindowView shows what a group has in hand from one partition.
type WindowView struct {
	Active    bool            `json:"active"` // false: no consumer is connected, and only the saved position exists
	Owner     string          `json:"owner,omitempty"`
	Committed int64           `json:"committed"`
	Next      int64           `json:"next"` // the coordinator has fetched everything before
	Total     int             `json:"total"`
	Items     []windowItem    `json:"items"`
	Config    delivery.Config `json:"config"`
	Counts    map[string]int  `json:"counts"`
	Now       int64           `json:"now"`
}

type windowItem struct {
	delivery.Item
	KeyText   *string `json:"key"`
	KeyBase64 bool    `json:"keyBase64,omitempty"`
}

func (c *coordinator) window(ctx context.Context, q *windowRequest) (*WindowView, error) {
	t, err := c.b.topicOrErr(q.Topic)
	if err != nil {
		return nil, err
	}
	if err := t.check(q.Partition); err != nil {
		return nil, err
	}
	if q.Limit <= 0 || q.Limit > 1000 {
		q.Limit = 200
	}
	v := &WindowView{Items: []windowItem{}, Counts: map[string]int{}, Now: time.Now().UnixMilli()}
	if g := c.lookup(q.Group); g != nil {
		g.mu.Lock()
		defer g.mu.Unlock()
		v.Config = g.cfg
		if p := g.parts[proto.TopicPartition{Topic: q.Topic, Partition: q.Partition}]; p != nil && p.win != nil {
			v.Active, v.Owner, v.Committed, v.Next, v.Total = true, p.owner, p.win.Committed(), p.win.Next(), p.win.Len()
			for i, it := range p.win.Items(windowRecords) {
				v.Counts[it.State]++
				if i >= q.Limit {
					continue
				}
				w := windowItem{Item: it}
				if it.Key != nil {
					k, enc := text(it.Key)
					w.KeyText, w.KeyBase64 = &k, enc
				}
				v.Items = append(v.Items, w)
			}
			return v, nil
		}
	}
	if err := c.s.f.barrier(ctx); err != nil {
		return nil, err
	}
	saved, ok := c.s.sm.get(q.Group)
	if !ok {
		return nil, wire.Errf(wire.CodeUnknownTopic, "group %q does not exist", q.Group)
	}
	v.Config = saved.Config
	p := saved.Positions[posKey(q.Topic, q.Partition)]
	if p == nil || p.TopicID != t.ID {
		return v, nil
	}
	v.Committed, v.Next = p.Pos.Committed, p.Pos.Committed
	for off, f := range p.Pos.Failures { // what the next consumer will find
		v.Items = append(v.Items, windowItem{Item: delivery.Item{Offset: off, State: "retrying", Failures: f.Count, Until: f.NotBefore, Reason: f.Reason}})
	}
	slices.SortFunc(v.Items, func(a, b windowItem) int { return int(a.Offset - b.Offset) })
	v.Counts["retrying"], v.Total = len(v.Items), len(v.Items)
	return v, nil
}

func rawJSON(v any, err error) ([]byte, error) {
	if err != nil {
		return nil, err
	}
	return json.Marshal(v)
}

func partitionParam(s string) (int32, error) {
	n, err := strconv.ParseInt(s, 10, 32)
	if err != nil || n < 0 {
		return 0, badRequest("partition must be a non-negative number")
	}
	return int32(n), nil
}
