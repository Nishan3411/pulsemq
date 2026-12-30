package broker

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Nishan3411/pulsemq/internal/delivery"
	"github.com/Nishan3411/pulsemq/internal/replication"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

type replicaPeer = replication.PeerStatus

// brokerStats is what one broker reports about itself.
type brokerStats struct {
	ID          int32           `json:"id"`
	Addr        string          `json:"addr"`
	HTTP        string          `json:"http"`
	StartedAt   int64           `json:"startedAt"`
	Fsync       string          `json:"fsync"`
	Connections int64           `json:"connections"`
	Truncations int64           `json:"truncations"`
	Partitions  []partitionStat `json:"partitions"`
	Groups      []groupStat     `json:"groups"`
	DLQs        []dlqStat       `json:"dlqs"`
	Rates       map[string]rate `json:"rates"`
	History     []sample        `json:"history"`
}

type partitionStat struct {
	TopicID   uint64 `json:"topicId"`
	Partition int32  `json:"partition"`
	replication.Status
}

type groupStat struct {
	Name       string          `json:"name"`
	Config     delivery.Config `json:"config"`
	Generation uint32          `json:"generation"`
	Members    []MemberView    `json:"members"`
	Positions  []positionStat  `json:"positions"`
}

type positionStat struct {
	Topic     string `json:"topic"`
	TopicID   uint64 `json:"topicId"`
	Partition int32  `json:"partition"`
	Committed int64  `json:"committed"`
	Done      int64  `json:"done"` // finished records above Committed
	InFlight  int    `json:"inFlight"`
	Retrying  int    `json:"retrying"`
	Owner     string `json:"owner"`
}

type dlqStat struct {
	Topic   string `json:"topic"`
	Pending int    `json:"pending"`
}

// ClusterView is the merged state of all reachable brokers, as served to the
// dashboard and the command line.
type ClusterView struct {
	At         int64        `json:"at"`
	Broker     int32        `json:"broker"` // the broker that answered
	Controller int32        `json:"controller"`
	Brokers    []BrokerView `json:"brokers"`
	Topics     []TopicView  `json:"topics"`
	Groups     []GroupView  `json:"groups"`
	History    []sample     `json:"history"`
}

type BrokerView struct {
	ID          int32  `json:"id"`
	Addr        string `json:"addr"`
	HTTP        string `json:"http,omitempty"`
	Up          bool   `json:"up"`
	StartedAt   int64  `json:"startedAt,omitempty"`
	Fsync       string `json:"fsync,omitempty"`
	Connections int64  `json:"connections"`
	Leaders     int    `json:"leaders"`
	Replicas    int    `json:"replicas"`
	Truncations int64  `json:"truncations"`
	Bytes       int64  `json:"bytes"`
}

type TopicView struct {
	Name            string          `json:"name"`
	ID              uint64          `json:"id"`
	CreatedAt       int64           `json:"createdAt"`
	RetentionMs     int64           `json:"retentionMs"`
	RetentionBytes  int64           `json:"retentionBytes"`
	SegmentBytes    int64           `json:"segmentBytes"`
	Partitions      []PartitionView `json:"partitions"`
	Records         int64           `json:"records"` // committed and retained
	Bytes           int64           `json:"bytes"`
	InRate          rate            `json:"inRate"`
	UnderReplicated int             `json:"underReplicated"`
	Offline         int             `json:"offline"`
	DLQ             *DLQView        `json:"dlq,omitempty"`
}

type DLQView struct {
	Topic   string `json:"topic"`
	Group   string `json:"group"`
	Pending int    `json:"pending"` // -1 while its coordinator is unreachable
}

type PartitionView struct {
	Partition int32         `json:"partition"`
	Leader    int32         `json:"leader"`
	Epoch     uint32        `json:"epoch"`
	Start     int64         `json:"start"`
	HW        int64         `json:"hw"`
	End       int64         `json:"end"`
	Bytes     int64         `json:"bytes"`
	Segments  int           `json:"segments"`
	Records   int64         `json:"records"`
	Replicas  []ReplicaView `json:"replicas"`
	dataEnd   int64
}

type ReplicaView struct {
	Broker int32  `json:"broker"`
	Role   string `json:"role"`
	End    int64  `json:"end"`
	Lag    int64  `json:"lag"`
	InSync bool   `json:"inSync"`
	Error  string `json:"error,omitempty"`
}

type GroupView struct {
	Name       string          `json:"name"`
	State      string          `json:"state"` // active or empty
	Config     delivery.Config `json:"config"`
	Generation uint32          `json:"generation"`
	Members    []MemberView    `json:"members"`
	Partitions []GroupPartView `json:"partitions"`
	Lag        int64           `json:"lag"`
	InFlight   int             `json:"inFlight"`
	Retrying   int             `json:"retrying"`
}

type MemberView struct {
	ID         string   `json:"id"`
	Topics     []string `json:"topics"`
	JoinedAt   int64    `json:"joinedAt"`
	Partitions int      `json:"partitions"`
}

type GroupPartView struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Committed int64  `json:"committed"`
	HW        int64  `json:"hw"`
	Lag       int64  `json:"lag"`
	InFlight  int    `json:"inFlight"`
	Retrying  int    `json:"retrying"`
	Owner     string `json:"owner,omitempty"`
}

func (b *Broker) localStats() *brokerStats {
	s := &brokerStats{ID: b.cfg.ID, Addr: b.cfg.Advertise, HTTP: b.HTTPAddr(), StartedAt: b.started.UnixMilli(), Fsync: string(b.cfg.Fsync),
		Connections: b.metrics.connections.Load(), Truncations: b.node.Truncations(), Rates: b.metrics.rates(), History: b.metrics.history()}
	for _, id := range b.node.IDs() {
		if r := b.node.Get(id); r != nil {
			s.Partitions = append(s.Partitions, partitionStat{id.Topic, id.Partition, r.Status()})
		}
	}
	topics, _ := b.meta.all()
	for _, sh := range b.shards {
		if _, ok := sh.f.leading(); !ok {
			continue
		}
		c, err := sh.coordinator(b.ctx)
		if err != nil {
			continue
		}
		for _, name := range sh.sm.names() {
			if !strings.HasPrefix(name, "__") {
				s.Groups = append(s.Groups, c.groupStat(name))
			}
		}
		for _, t := range topics {
			if t.DLQ == nil || b.shardFor(dlqGroupPrefix+t.Name) != sh {
				continue
			}
			if q, err := c.dlq(t.Name); err == nil {
				ctx, cancel := context.WithTimeout(b.ctx, 500*time.Millisecond)
				if n, err := q.count(ctx); err == nil {
					s.DLQs = append(s.DLQs, dlqStat{t.Name, n})
				}
				cancel()
			}
		}
	}
	return s
}

func (b *Broker) localStatsJSON() ([]byte, error) { return json.Marshal(b.localStats()) }

func (c *coordinator) groupStat(name string) groupStat {
	saved, _ := c.s.sm.get(name)
	st := groupStat{Name: name, Config: saved.Config, Members: []MemberView{}}
	pos := map[string]positionStat{}
	add := func(topic string, id uint64, p int32, d delivery.Position) positionStat {
		ps := positionStat{Topic: topic, TopicID: id, Partition: p, Committed: d.Committed}
		for _, r := range d.Done {
			ps.Done += r[1] - r[0]
		}
		return ps
	}
	for k, p := range saved.Positions {
		pos[k] = add(p.Topic, p.TopicID, p.Partition, p.Pos)
	}
	if g := c.lookup(name); g != nil {
		g.mu.Lock()
		st.Config, st.Generation = g.cfg, g.generation
		for _, m := range g.members {
			st.Members = append(st.Members, MemberView{m.id, m.topics, m.joined.UnixMilli(), len(g.membership(m).Assigned)})
		}
		for tp, p := range g.parts {
			if p.win == nil {
				continue
			}
			ps := add(tp.Topic, p.topic.ID, tp.Partition, p.win.Position())
			ps.InFlight, ps.Retrying = p.win.InFlight(), p.win.Retrying()
			ps.Owner = p.owner
			pos[posKey(tp.Topic, tp.Partition)] = ps
		}
		g.mu.Unlock()
	}
	slices.SortFunc(st.Members, func(a, b MemberView) int { return strings.Compare(a.ID, b.ID) })
	for _, p := range pos {
		st.Positions = append(st.Positions, p)
	}
	slices.SortFunc(st.Positions, func(a, b positionStat) int {
		if c := strings.Compare(a.Topic, b.Topic); c != 0 {
			return c
		}
		return int(a.Partition - b.Partition)
	})
	return st
}

// viewCache shares one cluster-wide collection between concurrent readers.
type viewCache struct {
	mu   sync.Mutex
	at   time.Time
	last *ClusterView
}

const viewTTL = 400 * time.Millisecond

func (b *Broker) view(ctx context.Context) (*ClusterView, error) {
	b.views.mu.Lock()
	defer b.views.mu.Unlock()
	if b.views.last != nil && time.Since(b.views.at) < viewTTL {
		return b.views.last, nil
	}
	if ctx.Err() != nil {
		return nil, wireErr(ctx.Err())
	}
	at := time.Now() // everything in the view is at least this recent
	stats := map[int32]*brokerStats{b.cfg.ID: b.localStats()}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for id, p := range b.peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(b.ctx, 1500*time.Millisecond)
			defer cancel()
			raw, err := p.data.call(ctx, wire.APIPeerStats, 0, nil)
			if err != nil {
				return
			}
			var s brokerStats
			if json.Unmarshal(raw, &s) == nil {
				mu.Lock()
				stats[id] = &s
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	v := b.merge(stats)
	v.At = at.UnixMilli()
	b.views.last, b.views.at = v, time.Now()
	return v, nil
}

func (b *Broker) merge(stats map[int32]*brokerStats) *ClusterView {
	v := &ClusterView{At: time.Now().UnixMilli(), Broker: b.cfg.ID, Controller: b.metaFSM.r.LeaderID(),
		Brokers: []BrokerView{}, Topics: []TopicView{}, Groups: []GroupView{}}
	type key struct {
		topic uint64
		p     int32
	}
	byPart := map[key]map[int32]*partitionStat{}
	var history [][]sample
	pending := map[string]int{}
	rates := map[string]rate{}
	for _, id := range b.brokerIDs {
		bv := BrokerView{ID: id, Addr: b.cfg.Peers[id]}
		if s := stats[id]; s != nil {
			bv.Up, bv.HTTP, bv.StartedAt, bv.Fsync, bv.Connections, bv.Truncations = true, s.HTTP, s.StartedAt, s.Fsync, s.Connections, s.Truncations
			for i := range s.Partitions {
				p := &s.Partitions[i]
				k := key{p.TopicID, p.Partition}
				if byPart[k] == nil {
					byPart[k] = map[int32]*partitionStat{}
				}
				byPart[k][id] = p
				bv.Bytes += p.Bytes
				if p.TopicID >= firstTopicID {
					bv.Replicas++
					if p.Role == "leader" {
						bv.Leaders++
					}
				}
			}
			for _, d := range s.DLQs {
				pending[d.Topic] = d.Pending
			}
			for t, r := range s.Rates {
				sum := rates[t]
				sum.Messages += r.Messages
				sum.Bytes += r.Bytes
				rates[t] = sum
			}
			history = append(history, s.History)
		}
		v.Brokers = append(v.Brokers, bv)
	}
	topics, _ := b.meta.all()
	parts := map[string]*PartitionView{}
	ids := map[string]uint64{}
	for _, t := range topics {
		tv := TopicView{Name: t.Name, ID: t.ID, CreatedAt: t.CreatedAt, RetentionMs: t.RetentionMs, RetentionBytes: t.RetentionBytes,
			SegmentBytes: t.SegmentBytes, Partitions: []PartitionView{}, InRate: rates[t.Name]}
		ids[t.Name] = t.ID
		if t.DLQ != nil {
			n, ok := pending[t.Name]
			if !ok {
				n = -1
			}
			tv.DLQ = &DLQView{t.DLQ.Topic, t.DLQ.Group, n}
		}
		for p, voters := range t.Assignments {
			pv := PartitionView{Partition: int32(p)}
			reports := byPart[key{t.ID, int32(p)}]
			var lead *partitionStat
			for id, r := range reports {
				if r.Role == "leader" && (lead == nil || r.Epoch > lead.Epoch) { // a cut-off leader may not know yet
					lead, pv.Leader = r, id
				}
			}
			if lead != nil {
				pv.Epoch, pv.Start, pv.HW, pv.End, pv.Bytes, pv.Segments, pv.Records = lead.Epoch, lead.Start, lead.HW, lead.End, lead.Bytes, lead.Segments, lead.Records
				pv.dataEnd = min(lead.DataEnd, lead.HW)
			} else {
				tv.Offline++
			}
			behind := false
			for _, id := range voters {
				rv := ReplicaView{Broker: id, Role: "offline"}
				if r := reports[id]; r != nil {
					rv.Role, rv.End, rv.Error = r.Role, r.End, r.Error
				}
				if lead != nil {
					rv.Lag = max(0, pv.End-rv.End)
					if id == pv.Leader {
						rv.InSync = true
					} else if i := slices.IndexFunc(lead.Peers, func(s replicaPeer) bool { return s.ID == id }); i >= 0 {
						rv.InSync = lead.Peers[i].InSync && rv.Role != "offline"
					}
				}
				behind = behind || !rv.InSync
				pv.Replicas = append(pv.Replicas, rv)
			}
			if behind {
				tv.UnderReplicated++
			}
			tv.Records += pv.Records
			tv.Bytes += pv.Bytes
			tv.Partitions = append(tv.Partitions, pv)
		}
		v.Topics = append(v.Topics, tv)
		for i := range tv.Partitions {
			parts[posKey(t.Name, tv.Partitions[i].Partition)] = &tv.Partitions[i]
		}
	}
	for _, id := range b.brokerIDs {
		if stats[id] == nil {
			continue
		}
		for _, g := range stats[id].Groups {
			gv := GroupView{Name: g.Name, State: "empty", Config: g.Config, Generation: g.Generation, Members: g.Members, Partitions: []GroupPartView{}}
			if len(g.Members) > 0 {
				gv.State = "active"
			}
			for _, p := range g.Positions {
				if ids[p.Topic] != p.TopicID {
					continue // the topic was deleted
				}
				pv := parts[posKey(p.Topic, p.Partition)]
				gp := GroupPartView{Topic: p.Topic, Partition: p.Partition, Committed: p.Committed, HW: pv.HW, InFlight: p.InFlight, Retrying: p.Retrying, Owner: p.Owner}
				// Control records at the end of a partition are not work.
				gp.Lag = max(0, pv.dataEnd-max(p.Committed, pv.Start)-p.Done)
				gv.Lag += gp.Lag
				gv.InFlight += gp.InFlight
				gv.Retrying += gp.Retrying
				gv.Partitions = append(gv.Partitions, gp)
			}
			v.Groups = append(v.Groups, gv)
		}
	}
	slices.SortFunc(v.Groups, func(a, b GroupView) int { return strings.Compare(a.Name, b.Name) })
	v.History = mergeHistory(history)
	return v
}

type leaderKey struct {
	topic     uint64
	partition int32
}

type leaderEntry struct {
	leader int32
	at     time.Time
}

// leaderCache remembers leaders of partitions this broker does not replicate.
type leaderCache struct {
	mu sync.Mutex
	m  map[leaderKey]leaderEntry
}

// remoteLeader finds the leader of a partition this broker does not replicate
// by asking the brokers that do.
func (b *Broker) remoteLeader(ctx context.Context, t *Topic, p int32) int32 {
	k := leaderKey{t.ID, p}
	b.leaders.mu.Lock()
	e := b.leaders.m[k]
	b.leaders.mu.Unlock()
	if e.leader != 0 && time.Since(e.at) < 500*time.Millisecond {
		return e.leader
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for _, id := range t.Assignments[p] {
		var leader int32
		if err := b.adminCall(ctx, fixed(id), "leader", offsetRequest{Topic: t.Name, Partition: p, TopicID: t.ID}, &leader); err != nil || leader == 0 {
			continue
		}
		b.leaders.mu.Lock()
		if len(b.leaders.m) > 10000 {
			clear(b.leaders.m)
		}
		b.leaders.m[k] = leaderEntry{leader, time.Now()}
		b.leaders.mu.Unlock()
		return leader
	}
	return 0
}
