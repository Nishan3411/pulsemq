package broker

import (
	"bufio"
	"fmt"
	"io"
	"maps"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Nishan3411/pulsemq/internal/wire"
)

// histogram has fixed buckets in seconds.
type histogram struct {
	counts [len(buckets) + 1]atomic.Uint64
	sumNs  atomic.Uint64
}

var buckets = [...]float64{0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

func (h *histogram) observe(d time.Duration) {
	s := d.Seconds()
	i, _ := slices.BinarySearch(buckets[:], s)
	h.counts[i].Add(1)
	h.sumNs.Add(uint64(d))
}

type apiMetrics struct {
	latency histogram
	errors  sync.Map // wire.Code -> *atomic.Int64
}

type topicMetrics struct{ messages, bytes atomic.Int64 }

func (t *topicMetrics) produced(n, bytes int) {
	t.messages.Add(int64(n))
	t.bytes.Add(int64(bytes))
}

type groupMetrics struct {
	delivered, acked, nacked, timeouts, stale, deadLettered, expired, sessionsLost atomic.Int64
}

type metrics struct {
	b *Broker

	connections, forwarded, duplicates, corruption, authFailures, segmentsDeleted atomic.Int64

	apis [256]apiMetrics

	mu     sync.Mutex
	topics map[string]*topicMetrics
	groups map[string]*groupMetrics
	ring   []sample
	prev   map[string][2]int64
	recent map[string][]rate
}

// sample holds the events of one second.
type sample struct {
	T        int64 `json:"t"` // unix seconds
	In       int64 `json:"in"`
	InBytes  int64 `json:"inBytes"`
	Out      int64 `json:"out"`
	Acked    int64 `json:"acked"`
	Failed   int64 `json:"failed"` // nacks and timeouts
	DeadLtrs int64 `json:"dead"`
}

type rate struct {
	Messages float64 `json:"messages"`
	Bytes    float64 `json:"bytes"`
}

const (
	historySeconds = 300
	rateSeconds    = 5
)

func newMetrics(b *Broker) *metrics {
	return &metrics{b: b, topics: map[string]*topicMetrics{}, groups: map[string]*groupMetrics{}, prev: map[string][2]int64{}, recent: map[string][]rate{}}
}

func (m *metrics) topic(name string) *topicMetrics {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.topics[name]
	if t == nil {
		t = &topicMetrics{}
		m.topics[name] = t
	}
	return t
}

func (m *metrics) group(name string) *groupMetrics {
	m.mu.Lock()
	defer m.mu.Unlock()
	g := m.groups[name]
	if g == nil {
		g = &groupMetrics{}
		m.groups[name] = g
	}
	return g
}

func (m *metrics) request(api wire.API, code wire.Code, d time.Duration) {
	a := &m.apis[api]
	a.latency.observe(d)
	if code != wire.OK {
		v, ok := a.errors.Load(code)
		if !ok {
			v, _ = a.errors.LoadOrStore(code, &atomic.Int64{})
		}
		v.(*atomic.Int64).Add(1)
	}
}

// sampleLoop records one sample per second for the dashboard's history.
func (m *metrics) sampleLoop() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	var last sample
	for {
		select {
		case <-m.b.ctx.Done():
			return
		case now := <-t.C:
			m.mu.Lock()
			var cur sample
			for name, tm := range m.topics {
				if m.b.meta.topic(name) == nil {
					delete(m.recent, name)
				}
				msgs, bytes := tm.messages.Load(), tm.bytes.Load()
				cur.In += msgs
				cur.InBytes += bytes
				p := m.prev[name]
				m.prev[name] = [2]int64{msgs, bytes}
				r := append(m.recent[name], rate{float64(msgs - p[0]), float64(bytes - p[1])})
				m.recent[name] = r[max(0, len(r)-rateSeconds):]
			}
			for _, g := range m.groups {
				cur.Out += g.delivered.Load()
				cur.Acked += g.acked.Load()
				cur.Failed += g.nacked.Load() + g.timeouts.Load()
				cur.DeadLtrs += g.deadLettered.Load()
			}
			m.ring = append(m.ring, sample{now.Unix(), cur.In - last.In, cur.InBytes - last.InBytes, cur.Out - last.Out,
				cur.Acked - last.Acked, cur.Failed - last.Failed, cur.DeadLtrs - last.DeadLtrs})
			m.ring = m.ring[max(0, len(m.ring)-historySeconds):]
			last = cur
			m.mu.Unlock()
		}
	}
}

func (m *metrics) history() []sample {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.ring)
}

func (m *metrics) rates() map[string]rate {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]rate{}
	for name, rs := range m.recent {
		var sum rate
		for _, r := range rs {
			sum.Messages += r.Messages / float64(len(rs))
			sum.Bytes += r.Bytes / float64(len(rs))
		}
		out[name] = sum
	}
	return out
}

// mergeHistory adds up the brokers' samples second by second.
func mergeHistory(hs [][]sample) []sample {
	sums := map[int64]sample{}
	for _, h := range hs {
		for _, s := range h {
			c := sums[s.T]
			c.T = s.T
			c.In += s.In
			c.InBytes += s.InBytes
			c.Out += s.Out
			c.Acked += s.Acked
			c.Failed += s.Failed
			c.DeadLtrs += s.DeadLtrs
			sums[s.T] = c
		}
	}
	out := []sample{}
	for _, t := range slices.Sorted(maps.Keys(sums)) {
		out = append(out, sums[t])
	}
	return out[max(0, len(out)-historySeconds):]
}

type promWriter struct{ w *bufio.Writer }

func (p promWriter) head(name, kind, help string) {
	fmt.Fprintf(p.w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
}

func (p promWriter) val(name string, v float64, labels ...string) {
	p.w.WriteString(name)
	if len(labels) > 0 {
		p.w.WriteByte('{')
		for i := 0; i < len(labels); i += 2 {
			if i > 0 {
				p.w.WriteByte(',')
			}
			fmt.Fprintf(p.w, "%s=\"%s\"", labels[i], promEscape.Replace(labels[i+1]))
		}
		p.w.WriteByte('}')
	}
	p.w.WriteByte(' ')
	p.w.WriteString(strconv.FormatFloat(v, 'g', -1, 64))
	p.w.WriteByte('\n')
}

var promEscape = strings.NewReplacer(`\`, `\\`, "\"", `\"`, "\n", `\n`)

// write emits the Prometheus text format. A broker reports only what it is
// responsible for (partitions it hosts, groups it coordinates), so summing over
// brokers in a query never counts anything twice.
func (m *metrics) write(out io.Writer) error {
	p := promWriter{bufio.NewWriter(out)}
	s := m.b.localStats()
	names := map[uint64]string{metaTopicID: "__meta", groupTopicID: "__groups"}
	topics, _ := m.b.meta.all()
	for _, t := range topics {
		names[t.ID] = t.Name
	}

	single := func(name, kind, help string, v float64) {
		p.head(name, kind, help)
		p.val(name, v)
	}
	single("pulsemq_uptime_seconds", "gauge", "Seconds since the broker started.", time.Since(m.b.started).Seconds())
	single("pulsemq_connections", "gauge", "Open client and peer connections.", float64(m.connections.Load()))
	single("pulsemq_forwarded_requests_total", "counter", "Requests relayed to another broker.", float64(m.forwarded.Load()))
	single("pulsemq_duplicate_batches_total", "counter", "Retried batches recognised by producer sequence and not stored again.", float64(m.duplicates.Load()))
	single("pulsemq_corrupt_reads_total", "counter", "Reads that hit a batch with a bad checksum.", float64(m.corruption.Load()))
	single("pulsemq_auth_failures_total", "counter", "Connections rejected for a wrong token.", float64(m.authFailures.Load()))
	single("pulsemq_segments_deleted_total", "counter", "Log segments removed by retention.", float64(m.segmentsDeleted.Load()))
	single("pulsemq_log_truncations_total", "counter", "Times a replica here discarded a diverged log suffix.", float64(s.Truncations))
	single("pulsemq_goroutines", "gauge", "Running goroutines.", float64(runtime.NumGoroutine()))
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	single("pulsemq_heap_bytes", "gauge", "Heap memory in use.", float64(ms.HeapInuse))

	m.mu.Lock()
	tms, gms := maps.Clone(m.topics), maps.Clone(m.groups)
	m.mu.Unlock()
	tnames, gnames := slices.Sorted(maps.Keys(tms)), slices.Sorted(maps.Keys(gms))
	p.head("pulsemq_topic_messages_in_total", "counter", "Messages stored by partition leaders on this broker.")
	for _, n := range tnames {
		p.val("pulsemq_topic_messages_in_total", float64(tms[n].messages.Load()), "topic", n)
	}
	p.head("pulsemq_topic_bytes_in_total", "counter", "Encoded bytes stored by partition leaders on this broker.")
	for _, n := range tnames {
		p.val("pulsemq_topic_bytes_in_total", float64(tms[n].bytes.Load()), "topic", n)
	}

	part := func(name, kind, help string, get func(*partitionStat) float64) {
		p.head(name, kind, help)
		for i := range s.Partitions {
			ps := &s.Partitions[i]
			if n := names[ps.TopicID]; n != "" {
				p.val(name, get(ps), "topic", n, "partition", strconv.Itoa(int(ps.Partition)))
			}
		}
	}
	part("pulsemq_partition_is_leader", "gauge", "1 if this broker leads the partition.", func(s *partitionStat) float64 {
		if s.Role == "leader" {
			return 1
		}
		return 0
	})
	part("pulsemq_partition_epoch", "gauge", "Leader epoch known to this replica.", func(s *partitionStat) float64 { return float64(s.Epoch) })
	part("pulsemq_partition_log_start_offset", "gauge", "First retained offset.", func(s *partitionStat) float64 { return float64(s.Start) })
	part("pulsemq_partition_log_end_offset", "gauge", "End of this replica's log.", func(s *partitionStat) float64 { return float64(s.End) })
	part("pulsemq_partition_high_watermark", "gauge", "End of the committed records known to this replica.", func(s *partitionStat) float64 { return float64(s.HW) })
	part("pulsemq_partition_size_bytes", "gauge", "Log size on disk.", func(s *partitionStat) float64 { return float64(s.Bytes) })
	p.head("pulsemq_replica_lag", "gauge", "Records a follower is behind, reported by the leader.")
	for i := range s.Partitions {
		ps := &s.Partitions[i]
		for _, f := range ps.Peers {
			if n := names[ps.TopicID]; n != "" {
				p.val("pulsemq_replica_lag", float64(f.Lag), "topic", n, "partition", strconv.Itoa(int(ps.Partition)), "follower", strconv.Itoa(int(f.ID)))
			}
		}
	}
	p.head("pulsemq_under_replicated_partitions", "gauge", "Partitions led here with a follower that is not in sync.")
	under := 0
	for i := range s.Partitions {
		if slices.ContainsFunc(s.Partitions[i].Peers, func(f replicaPeer) bool { return !f.InSync }) {
			under++
		}
	}
	p.val("pulsemq_under_replicated_partitions", float64(under))

	grp := func(name, help string, get func(*groupMetrics) *atomic.Int64) {
		p.head(name, "counter", help)
		for _, n := range gnames {
			p.val(name, float64(get(gms[n]).Load()), "group", n)
		}
	}
	grp("pulsemq_group_delivered_total", "Deliveries handed to consumers, retries included.", func(g *groupMetrics) *atomic.Int64 { return &g.delivered })
	grp("pulsemq_group_acked_total", "Deliveries acknowledged.", func(g *groupMetrics) *atomic.Int64 { return &g.acked })
	grp("pulsemq_group_nacked_total", "Deliveries rejected by consumers.", func(g *groupMetrics) *atomic.Int64 { return &g.nacked })
	grp("pulsemq_group_ack_timeouts_total", "Deliveries that were not settled in time.", func(g *groupMetrics) *atomic.Int64 { return &g.timeouts })
	grp("pulsemq_group_stale_settlements_total", "Settlements that arrived after the delivery was revoked.", func(g *groupMetrics) *atomic.Int64 { return &g.stale })
	grp("pulsemq_group_dead_lettered_total", "Records moved to a dead-letter queue.", func(g *groupMetrics) *atomic.Int64 { return &g.deadLettered })
	grp("pulsemq_group_expired_unread_total", "Records deleted by retention before the group read them.", func(g *groupMetrics) *atomic.Int64 { return &g.expired })
	grp("pulsemq_group_sessions_lost_total", "Members removed because their heartbeats stopped.", func(g *groupMetrics) *atomic.Int64 { return &g.sessionsLost })
	p.head("pulsemq_group_members", "gauge", "Current members of a group coordinated here.")
	for _, g := range s.Groups {
		p.val("pulsemq_group_members", float64(len(g.Members)), "group", g.Name)
	}
	p.head("pulsemq_group_committed_offset", "gauge", "Committed offset. Lag is max by (topic, partition) of the high watermark minus this.")
	for _, g := range s.Groups {
		for _, ps := range g.Positions {
			p.val("pulsemq_group_committed_offset", float64(ps.Committed), "group", g.Name, "topic", ps.Topic, "partition", strconv.Itoa(int(ps.Partition)))
		}
	}
	if v, err := m.b.view(m.b.ctx); err == nil {
		p.head("pulsemq_group_lag", "gauge", "Records not yet finished by the group, reported by its coordinator.")
		own := map[string]bool{}
		for _, g := range s.Groups {
			own[g.Name] = true
		}
		for _, g := range v.Groups {
			for _, gp := range g.Partitions {
				if own[g.Name] {
					p.val("pulsemq_group_lag", float64(gp.Lag), "group", g.Name, "topic", gp.Topic, "partition", strconv.Itoa(int(gp.Partition)))
				}
			}
		}
	}
	p.head("pulsemq_dlq_pending", "gauge", "Unresolved dead letters.")
	for _, d := range s.DLQs {
		p.val("pulsemq_dlq_pending", float64(d.Pending), "topic", d.Topic)
	}

	p.head("pulsemq_request_duration_seconds", "histogram", "Time to answer a request, long polls included.")
	for i := range m.apis {
		h := &m.apis[i].latency
		var total uint64
		for j := range h.counts {
			total += h.counts[j].Load()
		}
		if total == 0 {
			continue
		}
		api, cum := wire.API(i).String(), uint64(0)
		for j, le := range buckets {
			cum += h.counts[j].Load()
			p.val("pulsemq_request_duration_seconds_bucket", float64(cum), "api", api, "le", strconv.FormatFloat(le, 'g', -1, 64))
		}
		p.val("pulsemq_request_duration_seconds_bucket", float64(total), "api", api, "le", "+Inf")
		p.val("pulsemq_request_duration_seconds_sum", float64(h.sumNs.Load())/1e9, "api", api)
		p.val("pulsemq_request_duration_seconds_count", float64(total), "api", api)
	}
	p.head("pulsemq_request_errors_total", "counter", "Requests answered with an error, by protocol error code.")
	for i := range m.apis {
		m.apis[i].errors.Range(func(k, v any) bool {
			p.val("pulsemq_request_errors_total", float64(v.(*atomic.Int64).Load()), "api", wire.API(i).String(), "code", strconv.Itoa(int(k.(wire.Code))))
			return true
		})
	}
	return p.w.Flush()
}
