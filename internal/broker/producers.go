package broker

import (
	"cmp"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/Nishan3411/pulsemq/internal/proto"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

const (
	maxTrackedProducers = 500
	forgetProducerAfter = time.Hour
)

// ProducerView is what a broker remembers about somebody who publishes through
// it. A request is counted by the broker that received it from the client, so
// adding up all brokers counts nothing twice.
type ProducerView struct {
	ID       string           `json:"id"`  // the client's random number, or "http" and an address
	Via      string           `json:"via"` // tcp or http
	Addr     string           `json:"addr"`
	Topics   map[string]int64 `json:"topics"` // messages stored since the broker started
	Messages int64            `json:"messages"`
	Requests int64            `json:"requests"`
	Failed   int64            `json:"failed"` // requests answered with an error
	Quorum   int64            `json:"quorum"` // requests that waited for a majority
	First    int64            `json:"first"`
	Last     int64            `json:"last"`
	Error    string           `json:"error,omitempty"` // the latest one
}

// producerBook lives in memory only. It is for operators; deduplication has its
// own table, derived from the log.
type producerBook struct {
	mu sync.Mutex
	m  map[string]*ProducerView
}

func (p *producerBook) note(via, addr string, q *proto.Produce, err error) {
	id := via + " " + addr
	if q.ProducerID != 0 {
		id = fmt.Sprintf("%016x", q.ProducerID)
	}
	now := time.Now().UnixMilli()
	p.mu.Lock()
	defer p.mu.Unlock()
	v := p.m[id]
	if v == nil {
		if p.m == nil {
			p.m = map[string]*ProducerView{}
		}
		if len(p.m) >= maxTrackedProducers {
			p.forget(now)
		}
		v = &ProducerView{ID: id, Via: via, Topics: map[string]int64{}, First: now}
		p.m[id] = v
	}
	v.Addr, v.Last = addr, now
	v.Requests++
	if q.Acks == proto.AcksQuorum {
		v.Quorum++
	}
	if err != nil {
		v.Failed++
		v.Error = wireErr(err).Error()
		return
	}
	v.Topics[q.Topic] += int64(len(q.Records))
	v.Messages += int64(len(q.Records))
}

// forget drops producers that are silent for an hour, or else the most silent one.
func (p *producerBook) forget(now int64) {
	var oldest *ProducerView
	for id, v := range p.m {
		if now-v.Last > forgetProducerAfter.Milliseconds() {
			delete(p.m, id)
		} else if oldest == nil || v.Last < oldest.Last {
			oldest = v
		}
	}
	if len(p.m) >= maxTrackedProducers && oldest != nil {
		delete(p.m, oldest.ID)
	}
}

func (p *producerBook) list() []ProducerView {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]ProducerView, 0, len(p.m))
	for _, v := range p.m {
		c := *v
		c.Topics = map[string]int64{}
		for t, n := range v.Topics {
			c.Topics[t] = n
		}
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b ProducerView) int { return cmp.Or(cmp.Compare(b.Last, a.Last), cmp.Compare(a.ID, b.ID)) })
	return out
}

// noteProducer records a request that came from a client, not from a broker.
func (b *Broker) noteProducer(via, addr string, q *proto.Produce, err error) {
	if wire.CodeOf(wireErr(err)) == wire.CodeUnknownTopic {
		return // names are free text; only topics that exist are remembered
	}
	b.producers.note(via, addr, q, err)
}
