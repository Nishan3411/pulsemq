package storage

const (
	seqWindow    = 64    // recent sequences remembered per producer
	maxProducers = 10000 // producers remembered per partition
)

type seqEntry struct {
	seq   uint64
	base  int64
	count int
}

type producerState struct {
	recent [seqWindow]seqEntry // ring buffer
	n      int
	lastTS int64
}

// producerTable remembers recently written producer sequences so a retry whose
// first attempt succeeded is not appended twice. It is derived entirely from
// the log, so followers hold the same state and it survives failover.
type producerTable struct{ m map[uint64]*producerState }

func newProducerTable() *producerTable { return &producerTable{m: map[uint64]*producerState{}} }

func (t *producerTable) find(id, seq uint64) (base int64, count int, ok bool) {
	p := t.m[id]
	if p == nil {
		return 0, 0, false
	}
	for _, e := range p.recent[:min(p.n, seqWindow)] {
		if e.seq == seq {
			return e.base, e.count, true
		}
	}
	return 0, 0, false
}

func (t *producerTable) add(id, seq uint64, base int64, count int, ts int64) {
	p := t.m[id]
	if p == nil {
		if len(t.m) >= maxProducers {
			t.evict()
		}
		p = &producerState{}
		t.m[id] = p
	}
	p.recent[p.n%seqWindow] = seqEntry{seq, base, count}
	p.n++
	p.lastTS = ts
}

// evict drops the producers that have been silent longest. Dropping a tenth at
// once keeps the scan cost amortised.
func (t *producerTable) evict() {
	var lo, hi int64
	first := true
	for _, p := range t.m {
		if first || p.lastTS < lo {
			lo = p.lastTS
		}
		if first || p.lastTS > hi {
			hi = p.lastTS
		}
		first = false
	}
	cut, dropped := lo+(hi-lo)/10, 0
	for id, p := range t.m {
		if p.lastTS <= cut && dropped < maxProducers/10 {
			delete(t.m, id)
			dropped++
		}
	}
}
