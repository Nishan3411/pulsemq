package delivery

import (
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"github.com/Nishan3411/pulsemq/internal/record"
)

var t0 = time.UnixMilli(1_000_000)

func at(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }

func tags() func() uint64 {
	var n uint64
	return func() uint64 { n++; return n }
}

func window(mode Mode, attempts, n int) *Window {
	c := DefaultConfig()
	c.Mode, c.MaxAttempts, c.AckTimeoutMs, c.BackoffInitialMs = mode, attempts, 1000, 100
	w := NewWindow(c, Position{}, tags())
	fill(w, n)
	return w
}

func fill(w *Window, n int) {
	for i := 0; i < n; i++ {
		w.Add(record.Record{Offset: w.Next(), Value: []byte("v")}, false)
	}
}

func offsets(ds []Delivery) []int64 {
	out := []int64{}
	for _, d := range ds {
		out = append(out, d.Record.Offset)
	}
	return out
}

func want(t *testing.T, got []Delivery, off ...int64) {
	t.Helper()
	if off == nil {
		off = []int64{}
	}
	if !reflect.DeepEqual(offsets(got), off) {
		t.Fatalf("delivered %v, want %v", offsets(got), off)
	}
}

func TestCommitAdvancesOnlyOverFinishedPrefix(t *testing.T) {
	w := window(Shared, 5, 4)
	d := w.Take("a", 10, 1e6, at(0))
	want(t, d, 0, 1, 2, 3)
	w.Ack(1, d[1].Tag, at(1))
	w.Ack(2, d[2].Tag, at(1))
	if w.Committed() != 0 {
		t.Fatal("committed past an unacknowledged record")
	}
	if p := w.Position(); !reflect.DeepEqual(p.Done, [][2]int64{{1, 3}}) {
		t.Fatalf("done ranges: %v", p.Done)
	}
	w.Ack(0, d[0].Tag, at(1))
	if w.Committed() != 3 {
		t.Fatal(w.Committed())
	}
	if w.Ack(0, d[0].Tag, at(1)) {
		t.Fatal("double ack accepted")
	}
}

func TestOrderedNackBlocksAndRevokes(t *testing.T) {
	w := window(Ordered, 5, 5)
	d := w.Take("a", 3, 1e6, at(0))
	w.Ack(0, d[0].Tag, at(1))
	w.Nack(1, d[1].Tag, -1, "boom", at(1))
	if w.Ack(2, d[2].Tag, at(2)) {
		t.Fatal("record 2 was revoked; acknowledging it must fail")
	}
	want(t, w.Take("a", 10, 1e6, at(50)))
	again := w.Take("a", 10, 1e6, at(101))
	want(t, again, 1, 2, 3, 4)
	if again[0].Attempt != 2 || again[1].Attempt != 1 {
		t.Fatalf("attempts: %d %d, want 2 1", again[0].Attempt, again[1].Attempt)
	}
}

func TestSharedNackDoesNotBlock(t *testing.T) {
	w := window(Shared, 5, 4)
	d := w.Take("a", 2, 1e6, at(0))
	w.Nack(0, d[0].Tag, -1, "boom", at(0))
	want(t, w.Take("b", 10, 1e6, at(1)), 2, 3)
	if !w.Ack(1, d[1].Tag, at(1)) {
		t.Fatal("record 1 must stay with its consumer")
	}
	want(t, w.Take("b", 10, 1e6, at(100)), 0)
}

func TestBackoffGrowsToMaximum(t *testing.T) {
	c := DefaultConfig()
	c.BackoffInitialMs, c.BackoffMaxMs, c.BackoffFactor = 100, 1000, 3
	for i, ms := range []int64{100, 300, 900, 1000, 1000} {
		if got := c.Backoff(i + 1).Milliseconds(); got != ms {
			t.Fatalf("failure %d: %d ms, want %d", i+1, got, ms)
		}
	}
	if c.Backoff(5000) != time.Second {
		t.Fatal("overflow")
	}
}

func TestExhaustedRecordIsDeadLetteredBeforeCommit(t *testing.T) {
	for _, mode := range []Mode{Ordered, Shared} {
		w := window(mode, 3, 2)
		now := 0
		for i := 0; i < 3; i++ {
			d := w.Take("a", 1, 1e6, at(now))
			want(t, d, 0)
			w.Nack(0, d[0].Tag, 0, fmt.Sprint("try ", i), at(now))
			now++
		}
		dl := w.TakeDead()
		if len(dl) != 1 || dl[0].Attempts != 3 || dl[0].Reason != "try 2" {
			t.Fatalf("%s: dead letters %+v", mode, dl)
		}
		if len(w.TakeDead()) != 0 {
			t.Fatal("handed out twice")
		}
		if w.Committed() != 0 {
			t.Fatal("committed before the dead-letter copy exists")
		}
		if n := len(w.Take("a", 5, 1e6, at(now))); (mode == Ordered) != (n == 0) {
			t.Fatalf("%s: %d records overtook the dead one", mode, n)
		}
		w.DeadDone(0, false, at(now))
		if len(w.TakeDead()) != 1 {
			t.Fatal("a failed copy must be retried")
		}
		w.DeadDone(0, true, at(now))
		if w.Committed() != 1 {
			t.Fatal(w.Committed())
		}
	}
}

func TestUnlimitedAttempts(t *testing.T) {
	w := window(Shared, 0, 1)
	for i := 0; i < 50; i++ {
		d := w.Take("a", 1, 1e6, at(i))
		want(t, d, 0)
		w.Nack(0, d[0].Tag, 0, "", at(i))
	}
	if len(w.TakeDead()) != 0 {
		t.Fatal("dead-lettered although attempts are unlimited")
	}
}

func TestOrderedTimeoutClock(t *testing.T) {
	w := window(Ordered, 5, 3)
	d := w.Take("a", 3, 1e6, at(0)) // timeout is 1000 ms
	w.Ack(0, d[0].Tag, at(900))
	if w.Expire(at(1500)) != 0 {
		t.Fatal("record 1 became the oldest at 900 and has until 1900")
	}
	if w.Expire(at(1901)) != 1 {
		t.Fatal("record 1 should have expired")
	}
	if w.InFlight() != 0 {
		t.Fatal("record 2 should have been revoked with it")
	}
	again := w.Take("a", 3, 1e6, at(3000))
	want(t, again, 1, 2)
	if again[0].Attempt != 2 || again[1].Attempt != 1 {
		t.Fatal("only the expired record counts as failed")
	}
}

func TestExtend(t *testing.T) {
	w := window(Shared, 5, 2)
	d := w.Take("a", 2, 1e6, at(0))
	w.Extend(0, d[0].Tag, 5*time.Second, at(500))
	if w.Expire(at(2000)) != 1 {
		t.Fatal("only record 1 should expire")
	}
	if !w.Ack(0, d[0].Tag, at(2000)) {
		t.Fatal("extended delivery lost")
	}
}

func TestReleaseCountsFailuresFairly(t *testing.T) {
	attempts := func(w *Window, crashed bool) (out []int) {
		w.Take("a", 3, 1e6, at(0))
		w.Release("a", crashed, at(1))
		for _, d := range w.Take("b", 3, 1e6, at(500)) {
			out = append(out, d.Attempt)
		}
		return
	}
	for _, c := range []struct {
		mode    Mode
		crashed bool
		want    []int
	}{{Ordered, true, []int{2, 1, 1}}, {Shared, true, []int{2, 2, 2}}, {Ordered, false, []int{1, 1, 1}}, {Shared, false, []int{1, 1, 1}}} {
		if got := attempts(window(c.mode, 5, 3), c.crashed); !reflect.DeepEqual(got, c.want) {
			t.Fatalf("%s crashed=%v: attempts %v, want %v", c.mode, c.crashed, got, c.want)
		}
	}
}

func TestRestoreKeepsDoneAndFailures(t *testing.T) {
	w := window(Shared, 3, 6)
	d := w.Take("a", 6, 1e6, at(0))
	w.Ack(0, d[0].Tag, at(0))
	w.Ack(3, d[3].Tag, at(0))
	w.Ack(4, d[4].Tag, at(0))
	w.Nack(1, d[1].Tag, -1, "bad", at(0))
	pos := w.Position()
	r := NewWindow(w.cfg, pos, tags())
	if !reflect.DeepEqual(r.Position(), pos) {
		t.Fatalf("position changed before fetching: %+v vs %+v", r.Position(), pos)
	}
	fill(r, 2)
	if !reflect.DeepEqual(r.Position(), pos) {
		t.Fatalf("position changed while fetching: %+v vs %+v", r.Position(), pos)
	}
	fill(r, 3)
	want(t, r.Take("b", 9, 1e6, at(50)), 2, 5)
	got := r.Take("b", 9, 1e6, at(101))
	want(t, got, 1)
	if got[0].Attempt != 2 {
		t.Fatal("attempt count lost")
	}
}

func TestSkippedRecordsCommit(t *testing.T) {
	w := window(Ordered, 5, 0)
	w.Add(record.Record{Offset: 0}, true)
	w.Add(record.Record{Offset: 1}, true)
	if w.Committed() != 2 || w.Bytes() != 0 {
		t.Fatal(w.Committed(), w.Bytes())
	}
}

func TestJump(t *testing.T) {
	w := window(Shared, 5, 1)
	if _, ok := w.Jump(10); ok {
		t.Fatal("must not jump over records in memory")
	}
	d := w.Take("a", 1, 1e6, at(0))
	w.Ack(0, d[0].Tag, at(0))
	if n, ok := w.Jump(10); !ok || n != 9 || w.Next() != 10 {
		t.Fatal(n, ok, w.Next())
	}
}

// Random consumers that ack, nack, time out, crash and restart the window. Every
// record must end acknowledged or dead-lettered, and in ordered mode records
// must be completed in order when consumers process their batch one by one.
func TestRandomised(t *testing.T) {
	for seed := int64(0); seed < 200; seed++ {
		rng := rand.New(rand.NewSource(seed))
		mode := []Mode{Ordered, Shared}[seed%2]
		c := DefaultConfig()
		c.Mode, c.MaxAttempts, c.AckTimeoutMs, c.BackoffInitialMs, c.BackoffMaxMs = mode, 3, 50, 5, 40
		next := tags()
		w := NewWindow(c, Position{}, next)
		const total = 60
		finished := map[int64]string{}
		var order []int64
		type held struct {
			d []Delivery
		}
		members := map[string]*held{"a": {}, "b": {}}
		produced, now := int64(0), 0
		for step := 0; w.Committed() < total; step++ {
			if step > 200000 {
				t.Fatalf("seed %d: stuck at %d", seed, w.Committed())
			}
			now += rng.Intn(4)
			w.Expire(at(now))
			if w.Next() < total && w.Len() < 20 {
				w.Add(record.Record{Offset: w.Next()}, false)
				produced++
			}
			id := []string{"a", "b"}[rng.Intn(2)]
			if mode == Ordered {
				id = "a" // the coordinator gives an ordered partition to one member
			}
			m := members[id]
			switch k := rng.Intn(100); {
			case k == 0: // coordinator failover
				w = NewWindow(c, w.Position(), next)
			case k < 3: // consumer crash
				w.Release(id, true, at(now))
				m.d = nil
			case len(m.d) == 0:
				m.d = w.Take(id, 1+rng.Intn(5), 1e6, at(now))
			default:
				d := m.d[0]
				m.d = m.d[1:]
				off := d.Record.Offset
				if k < 25 {
					w.Nack(off, d.Tag, -1, "x", at(now))
					m.d = nil // a sequential consumer stops at a failure
				} else if w.Ack(off, d.Tag, at(now)) {
					if finished[off] != "" {
						t.Fatalf("seed %d: record %d finished twice", seed, off)
					}
					finished[off] = "ack"
					order = append(order, off)
				} else {
					m.d = nil
				}
			}
			for _, dl := range w.TakeDead() {
				ok := rng.Intn(3) > 0
				w.DeadDone(dl.Record.Offset, ok, at(now))
				if ok {
					finished[dl.Record.Offset] = "dead"
					order = append(order, dl.Record.Offset)
				}
			}
			for off := int64(0); off < w.Committed(); off++ {
				if finished[off] == "" {
					t.Fatalf("seed %d: committed %d but record %d is unfinished", seed, w.Committed(), off)
				}
			}
		}
		if mode == Ordered {
			for i := range order {
				if order[i] != int64(i) {
					t.Fatalf("seed %d: completion order %v", seed, order)
				}
			}
		}
		if w.Bytes() != 0 || w.InFlight() != 0 {
			t.Fatalf("seed %d: accounting leak: %d bytes", seed, w.Bytes())
		}
	}
}
