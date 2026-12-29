package storage

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/Nishan3411/pulsemq/internal/record"
)

func batch(n int, tag string, pid, seq uint64, ts int64) []byte {
	recs := make([]record.Record, n)
	for i := range recs {
		recs[i] = record.Record{Timestamp: ts, Value: []byte(fmt.Sprintf("%s-%d", tag, i))}
	}
	return record.NewBatch(recs, 0, pid, seq, ts)
}

func open(t testing.TB, dir string, segBytes int64) *Log {
	t.Helper()
	l, err := Open(dir, Options{SegmentBytes: segBytes, IndexInterval: 200, Logf: t.Logf})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func appendN(t testing.TB, l *Log, batches, per int, epoch uint32) {
	t.Helper()
	for i := 0; i < batches; i++ {
		_, err := l.Append(batch(per, fmt.Sprintf("e%d-b%d", epoch, i), 0, 0, 1000+int64(i)), epoch)
		must(t, err)
	}
}

// readAll reads from off to the end and checks offsets are contiguous.
func readAll(t testing.TB, l *Log, off, limit int64) []record.Record {
	t.Helper()
	var out []record.Record
	for {
		raw, err := l.Read(off, 500, limit)
		must(t, err)
		if len(raw) == 0 {
			return out
		}
		bs, err := record.ParseAll(raw)
		must(t, err)
		for _, b := range bs {
			rs, err := b.Records()
			must(t, err)
			for _, r := range rs {
				if r.Offset < off {
					continue
				}
				if r.Offset != off {
					t.Fatalf("got offset %d, want %d", r.Offset, off)
				}
				out = append(out, r)
				off++
			}
		}
	}
}

func TestAppendReadAcrossSegmentsAndReopen(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 2000)
	appendN(t, l, 200, 3, 1)
	if l.Segments() < 5 {
		t.Fatalf("expected several segments, got %d", l.Segments())
	}
	check := func(l *Log) {
		for _, from := range []int64{0, 1, 299, 300, 598, 599, 600} {
			if got := len(readAll(t, l, from, l.End())); got != int(600-from) {
				t.Fatalf("from %d: read %d", from, got)
			}
		}
	}
	check(l)
	must(t, l.Close())
	l = open(t, dir, 2000)
	if l.End() != 600 {
		t.Fatalf("end after reopen = %d", l.End())
	}
	check(l)
}

func TestReadStopsAtLimit(t *testing.T) {
	l := open(t, t.TempDir(), 1<<20)
	appendN(t, l, 10, 5, 1)
	if got := len(readAll(t, l, 0, 20)); got != 20 {
		t.Fatalf("read %d records below the limit, want 20", got)
	}
	if raw, err := l.Read(20, 1000, 20); err != nil || raw != nil {
		t.Fatalf("read at limit: %v %v", raw, err)
	}
	if _, err := l.Read(51, 1000, 100); !errors.Is(err, ErrOffsetRange) {
		t.Fatalf("read past end: %v", err)
	}
}

func TestSmallMaxBytesStillReturnsOneBatch(t *testing.T) {
	l := open(t, t.TempDir(), 1<<20)
	appendN(t, l, 30, 2, 1)
	for off := int64(0); off < 60; off++ {
		raw, err := l.Read(off, 1, l.End())
		must(t, err)
		b, err := record.Parse(raw)
		must(t, err)
		if b.BaseOffset > off || b.NextOffset() <= off || len(b.Raw) != len(raw) {
			t.Fatalf("offset %d: got batch [%d,%d)", off, b.BaseOffset, b.NextOffset())
		}
	}
}

func TestLargeBatchBeyondMaxBytes(t *testing.T) {
	l := open(t, t.TempDir(), 1<<30)
	appendN(t, l, 3, 1, 1)
	_, err := l.Append(record.NewBatch([]record.Record{{Value: make([]byte, 3<<20)}}, 0, 0, 0, 1), 1)
	must(t, err)
	raw, err := l.Read(3, 100, l.End())
	must(t, err)
	if len(raw) < 3<<20 {
		t.Fatalf("large batch was not returned whole: %d bytes", len(raw))
	}
}

// Cut the active segment at every byte of its last batches: recovery must keep
// exactly the batches that are complete, and the log must accept new appends.
func TestRecoveryAtEveryTornByte(t *testing.T) {
	src := t.TempDir()
	l := open(t, src, 1<<20)
	appendN(t, l, 4, 2, 1)
	must(t, l.Close())
	seg := filepath.Join(src, fmt.Sprintf("%020d.log", 0))
	data, err := os.ReadFile(seg)
	must(t, err)
	epochs, err := os.ReadFile(filepath.Join(src, "epochs.json"))
	must(t, err)
	size := len(data) / 4
	for cut := 0; cut <= len(data); cut += 7 {
		dir := t.TempDir()
		must(t, os.WriteFile(filepath.Join(dir, filepath.Base(seg)), data[:cut], 0o600))
		must(t, os.WriteFile(filepath.Join(dir, "epochs.json"), epochs, 0o600))
		l, err := Open(dir, Options{})
		must(t, err)
		if want := int64(cut / size * 2); l.End() != want {
			t.Fatalf("cut at %d: end %d, want %d", cut, l.End(), want)
		}
		appendN(t, l, 1, 1, 2)
		readAll(t, l, 0, l.End())
		must(t, l.Close())
	}
}

func TestRecoveryStopsAtCorruptionAndKeepsTail(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 1<<20)
	appendN(t, l, 10, 1, 1)
	must(t, l.Close())
	seg := filepath.Join(dir, fmt.Sprintf("%020d.log", 0))
	data, _ := os.ReadFile(seg)
	data[len(data)/2+20] ^= 0xff
	must(t, os.WriteFile(seg, data, 0o600))
	l = open(t, dir, 1<<20)
	if l.End() != 5 {
		t.Fatalf("end = %d, want 5", l.End())
	}
	if _, err := os.Stat(filepath.Join(dir, fmt.Sprintf("%020d.torn", 0))); err != nil {
		t.Fatal("discarded bytes were not preserved:", err)
	}
}

func TestSealedSegmentCorruptionRefusesToOpen(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 500)
	appendN(t, l, 40, 1, 1)
	must(t, l.Close())
	seg := filepath.Join(dir, fmt.Sprintf("%020d.log", 0))
	data, _ := os.ReadFile(seg)
	must(t, os.WriteFile(seg, data[:len(data)-10], 0o600))
	if _, err := Open(dir, Options{SegmentBytes: 500}); err == nil {
		t.Fatal("a damaged sealed segment must not be silently accepted")
	}
}

func TestDamagedIndexIsRebuilt(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 2000)
	appendN(t, l, 100, 2, 1)
	must(t, l.Close())
	ix, _ := filepath.Glob(filepath.Join(dir, "*.index"))
	for i, p := range ix {
		if i%2 == 0 {
			must(t, os.Remove(p))
		} else {
			must(t, os.WriteFile(p, []byte("garbage!garbage!"), 0o600))
		}
	}
	l = open(t, dir, 2000)
	if n := len(readAll(t, l, 0, l.End())); n != 200 {
		t.Fatalf("read %d", n)
	}
}

func TestTruncateAndEpochHistory(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 700)
	appendN(t, l, 10, 2, 1) // [0,20)
	appendN(t, l, 10, 2, 3) // [20,40)
	appendN(t, l, 10, 2, 5) // [40,60)
	for _, c := range []struct {
		ask, epoch uint32
		end        int64
	}{{1, 1, 20}, {2, 1, 20}, {3, 3, 40}, {4, 3, 40}, {5, 5, 60}, {9, 5, 60}} {
		e, end, ok := l.EndOffsetForEpoch(c.ask)
		if !ok || e != c.epoch || end != c.end {
			t.Fatalf("epoch %d: got (%d,%d,%v)", c.ask, e, end, ok)
		}
	}
	if _, _, ok := l.EndOffsetForEpoch(0); ok {
		t.Fatal("epoch 0 should be unknown")
	}
	must(t, l.TruncateTo(31)) // inside batch [30,32)
	if end, ep := l.Tail(); end != 30 || ep != 3 {
		t.Fatalf("tail after truncate: %d epoch %d", end, ep)
	}
	readAll(t, l, 0, l.End())
	appendN(t, l, 2, 2, 7)
	must(t, l.Close())
	l = open(t, dir, 700)
	if end, ep := l.Tail(); end != 34 || ep != 7 || l.EpochAt(29) != 3 || l.EpochAt(30) != 7 {
		t.Fatalf("after reopen: end %d epoch %d", end, ep)
	}
	if err := l.TruncateTo(0); err != nil || l.End() != 0 {
		t.Fatalf("truncate to zero: %v end %d", err, l.End())
	}
}

func TestReplicatedCopyIsIdentical(t *testing.T) {
	a, b := open(t, t.TempDir(), 900), open(t, t.TempDir(), 900)
	appendN(t, a, 50, 3, 2)
	for b.End() < a.End() {
		raw, err := a.Read(b.End(), 400, a.End())
		must(t, err)
		must(t, b.AppendReplicated(raw))
	}
	ra, _ := a.Read(0, 1<<20, a.End())
	rb, _ := b.Read(0, 1<<20, b.End())
	if string(ra) != string(rb) {
		t.Fatal("replica differs from leader")
	}
	raw, _ := a.Read(0, 10, a.End())
	if err := b.AppendReplicated(raw); !errors.Is(err, ErrGap) {
		t.Fatalf("non-contiguous append: %v", err)
	}
}

func TestProducerDeduplication(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 1<<20)
	first, err := l.Append(batch(3, "a", 77, 1, 1), 1)
	must(t, err)
	_, err = l.Append(batch(2, "b", 77, 2, 1), 1)
	must(t, err)
	check := func(l *Log) {
		again, err := l.Append(batch(3, "a", 77, 1, 1), 1)
		must(t, err)
		if !again.Duplicate || again.Base != first.Base || again.Last != first.Last || l.End() != 5 {
			t.Fatalf("retry was appended again: %+v end %d", again, l.End())
		}
	}
	check(l)
	must(t, l.Close())
	l = open(t, dir, 1<<20)
	check(l) // the table is rebuilt from the log
	must(t, l.TruncateTo(3))
	r, err := l.Append(batch(2, "b", 77, 2, 1), 1)
	must(t, err)
	if r.Duplicate {
		t.Fatal("a truncated sequence must be writable again")
	}
}

func TestRetention(t *testing.T) {
	l := open(t, t.TempDir(), 1000)
	appendN(t, l, 100, 2, 1) // timestamps 1000..1099
	segs := l.Segments()
	if n, _ := l.ApplyRetention(Retention{MaxBytes: 3000}, 2000, 0); n != 0 {
		t.Fatal("retention removed uncommitted data")
	}
	n, err := l.ApplyRetention(Retention{MaxBytes: 3000}, 2000, l.End())
	must(t, err)
	if n == 0 || l.Segments() != segs-n || l.Size() < 3000 || l.Size() > 4200 {
		t.Fatalf("size retention: removed %d, size %d", n, l.Size())
	}
	start := l.Start()
	if _, err := l.Read(start-1, 10, l.End()); !errors.Is(err, ErrOffsetRange) {
		t.Fatalf("read below start: %v", err)
	}
	if e := l.EpochAt(start); e != 1 {
		t.Fatalf("epoch history lost: %d", e)
	}
	_, err = l.ApplyRetention(Retention{MaxAgeMs: 100}, 100000, l.End())
	must(t, err)
	if l.Start() != 200 || l.End() != 200 || l.DataEnd() != 200 {
		t.Fatalf("a quiet log should expire completely: [%d,%d)", l.Start(), l.End())
	}
}

func TestOffsetForTime(t *testing.T) {
	l := open(t, t.TempDir(), 1000)
	appendN(t, l, 100, 2, 1)
	for ts, want := range map[int64]int64{0: 0, 1000: 0, 1050: 100, 1099: 198, 5000: 200} {
		if got, err := l.OffsetForTime(ts); err != nil || got != want {
			t.Fatalf("time %d: got %d, want %d (%v)", ts, got, want, err)
		}
	}
}

func TestDataEndIgnoresControlBatches(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 300)
	appendN(t, l, 2, 1, 1)
	for i := 0; i < 20; i++ {
		_, err := l.Append(record.NewBatch([]record.Record{{}}, record.AttrControl, 0, 0, 1), uint32(i+2))
		must(t, err)
	}
	if l.DataEnd() != 2 {
		t.Fatal(l.DataEnd())
	}
	must(t, l.Close())
	if l = open(t, dir, 300); l.DataEnd() != 2 {
		t.Fatalf("after reopen: %d", l.DataEnd())
	}
}

// Random operations compared with an in-memory model.
func TestAgainstModel(t *testing.T) {
	for seed := int64(0); seed < 15; seed++ {
		rng := rand.New(rand.NewSource(seed))
		dir := t.TempDir()
		l := open(t, dir, 1500)
		var model []string // value per offset
		var bounds []int64 // batch starts
		epoch, start := uint32(1), int64(0)
		for op := 0; op < 300; op++ {
			switch k := rng.Intn(20); {
			case k < 14:
				n := rng.Intn(5) + 1
				tag := fmt.Sprintf("s%d-o%d", seed, op)
				bounds = append(bounds, int64(len(model)))
				_, err := l.Append(batch(n, tag, 0, 0, int64(op)), epoch)
				must(t, err)
				for i := 0; i < n; i++ {
					model = append(model, fmt.Sprintf("%s-%d", tag, i))
				}
			case k == 14:
				epoch++
			case k == 15 && len(bounds) > 0:
				at := bounds[rng.Intn(len(bounds))]
				if at < start {
					continue
				}
				must(t, l.TruncateTo(at))
				model = model[:at]
				for len(bounds) > 0 && bounds[len(bounds)-1] >= at {
					bounds = bounds[:len(bounds)-1]
				}
			case k == 16:
				_, err := l.DeletePrefix(int64(rng.Intn(len(model) + 1)))
				must(t, err)
				start = l.Start()
			case k == 17:
				must(t, l.Close())
				l = open(t, dir, 1500)
			default:
				from := start
				if int64(len(model)) > start {
					from += rng.Int63n(int64(len(model)) - start)
				}
				recs := readAll(t, l, from, l.End())
				if int64(len(recs)) != int64(len(model))-from {
					t.Fatalf("seed %d op %d: read %d, want %d", seed, op, len(recs), int64(len(model))-from)
				}
				for _, r := range recs {
					if string(r.Value) != model[r.Offset] {
						t.Fatalf("seed %d: offset %d holds %q, want %q", seed, r.Offset, r.Value, model[r.Offset])
					}
				}
			}
			if l.End() != int64(len(model)) {
				t.Fatalf("seed %d op %d: end %d, want %d", seed, op, l.End(), len(model))
			}
		}
	}
}

func TestEpochStartsCountsControlRecords(t *testing.T) {
	l := &Log{epochs: []epochStart{{1, 0}, {3, 10}, {4, 25}}}
	for _, c := range []struct{ from, to, want int64 }{{0, 30, 3}, {1, 30, 2}, {10, 25, 1}, {26, 30, 0}, {0, 0, 0}} {
		if got := l.EpochStarts(c.from, c.to); got != c.want {
			t.Errorf("EpochStarts(%d, %d) = %d, want %d", c.from, c.to, got, c.want)
		}
	}
}
