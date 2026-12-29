package record

import (
	"bytes"
	"errors"
	"testing"

	"github.com/Nishan3411/pulsemq/internal/wire"
)

func sample() []Record {
	return []Record{
		{Timestamp: 1, Key: []byte("k"), Value: []byte("v"), Headers: []Header{{"h", []byte("x")}, {"nil", nil}}},
		{Timestamp: 2, Value: []byte{}},
		{Timestamp: 3, Key: []byte{}, Value: bytes.Repeat([]byte("z"), 300)},
	}
}

func TestBatchRoundTrip(t *testing.T) {
	raw := NewBatch(sample(), AttrControl, 7, 9, 42)
	Finalize(raw, 100, 3)
	b, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if b.BaseOffset != 100 || b.Epoch != 3 || b.ProducerID != 7 || b.Sequence != 9 || b.Timestamp != 42 || b.NextOffset() != 103 || !b.Control() {
		t.Fatalf("header mismatch: %+v", b)
	}
	recs, err := b.Records()
	if err != nil {
		t.Fatal(err)
	}
	if recs[2].Offset != 102 || recs[1].Key != nil || recs[1].Value == nil || recs[2].Key == nil {
		t.Fatalf("nil/empty distinction or offsets lost: %+v", recs)
	}
	if v, ok := recs[0].Header("h"); !ok || string(v) != "x" {
		t.Fatal("header lost")
	}
}

// Every single-bit error anywhere in a batch must be detected.
func TestEveryBitFlipIsDetected(t *testing.T) {
	raw := NewBatch(sample()[:2], 0, 1, 1, 1)
	Finalize(raw, 5, 1)
	for i := range raw {
		for bit := 0; bit < 8; bit++ {
			raw[i] ^= 1 << bit
			if _, err := Parse(raw); err == nil {
				t.Fatalf("flip of byte %d bit %d was not detected", i, bit)
			}
			raw[i] ^= 1 << bit
		}
	}
}

func TestEveryTruncationIsDetected(t *testing.T) {
	raw := NewBatch(sample(), 0, 1, 1, 1)
	Finalize(raw, 5, 1)
	for n := 0; n < len(raw); n++ {
		if _, err := Parse(raw[:n]); !errors.Is(err, ErrShort) {
			t.Fatalf("prefix of %d bytes: got %v, want ErrShort", n, err)
		}
	}
}

func FuzzParse(f *testing.F) {
	raw := NewBatch(sample(), 0, 1, 1, 1)
	Finalize(raw, 5, 1)
	f.Add(raw)
	f.Add(make([]byte, 100))
	f.Fuzz(func(t *testing.T, b []byte) {
		if bt, err := Parse(b); err == nil {
			_, _ = bt.Records()
		}
		Decode(wire.NewReader(b))
	})
}
