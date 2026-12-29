// Package record defines records and the on-disk batch format.
//
// A batch is the unit of append, replication and checksumming:
//
//	crc        u32  CRC-32C of every byte after this field
//	length     u32  number of bytes after this field
//	baseOffset i64
//	epoch      u32  leader epoch that appended the batch
//	attrs      u8   bit 0: control batch (never delivered to consumers)
//	producerID u64  0 when the producer opted out of deduplication
//	sequence   u64
//	timestamp  i64  append time, unix milliseconds
//	count      u32
//	records    count * record
//
// The CRC covers the offset and epoch, so a batch that was written to the wrong
// place is detected, not only a batch whose payload was damaged.
package record

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/Nishan3411/pulsemq/internal/wire"
)

const (
	// HeaderSize is the size of a batch header including crc and length.
	HeaderSize  = 4 + 4 + 8 + 4 + 1 + 8 + 8 + 8 + 4
	minLength   = HeaderSize - 8
	AttrControl = uint8(1)

	// MinRecordSize is the encoding of an empty record.
	MinRecordSize = 8 + 4 + 4 + 2
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

var (
	// ErrShort means the buffer ends before the batch does.
	ErrShort = errors.New("truncated batch")
	// ErrCorrupt means the checksum or structure is wrong.
	ErrCorrupt = errors.New("corrupt batch")
)

// Header is a record header.
type Header struct {
	Key   string
	Value []byte
}

// Record is one message.
type Record struct {
	Offset    int64
	Timestamp int64 // unix milliseconds, set by the producer or the broker
	Key       []byte
	Value     []byte
	Headers   []Header
}

// Header returns the value of the named header and whether it exists.
func (r *Record) Header(key string) ([]byte, bool) {
	for _, h := range r.Headers {
		if h.Key == key {
			return h.Value, true
		}
	}
	return nil, false
}

// Size is the encoded size of the record.
func (r *Record) Size() int {
	n := MinRecordSize + len(r.Key) + len(r.Value)
	for _, h := range r.Headers {
		n += 2 + len(h.Key) + 4 + len(h.Value)
	}
	return n
}

// Encode appends the record: i64 timestamp, bytes key, bytes value, u16 header
// count, then (string key, bytes value) per header. Offsets are implicit.
func (r *Record) Encode(w *wire.Writer) {
	w.I64(r.Timestamp)
	w.Bytes(r.Key)
	w.Bytes(r.Value)
	w.U16(uint16(len(r.Headers)))
	for _, h := range r.Headers {
		w.Str(h.Key)
		w.Bytes(h.Value)
	}
}

// Decode reads one record. Slices alias the reader's buffer.
func Decode(rd *wire.Reader) Record {
	r := Record{Timestamp: rd.I64(), Key: rd.Bytes(), Value: rd.Bytes()}
	n := int(rd.U16())
	if n > 0 && rd.Err() == nil {
		if n*6 > rd.Remaining() {
			n = rd.Remaining()/6 + 1 // the reads below will fail and stick
		}
		r.Headers = make([]Header, 0, n)
		for i := 0; i < n; i++ {
			r.Headers = append(r.Headers, Header{rd.Str(), rd.Bytes()})
		}
	}
	return r
}

// Batch is a decoded batch header. Raw is the complete encoded batch.
type Batch struct {
	BaseOffset int64
	Epoch      uint32
	Attrs      uint8
	ProducerID uint64
	Sequence   uint64
	Timestamp  int64
	Count      int
	Raw        []byte
}

func (b *Batch) NextOffset() int64 { return b.BaseOffset + int64(b.Count) }
func (b *Batch) Control() bool     { return b.Attrs&AttrControl != 0 }

// NewBatch encodes records. The offset and epoch are filled in by Finalize once
// the leader has assigned them.
func NewBatch(recs []Record, attrs uint8, producerID, seq uint64, now int64) []byte {
	size := HeaderSize
	for i := range recs {
		size += recs[i].Size()
	}
	w := wire.Writer{B: make([]byte, 0, size)}
	w.U32(0)
	w.U32(uint32(size - 8))
	w.I64(0)
	w.U32(0)
	w.U8(attrs)
	w.U64(producerID)
	w.U64(seq)
	w.I64(now)
	w.U32(uint32(len(recs)))
	for i := range recs {
		recs[i].Encode(&w)
	}
	return w.B
}

// Finalize stamps the assigned base offset and epoch and computes the checksum.
func Finalize(raw []byte, base int64, epoch uint32) {
	binary.BigEndian.PutUint64(raw[8:], uint64(base))
	binary.BigEndian.PutUint32(raw[16:], epoch)
	binary.BigEndian.PutUint32(raw, crc32.Checksum(raw[4:], castagnoli))
}

// PeekLength returns the total size of the batch at the start of b.
func PeekLength(b []byte) (int, error) {
	if len(b) < 8 {
		return 0, ErrShort
	}
	n := binary.BigEndian.Uint32(b[4:])
	if n < minLength || n > wire.MaxFrame {
		return 0, fmt.Errorf("%w: length %d", ErrCorrupt, n)
	}
	return int(n) + 8, nil
}

// Parse decodes and verifies the first batch in b.
func Parse(b []byte) (Batch, error) {
	n, err := PeekLength(b)
	if err != nil {
		return Batch{}, err
	}
	if n > len(b) {
		return Batch{}, ErrShort
	}
	raw := b[:n:n]
	if crc32.Checksum(raw[4:], castagnoli) != binary.BigEndian.Uint32(raw) {
		return Batch{}, fmt.Errorf("%w: checksum mismatch", ErrCorrupt)
	}
	r := wire.NewReader(raw[8:HeaderSize])
	bt := Batch{BaseOffset: r.I64(), Epoch: r.U32(), Attrs: r.U8(), ProducerID: r.U64(), Sequence: r.U64(), Timestamp: r.I64(), Count: int(r.U32()), Raw: raw}
	if bt.Count == 0 || bt.BaseOffset < 0 || bt.Count*MinRecordSize > n-HeaderSize {
		return Batch{}, fmt.Errorf("%w: bad header", ErrCorrupt)
	}
	return bt, nil
}

// Records decodes the batch's records and assigns their offsets.
func (b *Batch) Records() ([]Record, error) {
	rd := wire.NewReader(b.Raw[HeaderSize:])
	out := make([]Record, b.Count)
	for i := range out {
		out[i] = Decode(rd)
		out[i].Offset = b.BaseOffset + int64(i)
	}
	if rd.Err() != nil || rd.Remaining() != 0 {
		return nil, fmt.Errorf("%w: bad records", ErrCorrupt)
	}
	return out, nil
}

// ParseAll parses consecutive batches. A trailing partial batch is an error.
func ParseAll(b []byte) ([]Batch, error) {
	var out []Batch
	for len(b) > 0 {
		bt, err := Parse(b)
		if err != nil {
			return nil, err
		}
		out = append(out, bt)
		b = b[len(bt.Raw):]
	}
	return out, nil
}

// PeekHeader reads offsets and attributes from an unverified batch header. b
// must hold at least HeaderSize bytes.
func PeekHeader(b []byte) (base, next int64, attrs uint8) {
	base = int64(binary.BigEndian.Uint64(b[8:]))
	return base, base + int64(binary.BigEndian.Uint32(b[HeaderSize-4:])), b[20]
}
