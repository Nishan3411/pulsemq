// Package wire implements the PulseMQ binary protocol: a bounds-checked
// big-endian codec, length-prefixed frames, API codes and request/response
// messages. The byte layout is specified in docs/PROTOCOL.md; the Python, Node
// and Java SDKs are independent implementations of the same document.
package wire

import (
	"encoding/binary"
	"errors"
	"math"
)

// ErrMalformed is returned when a payload is shorter than its fields claim.
var ErrMalformed = errors.New("malformed payload")

// Writer appends big-endian values to a byte slice.
type Writer struct{ B []byte }

func (w *Writer) U8(v uint8)   { w.B = append(w.B, v) }
func (w *Writer) U16(v uint16) { w.B = binary.BigEndian.AppendUint16(w.B, v) }
func (w *Writer) U32(v uint32) { w.B = binary.BigEndian.AppendUint32(w.B, v) }
func (w *Writer) U64(v uint64) { w.B = binary.BigEndian.AppendUint64(w.B, v) }
func (w *Writer) I32(v int32)  { w.U32(uint32(v)) }
func (w *Writer) I64(v int64)  { w.U64(uint64(v)) }

func (w *Writer) Bool(v bool) {
	if v {
		w.U8(1)
	} else {
		w.U8(0)
	}
}

// Str writes a u16-length-prefixed UTF-8 string, truncating beyond 65535 bytes.
func (w *Writer) Str(s string) {
	if len(s) > math.MaxUint16 {
		s = s[:math.MaxUint16]
	}
	w.U16(uint16(len(s)))
	w.B = append(w.B, s...)
}

// Bytes writes an i32-length-prefixed byte string; nil is encoded as length -1.
func (w *Writer) Bytes(b []byte) {
	if b == nil {
		w.I32(-1)
		return
	}
	w.I32(int32(len(b)))
	w.B = append(w.B, b...)
}

func (w *Writer) Strs(ss []string) {
	w.U32(uint32(len(ss)))
	for _, s := range ss {
		w.Str(s)
	}
}

func (w *Writer) I32s(vs []int32) {
	w.U32(uint32(len(vs)))
	for _, v := range vs {
		w.I32(v)
	}
}

// Reader decodes values written by Writer. The first failure sticks: later
// reads return zero values, so decoders check Err once at the end. Returned
// byte slices alias the input.
type Reader struct {
	b   []byte
	err error
}

func NewReader(b []byte) *Reader { return &Reader{b: b} }

func (r *Reader) Err() error     { return r.err }
func (r *Reader) Remaining() int { return len(r.b) }

func (r *Reader) fail() { r.err, r.b = ErrMalformed, nil }

func (r *Reader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n < 0 || n > len(r.b) {
		r.fail()
		return nil
	}
	out := r.b[:n:n]
	r.b = r.b[n:]
	return out
}

func (r *Reader) U8() uint8 {
	if b := r.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (r *Reader) U16() uint16 {
	if b := r.take(2); b != nil {
		return binary.BigEndian.Uint16(b)
	}
	return 0
}

func (r *Reader) U32() uint32 {
	if b := r.take(4); b != nil {
		return binary.BigEndian.Uint32(b)
	}
	return 0
}

func (r *Reader) U64() uint64 {
	if b := r.take(8); b != nil {
		return binary.BigEndian.Uint64(b)
	}
	return 0
}

func (r *Reader) I32() int32  { return int32(r.U32()) }
func (r *Reader) I64() int64  { return int64(r.U64()) }
func (r *Reader) Bool() bool  { return r.U8() != 0 }
func (r *Reader) Str() string { return string(r.take(int(r.U16()))) }

func (r *Reader) Bytes() []byte {
	n := r.I32()
	if n == -1 {
		return nil
	}
	b := r.take(int(n))
	if b == nil && r.err == nil {
		b = []byte{}
	}
	return b
}

// Count reads an element count and rejects counts that could not possibly fit
// in the remaining bytes, so a hostile length never drives an allocation.
func (r *Reader) Count(minElemSize int) int {
	n := int(r.U32())
	if r.err == nil && n*minElemSize > len(r.b) {
		r.fail()
	}
	if r.err != nil {
		return 0
	}
	return n
}

func (r *Reader) Strs() []string {
	n := r.Count(2)
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, r.Str())
	}
	return out
}

func (r *Reader) I32s() []int32 {
	n := r.Count(4)
	out := make([]int32, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, r.I32())
	}
	return out
}
